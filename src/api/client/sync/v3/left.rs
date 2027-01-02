use conduwuit::{
	Event, PduCount, PduEvent, Result, at, debug_warn, info,
	matrix::event::Matches,
	pdu::EventHash,
	trace,
	utils::{
		self, IterStream,
		future::ReadyEqExt,
		stream::{ReadyExt, WidebandExt as _},
	},
	warn,
};
use futures::{StreamExt, future::join};
use service::{
	Services,
	rooms::{lazy_loading::MemberSet, state_accessor::Departure},
};
use slipstream::{
	EventId, OwnedRoomId, RoomId, UserId,
	api::client::sync::sync_events::v3::{LeftRoom, RoomAccountData, State, Timeline},
	events::{
		AnySyncStateEvent, TimelineEventType,
		room::member::{MembershipState, RoomMemberEventContent},
	},
	sswire::Raw,
	uint,
};

use crate::client::{
	TimelinePdus, ignored_filter,
	sync::{
		load_timeline,
		v3::{
			DEFAULT_TIMELINE_LIMIT, SyncContext, prepare_lazily_loaded_members,
			state::{build_state_incremental, build_state_initial},
		},
	},
};

/// Whether the leave membership event is a ban or a kick by another user.
///
/// A ban or a kick is always reported on an initial sync, even when the filter
/// does not set `include_leave`; only a self-leave is suppressed. This mirrors
/// Synapse and is required for a client to observe a remote ban on its first
/// sync.
fn ban_or_kick(membership: &MembershipState, sender: &UserId, syncing_user: &UserId) -> bool {
	match membership {
		| MembershipState::Ban => true,
		| MembershipState::Leave => sender != syncing_user,
		| _ => false,
	}
}

fn leave_is_ban_or_kick(
	leave_membership_event: Option<&PduEvent>,
	syncing_user: &UserId,
) -> bool {
	leave_membership_event.is_some_and(|pdu| {
		pdu.get_content::<RoomMemberEventContent>()
			.is_ok_and(|content| ban_or_kick(&content.membership, pdu.sender(), syncing_user))
	})
}

/// Whether a left room belongs in this sync response.
///
/// `last_sync_end_count` is `None` on an initial sync. Without `include_leave`,
/// an initial sync still reports bans and kicks (a client's only chance to see
/// them), and an incremental sync reports a leave only until its `left_count`
/// has been delivered.
fn should_sync_left_room(
	last_sync_end_count: Option<u64>,
	left_count: u64,
	include_leave: bool,
	is_forgotten: bool,
	is_ban_or_kick: bool,
) -> bool {
	match last_sync_end_count {
		| None => !is_forgotten && (include_leave || is_ban_or_kick),
		| Some(last_sync_end_count) => last_sync_end_count < left_count || include_leave,
	}
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn load_left_room(
	services: &Services,
	sync_context: SyncContext<'_>,
	ref room_id: OwnedRoomId,
	leave_membership_event: Option<PduEvent>,
) -> Result<Option<(LeftRoom, Vec<Raw<AnySyncStateEvent>>)>> {
	let SyncContext {
		syncing_user,
		last_sync_end_count,
		current_count,
		filter,
		..
	} = sync_context;

	// the global count as of the moment the user left the room
	let Some(left_count) = services
		.rooms
		.state_cache
		.get_left_count(room_id, syncing_user)
		.await
		.ok()
	else {
		// if we get here, the membership cache is incorrect, likely due to a state
		// reset
		debug_warn!("attempting to sync left room but no left count exists");
		return Ok(None);
	};

	// return early if we haven't gotten to this leave yet.
	// this can happen if the user leaves while a sync response is being generated
	if current_count < left_count {
		return Ok(None);
	}

	let is_forgotten = services
		.rooms
		.state_cache
		.is_forgotten(syncing_user, room_id)
		.await;

	// Bans and kicks are reported even without `include_leave`. On an initial
	// sync that is the only chance the client gets: the next sync starts from a
	// token past `left_count` and would treat the leave as already delivered.
	// Incremental syncs keep the normal `left_count` gate so an already-delivered
	// leave is not repeated on every sync.
	let is_ban_or_kick = leave_is_ban_or_kick(leave_membership_event.as_ref(), syncing_user);

	if !should_sync_left_room(
		last_sync_end_count,
		left_count,
		filter.room.include_leave,
		is_forgotten,
		is_ban_or_kick,
	) {
		return Ok(None);
	}

	if let Some(ref leave_membership_event) = leave_membership_event {
		debug_assert_eq!(
			leave_membership_event.kind,
			TimelineEventType::RoomMember,
			"leave PDU should be m.room.member"
		);
	}

	let last_sync_end_root_handle = match last_sync_end_count {
		| Some(last_sync_end_count) => services
			.rooms
			.timeline
			.prev_root_handle(room_id, PduCount::Normal(last_sync_end_count.saturating_add(1)))
			.await
			.ok(),
		| None => None,
	};

	let does_not_exist = services.rooms.metadata.exists(room_id).eq(&false).await;

	// Set when only the bare membership event could be loaded. It is the one
	// thing that must reach the client, so the state filter may not drop it.
	let force_membership_event;

	let (timeline, state_events, leave_root_handle) = match leave_membership_event {
		| Some(ref leave_membership_event) if does_not_exist => {
			/*
			we have none PDUs with left beef for this room, likely because it was a rejected invite to a room
			which nobody on this homeserver is in. `leave_pdu` is the remote-assisted outlier leave event for the room,
			which is all we can send to the client.

			if this is an initial sync, don't include this room at all to keep the client from asking for
			state that we don't have. bans and kicks are the exception: they must reach the client on its
			first sync, and the membership event alone is enough.
			*/

			if last_sync_end_count.is_none() && !is_ban_or_kick {
				return Ok(None);
			}

			force_membership_event = true;
			trace!("syncing remote-assisted leave PDU");
			(TimelinePdus::default(), vec![leave_membership_event.clone()], None)
		},
		| Some(ref leave_membership_event) => {
			// we have this room in our DB, and can fetch the state and timeline from when
			// the user left.

			let load = || async {
				let leave_state_key = syncing_user;
				debug_assert_eq!(
					Some(leave_state_key.as_str()),
					leave_membership_event.state_key(),
					"leave PDU should be for the user requesting the sync"
				);

				// `pdu_roothandle_after_event` resolves the state *after* a PDU, so the
				// leave event's own root includes `leave_membership_event`.
				let leave_root_handle = match services
					.rooms
					.state_accessor
					.pdu_roothandle_after_event(&leave_membership_event.event_id)
					.await
				{
					| Ok(root_handle) => root_handle,
					// It came with someone else joining the room later on.
					| Err(e) => return Err(e),
				};

				// If their latest membership is not what ended their stay, they were already
				// out of the room or never got in: this is a ban after a leave, or a declined
				// invite. What happened in the meantime is not theirs to see.
				let Some(Departure { joined: prev_membership_event, .. }) = services
					.rooms
					.state_accessor
					.last_departure(syncing_user, room_id)
					.await
					.filter(|departure| {
						departure.departed.event_id == leave_membership_event.event_id
					})
				else {
					// Clients look for the end of an invite or a knock in the timeline. It is
					// the only event in there, as the rest is not theirs to see.
					let mut timeline = TimelinePdus::default();
					if last_sync_end_count.is_none_or(|count| count < left_count) {
						let count = services
							.rooms
							.timeline
							.get_pdu_count(&leave_membership_event.event_id)
							.await?;
						timeline
							.pdus
							.push_back((count, leave_membership_event.clone()));
					}

					return Ok((timeline, vec![leave_membership_event.clone()], None));
				};

				let last_sync_end_root_handle = if last_sync_end_root_handle.is_none()
					&& last_sync_end_count.is_some_and(|c| c >= left_count)
				{
					Some(leave_root_handle.clone())
				} else {
					last_sync_end_root_handle.clone()
				};

				let (timeline, state_events) = build_left_state_and_timeline(
					services,
					sync_context,
					room_id,
					leave_membership_event,
					&leave_root_handle,
					&prev_membership_event,
					last_sync_end_root_handle,
				)
				.await?;

				Ok::<_, conduwuit::Error>((timeline, state_events, Some(leave_root_handle)))
			};

			// The leave's timeline row and state root can land just after the
			// membership cache update. Retry briefly before giving up, since
			// next_batch advances past this leave once we respond.
			let mut loaded = load().await;
			for _ in 0..5 {
				if !loaded.as_ref().is_err_and(conduwuit::Error::is_not_found) {
					break;
				}
				smol::Timer::after(std::time::Duration::from_millis(20)).await;
				loaded = load().await;
			}

			match loaded {
				| Ok(loaded) => {
					force_membership_event = loaded.2.is_none();
					loaded
				},
				| Err(error) if error.is_not_found() => {
					// Initial requests with include_leave also keep their membership-only
					// response when the historical root is still unavailable.
					// The membership cache is updated before the leave event's timeline
					// row and state root are visible (see the append path). A sync that
					// wakes in that window must not drop the leave: next_batch advances
					// past left_count, so this response is the only chance to deliver
					// it. Loading was retried above; if it still fails, the timeline and
					// state are omitted from this response.
					warn!(
						%room_id,
						?error,
						"leave event is not fully loadable yet; sending only the membership event"
					);
					force_membership_event = true;
					(TimelinePdus::default(), vec![leave_membership_event.clone()], None)
				},
				| Err(error) => return Err(error),
			}
		},

		| None => {
			/*
			no leave event was actually sent in this room, but we still need to pretend
			like the user left it. this is usually because the room was banned by a server admin.

			if this is an incremental sync, generate a fake leave event to make the room vanish from clients.
			otherwise we don't tell the client about this room at all.
			*/
			if last_sync_end_count.is_none() {
				return Ok(None);
			}

			trace!("syncing dummy leave event");
			force_membership_event = true;
			(
				TimelinePdus::default(),
				vec![create_dummy_leave_event(services, sync_context, room_id)],
				None,
			)
		},
	};

	let state_after = if services.config.experimental_features.msc4222_enabled
		&& sync_context.use_state_after
	{
		if let Some(root_handle) = leave_root_handle {
			let lazily_loaded_members: Option<MemberSet> = prepare_lazily_loaded_members(
				services,
				sync_context,
				room_id,
				timeline.members(),
			)
			.await;

			build_state_initial(
				services,
				room_id,
				syncing_user,
				&root_handle,
				lazily_loaded_members.as_ref(),
				None,
			)
			.await?
			.into_iter()
			.map(Event::into_format)
			.collect()
		} else {
			Vec::new()
		}
	} else {
		Vec::new()
	};

	let TimelinePdus { pdus, limited, prev_batch, .. } = timeline;

	// filter out ignored events from the timeline
	let raw_timeline_pdus: Vec<PduEvent> = pdus
		.into_iter()
		.stream()
		.wide_filter_map(|item| ignored_filter(services, item, syncing_user))
		.ready_filter(|(_, pdu): &(PduCount, PduEvent)| {
			let filter = &filter.room.timeline;
			filter.matches(pdu)
		})
		.map(at!(1))
		.collect::<Vec<_>>()
		.await;

	let mut state_events: Vec<PduEvent> = state_events;

	// `state` should only ever include one membership event for the syncing user
	let membership_event_index = state_events.iter().position(|pdu: &PduEvent| {
		*pdu.event_type() == TimelineEventType::RoomMember
			&& pdu.state_key() == Some(syncing_user.as_str())
	});

	let in_timeline = raw_timeline_pdus.iter().any(|pdu: &PduEvent| {
		*pdu.event_type() == TimelineEventType::RoomMember
			&& pdu.state_key() == Some(syncing_user.as_str())
	});

	if let Some(index) = membership_event_index {
		if in_timeline {
			// remove the syncing user's membership event from `state` if the timeline
			// already contains a membership event for that user (for example, a leave)
			state_events.swap_remove(index);
		} else if last_sync_end_count.is_none_or(|c| c < left_count) {
			// otherwise, ensure the membership in state is the actual leave event
			// so the client knows they have left, even if the timeline is empty/limited.
			// we only do this if we haven't synced the leave yet.
			if let Some(ref leave_membership_event) = leave_membership_event {
				state_events[index] = leave_membership_event.clone();
			}
		}
	} else if !in_timeline && last_sync_end_count.is_none_or(|c| c < left_count) {
		// if the user's membership is missing from both state and timeline,
		// we must add it to state so the client knows they have left.
		// we only do this if we haven't synced the leave yet.
		if let Some(leave_membership_event) = leave_membership_event {
			state_events.push(leave_membership_event);
		}
	}

	let timeline_ids: std::collections::HashSet<&str> =
		raw_timeline_pdus.iter().map(|pdu| &*pdu.event_id).collect();

	let raw_state_events: Vec<Raw<AnySyncStateEvent>> = state_events
		.into_iter()
		.filter(|pdu: &PduEvent| !timeline_ids.contains(&*pdu.event_id))
		.filter(|pdu: &PduEvent| {
			let filter = &filter.room.state;
			(force_membership_event
				&& *pdu.event_type() == TimelineEventType::RoomMember
				&& pdu.state_key() == Some(syncing_user.as_str()))
				|| filter.matches(pdu)
		})
		.map(Event::into_format)
		.collect();

	if last_sync_end_count.is_some()
		&& raw_timeline_pdus.is_empty()
		&& raw_state_events.is_empty()
	{
		return Ok(None);
	}

	Ok(Some((
		LeftRoom {
			account_data: RoomAccountData { events: Vec::new() },
			timeline: Timeline {
				limited,
				prev_batch: prev_batch.map(|c| c.to_string()),
				events: raw_timeline_pdus
					.into_iter()
					.map(Event::into_format)
					.collect(),
			},
			state: State { events: raw_state_events },
		},
		state_after,
	)))
}

#[allow(clippy::too_many_arguments)]
async fn build_left_state_and_timeline(
	services: &Services,
	sync_context: SyncContext<'_>,
	room_id: &RoomId,
	leave_membership_event: &PduEvent,
	leave_root_handle: &rezzy::hamt::RootHandle,
	prev_membership_event: &PduEvent,
	last_sync_end_root_handle: Option<rezzy::hamt::RootHandle>,
) -> Result<(TimelinePdus, Vec<PduEvent>)> {
	let SyncContext {
		syncing_user,
		last_sync_end_count,
		filter,
		..
	} = sync_context;

	let join_count = services
		.rooms
		.timeline
		.get_pdu_count(&prev_membership_event.event_id)
		.await?;

	// if this is an incremental sync, we only need to return events since the last
	// sync.
	let timeline_start_count = last_sync_end_count
		.map(PduCount::Normal)
		.filter(|&last_sync_end_count| last_sync_end_count > join_count)
		.unwrap_or(join_count);

	// end the timeline at the user's leave event
	let timeline_end_count = services
		.rooms
		.timeline
		.get_pdu_count(leave_membership_event.event_id())
		.await?;

	// limit the timeline using the same logic as for joined rooms
	let timeline_limit = filter
		.room
		.timeline
		.limit
		.and_then(|limit| limit.try_into().ok())
		.unwrap_or(DEFAULT_TIMELINE_LIMIT);

	// A zero timeline limit explicitly requests no timeline events. Do not pass
	// it through to `load_timeline`: that helper fetches one extra event to
	// determine whether the result is limited, so a zero there would still
	// return one event. The leave-state snapshot is built below independently.
	let raw_timeline = if timeline_limit == 0 {
		TimelinePdus::default()
	} else {
		load_timeline(
			services,
			syncing_user,
			room_id,
			Some(timeline_start_count),
			Some(timeline_end_count),
			timeline_limit,
			false,
			last_sync_end_count.is_none(),
		)
		.await?
	};

	let mut stream = raw_timeline
		.pdus
		.into_iter()
		.stream()
		// filter out ignored events from the timeline
		.wide_filter_map(|item| ignored_filter(services, item, syncing_user))
		.ready_filter(|(_, pdu): &(PduCount, PduEvent)| {
			use conduwuit::matrix::event::Matches;
			(&sync_context.filter.room.timeline).matches(pdu)
		});

	let mut filtered_pdus = std::collections::VecDeque::new();
	while let Some(item) = stream.next().await {
		filtered_pdus.push_back(item);
	}

	let timeline = TimelinePdus {
		pdus: filtered_pdus,
		prev_batch: raw_timeline.prev_batch,
		limited: raw_timeline.limited,
		unfiltered_events: raw_timeline.unfiltered_events,
	};

	let timeline_start_root_handle = async {
		if let Some((_, pdu)) = timeline.pdus.front() {
			if let Ok(root_handle) = services
				.rooms
				.state_accessor
				.pdu_roothandle_before_event(&pdu.event_id)
				.await
			{
				return root_handle;
			}
		}

		// the timeline generally should not be empty, but in case it is we use
		// `leave_root_handle` as the state to send
		leave_root_handle.clone()
	};

	let lazily_loaded_members =
		prepare_lazily_loaded_members(services, sync_context, room_id, timeline.members());

	let (timeline_start_root_handle, lazily_loaded_members) =
		join(timeline_start_root_handle, lazily_loaded_members).await;

	// compute the state delta between the previous sync and this sync.
	let state = match (last_sync_end_count, last_sync_end_root_handle) {
		| (Some(last_sync_end_count), Some(last_sync_end_root_handle)) => {
			let timeline_end_root_handle = services
				.rooms
				.state_accessor
				.pdu_roothandle_after_event(leave_membership_event.event_id())
				.await?;

			build_state_incremental(
				services,
				syncing_user,
				room_id,
				PduCount::Normal(last_sync_end_count),
				&last_sync_end_root_handle,
				&timeline_start_root_handle,
				&timeline_end_root_handle,
				&timeline,
				lazily_loaded_members.as_ref(),
			)
			.await?
		},
		| _ =>
			build_state_initial(
				services,
				room_id,
				syncing_user,
				&timeline_start_root_handle,
				lazily_loaded_members.as_ref(),
				None,
			)
			.await?,
	};

	info!(
		target: "conduwuit::api::client::sync",
		%timeline_start_count,
		%timeline_end_count,
		"syncing {} timeline events (limited = {}) and {} state events",
		timeline.pdus.len(),
		timeline.limited,
		state.len()
	);

	Ok((timeline, state))
}

fn create_dummy_leave_event(
	services: &Services,
	SyncContext { syncing_user, .. }: SyncContext<'_>,
	room_id: &RoomId,
) -> PduEvent {
	// Keep each synthetic event ID unique so clients do not merge dummy events
	// from different rooms or sync responses.
	PduEvent {
		event_id: EventId::parse(format!(
			"${}:{}",
			utils::random_string(18),
			services.globals.server_name()
		))
		.expect("synthetic leave event ID must be valid"),
		sender: syncing_user.to_owned(),
		origin: None,
		origin_server_ts: utils::millis_since_unix_epoch(),
		kind: TimelineEventType::RoomMember,
		content: Raw::from_json_text(r#"{"membership": "leave"}"#)
			.expect("static synthetic leave content is valid JSON"),
		state_key: Some(syncing_user.as_str().into()),
		unsigned: None,
		// The following keys are dropped on conversion
		room_id: Some(room_id.to_owned()),
		prev_events: vec![],
		depth: uint!(1),
		auth_events: vec![],
		redacts: None,
		hashes: EventHash { sha256: String::new() },
		signatures: None,
		rejected: false,
	}
}

#[cfg(test)]
mod tests {
	use slipstream::{
		OwnedDeviceId, OwnedEventId,
		events::room::{
			history_visibility::HistoryVisibility, join_rules::JoinRule, member::MembershipState,
		},
		filter::FilterDefinition,
		user_id,
	};

	use super::{SyncContext, ban_or_kick, load_left_room, should_sync_left_room};
	use crate::client::test_utils::TestServices;

	#[conduwuit_macros::async_test]
	async fn nothing_from_after_the_user_left_is_synced() {
		let test = TestServices::new();
		let alice = test.user("alice").await;
		let bob = test.user("bob").await;
		let services = &*test.services;
		let mut filter = FilterDefinition::default();
		filter.room.include_leave = true;

		for (first, end) in [
			(MembershipState::Join, MembershipState::Leave),
			(MembershipState::Join, MembershipState::Ban),
			(MembershipState::Invite, MembershipState::Leave),
			(MembershipState::Knock, MembershipState::Leave),
		] {
			let joins = first == MembershipState::Join;
			let rule = if first == MembershipState::Knock {
				JoinRule::Knock
			} else {
				JoinRule::Public
			};
			let room = test.room(&alice, rule).await;
			let sender = if first == MembershipState::Invite { &alice } else { &bob };
			test.membership(sender, &bob, &room, first).await;
			let during = test.message(&alice, &room).await;
			let left = test
				.membership(&bob, &bob, &room, MembershipState::Leave)
				.await;
			let after = test.message(&alice, &room).await;
			let state_after = test
				.history_visibility(&alice, &room, HistoryVisibility::Shared)
				.await;
			let last = if end == MembershipState::Ban {
				test.membership(&alice, &bob, &room, end.clone()).await
			} else {
				left.clone()
			};

			let leave_event = services
				.rooms
				.state_cache
				.left_state(&bob, &room)
				.await
				.unwrap();
			let (synced, _) = load_left_room(
				services,
				SyncContext {
					syncing_user: &bob,
					syncing_device: &OwnedDeviceId::parse("DEVICE").unwrap(),
					last_sync_end_count: None,
					current_count: services.globals.current_count().unwrap(),
					full_state: false,
					filter: &filter,
					use_state_after: false,
					redelivered_since: None,
				},
				room.clone(),
				leave_event,
			)
			.await
			.unwrap()
			.expect("the room is synced");

			let timeline: Vec<OwnedEventId> = synced
				.timeline
				.events
				.iter()
				.map(|event| event.get_field("event_id").unwrap().unwrap())
				.collect();
			let state: Vec<OwnedEventId> = synced
				.state
				.events
				.iter()
				.map(|event| event.get_field("event_id").unwrap().unwrap())
				.collect();
			assert!(timeline.contains(&last), "clients look for it in the timeline");
			assert!(!state.contains(&last), "it is not in there twice");
			let ids = [timeline, state].concat();

			assert!(ids.contains(&last), "the client must learn that bob is out");
			assert!(!ids.contains(&after) && !ids.contains(&state_after), "{joins} {end:?}");
			assert_eq!(ids.contains(&during), joins && end == MembershipState::Leave);
		}
	}

	#[test]
	fn initial_sync_reports_ban_or_kick_without_include_leave() {
		assert!(should_sync_left_room(None, 478, false, false, true));
	}

	#[test]
	fn initial_sync_omits_self_leave_without_include_leave() {
		assert!(!should_sync_left_room(None, 478, false, false, false));
	}

	#[test]
	fn initial_sync_reports_self_leave_with_include_leave() {
		assert!(should_sync_left_room(None, 478, true, false, false));
	}

	#[test]
	fn initial_sync_omits_forgotten_rooms_even_for_a_ban() {
		assert!(!should_sync_left_room(None, 478, false, true, true));
		assert!(!should_sync_left_room(None, 478, true, true, true));
	}

	#[test]
	fn incremental_sync_reports_a_leave_after_the_token() {
		assert!(should_sync_left_room(Some(477), 478, false, false, false));
		assert!(should_sync_left_room(Some(477), 478, false, false, true));
	}

	#[test]
	fn incremental_sync_does_not_repeat_a_delivered_leave() {
		// The regression: a token at or past `left_count` must not resurface a ban.
		assert!(!should_sync_left_room(Some(478), 478, false, false, true));
		assert!(!should_sync_left_room(Some(480), 478, false, false, true));
	}

	#[test]
	fn incremental_sync_repeats_a_delivered_leave_with_include_leave() {
		assert!(should_sync_left_room(Some(480), 478, true, false, false));
	}

	#[test]
	fn ban_and_kick_are_reported_without_include_leave() {
		let alice = user_id!("@alice:example.org");
		let bob = user_id!("@bob:example.org");

		// A ban is a leave caused by someone else; it must reach an initial sync.
		assert!(ban_or_kick(&MembershipState::Ban, &bob, &alice));

		// A kick is a plain leave caused by someone else.
		assert!(ban_or_kick(&MembershipState::Leave, &bob, &alice));

		// A self-leave is only reported with `include_leave`.
		assert!(!ban_or_kick(&MembershipState::Leave, &alice, &alice));

		// Other membership states are not "left" rooms.
		assert!(!ban_or_kick(&MembershipState::Join, &alice, &alice));
		assert!(!ban_or_kick(&MembershipState::Invite, &bob, &alice));
		assert!(!ban_or_kick(&MembershipState::Knock, &alice, &alice));
	}
}
