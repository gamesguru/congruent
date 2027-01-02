use conduwuit::{
	Err, Error, PduEvent, Result, at, debug_warn, info,
	matrix::{
		event::{Event, Matches},
		pdu::{PduCount, TopoToken},
	},
	ref_at,
	utils::{
		IterStream, ReadyExt,
		result::LogErr,
		stream::{BroadbandExt, TryIgnore},
	},
	warn,
};
use conduwuit_service::{
	Services,
	rooms::{
		lazy_loading,
		lazy_loading::{MemberSet, Options},
		timeline::TopoIterItem,
	},
};
use futures::{FutureExt, StreamExt, TryFutureExt, TryStreamExt, future::OptionFuture, pin_mut};
use slipstream::{
	OwnedDeviceId, RoomId, UserId,
	api::{
		Direction,
		client::{error::ErrorKind, filter::RoomEventFilter, message::get_message_events},
	},
	events::{
		AnyStateEvent, StateEventType,
		TimelineEventType::{self, *},
		invite_permission_config::FilterLevel,
	},
	sswire::Raw,
};

use super::sync::add_membership_to_unsigned;
use crate::{
	Ruma,
	router::extract::{ClientIp, State},
};

/// list of safe and common non-state events to ignore if the user is ignored
const IGNORED_MESSAGE_TYPES: &[TimelineEventType] = &[
	Audio,
	CallInvite,
	Emote,
	Image,
	KeyVerificationStart,
	Location,
	PollStart,
	UnstablePollStart,
	Beacon,
	Reaction,
	RoomEncrypted,
	RoomMessage,
	Sticker,
	Video,
	Voice,
	CallNotify,
];

const LIMIT_MAX: usize = 100;
const LIMIT_DEFAULT: usize = 10;

/// # `GET /_matrix/client/r0/rooms/{roomId}/messages`
///
/// Allows paginating through room history.
///
/// - Only works if the user is joined (TODO: always allow, but only show events
///   where the user was joined, depending on `history_visibility`)
pub(crate) async fn get_message_events_route(
	State(services): State<crate::State>,
	ClientIp(client_ip): ClientIp,
	body: Ruma<get_message_events::v3::Request>,
) -> Result<get_message_events::v3::Response> {
	let sender_user = body.sender_user();
	let sender_device = body.sender_device_opt();
	let room_id = &body.room_id;
	let filter = &body.filter;

	services
		.users
		.update_device_last_seen(sender_user, sender_device, client_ip)
		.await;

	if !services.rooms.metadata.exists(room_id).await {
		return Err!(Request(Forbidden("Room does not exist to this server")));
	}

	// Check access before parsing pagination tokens — an unauthorized user
	// should get 403 Forbidden, not a parse error from a stale token.
	// Per Matrix spec, /messages is accessible to current AND former members.
	// The per-event visibility_filter handles fine-grained history_visibility
	// checks; this gate only verifies the user has/had membership.
	//
	// A former member who has forgotten the room (POST /forget) loses access
	// even though is_left() still returns true -- forgetting no longer
	// deletes the leave record (see state_cache::forget()'s doc comment), so
	// it must be checked explicitly here rather than inferred from is_left().
	if !services
		.rooms
		.state_cache
		.can_access_history(sender_user, room_id)
		.await
	{
		return Err!(Request(Forbidden("You don't have permission to view this room.")));
	}

	let from: TopoToken = body
		.from
		.as_deref()
		.map(str::parse)
		.transpose()?
		.unwrap_or_else(|| match body.dir {
			| Direction::Forward => TopoToken::min(),
			| Direction::Backward => TopoToken::max(),
		});
	let from = if matches!(body.dir, Direction::Backward) {
		normalize_backward_from_token(&services, room_id, from).await?
	} else {
		from
	};

	let to: Option<TopoToken> = body.to.as_deref().map(str::parse).transpose()?;

	let limit: usize = body
		.limit
		.try_into()
		.unwrap_or(LIMIT_DEFAULT)
		.min(LIMIT_MAX);

	if limit == 0 {
		return Ok(get_message_events::v3::Response {
			start: from.to_string(),
			end: None,
			chunk: Vec::new(),
			state: Vec::new(),
		});
	}

	info!(
		"/messages: room={room_id} dir={:?} from={from} to={to:?} limit={limit}",
		body.dir
	);

	if matches!(body.dir, Direction::Backward) {
		services
			.rooms
			.timeline
			.backfill_if_required(room_id, from, limit)
			.boxed()
			.await
			.log_err()
			.ok();
	}

	if matches!(body.dir, Direction::Forward) {
		services
			.rooms
			.timeline
			.backfill_forward_gaps(room_id, from)
			.boxed()
			.await
			.log_err()
			.ok();
	}

	let it = match body.dir {
		| Direction::Forward => services
			.rooms
			.timeline
			.topo_pdus(room_id, Some(from))
			.ignore_err()
			.boxed(),

		| Direction::Backward => services
			.rooms
			.timeline
			.topo_pdus_rev(room_id, Some(from))
			.ignore_err()
			.boxed(),
	};

	let mut events = Vec::with_capacity(limit);
	let mut next_token = None;
	let mut exhausted = true;
	let mut consumed = 0_usize;
	let mut filtered_event = 0_usize;
	let mut filtered_ignored = 0_usize;
	let mut filtered_visibility = 0_usize;
	let mut skipped_boundary = false;

	let mut stream = it;
	while let Some(item) = stream.next().await {
		let (token, pdu) = item;
		consumed = consumed.saturating_add(1);

		info!(
			target: "pagination_debug",
			%token, event_id = %pdu.event_id(), event_type = %pdu.kind(),
			"/messages: raw item consumed from topo stream"
		);

		if matches!(body.dir, Direction::Backward)
			&& !skipped_boundary
			&& token == from
			&& Some(token) != to
		{
			skipped_boundary = true;
			info!(
				target: "pagination_debug",
				%token, event_id = %pdu.event_id(),
				"/messages: skipped exact backward boundary to avoid overlap"
			);
			continue;
		}

		if Some(token) == to {
			break;
		}

		next_token = Some(token);

		let event_id_for_trace = pdu.event_id().to_owned();
		let Some(item) = event_filter((token, pdu), filter) else {
			filtered_event = filtered_event.saturating_add(1);
			info!(
				target: "pagination_debug", %token, event_id = %event_id_for_trace,
				"/messages: DROPPED by event_filter (RoomEventFilter)"
			);
			continue;
		};

		let Some(item) = ignored_filter(&services, item, sender_user).await else {
			filtered_ignored = filtered_ignored.saturating_add(1);
			info!(
				target: "pagination_debug", %token, event_id = %event_id_for_trace,
				"/messages: DROPPED by ignored_filter"
			);
			continue;
		};

		let Some(mut item) = visibility_filter(&services, item, sender_user).await else {
			filtered_visibility = filtered_visibility.saturating_add(1);
			info!(
				target: "pagination_debug", %token, event_id = %event_id_for_trace,
				"/messages: DROPPED by visibility_filter (user_can_see_event)"
			);
			continue;
		};

		item.1.set_unsigned(Some(sender_user));
		add_membership_to_unsigned(&services, sender_user, &mut item.1).await;
		if let Err(e) = services
			.rooms
			.pdu_metadata
			.add_bundled_aggregations_to_pdu(sender_user, &mut item.1)
			.await
		{
			debug_warn!("Failed to add bundled aggregations: {e}");
		}
		events.push(item);

		if events.len() == limit {
			exhausted = false;
			break;
		}
	}

	let appservice_device = body
		.appservice_info
		.as_ref()
		.and_then(|registration| OwnedDeviceId::parse(&registration.registration.id).ok());
	let lazy_loading_context = lazy_loading::Context {
		user_id: sender_user,
		device_id: sender_device.or(appservice_device.as_ref()).or_else(|| {
			warn!(
				"No device_id provided and no appservice registration found, this should be \
				 unreachable"
			);
			None
		}),
		room_id,
		token: Some(from.pdu_count.into_unsigned()),
		options: Some(&filter.lazy_load_options),
	};

	let witness: OptionFuture<_> = filter
		.lazy_load_options
		.is_enabled()
		.then(|| lazy_loading_witness(&services, &lazy_loading_context, events.iter()))
		.into();

	let state = witness
		.map(Option::into_iter)
		.map(|option| option.flat_map(MemberSet::into_iter))
		.map(IterStream::stream)
		.into_stream()
		.flatten()
		.broad_filter_map(|user_id| async move {
			get_member_event(&services, room_id, &user_id).await
		})
		.collect()
		.await;

	// Return the raw cursor of the oldest event we actually consumed, not the
	// last visible event. That keeps pagination moving even when filters skip an
	// entire page. Keep the final non-empty backward token as a resumable
	// "room start" cursor for forward replay; only suppress the token once we
	// have actually exhausted the iterator *and* have no events to return.
	let next_token = if exhausted && events.is_empty() {
		None
	} else {
		next_token
	};

	let chunk = events
		.into_iter()
		.map(at!(1))
		.map(Event::into_format)
		.collect();

	let resp = get_message_events::v3::Response {
		start: from.to_string(),
		end: next_token.as_ref().map(|t| format!("{t}")),
		chunk,
		state,
	};

	info!(
		"/messages: room={room_id} returning {} events, start={}, end={:?}, consumed={}, \
		 filtered_event={}, filtered_ignored={}, filtered_visibility={}",
		resp.chunk.len(),
		resp.start,
		resp.end,
		consumed,
		filtered_event,
		filtered_ignored,
		filtered_visibility
	);

	Ok(resp)
}

async fn normalize_backward_from_token(
	services: &Services,
	room_id: &RoomId,
	from: TopoToken,
) -> Result<TopoToken> {
	// An earlier page ended here. Whatever the newest event is by now, going on from
	// there would give the client the same history again.
	if from.is_exact() {
		return Ok(from);
	}

	let last_timeline_count = services.rooms.timeline.last_timeline_count(room_id).await?;
	if from.pdu_count <= last_timeline_count {
		return Ok(from);
	}

	let stream = services.rooms.timeline.topo_pdus_rev(room_id, None);
	pin_mut!(stream);
	let latest = stream.try_next().await?.map(at!(0)).unwrap_or(from);

	// `topo_pdus_rev` treats its `until` token as an exclusive boundary --
	// "the caller already consumed this position, don't repeat it" -- which is
	// correct for a real resume token (one returned to a client as `end`) but
	// wrong here: the caller hasn't seen anything yet, they just asked for the
	// newest messages without supplying a `from`. Returning `latest` verbatim
	// would make the boundary filter (`key >= token_topo_key`, keyed primarily
	// on depth) exclude the newest event's own key, silently dropping it from
	// every from-less backward pagination. Keep the real `pdu_count` (still
	// needed by `backfill_if_required` and lazy-loading below), but clamp
	// `depth` to u64::MAX so the boundary sorts after every real event's key
	// and excludes nothing.
	let normalized = TopoToken::new(u64::MAX, latest.pdu_count);

	info!(
		target: "pagination_debug",
		%room_id,
		requested_from = %from,
		normalized_from = %normalized,
		?last_timeline_count,
		"/messages: clamped backward pagination token to latest known timeline position",
	);

	Ok(normalized)
}

pub(crate) async fn lazy_loading_witness<'a, I>(
	services: &Services,
	lazy_loading_context: &lazy_loading::Context<'_>,
	events: I,
) -> MemberSet
where
	I: Iterator<Item = &'a TopoIterItem> + Clone + Send,
{
	let oldest = events
		.clone()
		.map(|(token, _)| token.pdu_count)
		.min()
		.unwrap_or_else(PduCount::max);

	let newest = events
		.clone()
		.map(|(token, _)| token.pdu_count)
		.max()
		.unwrap_or_else(PduCount::max);

	let receipts = services
		.rooms
		.read_receipt
		.readreceipts_since(lazy_loading_context.room_id, Some(oldest.into_unsigned()));

	pin_mut!(receipts);
	let witness: MemberSet = events
		.stream()
		.map(ref_at!(1))
		.map(Event::sender)
		.map(ToOwned::to_owned)
		.chain(
			receipts
				.ready_take_while(|(_, c, _)| *c <= newest.into_unsigned())
				.map(|(user_id, ..)| user_id),
		)
		.collect()
		.await;

	services
		.rooms
		.lazy_loading
		.retain_lazy_members(witness, lazy_loading_context)
		.await
}

async fn get_member_event(
	services: &Services,
	room_id: &RoomId,
	user_id: &UserId,
) -> Option<Raw<AnyStateEvent>> {
	services
		.rooms
		.state_accessor
		.room_state_get(room_id, &StateEventType::RoomMember, user_id.as_str())
		.map_ok(Event::into_format)
		.await
		.ok()
}

#[inline]
pub(crate) async fn ignored_filter<T: Send>(
	services: &Services,
	item: (T, PduEvent),
	user_id: &UserId,
) -> Option<(T, PduEvent)> {
	let (_, ref pdu) = item;

	is_ignored_pdu(services, pdu, user_id)
		.await
		.unwrap_or(true)
		.eq(&false)
		.then_some(item)
}

/// Determine whether a PDU should be ignored for a given recipient user.
/// Returns True if this PDU should be ignored, returns False otherwise.
///
/// The error SenderIgnored is returned if the sender or the sender's server is
/// ignored by the relevant user. If the error cannot be returned to the user,
/// it should equate to a true value (i.e. ignored).
#[inline]
pub(crate) async fn is_ignored_pdu<Pdu>(
	services: &Services,
	event: &Pdu,
	recipient_user: &UserId,
) -> Result<bool>
where
	Pdu: Event + Send + Sync,
{
	// exclude Synapse's dummy events from bloating up response bodies. clients
	// don't need to see this.
	if event.kind().to_cow_str() == "org.matrix.dummy_event" {
		return Ok(true);
	}

	let sender_user = event.sender();
	let type_ignored = IGNORED_MESSAGE_TYPES.contains(event.kind());
	let server_ignored = services
		.moderation
		.is_remote_server_ignored(&sender_user.server_name());
	let user_ignored = services
		.users
		.user_is_ignored(sender_user, recipient_user)
		.await;

	if !type_ignored {
		// We cannot safely ignore this type
		return Ok(false);
	}

	if server_ignored {
		// the sender's server is ignored, so ignore this event
		return Err(Error::BadRequest(
			ErrorKind::SenderIgnored { sender: None },
			"The sender's server is ignored by this server.",
		));
	}

	if user_ignored && !services.config.send_messages_from_ignored_users_to_client {
		// the recipient of this PDU has the sender ignored, and we're not
		// configured to send ignored messages to clients
		return Err(Error::BadRequest(
			ErrorKind::SenderIgnored { sender: Some(event.sender().to_owned()) },
			"You have ignored this sender.",
		));
	}

	Ok(false)
}

#[inline]
pub(crate) async fn visibility_filter<T: Send>(
	services: &Services,
	item: (T, PduEvent),
	user_id: &UserId,
) -> Option<(T, PduEvent)> {
	let (_, pdu) = &item;

	let room_id = pdu.room_id_or_hash()?;

	services
		.rooms
		.state_accessor
		.user_can_see_event(user_id, &room_id, pdu.event_id())
		.await
		.then_some(item)
}

#[inline]
pub(crate) fn event_filter<T: Send>(
	item: (T, PduEvent),
	filter: &RoomEventFilter,
) -> Option<(T, PduEvent)> {
	let (_, pdu) = &item;
	filter.matches(pdu).then_some(item)
}

#[inline]
pub(crate) async fn is_ignored_invite(
	services: &Services,
	recipient_user: &UserId,
	room_id: &RoomId,
) -> bool {
	let Ok(sender_user) = services
		.rooms
		.state_cache
		.invite_sender(recipient_user, room_id)
		.await
	else {
		// the invite may have been sent before the invite_sender table existed.
		// assume it's not ignored
		return false;
	};

	services
		.users
		.invite_filter_level(&sender_user, recipient_user)
		.await == FilterLevel::Ignore
}

#[cfg(test)]
mod tests {
	use std::{collections::BTreeSet, net::Ipv4Addr};

	use conduwuit::PduEvent;
	use slipstream::{EventId, OwnedEventId, UserId, events::room::join_rules::JoinRule};

	use super::*;
	use crate::client::test_utils::TestServices;

	/// The event IDs of a page, and where the next one starts.
	async fn page(
		test: &TestServices,
		user_id: &UserId,
		room_id: &RoomId,
		dir: Direction,
		from: Option<String>,
		limit: u32,
	) -> (Vec<String>, Option<String>) {
		let (state, _guard) = conduwuit_service::state::create(test.services.clone());
		let request = get_message_events::v3::Request {
			room_id: room_id.to_owned(),
			from,
			to: None,
			dir,
			limit: limit.into(),
			filter: RoomEventFilter::default(),
		};
		let response = get_message_events_route(
			State(state),
			ClientIp(Ipv4Addr::LOCALHOST.into()),
			TestServices::request(user_id, request),
		)
		.await
		.unwrap();
		let event_ids = response
			.chunk
			.iter()
			.map(|event| event.get_field("event_id").unwrap().unwrap())
			.collect();
		(event_ids, response.end)
	}

	/// Places a copy of `model` in the timeline at the given depth.
	async fn place(
		test: &TestServices,
		model: &EventId,
		event_id: &str,
		depth: u64,
	) -> OwnedEventId {
		let timeline = &test.services.rooms.timeline;
		let event_id = EventId::parse(event_id).unwrap();
		let model = timeline.get_pdu(model).unwrap();
		let room_id = model.room_id().unwrap().to_owned();
		let mut json = model.to_canonical_object();
		json.insert("depth".to_owned(), slipstream::CanonicalJsonValue::Number(depth.into()));
		json.remove("event_id");
		let pdu = PduEvent::from_id_val(&event_id, json, Some(&room_id)).unwrap();
		timeline
			.force_insert_pdu(&room_id, &event_id, &pdu, &pdu.to_canonical_object(), false)
			.await
			.unwrap();
		event_id
	}

	/// Every page has to go on from where the one before it ended, also if that was
	/// at an event of depth zero, and the last one has to be reached.
	#[conduwuit_macros::async_test]
	async fn paging_ends_in_a_room_with_events_of_depth_zero() {
		let test = TestServices::new();
		let alice = test.user("alice").await;
		let room_id = test.room(&alice, JoinRule::Invite).await;
		let mut expected = BTreeSet::new();
		for _ in 0..5 {
			expected.insert(test.message(&alice, &room_id).await);
		}
		let model = expected.first().unwrap().clone();
		for i in 0..7 {
			expected.insert(place(&test, &model, &format!("$depth_zero_{i}"), 0).await);
		}

		for dir in [Direction::Backward, Direction::Forward] {
			for limit in 1..4 {
				let mut from = None;
				let mut tokens = BTreeSet::new();
				let mut seen = BTreeSet::new();
				loop {
					let (event_ids, end) = page(&test, &alice, &room_id, dir, from, limit).await;
					for event_id in event_ids {
						assert!(seen.insert(event_id.clone()), "{event_id} came twice");
					}
					let Some(end) = end else { break };
					assert!(tokens.insert(end.clone()), "{end} came twice");
					from = Some(end);
				}
				for event_id in &expected {
					assert!(seen.contains(event_id.as_str()), "{event_id} never came");
				}
			}
		}
	}

	/// The position in a token can be newer than anything the room has by now, for
	/// example if events were given other positions. That does not make the client
	/// start over.
	#[conduwuit_macros::async_test]
	async fn paging_goes_on_from_a_position_above_the_newest_count() {
		let test = TestServices::new();
		let alice = test.user("alice").await;
		let room_id = test.room(&alice, JoinRule::Invite).await;
		let mut event_ids = Vec::new();
		for _ in 0..4 {
			event_ids.push(test.message(&alice, &room_id).await);
		}
		let depth = test
			.services
			.rooms
			.timeline
			.get_pdu(&event_ids[1])
			.unwrap()
			.depth();

		for token in [
			TopoToken::new(depth, PduCount::Normal(1 << 40)),
			TopoToken::new(0, PduCount::Normal(1 << 40)),
		] {
			let (seen, end) =
				page(&test, &alice, &room_id, Direction::Backward, Some(token.to_string()), 100)
					.await;
			for newer in &event_ids[2..] {
				assert!(!seen.contains(&newer.to_string()), "{token} started over");
			}
			assert_eq!(seen.contains(&event_ids[1].to_string()), token.depth == depth);
			assert_ne!(end, Some(token.to_string()));
		}

		// Without a depth there is no telling where it was.
		let (seen, _) = page(
			&test,
			&alice,
			&room_id,
			Direction::Backward,
			Some((1_u64 << 40).to_string()),
			100,
		)
		.await;
		assert!(seen.contains(&event_ids[3].to_string()));
	}
}
