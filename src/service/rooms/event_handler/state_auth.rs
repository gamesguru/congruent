//! Whether an event is allowed by the state of the room before it.
//!
//! What an event refers to as its auth events is up to whoever sends it. They can
//! leave out that they were banned, or that there are power levels at all. It is
//! the state before the event which tells, and that has to be asked of events of
//! the past just as of new ones.

use std::collections::{HashMap, HashSet};

use conduwuit::{
	Err, Result, err, implement,
	matrix::{Event, PduCount, PduEvent, StateKey},
	utils::stream::ReadyExt,
};
use futures::{StreamExt, TryStreamExt};
use slipstream::{
	EventId, OwnedEventId, OwnedServerName, RoomId, RoomVersionId, ServerName, UserId,
	events::{
		StateEventType, TimelineEventType,
		room::{
			create::RoomCreateEventContent,
			history_visibility::{HistoryVisibility, RoomHistoryVisibilityEventContent},
			member::{MembershipState, RoomMemberEventContent},
		},
	},
};

use crate::rooms::{
	auth_adapter::{
		PduStateProvider, auth_selection_version, rezzy_auth_check, to_state_res_version,
	},
	pdu_metadata::RejectionCode,
};

/// How many events to go through for what is known about the past. An event for
/// which that is not enough is not placed in the history.
const MAX_KNOWN_EVENTS: usize = 500;

/// The events of a state which decide whether an event is allowed.
#[implement(super::Service)]
async fn auth_events_of_state(
	&self,
	pdu: &PduEvent,
	room_id: &RoomId,
	room_version_id: &RoomVersionId,
	state: &HashMap<u64, OwnedEventId>,
) -> Result<HashMap<(StateEventType, StateKey), PduEvent>> {
	// Members are missing from the state of a room which is only partially joined.
	// Until that is resolved, the event itself has to tell about them.
	let partial_room = self
		.services
		.state_partial
		.partial_server(room_id)
		.await
		.is_ok_and(|server| server.is_some());
	let get = |event_id: &EventId| {
		self.services
			.timeline
			.get_pdu_in_room(room_id, event_id)
			.ok()
	};
	let claimed = |kind: &StateEventType, state_key: &str| {
		pdu.auth_events()
			.filter(|_| partial_room && *kind == StateEventType::RoomMember)
			.filter(|event_id| {
				self.services
					.pdu_metadata
					.is_event_rejected(event_id)
					.is_ok_and(|rejected| !rejected)
			})
			.filter_map(get)
			.find(|event| {
				event.kind == TimelineEventType::RoomMember
					&& event.state_key.as_deref() == Some(state_key)
			})
	};

	let content = rezzy::JsonValue::parse(pdu.content.get())
		.map_err(|e| err!(Request(InvalidParam("Event has invalid content: {e:?}"))))?;
	let mut auth_events = HashMap::new();
	for (kind, state_key) in rezzy::auth::auth_types_for_event(
		pdu.kind.as_ref(),
		pdu.sender().as_str(),
		pdu.state_key(),
		&content,
		to_state_res_version(room_version_id),
		auth_selection_version(room_version_id),
	) {
		let kind = StateEventType::from(kind.as_str());
		let event = match self.state_event(state, &kind, &state_key).await {
			| Some(id) => match self.services.timeline.get_pdu_in_room(room_id, id) {
				// Soft-failed ones are valid on their own branch.
				| Ok(event)
					if self.services.pdu_metadata.is_event_rejected(id)?
						|| event.kind != TimelineEventType::from(kind.clone())
						|| event.state_key() != Some(state_key.as_str()) =>
					return Err!(Request(Forbidden("Invalid event in authorization state"))),
				| Ok(event) => Some(event),
				| Err(e) if partial_room && e.is_not_found() => claimed(&kind, &state_key),
				| Err(e) => return Err(e),
			},
			| None => claimed(&kind, &state_key),
		};
		if let Some(event) = event {
			auth_events.insert((kind, state_key.as_str().into()), event);
		}
	}

	Ok(auth_events)
}

/// The state before an event of the past, once that is known to allow the event.
///
/// Events which are not new do not have to be allowed by the state of today. So
/// this is all that keeps made up ones out of the history of a room.
///
/// # Errors
/// Fails if the state is not known, or if it does not allow the event. The latter
/// is remembered only if this server knows the state by itself. Otherwise another
/// server could have any event rejected, by leaving something out of its state.
#[implement(super::Service)]
pub(crate) async fn verified_state_before<Pdu>(
	&self,
	origin: &ServerName,
	create_event: &Pdu,
	room_id: &RoomId,
	room_version_id: &RoomVersionId,
	pdu: &PduEvent,
) -> Result<HashMap<u64, OwnedEventId>>
where
	Pdu: Event + Send + Sync,
{
	// There is nothing before the room itself.
	if pdu.event_id() == create_event.event_id() {
		return Ok(HashMap::new());
	}

	let is_allowed = |auth_events: &HashMap<_, _>| {
		let state =
			PduStateProvider::from_ruma_map(auth_events).with_create_event(Some(create_event));
		rezzy_auth_check(pdu, &state, room_version_id)
	};

	let state = if pdu.prev_events().count() == 1 {
		self.state_at_incoming_degree_one(pdu, room_id).await?
	} else {
		self.state_at_incoming_resolved(pdu, room_id, room_version_id)
			.await?
	};
	if let Some(state) = state {
		let auth_events = self
			.auth_events_of_state(pdu, room_id, room_version_id, &state)
			.await?;

		if self.knows_state_before(pdu, room_id, &auth_events).await {
			if is_allowed(&auth_events) {
				return Ok(state);
			}
			self.services
				.pdu_metadata
				.mark_event_rejected(pdu.event_id(), RejectionCode::AuthCheckFailed.tag())?;
			return Err!(Request(Forbidden(
				"Event has failed auth check with state at the event."
			)));
		}

		if self.is_state_of_then(pdu, room_id, &auth_events)
			&& self
				.rules_are_inherited(pdu, room_id, create_event, &state)
				.await && is_allowed(&auth_events)
			&& Box::pin(self.is_outdated(pdu, room_id, room_version_id, &auth_events, false))
				.await? == Some(false)
		{
			return Ok(state);
		}
	}

	let witness = self.witness(origin, room_id, pdu).await;
	let state = self
		.fetch_state(&witness, create_event, room_id, pdu.event_id(), false)
		.await?
		.ok_or_else(|| err!("Could not resolve state at backfilled event"))?;
	let auth_events = self
		.auth_events_of_state(pdu, room_id, room_version_id, &state)
		.await?;
	if !self
		.rules_are_inherited(pdu, room_id, create_event, &state)
		.await || !is_allowed(&auth_events)
		|| Box::pin(self.is_outdated(pdu, room_id, room_version_id, &auth_events, false)).await?
			!= Some(false)
	{
		return Err!(Request(Forbidden(
			"Event is not allowed by the state which was given for it."
		)));
	}

	Ok(state)
}

/// Recover the state of a promoted event only when its own predecessors supply
/// the authorization context. A join response alone cannot establish it.
#[implement(super::Service)]
pub(super) async fn recover_promoted_state<Pdu>(
	&self,
	pdu: &PduEvent,
	room_id: &RoomId,
	room_version_id: &RoomVersionId,
	create_event: &Pdu,
) -> Result<Option<HashMap<u64, OwnedEventId>>>
where
	Pdu: Event + Send + Sync,
{
	let Some(prev) = pdu.prev_events().next() else { return Ok(None) };
	if pdu.prev_events().count() != 1
		|| !matches!(
			self.services.timeline.get_pdu_count(prev).await,
			Ok(PduCount::Backfilled(_))
		) || self.services.pdu_metadata.is_event_rejected(prev)?
		|| self.services.pdu_metadata.is_event_soft_failed(prev)?
	{
		return Ok(None);
	}
	let parent = self.services.timeline.get_pdu_in_room(room_id, prev)?;
	let state = if parent.prev_events().count() == 1 {
		self.state_at_incoming_degree_one(&parent, room_id).await?
	} else {
		self.state_at_incoming_resolved(&parent, room_id, room_version_id)
			.await?
	};
	let Some(mut state) = state else { return Ok(None) };
	let auth = self
		.auth_events_of_state(&parent, room_id, room_version_id, &state)
		.await?;
	let provider = PduStateProvider::from_ruma_map(&auth).with_create_event(Some(create_event));
	if !self.knows_state_before(&parent, room_id, &auth).await
		|| !rezzy_auth_check(&parent, &provider, room_version_id)
	{
		return Ok(None);
	}
	if let Some(key) = parent.state_key() {
		let short = self
			.services
			.short
			.get_or_create_shortstatekey(&parent.kind.to_string().into(), key)
			.await;
		state.insert(short, parent.event_id.clone());
	}
	Ok(Some(state))
}

/// The state that an event is judged by, see [`super::Service::proven_state`].
pub(super) struct ProvenState {
	pub(super) state: HashMap<u64, OwnedEventId>,
	/// Whether this is certain enough to mark the event as rejected.
	pub(super) is_certain: bool,
	/// Whether this is the current state of the room instead of the given one.
	pub(super) is_current: bool,
}

/// The state before an event which it can be judged by.
///
/// This is the given state if this server has worked it out by itself, or if it fits
/// what this server knows. What others gave may leave out a ban or a change of power.
/// If that cannot be told, it is not used. The current state of the room takes its
/// place, so that nothing unproven counts, but no messages are lost either. This is
/// only for events which are new: the state of today says nothing about the past, and
/// is not there to put right what a merge of branches in the past got wrong.
///
/// A state for which nothing before the event is known at all is used, as there is no
/// other way to catch up with a room. The current state still has to allow the event,
/// and is resolved with this one.
///
/// # Errors
/// Fails if the state contradicts what this server knows, or if that cannot be told
/// for an event of the past.
#[implement(super::Service)]
#[allow(clippy::too_many_arguments)]
pub(super) async fn proven_state<Pdu>(
	&self,
	pdu: &PduEvent,
	room_id: &RoomId,
	room_version_id: &RoomVersionId,
	create_event: &Pdu,
	state: HashMap<u64, OwnedEventId>,
	recovered: bool,
	is_new: bool,
) -> Result<ProvenState>
where
	Pdu: Event + Send + Sync,
{
	if !recovered && self.follows_on_live_events(pdu).await {
		let has_sender = self
			.state_event(&state, &StateEventType::RoomMember, pdu.sender().as_str())
			.await
			.is_some();
		// In a room which is only partially joined, this may still be wrong. But all
		// refused events are judged again once the rest of the state is there. Until
		// then, what follows on them needs to know that they changed nothing.
		return Ok(ProvenState {
			state,
			is_certain: has_sender,
			is_current: false,
		});
	}

	let auth_events = self
		.auth_events_of_state(pdu, room_id, room_version_id, &state)
		.await?;
	let is_inherited = self
		.rules_are_inherited(pdu, room_id, create_event, &state)
		.await;
	let is_outdated =
		Box::pin(self.is_outdated(pdu, room_id, room_version_id, &auth_events, is_new)).await?;
	match is_outdated {
		| Some(false) if is_inherited => Ok(ProvenState {
			state,
			is_certain: false,
			is_current: false,
		}),
		| None if is_inherited && is_new => {
			let current = self.current_state(room_id).await?;

			// This is also going to tell who may see the event later on, which must not
			// become more than what it was sent under.
			let kind = StateEventType::RoomHistoryVisibility;
			if self.state_event(&current, &kind, "").await
				!= self.state_event(&state, &kind, "").await
			{
				return Err!(Request(Forbidden("Cannot tell who may see the event")));
			}
			if !self.has_same_audience(room_id, &current, &state).await? {
				return Err!(Request(Forbidden("Cannot tell who may see the event")));
			}
			Ok(ProvenState {
				state: current,
				is_certain: false,
				is_current: true,
			})
		},
		| _ => Err!(Request(Forbidden("Recovered state conflicts with known history"))),
	}
}

/// The server to ask first for the state before an event. If there is any other,
/// that is not the one which sent the event.
#[implement(super::Service)]
async fn witness(
	&self,
	origin: &ServerName,
	room_id: &RoomId,
	pdu: &PduEvent,
) -> OwnedServerName {
	let author = pdu.sender().server_name();
	if *origin != *author {
		return origin.to_owned();
	}

	let other = self
		.services
		.state_cache
		.room_servers(room_id)
		.ready_filter(|server| *server != author && !self.services.globals.server_is_ours(server))
		.boxed()
		.next()
		.await;
	other.unwrap_or_else(|| origin.to_owned())
}

/// Whether a state which another server gave for an event leaves out something that
/// this server knows to have come before the event. `None` if there was too much to
/// go through, which proves nothing either way.
///
/// Someone who was banned did join at some point, so there is a genuine event to
/// prove it. But a state cannot go back to what had been replaced already in the
/// state after any of the previous events. Those of them which are not part of the
/// history, maybe because they were refused as well, have others before them.
///
/// When branches are merged, one of them can rightly lose against another. That is
/// ruled out only with `every_branch`, where none of them may agree with the state.
#[implement(super::Service)]
async fn is_outdated(
	&self,
	pdu: &PduEvent,
	room_id: &RoomId,
	room_version_id: &RoomVersionId,
	claimed: &HashMap<(StateEventType, StateKey), PduEvent>,
	every_branch: bool,
) -> Result<Option<bool>> {
	let timeline = &self.services.timeline;
	let mut seen = HashSet::new();
	let mut hidden = 0_usize;
	let mut without_state = 0_usize;
	let mut outdated = false;
	let mut unknown = false;
	let mut current: Option<HashMap<_, _>> = None;
	let mut queue: Vec<OwnedEventId> = pdu.prev_events().map(ToOwned::to_owned).collect();
	while let Some(event_id) = queue.pop() {
		if !seen.insert(event_id.clone()) {
			continue;
		}
		let event = match timeline.get_pdu_in_room(room_id, &event_id) {
			| Ok(event) => event,
			| Err(e) if e.is_not_found() => {
				unknown = true;
				continue;
			},
			| Err(e) => return Err(e),
		};
		let count = match timeline.get_pdu_count(&event_id).await {
			| Ok(count) => Some(count),
			| Err(e) if e.is_not_found() => None,
			| Err(e) => return Err(e),
		};
		let metadata = &self.services.pdu_metadata;
		let count = count.filter(|_| {
			!metadata.is_event_rejected(&event_id).unwrap_or(true)
				&& !metadata.is_event_soft_failed(&event_id).unwrap_or(true)
		});

		let is_first = event.prev_events().next().is_none();
		let Some(count) = count else {
			// Whoever sends these can make up as many as they like.
			hidden = hidden.saturating_add(1);
			if hidden > MAX_KNOWN_EVENTS {
				return Ok(None);
			}
			unknown |= is_first;
			queue.extend(event.prev_events().map(ToOwned::to_owned));
			continue;
		};

		let (state, has_state) = self.state_after(room_id, &event).await?;
		let mut known = self
			.auth_events_of_state(pdu, room_id, room_version_id, &state)
			.await?;
		// Those which came with joining the room have no state of their own. The state
		// of today still tells about what is older than they are.
		if !has_state && !every_branch && !matches!(count, PduCount::Normal(_)) {
			if current.is_none() {
				let state = self.current_state(room_id).await?;
				let state = self.auth_events_of_state(pdu, room_id, room_version_id, &state);
				current = Some(state.await?);
			}
			for (key, event) in current.iter().flatten() {
				known.entry(key.clone()).or_insert_with(|| event.clone());
			}
		}
		let mut conflicts = false;
		for (key, known) in known {
			// The state on record for this one may be that of a later moment.
			if !matches!(count, PduCount::Normal(_))
				&& known.event_id != event.event_id
				&& known.depth >= event.depth
			{
				continue;
			}

			conflicts = match claimed.get(&key) {
				| None => true,
				| Some(claimed) if claimed.event_id == known.event_id => false,
				// Unlike others, these do not refer to the ones they replace.
				| Some(claimed)
					if key.0 == StateEventType::RoomJoinRules && claimed.depth < known.depth =>
					true,
				| Some(claimed) => self.was_replaced(room_id, claimed, known).await,
			};
			if conflicts {
				break;
			}
		}

		if conflicts {
			if !every_branch {
				return Ok(Some(true));
			}
			outdated = true;
		} else if has_state || is_first {
			if every_branch {
				return Ok(Some(false));
			}
		} else {
			// These came with joining the room, where long runs of them are nothing
			// unusual. What is behind them may have been undone again since.
			without_state = without_state.saturating_add(1);
			if without_state <= MAX_KNOWN_EVENTS {
				queue.extend(event.prev_events().map(ToOwned::to_owned));
			} else {
				return Ok(None);
			}
		}
	}

	// Only `every_branch` gets here with a conflict. There may be a branch which agrees
	// behind what is missing, but whoever sent the event can also have made that up.
	if outdated && unknown {
		return Ok(None);
	}
	Ok(Some(outdated))
}

/// Whether nobody gets to see an event by going by the current state of a room, who
/// was not there according to the state that another server gave for the event. That
/// only matters if one has to have been in the room, or invited to it.
#[implement(super::Service)]
async fn has_same_audience(
	&self,
	room_id: &RoomId,
	current: &HashMap<u64, OwnedEventId>,
	given: &HashMap<u64, OwnedEventId>,
) -> Result<bool> {
	let timeline = &self.services.timeline;
	let kind = StateEventType::RoomHistoryVisibility;
	let Some(visibility) = self.state_event(current, &kind, "").await else {
		return Ok(true);
	};
	let visibility = timeline
		.get_pdu_in_room(room_id, visibility)?
		.get_content::<RoomHistoryVisibilityEventContent>()
		.map_or(HistoryVisibility::Shared, |content| content.history_visibility);
	if !matches!(visibility, HistoryVisibility::Joined | HistoryVisibility::Invited) {
		return Ok(true);
	}

	let membership = |event_id: &EventId| -> Result<Option<MembershipState>> {
		let event = timeline.get_pdu_in_room(room_id, event_id)?;
		if event.kind != TimelineEventType::RoomMember {
			return Ok(None);
		}
		Ok(Some(event.get_content::<RoomMemberEventContent>()?.membership))
	};
	for (key, event_id) in current {
		let before = given.get(key);
		if before == Some(event_id) {
			continue;
		}
		let now = membership(event_id)?;
		if matches!(now, Some(MembershipState::Join | MembershipState::Invite))
			&& before.map(&membership).transpose()?.flatten() != now
		{
			return Ok(false);
		}
	}

	Ok(true)
}

/// The current state of a room, which is empty if there is none.
#[implement(super::Service)]
async fn current_state(&self, room_id: &RoomId) -> Result<HashMap<u64, OwnedEventId>> {
	let root_handle = match self.services.state.get_room_state_hamt(room_id).await {
		| Ok(root_handle) => root_handle,
		| Err(e) if e.is_not_found() => return Ok(HashMap::new()),
		| Err(e) => return Err(e),
	};
	self.services
		.state_accessor
		.state_full_ids_hamt(room_id, &root_handle)
		.try_collect()
		.await
}

/// What is on record as the state after an event, and whether there is anything
/// other than the event itself.
#[implement(super::Service)]
async fn state_after(
	&self,
	room_id: &RoomId,
	event: &PduEvent,
) -> Result<(HashMap<u64, OwnedEventId>, bool)> {
	let accessor = &self.services.state_accessor;
	// What is on record without being verified is as good as nothing.
	// In a room with provisional state, that goes for all which is not verified.
	let states = &self.services.state;
	let recorded = if states.is_state_association_unverified(&event.event_id)
		|| states.is_room_state_provisional(room_id)
			&& !states.is_state_association_verified(&event.event_id)
	{
		None
	} else {
		match accessor.pdu_roothandle_after_event(&event.event_id).await {
			| Ok(root_handle) => Some(root_handle),
			| Err(e) if e.is_not_found() => None,
			| Err(e) => return Err(e),
		}
	};
	let has_state = recorded.is_some();
	let mut state: HashMap<_, _> = match recorded {
		| Some(root_handle) =>
			accessor
				.state_full_ids_hamt(room_id, &root_handle)
				.try_collect()
				.await?,
		| None => HashMap::new(),
	};
	if let Some(state_key) = &event.state_key {
		let key = self
			.services
			.short
			.get_or_create_shortstatekey(&event.kind.to_string().into(), state_key)
			.await;
		state.insert(key, event.event_id.clone());
	}

	Ok((state, has_state))
}

/// Whether a state event is one of those that led to a later one of the same key.
///
/// The later one may refer to it. But who sent it could have left that out, so this
/// also goes by what this server had in the state before.
#[implement(super::Service)]
async fn was_replaced(&self, room_id: &RoomId, earlier: &PduEvent, later: PduEvent) -> bool {
	let timeline = &self.services.timeline;
	let accessor = &self.services.state_accessor;
	let kind = StateEventType::from(earlier.kind.to_string());
	let state_key = earlier.state_key().unwrap_or_default();

	let mut seen = HashSet::new();
	let mut queue = vec![later];
	while let Some(later) = queue.pop() {
		if !seen.insert(later.event_id.clone()) {
			continue;
		}
		if later.event_id == earlier.event_id || seen.len() > MAX_KNOWN_EVENTS {
			return true;
		}

		queue.extend(
			later
				.auth_events()
				.filter_map(|event_id| timeline.get_pdu_in_room(room_id, event_id).ok())
				.filter(|event| {
					event.kind == earlier.kind && event.state_key == earlier.state_key
				}),
		);
		if !matches!(timeline.get_pdu_count(&later.event_id).await, Ok(PduCount::Normal(_))) {
			continue;
		}
		if let Ok(root_handle) = accessor.pdu_roothandle_before_event(&later.event_id).await {
			let before = accessor
				.state_get_id_hamt(room_id, &root_handle, &kind, state_key)
				.await;
			queue.extend(
				before
					.ok()
					.and_then(|event_id| timeline.get_pdu_in_room(room_id, &event_id).ok()),
			);
		}
	}

	false
}

/// Whether the state before an event is what this server has worked out from the
/// events before it, all of which it received as they were sent. Others may be
/// stored with the state of another moment.
#[implement(super::Service)]
async fn knows_state_before(
	&self,
	pdu: &PduEvent,
	room_id: &RoomId,
	auth_events: &HashMap<(StateEventType, StateKey), PduEvent>,
) -> bool {
	// A partial join may have filled in the sender from what the event itself claims,
	// which cannot justify rejecting it for good.
	self.follows_on_live_events(pdu).await
		&& self.is_fully_joined(room_id).await
		&& auth_events.contains_key(&(StateEventType::RoomMember, pdu.sender().as_str().into()))
}

/// Whether all events before this one were received as they were sent.
#[implement(super::Service)]
async fn follows_on_live_events(&self, pdu: &PduEvent) -> bool {
	for prev_event in pdu.prev_events() {
		if !matches!(
			self.services.timeline.get_pdu_count(prev_event).await,
			Ok(PduCount::Normal(_))
		) {
			return false;
		}
	}

	true
}

#[implement(super::Service)]
async fn is_fully_joined(&self, room_id: &RoomId) -> bool {
	matches!(self.services.state_partial.partial_server(room_id).await, Ok(None))
}

/// Whether what a state says about an event is no newer than the events before it.
///
/// The state events which come with joining a room are stored with the state of
/// that moment, which has nothing to do with what follows on them.
#[implement(super::Service)]
fn is_state_of_then(
	&self,
	pdu: &PduEvent,
	room_id: &RoomId,
	auth_events: &HashMap<(StateEventType, StateKey), PduEvent>,
) -> bool {
	let then = pdu
		.prev_events()
		.filter_map(|event_id| {
			self.services
				.timeline
				.get_pdu_in_room(room_id, event_id)
				.ok()
		})
		.map(|event| event.depth)
		.max();

	// Whatever is before another event has a lower depth.
	auth_events.values().all(|event| {
		Some(event.depth) < then
			|| pdu
				.prev_events()
				.any(|prev_event| *prev_event == event.event_id)
	})
}

/// Whether the rules in a state go back to the beginning of the room.
///
/// The state may be what another server claims it to be, on a branch that nobody
/// else has seen. An event which does not mention any power levels looks as if it
/// was sent before there were any, when everyone was free to set the rules. But
/// what an event refers to cannot be changed afterwards. So no matter what is
/// claimed, all power has to go back to the first power levels of the room.
///
/// This comes on top of the auth rules and does not replace them. Which power
/// levels follow on the first ones, or win over others, is not decided here.
#[implement(super::Service)]
async fn rules_are_inherited<Pdu>(
	&self,
	pdu: &PduEvent,
	room_id: &RoomId,
	create_event: &Pdu,
	state: &HashMap<u64, OwnedEventId>,
) -> bool
where
	Pdu: Event + Send + Sync,
{
	let current = match self
		.services
		.state_accessor
		.room_state_get_id(room_id, &StateEventType::RoomPowerLevels, "")
		.await
	{
		| Ok(current) => current,
		// Without any power levels, there is nothing to go back to.
		| Err(e) => return e.is_not_found(),
	};
	let first = self.first_power_levels(room_id, &current);

	let is_first = |event: &PduEvent| {
		first
			.as_ref()
			.is_some_and(|first| first.event_id == event.event_id)
			|| self.came_with_room(event, room_id, create_event)
	};
	let is_inherited = |event_id: &EventId| {
		self.first_power_levels(room_id, event_id)
			.is_some_and(|first| is_first(&first))
	};

	let levels = self
		.state_event(state, &StateEventType::RoomPowerLevels, "")
		.await;
	if levels.is_some_and(|event_id| !is_inherited(event_id)) {
		return false;
	}
	// These would be the first ones.
	if levels.is_none() && pdu.kind == TimelineEventType::RoomPowerLevels {
		return is_first(pdu);
	}

	// In a room which got its power levels only later on, others may have been there
	// before, and did not need any power.
	if first
		.as_ref()
		.is_some_and(|first| !self.came_with_room(first, room_id, create_event))
	{
		return true;
	}

	let creators = create_event
		.get_content::<RoomCreateEventContent>()
		.ok()
		.and_then(|content| content.additional_creators)
		.unwrap_or_default();
	let is_creator =
		|user: &UserId| user == create_event.sender() || creators.iter().any(|id| id == user);

	// Otherwise there was nobody else yet.
	if levels.is_none() && !is_creator(pdu.sender()) {
		return false;
	}
	for kind in [StateEventType::RoomJoinRules, StateEventType::RoomHistoryVisibility] {
		let Some(event_id) = self.state_event(state, &kind, "").await else {
			continue;
		};
		let by_creator = || {
			self.services
				.timeline
				.get_pdu_in_room(room_id, event_id)
				.is_ok_and(|event| is_creator(event.sender()))
		};
		if !is_inherited(event_id) && !by_creator() {
			return false;
		}
	}

	true
}

/// Whether power levels were set along with creating the room, before anyone else
/// could join it. Only its creator is able to make such an event.
#[implement(super::Service)]
fn came_with_room<Pdu>(&self, levels: &PduEvent, room_id: &RoomId, create_event: &Pdu) -> bool
where
	Pdu: Event + Send + Sync,
{
	let creator = create_event.sender();
	let is_create = |event_id: &EventId| event_id == create_event.event_id();
	let is_first_join = |event_id: &EventId| {
		self.services
			.timeline
			.get_pdu_in_room(room_id, event_id)
			.is_ok_and(|event| {
				event.kind == TimelineEventType::RoomMember
					&& event.sender() == creator
					&& event.state_key() == Some(creator.as_str())
					&& event.prev_events().next().is_some()
					&& event.prev_events().all(is_create)
			})
	};

	levels.kind == TimelineEventType::RoomPowerLevels
		&& levels.sender() == creator
		&& levels.prev_events().next().is_some()
		&& levels
			.prev_events()
			.all(|event_id| is_create(event_id) || is_first_join(event_id))
}

#[implement(super::Service)]
async fn state_event<'a>(
	&self,
	state: &'a HashMap<u64, OwnedEventId>,
	kind: &StateEventType,
	state_key: &str,
) -> Option<&'a OwnedEventId> {
	let key = self
		.services
		.short
		.get_shortstatekey(kind, state_key)
		.await
		.ok()?;

	state.get(&key)
}

/// The first of the power levels which gave an event its power, or the event
/// itself if it refers to none. `None` if this server is missing one in between.
#[implement(super::Service)]
fn first_power_levels(&self, room_id: &RoomId, event_id: &EventId) -> Option<PduEvent> {
	let get = |event_id: &EventId| {
		self.services
			.timeline
			.get_pdu_in_room(room_id, event_id)
			.ok()
	};

	let mut passed = HashSet::new();
	let mut first = get(event_id)?;
	loop {
		if let Some(known) = self.first_power_levels_cache.get(&first.event_id) {
			first = get(&known)?;
			break;
		}
		// In the first room versions, senders choose the IDs and could make a circle.
		if !passed.insert(first.event_id.clone()) {
			return None;
		}

		let auth_events: Vec<_> = first.auth_events().map(get).collect();
		let missing = auth_events.iter().any(Option::is_none);
		let levels = auth_events
			.into_iter()
			.flatten()
			.find(|event| event.kind == TimelineEventType::RoomPowerLevels);
		match levels {
			| Some(levels) => first = levels,
			| None if missing => return None,
			| None => break,
		}
	}

	for event_id in passed {
		self.first_power_levels_cache
			.insert(event_id, first.event_id.clone());
	}
	Some(first)
}

#[cfg(test)]
mod tests {
	use std::{collections::HashMap, sync::Arc, time::Instant};

	use conduwuit::{PduEvent, Server, matrix::Event};
	use conduwuit_mtxdb::verdicts::Verdict;
	use slipstream::{
		CanonicalJsonObject, EventId, OwnedEventId, RoomId, RoomVersionId, codec, room_id,
	};

	use crate::{
		Services,
		rooms::{
			pdu_metadata::{RejectionCode, SoftFailCode},
			state::tests::{TempDbGuard, setup_test_services_with},
		},
	};

	const ALICE: &str = "@alice:test.conduwuit.local";
	const BOB: &str = "@bob:remote.conduwuit.local";

	const PUBLIC: &str = r#"{"join_rule":"public"}"#;
	const JOIN: &str = r#"{"membership":"join"}"#;
	const LEVELS: (&str, Option<&str>) = ("m.room.power_levels", Some(""));
	const RULES: (&str, Option<&str>) = ("m.room.join_rules", Some(""));
	const VISIBILITY: (&str, Option<&str>) = ("m.room.history_visibility", Some(""));
	const MESSAGE: (&str, Option<&str>) = ("m.room.message", None);

	/// An event which follows on `prev_event`, or on a hidden one.
	fn event(
		name: &str,
		sender: &str,
		(kind, state_key): (&str, Option<&str>),
		content: &str,
		auth_events: &[&PduEvent],
		prev_event: Option<&PduEvent>,
	) -> PduEvent {
		let room_id = room_id!("!room:test.conduwuit.local");
		let event_id = EventId::parse(format!("${name}:test.conduwuit.local")).unwrap();
		let auth_events: Vec<_> = auth_events
			.iter()
			.map(|event| format!(r#""{}""#, event.event_id))
			.collect();
		let depth = prev_event.map_or(1, |event| event.depth.saturating_add(1));
		let prev_event = match prev_event {
			| Some(event) => format!(r#""{}""#, event.event_id),
			| None if kind == "m.room.create" => String::new(),
			| None => r#""$hidden:remote.conduwuit.local""#.to_owned(),
		};
		let state_key = state_key
			.map(|key| format!(r#""state_key":"{key}","#))
			.unwrap_or_default();
		let json: CanonicalJsonObject = codec::from_str(&format!(
			r#"{{"room_id":"{room_id}","sender":"{sender}","type":"{kind}",{state_key}
			"content":{content},"origin_server_ts":1,"depth":{depth},"prev_events":[{prev_event}],
			"auth_events":[{}],"hashes":{{"sha256":""}},"signatures":{{}}}}"#,
			auth_events.join(",")
		))
		.unwrap();
		PduEvent::from_id_val(&event_id, json, Some(&room_id)).unwrap()
	}

	fn with_auth_events(event: &PduEvent, auth_events: &[&str]) -> PduEvent {
		let room_id = room_id!("!room:test.conduwuit.local");
		let mut json = event.to_canonical_object();
		let auth_events = auth_events
			.iter()
			.map(|event_id| format!(r#""{event_id}""#))
			.collect::<Vec<_>>()
			.join(",");
		json.insert(
			"auth_events".to_owned(),
			codec::from_str(&format!("[{auth_events}]")).unwrap(),
		);
		PduEvent::from_id_val(&event.event_id, json, Some(&room_id)).unwrap()
	}

	fn merge_event(
		template: &PduEvent,
		prev_events: &[&PduEvent],
		auth_events: &[&str],
	) -> PduEvent {
		let room_id = room_id!("!room:test.conduwuit.local");
		let mut json = template.to_canonical_object();
		let prev_events = prev_events
			.iter()
			.map(|event| format!(r#""{}""#, event.event_id))
			.collect::<Vec<_>>()
			.join(",");
		let auth_events = auth_events
			.iter()
			.map(|event_id| format!(r#""{event_id}""#))
			.collect::<Vec<_>>()
			.join(",");
		json.insert(
			"prev_events".to_owned(),
			codec::from_str(&format!("[{prev_events}]")).unwrap(),
		);
		json.insert(
			"auth_events".to_owned(),
			codec::from_str(&format!("[{auth_events}]")).unwrap(),
		);
		PduEvent::from_id_val(&template.event_id, json, Some(&room_id)).unwrap()
	}

	fn power(user: &str, more: &str) -> String {
		format!(r#"{{"users":{{"{user}":100}}{more}}}"#)
	}

	/// Stores events of a room, with `levels` as its power levels.
	async fn store(services: &Services, events: &[&PduEvent], levels: Option<&PduEvent>) {
		store_with_version(services, events, levels, &RoomVersionId::V6).await;
	}

	/// Stores events of a room with an explicit room version.
	async fn store_with_version(
		services: &Services,
		events: &[&PduEvent],
		levels: Option<&PduEvent>,
		version: &RoomVersionId,
	) {
		let room = room_id!("!room:test.conduwuit.local");
		services
			.rooms
			.short
			.set_room_version(&room, version)
			.unwrap();
		for event in events {
			services
				.rooms
				.timeline
				.force_insert_pdu(
					&room,
					&event.event_id,
					event,
					&event.to_canonical_object(),
					false,
				)
				.await
				.unwrap();
		}

		let Some(levels) = levels else { return };
		let key = services
			.rooms
			.short
			.get_or_create_shortstatekey(&LEVELS.0.into(), "")
			.await;
		let state = std::iter::once((key, levels.event_id.clone())).collect();
		let (root, nodes) = services
			.rooms
			.event_handler
			.state_map_to_root_handle(&room, &state)
			.await
			.unwrap();
		services
			.rooms
			.state
			.set_room_state_hamt_with_nodes(&room, &root, &nodes)
			.await
			.unwrap();
	}

	/// Whether an event becomes part of the history of a room if its server says
	/// that this was the state before it.
	async fn believes(services: &Services, event: &PduEvent, claimed: &[&PduEvent]) -> bool {
		let room_id = &room_id!("!room:test.conduwuit.local");
		let create = claimed[0];
		let state = ids(services, claimed).await;
		let handler = &services.rooms.event_handler;
		handler
			.fetch_state_cache
			.insert((room_id.clone(), event.event_id.clone()), (Instant::now(), state));

		let believed = handler
			.verified_state_before(
				&event.sender.server_name(),
				create,
				room_id,
				&RoomVersionId::V6,
				event,
			)
			.await
			.is_ok();
		// The state is only hearsay, so it does not prove the event to be invalid.
		assert!(
			!services
				.rooms
				.pdu_metadata
				.is_event_rejected(&event.event_id)
				.unwrap()
		);
		believed
	}

	/// Records the state after an event which was received live.
	async fn put_state(services: &Services, event: &PduEvent, state: &[&PduEvent]) {
		let room = room_id!("!room:test.conduwuit.local");
		let state = ids(services, state).await;
		let (root, nodes) = services
			.rooms
			.event_handler
			.state_map_to_root_handle(&room, &state)
			.await
			.unwrap();
		services
			.rooms
			.state
			.set_event_roothandle_with_nodes(&room, &event.event_id, &root, &nodes)
			.await
			.unwrap();
	}

	async fn ids(services: &Services, events: &[&PduEvent]) -> HashMap<u64, OwnedEventId> {
		let mut state = HashMap::new();
		for event in events {
			let key = services
				.rooms
				.short
				.get_or_create_shortstatekey(
					&event.kind.to_string().into(),
					event.state_key.as_deref().unwrap(),
				)
				.await;
			state.insert(key, event.event_id.clone());
		}
		state
	}

	async fn append_legacy_entry(services: &Services, value: &mut Vec<u8>, event: &PduEvent) {
		let short_state_key = services
			.rooms
			.short
			.get_or_create_shortstatekey(
				&event.kind.to_string().into(),
				event.state_key.as_deref().unwrap(),
			)
			.await;
		let short_event_id = services
			.rooms
			.short
			.get_or_create_shorteventid(&event.event_id)
			.await;
		value.extend_from_slice(&short_state_key.to_be_bytes());
		value.extend_from_slice(&short_event_id.to_be_bytes());
	}

	async fn append_legacy_key(
		services: &Services,
		value: &mut Vec<u8>,
		event_type: &str,
		state_key: &str,
		event_id: &EventId,
	) {
		use slipstream::events::StateEventType;

		let short_state_key = services
			.rooms
			.short
			.get_or_create_shortstatekey(&StateEventType::from(event_type), state_key)
			.await;
		let short_event_id = services
			.rooms
			.short
			.get_or_create_shorteventid(event_id)
			.await;
		value.extend_from_slice(&short_state_key.to_be_bytes());
		value.extend_from_slice(&short_event_id.to_be_bytes());
	}

	fn write_event_body(services: &Services, room: &RoomId, event: &PduEvent, body: &[u8]) {
		let prev: Vec<&[u8]> = event.prev_events().map(AsRef::as_ref).collect();
		let auth: Vec<&[u8]> = event.auth_events().map(AsRef::as_ref).collect();
		conduwuit_mtxdb::events::EventAdapter::new(services.mtxdb.clone())
			.write_event_with_edges(
				room.as_bytes(),
				event.event_id.as_bytes(),
				body,
				&prev,
				&auth,
			)
			.unwrap();
	}

	/// Build a legacy statediff value from its parent and state events.
	async fn legacy_statediff(
		services: &Services,
		parent: u64,
		added: &[&PduEvent],
		removed: &[&PduEvent],
	) -> Vec<u8> {
		let mut value = parent.to_be_bytes().to_vec();
		for event in added {
			append_legacy_entry(services, &mut value, event).await;
		}
		if !removed.is_empty() {
			value.extend_from_slice(&0_u64.to_be_bytes());
			for event in removed {
				append_legacy_entry(services, &mut value, event).await;
			}
		}
		value
	}

	async fn put_legacy_room_state(services: &Services, room: &RoomId, state_hash: u64) {
		services
			.db
			.deprecated("roomid_shortstatehash")
			.unwrap()
			.insert(room.as_str().as_bytes(), state_hash.to_be_bytes());
	}

	fn create() -> PduEvent {
		let content = format!(r#"{{"creator":"{ALICE}","room_version":"6"}}"#);
		event("create", ALICE, ("m.room.create", Some("")), &content, &[], None)
	}

	/// A non-create event with no predecessors, for testing missing auth context.
	fn root_message(name: &str, sender: &str) -> PduEvent {
		let room = room_id!("!room:test.conduwuit.local");
		let event_id = EventId::parse(format!("${name}:test.conduwuit.local")).unwrap();
		let json: CanonicalJsonObject = codec::from_str(&format!(
			r#"{{"room_id":"{room}","sender":"{sender}","type":"m.room.message",
			"content":{{"body":""}},"origin_server_ts":1,"depth":1,"prev_events":[],
			"auth_events":[],"hashes":{{"sha256":""}},"signatures":{{}}}}"#
		))
		.unwrap();
		PduEvent::from_id_val(&event_id, json, Some(&room)).unwrap()
	}

	/// The events before a hidden branch are unknown, so whoever hid it gets to tell
	/// what the state was.
	#[conduwuit_macros::async_test]
	async fn power_has_to_come_from_somewhere() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let member = "m.room.member";
		let shared = r#"{"history_visibility":"shared"}"#;

		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
		let bob = &event("bob", BOB, (member, Some(BOB)), JOIN, &[c, first, rules], None);
		// Two changes which were made at the same time
		let second = &event(
			"second",
			ALICE,
			LEVELS,
			&power(ALICE, r#","ban":60"#),
			&[c, alice, first],
			None,
		);
		let other = &event(
			"other",
			ALICE,
			LEVELS,
			&power(ALICE, r#","ban":70"#),
			&[c, alice, first],
			None,
		);
		let opened_by_alice =
			&event("allowed", ALICE, VISIBILITY, shared, &[c, alice, first], None);
		let coup = &event("coup", BOB, LEVELS, &power(BOB, ""), &[c, bob], None);
		let after_coup =
			&event("aftercoup", BOB, LEVELS, &power(BOB, r#","ban":1"#), &[c, bob, coup], None);
		let opened = &event("opened", BOB, VISIBILITY, shared, &[c, bob], None);
		// The creator starts over, which is no change to what there was.
		let reset = &event("reset", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], None);
		let token = &event(
			"token",
			ALICE,
			("m.room.third_party_invite", Some("token")),
			r#"{"display_name":"carol","key_validity_url":"","public_key":""}"#,
			&[c, alice, first],
			None,
		);
		store(
			&services,
			&[
				c,
				alice,
				first,
				rules,
				bob,
				second,
				other,
				opened_by_alice,
				coup,
				after_coup,
				opened,
				reset,
				token,
			],
			Some(second),
		)
		.await;

		let says = |name| event(name, BOB, MESSAGE, r#"{"body":""}"#, &[c, bob, first], None);
		let ban = event(
			"ban",
			BOB,
			(member, Some(ALICE)),
			r#"{"membership":"ban"}"#,
			&[c, bob, alice, coup],
			None,
		);
		let believes = async |event: &PduEvent, claimed: &[&PduEvent]| {
			believes(&services, event, claimed).await
		};

		// What did happen, both before and after the power levels were changed
		assert!(believes(c, &[c]).await);
		assert!(believes(alice, &[c]).await);
		assert!(believes(first, &[c, alice]).await);
		assert!(believes(second, &[c, alice, first]).await);
		assert!(believes(&says("one"), &[c, alice, first, rules, bob]).await);
		assert!(believes(&says("two"), &[c, alice, second, rules, bob, opened_by_alice]).await);
		// Those which did not win were still in effect on their branch.
		assert!(believes(&says("three"), &[c, alice, other, rules, bob]).await);
		// Someone was invited by their email address.
		let carol = "@carol:remote.conduwuit.local";
		let invite = event(
			"invite",
			ALICE,
			(member, Some(carol)),
			&format!(
				r#"{{"membership":"invite","third_party_invite":{{"display_name":"carol",
				"signed":{{"mxid":"{carol}","token":"token","signatures":{{"id":{{"ed25519:0":"0"}}}}}}}}}}"#
			),
			&[c, alice, first, token],
			None,
		);
		assert!(believes(&invite, &[c, alice, first, rules, token]).await);
		assert!(!believes(&invite, &[c, alice, first, rules]).await);

		// Nobody gets to be an admin by saying that they were, or by building on it.
		assert!(!believes(&ban, &[c, alice, coup, rules, bob]).await);
		assert!(!believes(&says("four"), &[c, alice, coup, rules, bob]).await);
		assert!(!believes(&says("five"), &[c, alice, after_coup, rules, bob]).await);
		assert!(!believes(&says("six"), &[c, alice, reset, rules, bob]).await);
		// Nor does it help to say that there were no power levels.
		assert!(!believes(coup, &[c, alice, rules, bob]).await);
		assert!(!believes(reset, &[c, alice, rules, bob]).await);
		assert!(!believes(&says("seven"), &[c, alice, rules, bob]).await);
		// Those without power do not get to decide who can see what.
		assert!(!believes(&says("eight"), &[c, alice, first, rules, bob, opened]).await);
		// They have to be in the room.
		assert!(!believes(&says("nine"), &[c, alice, first, rules]).await);
	}

	/// Someone who held back a branch can present the state from before they lost what
	/// they had, which is genuine. That is refuted by what this server knows, however
	/// the events are connected.
	#[conduwuit_macros::async_test]
	async fn states_do_not_go_back() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let member = "m.room.member";
		let banned = r#"{"membership":"ban"}"#;
		let carol = "@carol:remote.conduwuit.local";
		let dave = "@dave:remote.conduwuit.local";

		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let moderator = format!(r#"{{"users":{{"{ALICE}":100,"{carol}":50}}}}"#);
		let first = &event("first", ALICE, LEVELS, &moderator, &[c, alice], Some(alice));
		let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
		let bob = &event("bob", BOB, (member, Some(BOB)), JOIN, &[c, first, rules], Some(rules));
		let mod_carol =
			&event("carol", carol, (member, Some(carol)), JOIN, &[c, first, rules], None);
		let dismissal =
			&event("dismissal", ALICE, LEVELS, &power(ALICE, ""), &[c, alice, first], Some(bob));
		let closed = &event(
			"closed",
			ALICE,
			RULES,
			r#"{"join_rule":"invite"}"#,
			&[c, alice, dismissal],
			Some(dismissal),
		);
		// Bob's client had changed the name in between, without mention of the join.
		let renamed = &event(
			"renamed",
			BOB,
			(member, Some(BOB)),
			r#"{"membership":"join","displayname":"b"}"#,
			&[c, first, rules],
			Some(bob),
		);
		let ban = &event(
			"ban",
			ALICE,
			(member, Some(BOB)),
			banned,
			&[c, alice, dismissal, renamed],
			Some(closed),
		);
		let unban = &event(
			"unban",
			ALICE,
			(member, Some(BOB)),
			r#"{"membership":"leave"}"#,
			&[c, alice, dismissal, ban],
			None,
		);
		let invited = &event(
			"invited",
			ALICE,
			(member, Some(BOB)),
			r#"{"membership":"invite"}"#,
			&[c, alice, dismissal, unban],
			None,
		);
		let rejoined = &event(
			"rejoined",
			BOB,
			(member, Some(BOB)),
			JOIN,
			&[c, dismissal, closed, invited],
			None,
		);
		store(
			&services,
			&[
				c, alice, first, rules, bob, mod_carol, dismissal, closed, renamed, ban, unban,
				invited, rejoined,
			],
			Some(dismissal),
		)
		.await;
		put_state(&services, rules, &[c, alice, first, rules]).await;
		put_state(&services, bob, &[c, alice, first, rules, bob]).await;
		put_state(&services, renamed, &[c, alice, first, rules, renamed, mod_carol]).await;
		put_state(&services, ban, &[c, alice, dismissal, closed, ban, mod_carol]).await;

		let body = r#"{"body":""}"#;
		let refused = &event("refused", BOB, MESSAGE, body, &[c, bob, first], Some(ban));
		services
			.rooms
			.timeline
			.add_pdu_outlier(
				&refused.event_id,
				&refused.to_canonical_object(),
				Some(&room_id!("!room:test.conduwuit.local")),
			)
			.await;

		let hidden = "$hidden:remote.conduwuit.local";
		let mut number = 0_usize;
		let mut after = |prev_events: &[&str],
		                 sender: &str,
		                 kind: (&str, Option<&str>),
		                 content: &str,
		                 auth_events: &[&PduEvent]| {
			number = number.saturating_add(1);
			let event =
				event(&format!("claim{number}"), sender, kind, content, auth_events, None);
			let mut json = event.to_canonical_object();
			json.insert(
				"prev_events".to_owned(),
				codec::from_str(&format!("{prev_events:?}")).unwrap(),
			);
			PduEvent::from_id_val(&event.event_id, json, event.room_id()).unwrap()
		};
		let ban_id = ban.event_id.as_str();
		let known = &[c, alice, dismissal, closed, mod_carol][..];
		for prev_events in [&[refused.event_id.as_str()][..], &[ban_id, hidden]] {
			// The ban did not happen, or they never were there.
			for membership in [bob, renamed] {
				let event = after(prev_events, BOB, MESSAGE, body, &[c, bob, first]);
				let claimed = [known, &[membership]].concat();
				assert!(!believes(&services, &event, &claimed).await, "{prev_events:?}");
			}
			let event = after(prev_events, BOB, (member, Some(BOB)), JOIN, &[c, first, rules]);
			let open = [c, alice, dismissal, rules, mod_carol];
			assert!(!believes(&services, &event, &open).await, "{prev_events:?}");
			// The room is still open to everyone.
			let event = after(prev_events, dave, (member, Some(dave)), JOIN, &[c, first, rules]);
			assert!(!believes(&services, &event, &open).await, "{prev_events:?}");
			// Carol is still a moderator.
			let topic = ("m.room.topic", Some(""));
			let event =
				after(prev_events, carol, topic, r#"{"topic":""}"#, &[c, first, mod_carol]);
			let claimed = [c, alice, first, closed, mod_carol, ban];
			assert!(!believes(&services, &event, &claimed).await, "{prev_events:?}");

			// Whatever else has happened on the other branch is still possible.
			let event = after(prev_events, BOB, MESSAGE, body, &[c, rejoined, dismissal]);
			let claimed = [known, &[rejoined]].concat();
			assert!(believes(&services, &event, &claimed).await, "{prev_events:?}");
			let event = after(prev_events, carol, MESSAGE, body, &[c, mod_carol, dismissal]);
			assert!(
				believes(&services, &event, &[known, &[ban]].concat()).await,
				"{prev_events:?}"
			);
		}

		// Before all of that, nothing speaks against it.
		let event =
			after(&[renamed.event_id.as_str(), hidden], BOB, MESSAGE, body, &[c, renamed, first]);
		assert!(believes(&services, &event, &[c, alice, first, rules, renamed]).await);
	}

	/// Rooms do not need to have power levels from the start. That is no reason to
	/// dismiss what others did before. Only the creator has the power to set the first.
	#[conduwuit_macros::async_test]
	async fn power_levels_may_come_late() {
		let member = "m.room.member";
		let shared = r#"{"history_visibility":"shared"}"#;
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice], Some(alice));
		let bob = &event("bob", BOB, (member, Some(BOB)), JOIN, &[c, rules], Some(rules));
		let opened = &event("opened", BOB, VISIBILITY, shared, &[c, bob], Some(bob));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(opened));
		let coup = &event("coup", BOB, LEVELS, &power(BOB, ""), &[c, bob], None);
		let before = &event("before", BOB, MESSAGE, r#"{"body":""}"#, &[c, bob], None);
		let after = &event("after", BOB, MESSAGE, r#"{"body":""}"#, &[c, bob, first], None);

		for current in [None, Some(first)] {
			let (_guard, _server, services) = setup_test_services_with("").await;
			store(&services, &[c, alice, rules, bob, opened, first, coup], current).await;

			assert!(believes(&services, before, &[c, alice, rules, bob, opened]).await);
			assert!(believes(&services, first, &[c, alice, rules, bob, opened]).await);
			assert!(believes(&services, after, &[c, alice, rules, bob, opened, first]).await);
			// Without power levels, state events still need more power than Bob has.
			assert!(!believes(&services, coup, &[c, alice, rules, bob]).await);
			// Once there are any, all of them have to go back to these.
			let believed = believes(&services, after, &[c, alice, rules, bob, coup]).await;
			assert_eq!(believed, current.is_none());
		}
	}

	/// Not every server mentions the power levels which it replaces. As long as that is
	/// allowed, it does not make those before them invalid.
	#[conduwuit_macros::async_test]
	async fn current_power_levels_do_not_invalidate_the_first() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let member = "m.room.member";
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
		let bob = &event("bob", BOB, (member, Some(BOB)), JOIN, &[c, first, rules], None);
		let unrelated = &event("unrelated", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], None);
		store(&services, &[c, alice, first, rules, bob, unrelated], Some(unrelated)).await;

		let says = event("one", BOB, MESSAGE, r#"{"body":""}"#, &[c, bob, first], None);
		assert!(believes(&services, &says, &[c, alice, first, rules, bob]).await);
	}

	/// The state that a new event is judged by if this one was recovered for it.
	async fn judged_by(
		services: &Services,
		event: &PduEvent,
		claimed: &[&PduEvent],
		is_new: bool,
	) -> Option<HashMap<u64, OwnedEventId>> {
		let state = ids(services, claimed).await;
		services
			.rooms
			.event_handler
			.proven_state(
				event,
				&room_id!("!room:test.conduwuit.local"),
				&RoomVersionId::V6,
				claimed[0],
				state,
				true,
				is_new,
			)
			.await
			.ok()
			.map(|proven| {
				assert!(!proven.is_certain, "it is only hearsay");
				proven.state
			})
	}

	/// Sets the current state of the room.
	async fn put_current(services: &Services, state: &[&PduEvent]) {
		let room = room_id!("!room:test.conduwuit.local");
		let state = ids(services, state).await;
		let handler = &services.rooms.event_handler;
		let (root, nodes) = handler
			.state_map_to_root_handle(&room, &state)
			.await
			.unwrap();
		services
			.rooms
			.state
			.set_room_state_hamt_with_nodes(&room, &root, &nodes)
			.await
			.unwrap();
	}

	/// Running out of events to go through is not a contradiction. A room can have any
	/// number of them in a row which came with joining it.
	#[conduwuit_macros::async_test]
	async fn long_runs_of_events_do_not_block_a_room() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let banned = r#"{"membership":"ban"}"#;
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
		let bob = &event("bob", BOB, (member, Some(BOB)), JOIN, &[c, first, rules], Some(rules));
		let ban =
			&event("ban", ALICE, (member, Some(BOB)), banned, &[c, alice, first, bob], Some(bob));
		let shared = &event(
			"shared",
			ALICE,
			VISIBILITY,
			r#"{"history_visibility":"shared"}"#,
			&[c, alice, first],
			Some(bob),
		);
		let members_only = &event(
			"membersonly",
			ALICE,
			VISIBILITY,
			r#"{"history_visibility":"joined"}"#,
			&[c, alice, first],
			Some(bob),
		);
		let carol = "@carol:remote.conduwuit.local";
		let carol =
			&event("carol", carol, (member, Some(carol)), JOIN, &[c, first, rules], Some(bob));
		store(
			&services,
			&[c, alice, first, rules, bob, ban, shared, members_only, carol],
			Some(first),
		)
		.await;
		put_state(&services, bob, &[c, alice, first, rules, bob]).await;
		put_state(&services, ban, &[c, alice, first, rules, ban]).await;

		for promoted in [true, false] {
			let mut last = bob.clone();
			for i in 0..super::MAX_KNOWN_EVENTS + 20 {
				let name = format!("run{promoted}{i}");
				let next = event(
					&name,
					ALICE,
					("m.room.topic", Some(&name)),
					"{}",
					&[c, alice, first],
					Some(&last),
				);
				let timeline = &services.rooms.timeline;
				timeline
					.add_pdu_outlier(&next.event_id, &next.to_canonical_object(), Some(&room))
					.await;
				if promoted {
					timeline
						.promote_outlier(&room, &next.event_id)
						.await
						.unwrap();
				}
				last = next;
			}

			let says =
				event("says", BOB, MESSAGE, r#"{"body":""}"#, &[c, bob, first], Some(&last));
			let state = [c, alice, first, rules, bob];
			let still_there = [c, alice, first, rules, bob];
			let gone = [c, alice, first, rules, ban];
			for current in [still_there, gone] {
				put_current(&services, &current).await;
				// The message is not refused, but the claim does not count.
				let judged_by = judged_by(&services, &says, &state, true).await;
				assert_eq!(judged_by, Some(ids(&services, &current).await), "{promoted}");
				// Events of the past are never judged by the state of today.
				let judged_by = self::judged_by(&services, &says, &state, false).await;
				assert_eq!(judged_by, None, "{promoted}");
			}

			// Today's visibility must not stand in for what it was.
			put_current(&services, &[c, alice, first, rules, bob, shared]).await;
			assert_eq!(judged_by(&services, &says, &state, true).await, None, "{promoted}");

			// Those who came later must not see what was only for those who were there.
			let given = [c, alice, first, rules, bob, members_only];
			let joined_since = [c, alice, first, rules, bob, members_only, carol];
			put_current(&services, &joined_since).await;
			assert_eq!(judged_by(&services, &says, &given, true).await, None, "{promoted}");
			assert!(
				judged_by(&services, &says, &joined_since, true)
					.await
					.is_some()
			);

			// Bob may have been banned and let back in again since.
			for current in [still_there, gone] {
				put_current(&services, &current).await;
				assert!(!believes(&services, &says, &state).await, "{promoted}");
			}
		}
	}

	/// A state which goes back on all branches is refused for new events too, but one
	/// branch may win over another.
	#[conduwuit_macros::async_test]
	async fn new_events_may_merge_branches() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let member = "m.room.member";
		let banned = r#"{"membership":"ban"}"#;
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
		let bob = &event("bob", BOB, (member, Some(BOB)), JOIN, &[c, first, rules], Some(rules));
		let ban =
			&event("ban", ALICE, (member, Some(BOB)), banned, &[c, alice, first, bob], Some(bob));
		store(&services, &[c, alice, first, rules, bob, ban], Some(first)).await;
		put_state(&services, bob, &[c, alice, first, rules, bob]).await;
		put_state(&services, ban, &[c, alice, first, rules, ban]).await;

		let state = [c, alice, first, rules, bob];
		let body = r#"{"body":""}"#;
		let after_ban = event("afterban", BOB, MESSAGE, body, &[c, bob, first], Some(ban));
		assert_eq!(judged_by(&services, &after_ban, &state, true).await, None);

		let mut json = after_ban.to_canonical_object();
		let prev_events = format!(r#"["{}","{}"]"#, ban.event_id, bob.event_id);
		json.insert("prev_events".to_owned(), codec::from_str(&prev_events).unwrap());
		let id = EventId::parse("$merge:test.conduwuit.local").unwrap();
		let room = room_id!("!room:test.conduwuit.local");
		let merge = PduEvent::from_id_val(&id, json, Some(&room)).unwrap();
		assert_eq!(
			judged_by(&services, &merge, &state, true).await,
			Some(ids(&services, &state).await)
		);

		// History is not resolved with the current state, so there it is not enough for
		// one branch to agree. The beginning of the room always does.
		assert_eq!(judged_by(&services, &merge, &state, false).await, None);
		let mut json = after_ban.to_canonical_object();
		let prev_events = format!(r#"["{}","{}"]"#, ban.event_id, c.event_id);
		json.insert("prev_events".to_owned(), codec::from_str(&prev_events).unwrap());
		let id = EventId::parse("$from_the_start:test.conduwuit.local").unwrap();
		let from_start = PduEvent::from_id_val(&id, json, Some(&room)).unwrap();
		assert_eq!(judged_by(&services, &from_start, &state, false).await, None);

		// A parent which nobody knows does not make up for one that is known.
		let mut json = after_ban.to_canonical_object();
		let prev_events = format!(r#"["$made_up:remote.conduwuit.local","{}"]"#, ban.event_id);
		json.insert("prev_events".to_owned(), codec::from_str(&prev_events).unwrap());
		let id = EventId::parse("$made_up_merge:test.conduwuit.local").unwrap();
		let made_up = PduEvent::from_id_val(&id, json, Some(&room)).unwrap();
		let gone = [c, alice, first, rules, ban];
		put_current(&services, &gone).await;
		assert_eq!(
			judged_by(&services, &made_up, &state, true).await,
			Some(ids(&services, &gone).await)
		);
	}

	/// Messages keep coming in after joining a room with a long run of memberships, even
	/// if not all of its state is there yet. But nobody gets back in that way.
	#[conduwuit_macros::async_test]
	async fn messages_arrive_after_many_memberships() {
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let banned = r#"{"membership":"ban"}"#;
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
		let bob = &event("bob", BOB, (member, Some(BOB)), JOIN, &[c, first, rules], Some(rules));
		let ban =
			&event("ban", ALICE, (member, Some(BOB)), banned, &[c, alice, first, bob], Some(bob));

		let (_guard, _server, services) = setup_test_services_with("").await;
		store(&services, &[c, alice, first, rules, bob, ban], Some(first)).await;
		put_state(&services, bob, &[c, alice, first, rules, bob]).await;
		let mut joins: Vec<PduEvent> = Vec::new();
		let timeline = &services.rooms.timeline;
		for i in 0..super::MAX_KNOWN_EVENTS + 20 {
			let user = format!("@user{i}:remote.conduwuit.local");
			let join = event(
				&format!("join{i}"),
				&user,
				(member, Some(&user)),
				JOIN,
				&[c, first, rules],
				Some(joins.last().unwrap_or(bob)),
			);
			timeline
				.add_pdu_outlier(&join.event_id, &join.to_canonical_object(), Some(&room))
				.await;
			timeline
				.promote_outlier(&room, &join.event_id)
				.await
				.unwrap();
			joins.push(join);
		}

		for (number, (is_partial, is_banned)) in [(false, false), (false, true), (true, false)]
			.into_iter()
			.enumerate()
		{
			let case = format!("partial: {is_partial}, banned: {is_banned}");
			let with = |bob| -> Vec<&PduEvent> {
				[c, alice, first, rules, bob]
					.into_iter()
					.chain(&joins)
					.collect()
			};
			put_current(&services, &with(if is_banned { ban } else { bob })).await;
			if is_partial {
				let server = bob.sender.server_name();
				let partial = &services.rooms.state_partial;
				partial.register_partial(&room, &server, Some(&bob.event_id));
			}
			let before = services
				.rooms
				.state
				.get_room_state_hamt(&room)
				.await
				.unwrap();

			let name = format!("says{number}");
			let says =
				event(&name, BOB, MESSAGE, r#"{"body":""}"#, &[c, bob, first], joins.last());
			let json = says.to_canonical_object();
			timeline
				.add_pdu_outlier(&says.event_id, &json, Some(&room))
				.await;
			let handler = &services.rooms.event_handler;
			let claimed = ids(&services, &with(bob)).await;
			handler
				.fetch_state_cache
				.insert((room.clone(), says.event_id.clone()), (Instant::now(), claimed));
			let result = Box::pin(handler.upgrade_outlier_to_timeline_pdu(
				says.clone(),
				json,
				c,
				&says.sender.server_name(),
				&room,
				true,
				false,
				None,
			))
			.await;

			assert_eq!(result.is_ok(), !is_banned, "{case}: {:?}", result.err());
			let metadata = &services.rooms.pdu_metadata;
			assert_eq!(
				metadata.is_event_visible_to_clients(&says.event_id).await,
				!is_banned,
				"{case}"
			);
			assert!(!metadata.is_event_rejected(&says.event_id).unwrap(), "{case}");
			let after = services
				.rooms
				.state
				.get_room_state_hamt(&room)
				.await
				.unwrap();
			assert_eq!(before.structural_hash, after.structural_hash, "{case}");
		}
	}

	/// A room goes on after an event which was refused while it is only partially
	/// joined. No other server has to be asked for the state then.
	#[conduwuit_macros::async_test]
	async fn partially_joined_rooms_go_on_after_refused_events() {
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let banned = r#"{"membership":"ban"}"#;
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
		let bob = &event("bob", BOB, (member, Some(BOB)), JOIN, &[c, first, rules], Some(rules));
		let ban =
			&event("ban", ALICE, (member, Some(BOB)), banned, &[c, alice, first, bob], Some(bob));
		// He leaves out that he was banned.
		let refused =
			&event("refused", BOB, MESSAGE, r#"{"body":""}"#, &[c, bob, first], Some(ban));
		let next =
			&event("next", ALICE, MESSAGE, r#"{"body":""}"#, &[c, alice, first], Some(refused));

		let (_guard, _server, services) = setup_test_services_with("").await;
		store(&services, &[c, alice, first, rules, bob, ban], Some(first)).await;
		let state = [c, alice, first, rules, ban];
		put_state(&services, ban, &state).await;
		put_current(&services, &state).await;
		let server = bob.sender.server_name();
		services
			.rooms
			.state_partial
			.register_partial(&room, &server, Some(&bob.event_id));

		for (event, is_allowed) in [(refused, false), (next, true)] {
			let json = event.to_canonical_object();
			services
				.rooms
				.timeline
				.add_pdu_outlier(&event.event_id, &json, Some(&room))
				.await;
			let result = Box::pin(
				services
					.rooms
					.event_handler
					.upgrade_outlier_to_timeline_pdu(
						event.clone(),
						json,
						c,
						&server,
						&room,
						true,
						false,
						None,
					),
			)
			.await;
			assert_eq!(result.is_ok(), is_allowed, "{}: {:?}", event.event_id, result.err());

			// It is looked at again once all of the state is there.
			let reason = services
				.rooms
				.pdu_metadata
				.get_rejection_code(&event.event_id)
				.unwrap();
			assert_eq!(reason, (!is_allowed).then_some(RejectionCode::AuthCheckFailed));
		}
	}

	/// However often the power levels were changed, they go back to the first ones.
	#[conduwuit_macros::async_test]
	async fn power_levels_may_change_many_times() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let c = &create();
		let alice = &event("alice", ALICE, ("m.room.member", Some(ALICE)), JOIN, &[c], Some(c));
		let first = event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let mut all = vec![c.clone(), alice.clone(), first.clone()];
		for i in 0..super::MAX_KNOWN_EVENTS + 20 {
			let last = all.last().unwrap();
			let next = event(
				&format!("l{i}"),
				ALICE,
				LEVELS,
				&power(ALICE, ""),
				&[c, alice, last],
				Some(last),
			);
			all.push(next);
		}
		store(&services, &all.iter().collect::<Vec<_>>(), None).await;

		let handler = &services.rooms.event_handler;
		let found = handler.first_power_levels(&room, &all.last().unwrap().event_id);
		assert_eq!(found.unwrap().event_id, first.event_id);
	}

	/// The read-only audit distinguishes a root from before the event from a
	/// missing root, and never changes the stored associations.
	#[conduwuit_macros::async_test]
	async fn state_audit_reports_mismatched_roots() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
		let bob = &event("bob", BOB, (member, Some(BOB)), JOIN, &[c, first, rules], Some(rules));
		let ban = &event(
			"ban",
			ALICE,
			(member, Some(BOB)),
			r#"{"membership":"ban"}"#,
			&[c, alice, first, bob],
			Some(bob),
		);
		store(&services, &[c, alice, first, rules, bob, ban], Some(first)).await;
		put_state(&services, bob, &[c, alice, first, rules, bob]).await;
		// The old promotion path attached the state from before the event.
		put_state(&services, ban, &[c, alice, first, rules, bob]).await;

		let before = services
			.rooms
			.state_accessor
			.pdu_roothandle_after_event(&ban.event_id)
			.await
			.unwrap();
		let report = services
			.rooms
			.timeline
			.audit_state_associations(&room)
			.await
			.unwrap();
		assert_eq!(report.total, 6);
		assert_eq!(report.mismatched, 1);
		assert_eq!(report.mismatched_samples, vec![ban.event_id.clone()]);
		assert!(report.verified >= 1);
		assert!(report.missing_roots >= 4);
		assert_eq!(report.unverifiable, 0);
		let after = services
			.rooms
			.state_accessor
			.pdu_roothandle_after_event(&ban.event_id)
			.await
			.unwrap();
		assert_eq!(
			crate::rooms::state::root_handle_to_bytes(&before),
			crate::rooms::state::root_handle_to_bytes(&after)
		);
	}

	/// A forged state event is reported as unauthorized and is not applied while
	/// replaying state for its descendants.
	#[conduwuit_macros::async_test]
	async fn state_audit_reports_unauthorized_history() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
		let bob = &event("bob", BOB, (member, Some(BOB)), JOIN, &[c, first, rules], Some(rules));
		let forged = &event("forged", BOB, LEVELS, &power(BOB, ""), &[c, bob], Some(bob));
		let after = &event("after", BOB, MESSAGE, r#"{"body":""}"#, &[c, bob], Some(forged));
		store(&services, &[c, alice, first, rules, bob, forged, after], Some(first)).await;

		let report = services
			.rooms
			.timeline
			.audit_state_associations(&room)
			.await
			.unwrap();
		assert_eq!(report.unauthorized, 1);
		assert_eq!(report.unauthorized_samples, vec![forged.event_id.clone()]);
		assert_eq!(report.unverifiable, 1);
		assert_eq!(report.unverifiable_samples, vec![after.event_id.clone()]);
		assert!(report.replay_error.is_none());
	}

	/// A timeline event whose predecessor is absent is unverifiable rather than
	/// treated as a clean root.
	#[conduwuit_macros::async_test]
	async fn state_audit_reports_incomplete_predecessors() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let c = &create();
		let gap = &event("gap", ALICE, MESSAGE, r#"{"body":""}"#, &[c], None);
		store(&services, &[c, gap], None).await;

		let report = services
			.rooms
			.timeline
			.audit_state_associations(&room)
			.await
			.unwrap();
		assert_eq!(report.unverifiable, 1);
		assert_eq!(report.unverified, 1);
		assert_eq!(report.provisionally_anchored, 0);
		assert_eq!(report.unverifiable_samples, vec![gap.event_id.clone()]);
	}
	/// A valid room-version-11 room is authorized with the trusted audit room
	/// context and is not downgraded to unauthorized.
	#[conduwuit_macros::async_test]
	async fn state_audit_accepts_room_version_11() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let create_content = format!(r#"{{"creator":"{ALICE}","room_version":"11"}}"#);
		let c = &event("create", ALICE, ("m.room.create", Some("")), &create_content, &[], None);
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
		let says = &event(
			"says",
			ALICE,
			MESSAGE,
			r#"{"body":""}"#,
			&[c, alice, first, rules],
			Some(rules),
		);
		store_with_version(
			&services,
			&[c, alice, first, rules, says],
			Some(first),
			&RoomVersionId::V11,
		)
		.await;
		put_state(&services, c, &[c]).await;
		put_state(&services, alice, &[c, alice]).await;
		put_state(&services, first, &[c, alice, first]).await;
		put_state(&services, rules, &[c, alice, first, rules]).await;
		put_state(&services, says, &[c, alice, first, rules]).await;

		let report = services
			.rooms
			.timeline
			.audit_state_associations(&room)
			.await
			.unwrap();
		assert_eq!(report.total, 5);
		assert_eq!(report.verified, 5);
		assert_eq!(report.mismatched, 0);
		assert_eq!(report.missing_roots, 0);
		assert_eq!(report.unauthorized, 0);
		assert_eq!(report.unverifiable, 0);
		assert_eq!(report.index_errors, 0);
		assert_eq!(report.malformed_entries, 0);
	}

	/// The audit must not allocate or rewrite short-ID mirrors or predecessor
	/// cache entries while reading a room.
	#[conduwuit_macros::async_test]
	async fn state_audit_does_not_write_short_id_or_predecessor_cache() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let c = &create();
		let gap = &event("gap", ALICE, MESSAGE, r#"{"body":""}"#, &[c], None);
		store(&services, &[c, gap], None).await;

		let legacy_rooms = services.db.deprecated("roomid_shortroomid").unwrap();
		legacy_rooms.remove(&room);
		legacy_rooms.get(&room).await.unwrap_err();

		let gap_short = services
			.rooms
			.short
			.get_shorteventid(&gap.event_id)
			.await
			.unwrap();
		let prev_map = &services.db["shorteventid_shortprevevents"];
		prev_map.remove(&gap_short.to_be_bytes());
		prev_map.get(&gap_short.to_be_bytes()).await.unwrap_err();

		let report = services
			.rooms
			.timeline
			.audit_state_associations(&room)
			.await
			.unwrap();
		assert_eq!(report.total, 2);
		assert_eq!(report.unverifiable, 1);
		assert_eq!(report.unverifiable_samples, vec![gap.event_id.clone()]);
		legacy_rooms.get(&room).await.unwrap_err();
		prev_map.get(&gap_short.to_be_bytes()).await.unwrap_err();
	}

	/// A missing authorization context is unverifiable, not a definite denial.
	#[conduwuit_macros::async_test]
	async fn state_audit_reports_missing_auth_context_as_unverifiable() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let lonely = &root_message("lonely", ALICE);
		store(&services, &[lonely], None).await;

		let report = services
			.rooms
			.timeline
			.audit_state_associations(&room)
			.await
			.unwrap();
		assert_eq!(report.total, 1);
		assert_eq!(report.unauthorized, 0);
		assert_eq!(report.unverifiable, 1);
		assert_eq!(report.unverifiable_samples, vec![lonely.event_id.clone()]);
	}

	/// A persisted auth chain is only usable when every event body is present.
	#[conduwuit_macros::async_test]
	async fn mtxdb_auth_context_refuses_missing_event_bodies() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let c = &create();
		let message = &event("m", ALICE, MESSAGE, r#"{"body":""}"#, &[c], Some(c));
		store(&services, &[c, message], None).await;
		let timeline = &services.rooms.timeline;
		assert_eq!(
			timeline
				.get_mtxdb_auth_context(&room, std::slice::from_ref(&message.event_id))
				.unwrap()
				.len(),
			2
		);

		let node = conduwuit_mtxdb::keys::event_record_id(c.event_id.as_bytes());
		let collection = conduwuit_mtxdb::keys::room_event_collection_id(room.as_bytes());
		let tx = services.mtxdb.begin_transaction();
		tx.remove(conduwuit_mtxdb::ShardType::EventDag, collection, node)
			.unwrap();
		tx.commit().unwrap();

		for starting in [message.event_id.clone(), c.event_id.clone()] {
			let error = timeline
				.get_mtxdb_auth_context(&room, std::slice::from_ref(&starting))
				.unwrap_err()
				.to_string();
			assert!(error.contains(c.event_id.as_str()), "{error}");
			assert!(error.contains("missing"), "{error}");
		}
	}

	/// Malformed timeline rows are counted and reported instead of silently
	/// omitted from the inventory.
	#[conduwuit_macros::async_test]
	async fn state_audit_reports_malformed_timeline_rows() {
		use conduwuit::matrix::pdu::{PduCount, PduId, RawPduId};

		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let c = &create();
		store(&services, &[c], None).await;
		let shortroomid = services.rooms.short.get_or_create_shortroomid(&room).await;
		let pdu_id: RawPduId = PduId {
			shortroomid,
			shorteventid: PduCount::Normal(123_456),
		}
		.into();
		services.db["room_pducount_eventid"].insert(&pdu_id, b"not-an-event-id");

		let report = services
			.rooms
			.timeline
			.audit_state_associations(&room)
			.await
			.unwrap();
		assert_eq!(report.total, 1);
		assert_eq!(report.malformed_entries, 1);
		assert!(!report.reader_samples.is_empty());
	}

	/// A linear room longer than two read batches (4 events each in tests).
	fn message_chain() -> Vec<PduEvent> {
		let mut chain = vec![create()];
		for i in 1..11 {
			let next = event(
				&format!("m{i}"),
				ALICE,
				MESSAGE,
				r#"{"body":""}"#,
				&[&chain[0]],
				chain.last(),
			);
			chain.push(next);
		}
		chain
	}

	/// Replaces a stored body, leaving the recorded edges and all timeline
	/// indexes intact.
	fn replace_body(services: &Services, event: &PduEvent, body: &[u8]) {
		let prev: Vec<&[u8]> = event.prev_events().map(AsRef::as_ref).collect();
		let auth: Vec<&[u8]> = event.auth_events().map(AsRef::as_ref).collect();
		conduwuit_mtxdb::events::EventAdapter::new(services.mtxdb.clone())
			.write_event_with_edges(
				b"!room:test.conduwuit.local",
				event.event_id.as_bytes(),
				body,
				&prev,
				&auth,
			)
			.unwrap();
	}

	fn corrupt_bodies(services: &Services, events: &[&PduEvent]) {
		for event in events {
			replace_body(services, event, b"not json");
		}
	}

	/// Unreadable bodies cost the audit those events only, wherever they fall in
	/// a read batch, and are reported one by one.
	#[conduwuit_macros::async_test]
	async fn state_audit_keeps_the_rest_of_a_batch_with_malformed_bodies() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let chain = message_chain();
		store(&services, &chain.iter().collect::<Vec<_>>(), None).await;

		// Middle of the first batch, both sides of the first boundary, and the
		// end of the last, partial batch.
		let bad = [&chain[1], &chain[3], &chain[4], &chain[10]];
		corrupt_bodies(&services, &bad);

		let report = services
			.rooms
			.timeline
			.audit_state_associations(&room)
			.await
			.unwrap();
		assert_eq!(report.total, chain.len().saturating_sub(bad.len()));
		assert_eq!(report.malformed_entries, bad.len());
		for event in bad {
			assert!(
				report
					.reader_samples
					.iter()
					.any(|sample| sample.starts_with("malformed:")
						&& sample.ends_with(event.event_id.as_str())),
				"{} is not reported in {:?}",
				event.event_id,
				report.reader_samples
			);
		}
	}

	/// A timeline row without a stored body is reported as missing, not as
	/// malformed, and does not hide its neighbours.
	#[conduwuit_macros::async_test]
	async fn state_audit_distinguishes_missing_bodies() {
		use conduwuit::matrix::pdu::{PduCount, PduId, RawPduId};

		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let chain = message_chain();
		store(&services, &chain.iter().collect::<Vec<_>>(), None).await;
		let shortroomid = services.rooms.short.get_or_create_shortroomid(&room).await;
		let pdu_id: RawPduId = PduId {
			shortroomid,
			shorteventid: PduCount::Normal(123_456),
		}
		.into();
		services.db["room_pducount_eventid"].insert(&pdu_id, b"$ghost:test.conduwuit.local");

		let report = services
			.rooms
			.timeline
			.audit_state_associations(&room)
			.await
			.unwrap();
		assert_eq!(report.total, chain.len());
		assert_eq!(report.malformed_entries, 0);
		assert!(
			report.reader_samples.iter().any(|sample| {
				sample.contains("event body missing from mtxdb for $ghost:test.conduwuit.local")
			}),
			"{:?}",
			report.reader_samples
		);
	}

	/// A rebuild treats an unreadable event as missing history and reports it,
	/// without failing the room or touching the verdicts of other events.
	#[conduwuit_macros::async_test]
	async fn state_rebuild_treats_a_malformed_body_as_missing_history() {
		use crate::rooms::timeline::StateRebuildStatus;

		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let chain = message_chain();
		store(&services, &chain.iter().collect::<Vec<_>>(), None).await;
		let verdicts = &services.rooms.pdu_metadata;
		verdicts
			.mark_event_rejected(&chain[1].event_id, "test")
			.unwrap();
		corrupt_bodies(&services, &[&chain[2]]);

		let report = services
			.rooms
			.timeline
			.rebuild_state_report(&room)
			.await
			.expect("an unreadable event must not fail the rebuild");
		assert_eq!(report.unreadable, 1);
		assert_eq!(report.total, chain.len());
		assert_ne!(report.status, StateRebuildStatus::Completed);
		assert!(
			services
				.rooms
				.state
				.is_state_association_unverified(&chain[2].event_id)
		);
		assert!(verdicts.is_event_rejected(&chain[1].event_id).unwrap());
	}

	type TestServices = (TempDbGuard, Arc<Server>, Arc<Services>);

	fn verdicts(services: &Services, chain: &[PduEvent]) -> Vec<Option<Verdict>> {
		services
			.rooms
			.pdu_metadata
			.get_verdicts(chain.iter().map(|event| &event.event_id))
			.unwrap()
	}

	/// A stored [`message_chain`] with a rejected and a soft-failed event in its
	/// first read batch, and an event which is both in its second.
	async fn judged_chain() -> (TestServices, Vec<PduEvent>) { judged(message_chain()).await }

	/// The same for a room which starts with a [`message_chain`].
	async fn judged(chain: Vec<PduEvent>) -> (TestServices, Vec<PduEvent>) {
		let (guard, server, services) = setup_test_services_with("").await;
		store(&services, &chain.iter().collect::<Vec<_>>(), None).await;
		let metadata = &services.rooms.pdu_metadata;
		for event in [&chain[1], &chain[5]] {
			metadata
				.mark_event_rejected(&event.event_id, "test")
				.unwrap();
		}
		for (event, ordering) in [(&chain[2], 7), (&chain[5], 8)] {
			metadata
				.mark_event_soft_failed_at(&event.event_id, SoftFailCode::Manual, ordering)
				.unwrap();
		}
		((guard, server, services), chain)
	}

	/// Rebuilds a damaged [`judged_chain`], which must fail with `reason` and
	/// leave the verdicts on disk as they were.
	async fn assert_failed_rebuild_keeps_verdicts(
		(guard, server, services): TestServices,
		chain: &[PduEvent],
		reason: &str,
	) {
		let room = room_id!("!room:test.conduwuit.local");
		let before = verdicts(&services, chain);
		for i in [1, 2, 5] {
			assert!(before[i].is_some(), "event {i} has a verdict to lose");
		}

		let error = services
			.rooms
			.timeline
			.rebuild_state(&room)
			.await
			.expect_err("the rebuild must fail")
			.to_string();
		assert!(error.contains(reason), "{error}");
		assert_eq!(verdicts(&services, chain), before);
		// It replaced no state, so it casts no doubt on what is there either.
		assert!(chain.iter().all(|event| {
			!services
				.rooms
				.state
				.is_state_association_unverified(&event.event_id)
		}));

		drop(services);
		drop(server);
		let (_server, reopened) =
			crate::rooms::state::tests::reopen_test_services(guard.path(), "");
		assert_eq!(verdicts(&reopened, chain), before);
	}

	/// An unreadable event at a boundary of a read batch does not fail the
	/// rebuild; it is reported and treated as missing history while verdicts
	/// stay intact.
	async fn assert_unreadable_rebuild_keeps_verdicts(
		(guard, server, services): TestServices,
		chain: &[PduEvent],
		unreadable: &EventId,
	) {
		use crate::rooms::timeline::StateRebuildStatus;

		let room = room_id!("!room:test.conduwuit.local");
		let before = verdicts(&services, chain);
		for i in [1, 2, 5] {
			assert!(before[i].is_some(), "event {i} has a verdict to lose");
		}

		let report = services
			.rooms
			.timeline
			.rebuild_state_report(&room)
			.await
			.expect("an unreadable event must not fail the rebuild");
		assert_eq!(report.unreadable, 1);
		assert_ne!(report.status, StateRebuildStatus::Completed);
		assert!(
			services
				.rooms
				.state
				.is_state_association_unverified(unreadable)
		);
		assert_eq!(verdicts(&services, chain), before);

		drop(services);
		drop(server);
		let (_server, reopened) =
			crate::rooms::state::tests::reopen_test_services(guard.path(), "");
		assert_eq!(verdicts(&reopened, chain), before);
		assert!(
			reopened
				.rooms
				.state
				.is_state_association_unverified(unreadable)
		);
	}

	#[conduwuit_macros::async_test]
	async fn state_rebuild_keeps_verdicts_when_the_last_batch_is_malformed() {
		let (test, chain) = judged_chain().await;
		corrupt_bodies(&test.2, &[&chain[10]]);
		assert_unreadable_rebuild_keeps_verdicts(test, &chain, &chain[10].event_id).await;
	}

	#[conduwuit_macros::async_test]
	async fn state_rebuild_keeps_verdicts_when_the_last_event_is_missing() {
		use conduwuit::matrix::pdu::{PduCount, PduId, RawPduId};

		let (test, chain) = judged_chain().await;
		let services = &test.2;
		let room = room_id!("!room:test.conduwuit.local");
		let ghost = EventId::parse("$ghost:test.conduwuit.local").unwrap();
		let short = &services.rooms.short;
		let pdu_id: RawPduId = PduId {
			shortroomid: short.get_or_create_shortroomid(&room).await,
			shorteventid: PduCount::Normal(123_456),
		}
		.into();
		services.db["room_pducount_eventid"].insert(&pdu_id, ghost.as_bytes());
		// Its predecessor places it at the end of the timeline.
		let ghost_short = short.get_or_create_shorteventid(&ghost).await;
		let tip_short = short.get_or_create_shorteventid(&chain[10].event_id).await;
		services.db["shorteventid_shortprevevents"]
			.insert(&ghost_short.to_be_bytes(), tip_short.to_be_bytes());

		assert_unreadable_rebuild_keeps_verdicts(test, &chain, &ghost).await;
	}

	#[conduwuit_macros::async_test]
	async fn state_rebuild_keeps_verdicts_when_predecessors_form_a_cycle() {
		let (test, chain) = judged_chain().await;
		let body = codec::to_string(&chain[3].to_canonical_object());
		let looped = body.replace("$m2:", "$m6:");
		assert_ne!(looped, body);
		replace_body(&test.2, &chain[3], looped.as_bytes());
		assert_failed_rebuild_keeps_verdicts(test, &chain, "cycle").await;
	}

	/// All events load, but their state cannot be resolved.
	#[conduwuit_macros::async_test]
	async fn state_rebuild_keeps_verdicts_when_state_cannot_be_resolved() {
		let (test, chain) = judged_chain().await;
		let body = codec::to_string(&chain[0].to_canonical_object());
		let unsupported =
			body.replace(r#""room_version":"6""#, r#""room_version":"org.example.unknown""#);
		assert_ne!(unsupported, body);
		replace_body(&test.2, &chain[0], unsupported.as_bytes());
		assert_failed_rebuild_keeps_verdicts(test, &chain, "org.example.unknown").await;
	}

	/// Resolution fails at the last event, after the states before it, including
	/// those of a fork, have been computed and used.
	#[conduwuit_macros::async_test]
	async fn state_rebuild_keeps_verdicts_when_resolution_fails_midway() {
		const TOPIC: (&str, Option<&str>) = ("m.room.topic", Some(""));

		let mut chain = message_chain();
		let topic = |name: &str, prev| {
			let content = format!(r#"{{"topic":"{name}"}}"#);
			event(name, ALICE, TOPIC, &content, &[&chain[0]], Some(prev))
		};
		let left = topic("left", &chain[10]);
		let right = topic("right", &chain[10]);
		let merge = merge_event(
			&event("merge", ALICE, MESSAGE, r#"{"body":""}"#, &[&chain[0]], Some(&left)),
			&[&left, &right],
			&[chain[0].event_id.as_str()],
		);
		let last = topic("unresolvable", &merge);
		assert_eq!(last.event_id.as_str(), crate::rooms::timeline::UNRESOLVABLE);
		chain.extend([left, right, merge, last]);

		let (test, chain) = judged(chain).await;
		assert_failed_rebuild_keeps_verdicts(test, &chain, "injected failure").await;
	}

	/// A successful rebuild preserves every stored verdict and is idempotent,
	/// including after reopening the database.
	#[conduwuit_macros::async_test]
	async fn state_rebuild_preserves_verdicts_and_is_idempotent() {
		let ((guard, server, services), chain) = judged_chain().await;
		let room = room_id!("!room:test.conduwuit.local");
		let expected = verdicts(&services, &chain);

		let mut roots = Vec::new();
		for _ in 0..2 {
			services.rooms.timeline.rebuild_state(&room).await.unwrap();
			assert_eq!(verdicts(&services, &chain), expected);
			roots.push(
				services
					.rooms
					.state
					.get_room_state_hamt(&room)
					.await
					.unwrap(),
			);
		}
		assert_eq!(
			crate::rooms::state::root_handle_to_bytes(&roots[0]),
			crate::rooms::state::root_handle_to_bytes(&roots[1])
		);

		drop(services);
		drop(server);
		let (_server, reopened) =
			crate::rooms::state::tests::reopen_test_services(guard.path(), "");
		assert_eq!(verdicts(&reopened, &chain), expected);
		assert!(
			reopened
				.rooms
				.state
				.get_room_state_hamt(&room)
				.await
				.unwrap() == roots[1]
		);
	}

	/// Rejected and soft-failed state events neither change rebuilt state nor
	/// lose their verdict, on one branch and across a fork.
	#[conduwuit_macros::async_test]
	async fn state_rebuild_excludes_flagged_state_events() {
		use slipstream::events::StateEventType;

		use crate::rooms::pdu_metadata::{RejectionCode, SoftFailCode};

		for (soft_fail, fork) in [(false, false), (false, true), (true, false), (true, true)] {
			let case = format!("soft_fail={soft_fail}, fork={fork}");
			let (guard, server, services) = setup_test_services_with("").await;
			let room = room_id!("!room:test.conduwuit.local");
			let member = "m.room.member";
			let topic = ("m.room.topic", Some(""));
			let c = &create();
			let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
			let first =
				&event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
			let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
			let bob =
				&event("bob", BOB, (member, Some(BOB)), JOIN, &[c, first, rules], Some(rules));
			let accepted = &event(
				"accepted_topic",
				ALICE,
				topic,
				r#"{"topic":"accepted"}"#,
				&[c, alice, first, rules],
				Some(bob),
			);
			let flagged = if fork {
				event(
					"flagged_topic",
					BOB,
					topic,
					r#"{"topic":"flagged"}"#,
					&[c, first, rules, bob],
					Some(bob),
				)
			} else {
				event(
					"flagged_topic",
					BOB,
					topic,
					r#"{"topic":"flagged"}"#,
					&[c, first, rules, bob],
					Some(accepted),
				)
			};
			store(&services, &[c, alice, first, rules, bob, accepted, &flagged], Some(first))
				.await;
			let metadata = &services.rooms.pdu_metadata;
			if soft_fail {
				metadata
					.mark_event_soft_failed(&flagged.event_id, SoftFailCode::Manual)
					.unwrap();
			} else {
				metadata
					.mark_event_rejected(&flagged.event_id, RejectionCode::AuthCheckFailed.tag())
					.unwrap();
			}

			services.rooms.timeline.rebuild_state(&room).await.unwrap();
			let current = services
				.rooms
				.state_accessor
				.room_state_get(&room, &StateEventType::RoomTopic, "")
				.await
				.unwrap();
			assert_eq!(current.event_id, accepted.event_id, "{case}");
			assert_eq!(
				metadata.is_event_rejected(&flagged.event_id).unwrap(),
				!soft_fail,
				"{case}"
			);
			assert_eq!(
				metadata.is_event_soft_failed(&flagged.event_id).unwrap(),
				soft_fail,
				"{case}"
			);

			let root = services
				.rooms
				.state
				.get_room_state_hamt(&room)
				.await
				.unwrap();
			let accepted_id = accepted.event_id.clone();
			let flagged_id = flagged.event_id.clone();
			drop(services);
			drop(server);
			let (_server, reopened) =
				crate::rooms::state::tests::reopen_test_services(guard.path(), "");
			let current = reopened
				.rooms
				.state_accessor
				.room_state_get(&room, &StateEventType::RoomTopic, "")
				.await
				.unwrap();
			assert_eq!(current.event_id, accepted_id, "{case}");
			assert_eq!(
				reopened
					.rooms
					.pdu_metadata
					.is_event_rejected(&flagged_id)
					.unwrap(),
				!soft_fail,
				"{case}"
			);
			assert_eq!(
				reopened
					.rooms
					.pdu_metadata
					.is_event_soft_failed(&flagged_id)
					.unwrap(),
				soft_fail,
				"{case}"
			);
			assert!(
				reopened
					.rooms
					.state
					.get_room_state_hamt(&room)
					.await
					.unwrap() == root,
				"{case}"
			);
		}
	}

	/// A soft-failed state event still shapes the state later events build on.
	#[conduwuit_macros::async_test]
	async fn state_rebuild_keeps_soft_failed_state_for_later_events() {
		use slipstream::events::StateEventType;

		use crate::rooms::pdu_metadata::SoftFailCode;

		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let topic = ("m.room.topic", Some(""));
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
		let soft = &event(
			"soft_topic",
			ALICE,
			topic,
			r#"{"topic":"soft"}"#,
			&[c, alice, first, rules],
			Some(rules),
		);
		let after = &event(
			"after_soft",
			ALICE,
			MESSAGE,
			r#"{"body":"after"}"#,
			&[c, alice, first, rules],
			Some(soft),
		);
		store(&services, &[c, alice, first, rules, soft, after], Some(first)).await;
		let metadata = &services.rooms.pdu_metadata;
		metadata
			.mark_event_soft_failed(&soft.event_id, SoftFailCode::Manual)
			.unwrap();

		services.rooms.timeline.rebuild_state(&room).await.unwrap();
		let current = services
			.rooms
			.state_accessor
			.room_state_get(&room, &StateEventType::RoomTopic, "")
			.await
			.unwrap();
		assert_eq!(current.event_id, soft.event_id);
		assert!(metadata.is_event_soft_failed(&soft.event_id).unwrap());
		assert!(!metadata.is_event_rejected(&soft.event_id).unwrap());
		let report = services
			.rooms
			.timeline
			.audit_state_associations(&room)
			.await
			.unwrap();
		assert_eq!(report.index_errors, 0);
		assert_eq!(report.malformed_entries, 0);
		assert_eq!(report.unauthorized, 0);
		// Only the soft-failed event itself is withheld, not what builds on it.
		assert_eq!(report.unverifiable, 1);
		assert!(report.unverifiable_samples.contains(&soft.event_id));
		assert_eq!(report.verified, report.total.saturating_sub(1));
	}

	/// Which events a rebuild takes the current state from, and that the result
	/// survives a restart and another rebuild.
	#[conduwuit_macros::async_test]
	async fn state_rebuild_follows_accepted_extremities() {
		use slipstream::events::StateEventType;

		use crate::rooms::pdu_metadata::RejectionCode;

		const TOPIC: (&str, Option<&str>) = ("m.room.topic", Some(""));

		#[derive(Clone, Copy, PartialEq)]
		enum Flag {
			Accepted,
			SoftFailed,
			Rejected,
		}
		use Flag::{Accepted, Rejected, SoftFailed};

		// Each event is a topic, or a message if its name starts with "m", and
		// follows the one at the given position or the joining of the room. All are
		// equally old, so a conflict would go to the last name in the alphabet.
		type History = &'static [(&'static str, Option<usize>, Flag)];
		let cases: [(&str, History, &str); 7] = [
			("soft-failed leaf", &[("a", None, Accepted), ("b", Some(0), SoftFailed)], "a"),
			(
				"soft-failed chain",
				&[("a", None, Accepted), ("b", Some(0), SoftFailed), ("c", Some(1), SoftFailed)],
				"a",
			),
			(
				"accepted after soft-failed",
				&[("a", None, Accepted), ("b", Some(0), SoftFailed), ("m", Some(1), Accepted)],
				"b",
			),
			("soft-failed branch", &[("a", None, Accepted), ("b", None, SoftFailed)], "a"),
			// Going back to the older topic would make it win over the newer one.
			(
				"soft-failed beside accepted",
				&[("z", None, Accepted), ("a", Some(0), Accepted), ("m", Some(0), SoftFailed)],
				"a",
			),
			(
				"rejected beside accepted",
				&[("z", None, Accepted), ("a", Some(0), Accepted), ("m", Some(0), Rejected)],
				"a",
			),
			(
				"accepted after rejected",
				&[("a", None, Accepted), ("b", Some(0), Rejected), ("m", Some(1), Accepted)],
				"a",
			),
		];

		for (case, history, expected) in cases {
			let room = room_id!("!room:test.conduwuit.local");
			let (guard, server, services) = setup_test_services_with("").await;
			let c = create();
			let alice =
				event("alice", ALICE, ("m.room.member", Some(ALICE)), JOIN, &[&c], Some(&c));
			let levels =
				event("first", ALICE, LEVELS, &power(ALICE, ""), &[&c, &alice], Some(&alice));
			let mut all = vec![c, alice, levels];
			for (name, parent, _) in history {
				let kind = if name.starts_with('m') { MESSAGE } else { TOPIC };
				let content = r#"{"body":"","topic":""}"#;
				let parent = &all[parent.map_or(2, |parent| parent.saturating_add(3))];
				let next =
					event(name, ALICE, kind, content, &[&all[0], &all[1], &all[2]], Some(parent));
				all.push(next);
			}
			store(&services, &all.iter().collect::<Vec<_>>(), None).await;
			let metadata = &services.rooms.pdu_metadata;
			for (event, (.., flag)) in all[3..].iter().zip(history) {
				match flag {
					| Accepted => {},
					| SoftFailed => metadata
						.mark_event_soft_failed(&event.event_id, SoftFailCode::Manual)
						.unwrap(),
					| Rejected => metadata
						.mark_event_rejected(
							&event.event_id,
							RejectionCode::AuthCheckFailed.tag(),
						)
						.unwrap(),
				}
			}
			let judged = verdicts(&services, &all);

			let mut services = services;
			let mut server = server;
			let mut results = Vec::new();
			for restarted in [false, true] {
				// After the restart, first read what was stored before it.
				for rebuild in [!restarted, true] {
					if rebuild {
						services.rooms.timeline.rebuild_state(&room).await.unwrap();
					}
					let topic = services
						.rooms
						.state_accessor
						.room_state_get(&room, &StateEventType::RoomTopic, "")
						.await
						.unwrap();
					assert_eq!(
						topic.event_id.as_str(),
						format!("${expected}:test.conduwuit.local"),
						"{case}"
					);
					assert_eq!(verdicts(&services, &all), judged, "{case}");
					let mut roots = vec![
						services
							.rooms
							.state
							.get_room_state_hamt(&room)
							.await
							.unwrap(),
					];
					for event in &all {
						roots.push(
							services
								.rooms
								.state_accessor
								.pdu_roothandle_after_event(&event.event_id)
								.await
								.unwrap(),
						);
					}
					results.push(roots);
				}

				if !restarted {
					drop(services);
					drop(server);
					(server, services) =
						crate::rooms::state::tests::reopen_test_services(guard.path(), "");
					continue;
				}

				// The audit replays the same state. It does not vouch for what comes
				// after a rejected event.
				let report = services
					.rooms
					.timeline
					.audit_state_associations(&room)
					.await
					.unwrap();
				assert_eq!(report.mismatched, 0, "{case}");
				for (event, (_, parent, flag)) in all[3..].iter().zip(history) {
					let after_rejected =
						parent.is_some_and(|parent| history[parent].2 == Rejected);
					let verified = *flag == Accepted && !after_rejected;
					let unsure = report.unverifiable_samples.contains(&event.event_id)
						|| report.unauthorized_samples.contains(&event.event_id);
					assert_eq!(unsure, !verified, "{case}: {}", event.event_id);
				}
			}
			assert!(results.iter().all(|roots| *roots == results[0]), "{case}");
			drop(server);
		}
	}

	/// Without an accepted event there is no state to take. The rebuild fails and
	/// keeps the state there was.
	#[conduwuit_macros::async_test]
	async fn state_rebuild_fails_without_an_accepted_extremity() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let c = &create();
		let message = &event("m", ALICE, MESSAGE, r#"{"body":""}"#, &[c], Some(c));
		store(&services, &[c, message], Some(c)).await;
		let before = services
			.rooms
			.state
			.get_room_state_hamt(&room)
			.await
			.unwrap();
		let metadata = &services.rooms.pdu_metadata;
		metadata.mark_event_rejected(&c.event_id, "test").unwrap();
		metadata
			.mark_event_soft_failed(&message.event_id, SoftFailCode::Manual)
			.unwrap();

		let error = services
			.rooms
			.timeline
			.rebuild_state(&room)
			.await
			.unwrap_err()
			.to_string();
		assert!(error.contains("no accepted forward extremity"), "{error}");
		assert!(
			before
				== services
					.rooms
					.state
					.get_room_state_hamt(&room)
					.await
					.unwrap()
		);
	}

	/// A rejected state event stays out of the state accepted descendants build.
	#[conduwuit_macros::async_test]
	async fn state_rebuild_excludes_rejected_state_from_accepted_descendant() {
		use slipstream::events::StateEventType;

		use crate::rooms::pdu_metadata::RejectionCode;

		let (guard, server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let topic = ("m.room.topic", Some(""));
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
		let bob = &event("bob", BOB, (member, Some(BOB)), JOIN, &[c, first, rules], Some(rules));
		let accepted = &event(
			"accepted_topic",
			ALICE,
			topic,
			r#"{"topic":"accepted"}"#,
			&[c, alice, first, rules],
			Some(bob),
		);
		let rejected = &event(
			"rejected_topic",
			BOB,
			topic,
			r#"{"topic":"rejected"}"#,
			&[c, first, rules, bob],
			Some(accepted),
		);
		let after = &event(
			"after_rejected",
			ALICE,
			MESSAGE,
			r#"{"body":"after"}"#,
			&[c, alice, first, rules],
			Some(rejected),
		);
		store(
			&services,
			&[c, alice, first, rules, bob, accepted, rejected, after],
			Some(first),
		)
		.await;
		let metadata = &services.rooms.pdu_metadata;
		metadata
			.mark_event_rejected(&rejected.event_id, RejectionCode::AuthCheckFailed.tag())
			.unwrap();

		services.rooms.timeline.rebuild_state(&room).await.unwrap();
		let current = services
			.rooms
			.state_accessor
			.room_state_get(&room, &StateEventType::RoomTopic, "")
			.await
			.unwrap();
		assert_eq!(current.event_id, accepted.event_id);
		assert!(metadata.is_event_rejected(&rejected.event_id).unwrap());
		let root = services
			.rooms
			.state
			.get_room_state_hamt(&room)
			.await
			.unwrap();
		let accepted_id = accepted.event_id.clone();
		let rejected_id = rejected.event_id.clone();
		drop(services);
		drop(server);
		let (_server, reopened) =
			crate::rooms::state::tests::reopen_test_services(guard.path(), "");
		let current = reopened
			.rooms
			.state_accessor
			.room_state_get(&room, &StateEventType::RoomTopic, "")
			.await
			.unwrap();
		assert_eq!(current.event_id, accepted_id);
		assert!(
			reopened
				.rooms
				.pdu_metadata
				.is_event_rejected(&rejected_id)
				.unwrap()
		);
		assert!(
			reopened
				.rooms
				.state
				.get_room_state_hamt(&room)
				.await
				.unwrap() == root
		);
	}

	/// A room whose every timeline event is soft-failed has no eligible extremity.
	#[conduwuit_macros::async_test]
	async fn state_rebuild_fails_when_every_event_is_soft_failed() {
		use crate::rooms::pdu_metadata::SoftFailCode;

		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		store(&services, &[c, alice], Some(c)).await;
		let metadata = &services.rooms.pdu_metadata;
		for event in [c, alice] {
			metadata
				.mark_event_soft_failed(&event.event_id, SoftFailCode::Manual)
				.unwrap();
		}

		let error = services
			.rooms
			.timeline
			.rebuild_state(&room)
			.await
			.unwrap_err()
			.to_string();
		assert!(error.contains("no accepted forward extremity"), "{error}");
	}

	/// A rebuild excludes an unauthorized event without a stored rejection,
	/// but not the valid events after it, and writes no verdict.
	#[conduwuit_macros::async_test]
	async fn state_rebuild_excludes_unauthorized_event_without_verdict() {
		use slipstream::events::StateEventType;

		let (guard, server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let topic = ("m.room.topic", Some(""));
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
		let bob = &event("bob", BOB, (member, Some(BOB)), JOIN, &[c, first, rules], Some(rules));
		let accepted = &event(
			"accepted_topic",
			ALICE,
			topic,
			r#"{"topic":"accepted"}"#,
			&[c, alice, first, rules],
			Some(bob),
		);
		let forged = &event(
			"forged_topic",
			BOB,
			topic,
			r#"{"topic":"forged"}"#,
			&[c, first, rules, bob],
			Some(accepted),
		);
		let after = &event(
			"after_forged",
			ALICE,
			topic,
			r#"{"topic":"after"}"#,
			&[c, alice, first, rules],
			Some(forged),
		);
		store(&services, &[c, alice, first, rules, bob, accepted, forged, after], Some(first))
			.await;
		let metadata = &services.rooms.pdu_metadata;
		for event in [forged, after] {
			assert!(!metadata.is_event_rejected(&event.event_id).unwrap());
			assert!(!metadata.is_event_soft_failed(&event.event_id).unwrap());
		}

		let mut roots = Vec::new();
		for _ in 0..2 {
			services.rooms.timeline.rebuild_state(&room).await.unwrap();
			let current = services
				.rooms
				.state_accessor
				.room_state_get(&room, &StateEventType::RoomTopic, "")
				.await
				.unwrap();
			assert_eq!(current.event_id, after.event_id);
			for event in [forged, after] {
				assert!(!metadata.is_event_rejected(&event.event_id).unwrap());
				assert!(!metadata.is_event_soft_failed(&event.event_id).unwrap());
			}
			roots.push(
				services
					.rooms
					.state
					.get_room_state_hamt(&room)
					.await
					.unwrap(),
			);
		}
		assert!(roots.iter().all(|root| *root == roots[0]));

		drop(services);
		drop(server);
		let (_server, reopened) =
			crate::rooms::state::tests::reopen_test_services(guard.path(), "");
		let current = reopened
			.rooms
			.state_accessor
			.room_state_get(&room, &StateEventType::RoomTopic, "")
			.await
			.unwrap();
		assert_eq!(current.event_id, after.event_id);
		assert!(
			reopened
				.rooms
				.state
				.get_room_state_hamt(&room)
				.await
				.unwrap() == roots[0]
		);

		// The audit is stricter, and does not vouch for what follows.
		let report = reopened
			.rooms
			.timeline
			.audit_state_associations(&room)
			.await
			.unwrap();
		assert_eq!(report.unauthorized_samples, vec![forged.event_id.clone()]);
		assert_eq!(report.unverifiable_samples, vec![after.event_id.clone()]);
	}

	/// One bad event must not freeze the room: valid events after a rejected or
	/// unauthorized one still count, and events behind a gap are not denied.
	#[conduwuit_macros::async_test]
	async fn state_rebuild_judges_events_after_a_bad_one_by_themselves() {
		use slipstream::events::StateEventType;

		use crate::rooms::pdu_metadata::RejectionCode;

		for case in ["unauthorized", "rejected", "gap"] {
			let (_guard, _server, services) = setup_test_services_with("").await;
			let room = room_id!("!room:test.conduwuit.local");
			let member = "m.room.member";
			let topic = ("m.room.topic", Some(""));
			let c = &create();
			let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
			let first =
				&event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
			let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
			let bob =
				&event("bob", BOB, (member, Some(BOB)), JOIN, &[c, first, rules], Some(rules));
			// Bob gives himself power, and then uses it.
			let grab = &event("grab", BOB, LEVELS, &power(BOB, ""), &[c, first, bob], Some(bob));
			let forged = &event(
				"forged",
				BOB,
				topic,
				r#"{"topic":"forged"}"#,
				&[c, grab, bob],
				Some(grab),
			);
			let valid = &event(
				"valid",
				ALICE,
				topic,
				r#"{"topic":"valid"}"#,
				&[c, alice, first],
				Some(forged),
			);
			let tip = &event("tip", BOB, LEVELS, &power(BOB, ""), &[c, first, bob], Some(valid));
			let all = [c, alice, first, rules, bob, grab, forged, valid, tip];
			let stored: Vec<&PduEvent> = match case {
				// The body of `bob` was never received.
				| "gap" => vec![c, alice, first, rules, valid],
				| _ => all.to_vec(),
			};
			store(&services, &stored, Some(first)).await;
			let metadata = &services.rooms.pdu_metadata;
			if case == "rejected" {
				for event in [grab, forged, tip] {
					metadata
						.mark_event_rejected(
							&event.event_id,
							RejectionCode::AuthCheckFailed.tag(),
						)
						.unwrap();
				}
			}
			let owned: Vec<PduEvent> = stored.iter().map(|event| (*event).clone()).collect();
			let judged = verdicts(&services, &owned);

			let mut roots = Vec::new();
			for _ in 0..2 {
				services.rooms.timeline.rebuild_state(&room).await.unwrap();
				let state = &services.rooms.state_accessor;
				if case == "gap" {
					assert!(
						services
							.rooms
							.state
							.is_state_association_unverified(&valid.event_id)
					);
					assert!(
						!services
							.rooms
							.state
							.is_state_association_quarantined(&valid.event_id)
					);
					// The live tip depends on a gap, so no current state is published.
					state
						.room_state_get(&room, &StateEventType::RoomTopic, "")
						.await
						.err()
						.unwrap();
				} else {
					let current = state
						.room_state_get(&room, &StateEventType::RoomTopic, "")
						.await
						.unwrap();
					assert_eq!(current.event_id, valid.event_id, "{case}");
					let levels = state
						.room_state_get(&room, &StateEventType::RoomPowerLevels, "")
						.await
						.unwrap();
					assert_eq!(levels.event_id, first.event_id, "{case}");
				}
				assert_eq!(verdicts(&services, &owned), judged, "{case}");
				roots.push(crate::rooms::state::root_handle_to_bytes(
					&services
						.rooms
						.state
						.get_room_state_hamt(&room)
						.await
						.unwrap(),
				));
			}
			assert_eq!(roots[0], roots[1], "{case}");
		}
	}

	/// A gap-dependent event stays unverified across rebuilds and restart, its
	/// root cannot authorize visibility, an independent verified branch is not
	/// contaminated, and replaying after the missing history arrives recovers
	/// verified status.
	#[conduwuit_macros::async_test]
	async fn state_rebuild_marks_gap_history_unverified_until_recovered() {
		let (guard, server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let topic = ("m.room.topic", Some(""));
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
		let bob = &event("bob", BOB, (member, Some(BOB)), JOIN, &[c, first, rules], Some(rules));
		let accepted = &event(
			"accepted_topic",
			ALICE,
			topic,
			r#"{"topic":"accepted"}"#,
			&[c, alice, first, rules],
			Some(bob),
		);
		let missing = &event(
			"missing",
			ALICE,
			MESSAGE,
			r#"{"body":"missing"}"#,
			&[c, alice, first, rules],
			Some(accepted),
		);
		let sibling = &event(
			"sibling",
			ALICE,
			MESSAGE,
			r#"{"body":"sibling"}"#,
			&[c, alice, first, rules],
			Some(accepted),
		);
		let gapped = &event(
			"gapped_topic",
			ALICE,
			topic,
			r#"{"topic":"gapped"}"#,
			&[c, alice, first, rules],
			Some(missing),
		);
		store(&services, &[c, alice, first, rules, bob, accepted, sibling, gapped], None).await;
		let current = ids(&services, &[c, alice, first, rules, bob]).await;
		let (root, nodes) = services
			.rooms
			.event_handler
			.state_map_to_root_handle(&room, &current)
			.await
			.unwrap();
		services
			.rooms
			.state
			.set_room_state_hamt_with_nodes(&room, &root, &nodes)
			.await
			.unwrap();
		let initial_root = services
			.rooms
			.state
			.get_room_state_hamt(&room)
			.await
			.unwrap();
		let alice_user = slipstream::OwnedUserId::parse(ALICE).unwrap();

		services.rooms.timeline.rebuild_state(&room).await.unwrap();
		let state = &services.rooms.state;
		assert!(state.is_state_association_unverified(&gapped.event_id));
		assert!(!state.is_state_association_quarantined(&gapped.event_id));
		// The earlier state still serves as current state, so the room works.
		assert!(state.is_room_state_provisional(&room));
		state.ensure_room_state_rebuilt(&room).await.unwrap();
		assert!(!state.is_state_association_unverified(&sibling.event_id));
		assert!(!state.is_state_association_quarantined(&sibling.event_id));
		services
			.rooms
			.state_accessor
			.pdu_roothandle_after_event(&gapped.event_id)
			.await
			.err()
			.unwrap();
		services
			.rooms
			.state_accessor
			.pdu_roothandle_after_event(&sibling.event_id)
			.await
			.ok()
			.unwrap();
		assert_eq!(
			crate::rooms::state::root_handle_to_bytes(
				&services
					.rooms
					.state
					.get_room_state_hamt(&room)
					.await
					.unwrap()
			),
			crate::rooms::state::root_handle_to_bytes(&initial_root)
		);

		// State which is built on provisional state is no better known.
		services
			.rooms
			.state
			.set_room_state_hamt_with_nodes(&room, &root, &nodes)
			.await
			.unwrap();
		assert!(state.is_room_state_provisional(&room));

		// Repeated rebuild and restart preserve the unverified status.
		services.rooms.timeline.rebuild_state(&room).await.unwrap();
		assert!(state.is_state_association_unverified(&gapped.event_id));
		drop(services);
		drop(server);
		let (_server, reopened) =
			crate::rooms::state::tests::reopen_test_services(guard.path(), "");
		assert!(
			reopened
				.rooms
				.state
				.is_state_association_unverified(&gapped.event_id)
		);
		assert!(reopened.rooms.state.is_room_state_provisional(&room));

		// The sender keeps their own event. Nobody else gets it on the strength of
		// state which is not known.
		assert!(
			reopened
				.rooms
				.state_accessor
				.user_can_see_event(&alice_user, &room, &gapped.event_id)
				.await
		);
		let bob_user = slipstream::OwnedUserId::parse(BOB).unwrap();
		reopened
			.rooms
			.state_cache
			.mark_as_joined(&bob_user, &room)
			.await;
		assert!(
			!reopened
				.rooms
				.state_accessor
				.user_can_see_event(&bob_user, &room, &gapped.event_id)
				.await,
			"provisional state does not tell whether they were still joined"
		);
		let stranger = slipstream::OwnedUserId::parse("@eve:elsewhere.conduwuit.local").unwrap();
		assert!(
			!reopened
				.rooms
				.state_accessor
				.user_can_see_event(&stranger, &room, &gapped.event_id)
				.await
		);
		assert!(
			!reopened
				.rooms
				.state_accessor
				.server_can_see_event(
					stranger.server_name().clone(),
					room.clone(),
					gapped.event_id.clone(),
				)
				.await
		);

		// A new event after it has to have its state recovered, without an error.
		let next = &event(
			"next",
			ALICE,
			MESSAGE,
			r#"{"body":"next"}"#,
			&[c, alice, first, rules],
			Some(gapped),
		);
		let handler = &reopened.rooms.event_handler;
		let (_, has_state) = handler.state_after(&room, gapped).await.unwrap();
		assert!(!has_state, "an unverified event has no state on record");
		assert!(
			handler
				.reusable_predecessor_root_handle(&room, next)
				.await
				.unwrap()
				.is_none()
		);
		assert!(
			handler
				.state_at_incoming_degree_one(next, &room)
				.await
				.unwrap()
				.is_none()
		);

		// Supplying the missing predecessor recovers verified replay.
		reopened
			.rooms
			.timeline
			.force_insert_pdu(
				&room,
				&missing.event_id,
				missing,
				&missing.to_canonical_object(),
				false,
			)
			.await
			.unwrap();
		reopened.rooms.timeline.rebuild_state(&room).await.unwrap();
		let state = &reopened.rooms.state;
		assert!(!state.is_state_association_unverified(&gapped.event_id));
		assert!(!state.is_state_association_quarantined(&gapped.event_id));
		assert!(state.is_state_association_verified(&gapped.event_id));
		assert!(!state.is_room_state_provisional(&room));
		reopened
			.rooms
			.state_accessor
			.pdu_roothandle_after_event(&gapped.event_id)
			.await
			.ok()
			.unwrap();
		assert!(
			reopened
				.rooms
				.state_accessor
				.user_can_see_event(&alice_user, &room, &gapped.event_id)
				.await
		);
		assert!(
			reopened
				.rooms
				.state_accessor
				.user_can_see_event(&bob_user, &room, &gapped.event_id)
				.await,
			"a member sees it once the state is known"
		);
		assert_ne!(
			crate::rooms::state::root_handle_to_bytes(
				&reopened
					.rooms
					.state
					.get_room_state_hamt(&room)
					.await
					.unwrap()
			),
			crate::rooms::state::root_handle_to_bytes(&initial_root)
		);
	}

	/// Replaces the stored forward extremities, as an import would.
	async fn put_extremities(services: &Services, events: &[&PduEvent]) {
		let room = room_id!("!room:test.conduwuit.local");
		let leaves = &services.db["roomid_pduleaves"];
		for old in services
			.rooms
			.state
			.try_get_forward_extremities(&room)
			.await
			.unwrap()
		{
			leaves.del((&*room, &*old));
		}
		for event in events {
			leaves.put_raw((&*room, &*event.event_id), &event.event_id);
		}
	}

	/// The stored forward extremities tell where the room is at. A fragment of
	/// history which is not connected to them must not block it, while one of them
	/// without a known history must.
	#[conduwuit_macros::async_test]
	async fn state_rebuild_goes_by_the_stored_extremities() {
		use crate::rooms::timeline::StateRebuildStatus::{Completed, Incomplete};

		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let topic = ("m.room.topic", Some(""));
		let c = &create();
		let alice = &event("alice", ALICE, ("m.room.member", Some(ALICE)), JOIN, &[c], Some(c));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let auth = &[c, alice, first];
		let missing = &event("missing", ALICE, MESSAGE, "{}", auth, Some(first));
		let fragment =
			&event("fragment", ALICE, topic, r#"{"topic":"old"}"#, auth, Some(missing));
		let rules = &event("rules", ALICE, RULES, PUBLIC, auth, Some(first));
		let branch = &event("branch", ALICE, topic, r#"{"topic":"new"}"#, auth, Some(first));
		store(&services, &[c, alice, first, fragment, rules, branch], None).await;

		for (case, stored, status) in [
			("nothing to go by", vec![], Incomplete),
			("a fragment beside it", vec![rules], Completed),
			("out of date", vec![first], Completed),
			("a gap before it", vec![rules, fragment], Incomplete),
			("not in the timeline", vec![rules, missing], Incomplete),
		] {
			put_extremities(&services, &stored).await;
			let state = &services.rooms.state;
			services.db["roomid_roothandle"].remove(&*room);
			let report = services
				.rooms
				.timeline
				.rebuild_state_report(&room)
				.await
				.unwrap();
			if status == Completed {
				assert_eq!(report.status, Completed, "{case}");
				state.ensure_room_state_rebuilt(&room).await.unwrap();
				// The other branch is known, so it takes part.
				let current = services
					.rooms
					.state_accessor
					.room_state_get(&room, &"m.room.topic".into(), "")
					.await
					.unwrap();
				assert_eq!(current.event_id, branch.event_id, "{case}");
			} else {
				assert_ne!(report.status, Completed, "{case}");
			}
			assert!(state.is_state_association_unverified(&fragment.event_id), "{case}");
		}
	}

	/// Resolution cannot do without the auth chains of what it merges. A missing one
	/// makes the merge unverified, rather than the rebuild fail.
	#[conduwuit_macros::async_test]
	async fn state_rebuild_survives_a_merge_without_its_auth_chain() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let topic = ("m.room.topic", Some(""));
		let c = &create();
		let alice = &event("alice", ALICE, ("m.room.member", Some(ALICE)), JOIN, &[c], Some(c));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let auth = [c, alice, first];
		let ids = [c.event_id.as_str(), alice.event_id.as_str(), first.event_id.as_str()];
		// Both branches have this in their state.
		let rules =
			&with_auth_events(&event("rules", ALICE, RULES, PUBLIC, &auth, Some(first)), &[
				ids[0],
				ids[1],
				ids[2],
				"$missing:remote.conduwuit.local",
			]);
		let one = &event("one", ALICE, topic, r#"{"topic":"one"}"#, &auth, Some(rules));
		let two = &event("two", ALICE, topic, r#"{"topic":"two"}"#, &auth, Some(rules));
		let merge = &merge_event(
			&event("merge", ALICE, MESSAGE, "{}", &auth, Some(one)),
			&[one, two],
			&ids,
		);
		store(&services, &[c, alice, first, rules, one, two, merge], None).await;

		services
			.rooms
			.timeline
			.rebuild_state_report(&room)
			.await
			.expect("missing history must not fail the rebuild");
		let state = &services.rooms.state;
		for event in [one, two] {
			assert!(state.is_state_association_verified(&event.event_id));
		}
		assert!(state.is_state_association_unverified(&merge.event_id));
	}

	/// Only a state which can be read and is of this room can be kept as
	/// provisional.
	#[conduwuit_macros::async_test]
	async fn state_rebuild_keeps_only_a_usable_root_of_the_room() {
		use crate::rooms::timeline::StateRebuildStatus::{Incomplete, ProvisionallyRecovered};

		let c = &create();
		let alice = &event("alice", ALICE, ("m.room.member", Some(ALICE)), JOIN, &[c], Some(c));
		let other = &event(
			"other",
			ALICE,
			("m.room.create", Some("")),
			&format!(r#"{{"creator":"{ALICE}","room_version":"6"}}"#),
			&[],
			None,
		);
		let gapped = &event("gapped", ALICE, MESSAGE, "{}", &[c, alice], None);
		for (case, entries, status) in [
			("usable", vec![c, alice], ProvisionallyRecovered),
			("no create event", vec![alice], Incomplete),
			("another create event", vec![other, alice], Incomplete),
			("nodes missing", vec![], Incomplete),
		] {
			let (_guard, _server, services) = setup_test_services_with("").await;
			let room = room_id!("!room:test.conduwuit.local");
			store(&services, &[c, alice, gapped], None).await;
			let state = &services.rooms.state;
			if case == "nodes missing" {
				let root = rezzy::hamt::RootHandle {
					codec_version: rezzy::hamt::HAMT_CODEC_VERSION,
					routing_version: rezzy::hamt::HAMT_ROUTING_VERSION,
					routing_params: [0; 4],
					structural_hash: [7; 32],
					state_group_id: [7; 32],
				};
				state
					.set_room_state_hamt_with_nodes(&room, &root, &[])
					.await
					.unwrap();
			} else {
				let map = ids(&services, &entries).await;
				let (root, nodes) = services
					.rooms
					.event_handler
					.state_map_to_root_handle(&room, &map)
					.await
					.unwrap();
				state
					.set_room_state_hamt_with_nodes(&room, &root, &nodes)
					.await
					.unwrap();
			}
			let report = services
				.rooms
				.timeline
				.rebuild_state_report(&room)
				.await
				.unwrap();
			assert_eq!(report.status, status, "{case}");
			assert_eq!(
				state.is_room_state_provisional(&room),
				status == ProvisionallyRecovered,
				"{case}"
			);
		}
	}

	/// A room whose timeline cannot rebuild verified current state can still
	/// recover its legacy current state as provisional state, never as history.
	#[conduwuit_macros::async_test]
	async fn state_rebuild_recovers_legacy_current_state_as_provisional() {
		use crate::rooms::timeline::StateRebuildStatus::{Incomplete, ProvisionallyRecovered};

		let c = &create();
		let alice = &event("alice", ALICE, ("m.room.member", Some(ALICE)), JOIN, &[c], Some(c));
		let other = &event(
			"other",
			ALICE,
			("m.room.create", Some("")),
			&format!(r#"{{"creator":"{ALICE}","room_version":"6"}}"#),
			&[],
			None,
		);
		let gapped = &event("gapped", ALICE, MESSAGE, "{}", &[c, alice], None);
		for (case, status) in [
			("usable", ProvisionallyRecovered),
			("soft-failed state event", ProvisionallyRecovered),
			("no legacy state", Incomplete),
			("no create event", Incomplete),
			("another create event", Incomplete),
			("wrong state key", Incomplete),
			("wrong event type", Incomplete),
			("foreign room event", Incomplete),
			("rejected state event", Incomplete),
			("missing state event body", Incomplete),
			("malformed state event body", Incomplete),
			("malformed state diff", Incomplete),
			("cyclic state diff", Incomplete),
			("unresolvable short IDs", Incomplete),
		] {
			let (_guard, _server, services) = setup_test_services_with("").await;
			let room = room_id!("!room:test.conduwuit.local");
			store(&services, &[c, alice, gapped], None).await;
			let diffs = services.db.deprecated("shortstatehash_statediff").unwrap();
			match case {
				| "usable" => {
					let value = legacy_statediff(&services, 0, &[c, alice], &[]).await;
					diffs.insert(&7_u64.to_be_bytes(), &value);
					put_legacy_room_state(&services, &room, 7).await;
				},
				| "soft-failed state event" => {
					use crate::rooms::pdu_metadata::SoftFailCode;

					let soft = event(
						"soft_topic",
						ALICE,
						("m.room.topic", Some("")),
						r#"{"topic":"soft"}"#,
						&[c, alice],
						Some(alice),
					);
					let body = codec::to_string(&soft.to_canonical_object());
					write_event_body(&services, &room, &soft, body.as_bytes());
					services
						.rooms
						.pdu_metadata
						.mark_event_soft_failed(&soft.event_id, SoftFailCode::Manual)
						.unwrap();
					let mut value = 0_u64.to_be_bytes().to_vec();
					append_legacy_entry(&services, &mut value, c).await;
					append_legacy_entry(&services, &mut value, alice).await;
					append_legacy_entry(&services, &mut value, &soft).await;
					diffs.insert(&7_u64.to_be_bytes(), &value);
					put_legacy_room_state(&services, &room, 7).await;
				},
				| "no legacy state" => {},
				| "no create event" => {
					let value = legacy_statediff(&services, 0, &[alice], &[]).await;
					diffs.insert(&7_u64.to_be_bytes(), &value);
					put_legacy_room_state(&services, &room, 7).await;
				},
				| "another create event" => {
					let value = legacy_statediff(&services, 0, &[other, alice], &[]).await;
					diffs.insert(&7_u64.to_be_bytes(), &value);
					put_legacy_room_state(&services, &room, 7).await;
				},
				| "wrong state key" => {
					let mut value = 0_u64.to_be_bytes().to_vec();
					append_legacy_entry(&services, &mut value, c).await;
					append_legacy_entry(&services, &mut value, alice).await;
					append_legacy_key(
						&services,
						&mut value,
						"m.room.member",
						"",
						&alice.event_id,
					)
					.await;
					diffs.insert(&7_u64.to_be_bytes(), &value);
					put_legacy_room_state(&services, &room, 7).await;
				},
				| "wrong event type" => {
					let mut value = 0_u64.to_be_bytes().to_vec();
					append_legacy_entry(&services, &mut value, c).await;
					append_legacy_entry(&services, &mut value, alice).await;
					append_legacy_key(
						&services,
						&mut value,
						"m.room.topic",
						ALICE,
						&alice.event_id,
					)
					.await;
					diffs.insert(&7_u64.to_be_bytes(), &value);
					put_legacy_room_state(&services, &room, 7).await;
				},
				| "foreign room event" => {
					let foreign_room = room_id!("!foreign:test.conduwuit.local");
					let template = event(
						"foreign_topic",
						ALICE,
						("m.room.topic", Some("")),
						r#"{"topic":"foreign"}"#,
						&[c, alice],
						Some(alice),
					);
					let mut json = template.to_canonical_object();
					json.insert(
						"room_id".to_owned(),
						codec::from_str(&format!("\"{foreign_room}\"")).unwrap(),
					);
					let foreign =
						PduEvent::from_id_val(&template.event_id, json, Some(&foreign_room))
							.unwrap();
					let body = codec::to_string(&foreign.to_canonical_object());
					write_event_body(&services, &room, &foreign, body.as_bytes());
					let mut value = 0_u64.to_be_bytes().to_vec();
					append_legacy_entry(&services, &mut value, c).await;
					append_legacy_entry(&services, &mut value, alice).await;
					append_legacy_key(
						&services,
						&mut value,
						"m.room.topic",
						"",
						&foreign.event_id,
					)
					.await;
					diffs.insert(&7_u64.to_be_bytes(), &value);
					put_legacy_room_state(&services, &room, 7).await;
				},
				| "rejected state event" => {
					let rejected = event(
						"rejected_topic",
						ALICE,
						("m.room.topic", Some("")),
						r#"{"topic":"rejected"}"#,
						&[c, alice],
						Some(alice),
					);
					let body = codec::to_string(&rejected.to_canonical_object());
					write_event_body(&services, &room, &rejected, body.as_bytes());
					services
						.rooms
						.pdu_metadata
						.mark_event_rejected(&rejected.event_id, "test")
						.unwrap();
					let mut value = 0_u64.to_be_bytes().to_vec();
					append_legacy_entry(&services, &mut value, c).await;
					append_legacy_entry(&services, &mut value, alice).await;
					append_legacy_entry(&services, &mut value, &rejected).await;
					diffs.insert(&7_u64.to_be_bytes(), &value);
					put_legacy_room_state(&services, &room, 7).await;
				},
				| "missing state event body" => {
					let ghost = EventId::parse("$ghost-legacy:test.conduwuit.local").unwrap();
					let mut value = 0_u64.to_be_bytes().to_vec();
					append_legacy_entry(&services, &mut value, c).await;
					append_legacy_entry(&services, &mut value, alice).await;
					append_legacy_key(&services, &mut value, "m.room.topic", "", &ghost).await;
					diffs.insert(&7_u64.to_be_bytes(), &value);
					put_legacy_room_state(&services, &room, 7).await;
				},
				| "malformed state event body" => {
					let malformed = event(
						"malformed_topic",
						ALICE,
						("m.room.topic", Some("")),
						r#"{"topic":"malformed"}"#,
						&[c, alice],
						Some(alice),
					);
					write_event_body(&services, &room, &malformed, b"not json");
					let mut value = 0_u64.to_be_bytes().to_vec();
					append_legacy_entry(&services, &mut value, c).await;
					append_legacy_entry(&services, &mut value, alice).await;
					append_legacy_entry(&services, &mut value, &malformed).await;
					diffs.insert(&7_u64.to_be_bytes(), &value);
					put_legacy_room_state(&services, &room, 7).await;
				},
				| "malformed state diff" => {
					diffs.insert(&7_u64.to_be_bytes(), [0_u8; 12].as_slice());
					put_legacy_room_state(&services, &room, 7).await;
				},
				| "cyclic state diff" => {
					let value = legacy_statediff(&services, 7, &[c, alice], &[]).await;
					diffs.insert(&7_u64.to_be_bytes(), &value);
					put_legacy_room_state(&services, &room, 7).await;
				},
				| "unresolvable short IDs" => {
					let mut value = 0_u64.to_be_bytes().to_vec();
					value.extend_from_slice(&999_999_u64.to_be_bytes());
					value.extend_from_slice(&888_888_u64.to_be_bytes());
					diffs.insert(&7_u64.to_be_bytes(), &value);
					put_legacy_room_state(&services, &room, 7).await;
				},
				| _ => unreachable!(),
			}

			let report = services
				.rooms
				.timeline
				.rebuild_state_report(&room)
				.await
				.unwrap();
			assert_eq!(report.status, status, "{case}");
			let state = &services.rooms.state;
			assert_eq!(
				state.is_room_state_provisional(&room),
				status == ProvisionallyRecovered,
				"{case}"
			);
			if status == ProvisionallyRecovered {
				state.ensure_room_state_rebuilt(&room).await.unwrap();
				let member = services
					.rooms
					.state_accessor
					.room_state_get(&room, &"m.room.member".into(), ALICE)
					.await
					.unwrap();
				assert_eq!(member.event_id, alice.event_id, "{case}");
				assert!(state.is_state_association_unverified(&gapped.event_id), "{case}");
				if case == "usable" {
					let expected = ids(&services, &[c, alice]).await;
					let (expected_root, _nodes) = services
						.rooms
						.event_handler
						.state_map_to_root_handle(&room, &expected)
						.await
						.unwrap();
					let recovered = state.get_room_state_hamt(&room).await.unwrap();
					assert_eq!(
						recovered.structural_hash, expected_root.structural_hash,
						"{case}"
					);
					assert_eq!(recovered.state_group_id, expected_root.state_group_id, "{case}");
				}
			} else {
				assert!(state.ensure_room_state_rebuilt(&room).await.is_err(), "{case}");
			}
		}
	}

	/// In a room with provisional state, a member gets history only for a stay which
	/// is verified at both ends.
	#[conduwuit_macros::async_test]
	async fn verified_memberships_give_access_despite_provisional_state() {
		let member = "m.room.member";
		for named in [true, false] {
			let (_guard, _server, services) = setup_test_services_with("").await;
			let room = room_id!("!room:test.conduwuit.local");
			let c = &create();
			let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
			let first =
				&event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
			let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
			let bob =
				&event("bob", BOB, (member, Some(BOB)), JOIN, &[c, first, rules], Some(rules));
			let auth = &[c, alice, first];
			let missing = &event("missing", ALICE, MESSAGE, "{}", auth, Some(bob));
			let gapped = &event("gapped", ALICE, MESSAGE, "{}", auth, Some(missing));
			let one = &event("one", ALICE, MESSAGE, "{}", auth, Some(bob));
			let two = &event("two", ALICE, MESSAGE, "{}", auth, Some(one));
			let three = &event("three", ALICE, MESSAGE, "{}", auth, Some(two));
			let renamed = &event(
				"renamed",
				BOB,
				(member, Some(BOB)),
				r#"{"membership":"join","displayname":"Bob"}"#,
				&[c, first, rules, bob],
				Some(three),
			);
			let mut events = vec![c, alice, first, rules, bob, gapped, one, two, three];
			if named {
				events.push(renamed);
			}
			store(&services, &events, None).await;
			let last = if named { renamed } else { bob };
			let current = ids(&services, &[c, alice, first, rules, last]).await;
			let (root, nodes) = services
				.rooms
				.event_handler
				.state_map_to_root_handle(&room, &current)
				.await
				.unwrap();
			let state = &services.rooms.state;
			state
				.set_room_state_hamt_with_nodes(&room, &root, &nodes)
				.await
				.unwrap();
			services.rooms.timeline.rebuild_state(&room).await.unwrap();
			assert!(state.is_room_state_provisional(&room));
			let bob_user = slipstream::OwnedUserId::parse(BOB).unwrap();
			services
				.rooms
				.state_cache
				.mark_as_joined(&bob_user, &room)
				.await;
			assert_eq!(
				services
					.rooms
					.state_accessor
					.user_can_see_event(&bob_user, &room, &gapped.event_id)
					.await,
				named
			);
		}
	}

	/// Provisional state may be out of date, and still have a user joined who has
	/// verifiably left. What they missed must not be shown to them, unlike what was
	/// sent while they were in the room.
	#[conduwuit_macros::async_test]
	async fn outdated_provisional_membership_gives_no_later_history() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let auth = &[c, alice, first];
		let rules = &event("rules", ALICE, RULES, PUBLIC, auth, Some(first));
		let shared = &event(
			"shared",
			ALICE,
			VISIBILITY,
			r#"{"history_visibility":"shared"}"#,
			auth,
			Some(rules),
		);
		let bob = &event("bob", BOB, (member, Some(BOB)), JOIN, &[c, first, rules], Some(shared));
		let during = &event("during", ALICE, MESSAGE, "{}", auth, Some(bob));
		let left = &event(
			"left",
			BOB,
			(member, Some(BOB)),
			r#"{"membership":"leave"}"#,
			&[c, first, bob],
			Some(during),
		);
		let later = &event("later", ALICE, MESSAGE, "{}", auth, Some(left));
		let missing = &event("missing", ALICE, MESSAGE, "{}", auth, Some(later));
		let gapped = &event("gapped", ALICE, MESSAGE, "{}", auth, Some(missing));
		let all = [c, alice, first, rules, shared, bob, during, left, later, gapped];
		store(&services, &all, None).await;
		let outdated = ids(&services, &[c, alice, first, rules, shared, bob]).await;
		let (root, nodes) = services
			.rooms
			.event_handler
			.state_map_to_root_handle(&room, &outdated)
			.await
			.unwrap();
		let state = &services.rooms.state;
		state
			.set_room_state_hamt_with_nodes(&room, &root, &nodes)
			.await
			.unwrap();
		services.rooms.timeline.rebuild_state(&room).await.unwrap();
		assert!(state.is_room_state_provisional(&room));
		assert!(state.is_state_association_verified(&later.event_id));
		let bob_user = slipstream::OwnedUserId::parse(BOB).unwrap();
		services
			.rooms
			.state_cache
			.mark_as_joined(&bob_user, &room)
			.await;

		for (event, visible) in [(first, true), (during, true), (later, false), (gapped, false)] {
			assert_eq!(
				services
					.rooms
					.state_accessor
					.user_can_see_event(&bob_user, &room, &event.event_id)
					.await,
				visible,
				"{}",
				event.event_id
			);
		}
	}

	/// A room with provisional state goes on working, but what is sent in it must
	/// not turn that state into history.
	#[conduwuit_macros::async_test]
	async fn events_sent_on_provisional_state_are_unverified() {
		use conduwuit::matrix::pdu::{PduBuilder, RawJson};

		for provisional in [false, true] {
			let (_guard, _server, services) = setup_test_services_with("").await;
			let room = room_id!("!room:test.conduwuit.local");
			let c = &create();
			let alice =
				&event("alice", ALICE, ("m.room.member", Some(ALICE)), JOIN, &[c], Some(c));
			let first =
				&event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
			let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
			let bob = &event(
				"bob",
				BOB,
				("m.room.member", Some(BOB)),
				JOIN,
				&[c, first, rules],
				Some(rules),
			);
			let old = &event("old", ALICE, MESSAGE, "{}", &[c, alice, first], Some(bob));
			store(&services, &[c, alice, first, rules, bob, old], None).await;
			let current = ids(&services, &[c, alice, first, rules, bob]).await;
			let bob_user = slipstream::OwnedUserId::parse(BOB).unwrap();
			services
				.rooms
				.state_cache
				.mark_as_joined(&bob_user, &room)
				.await;
			let (root, nodes) = services
				.rooms
				.event_handler
				.state_map_to_root_handle(&room, &current)
				.await
				.unwrap();
			let state = &services.rooms.state;
			state
				.set_room_state_hamt_with_nodes(&room, &root, &nodes)
				.await
				.unwrap();
			let lock = state.mutex.lock(&room).await;
			state
				.set_forward_extremities(
					&room,
					std::iter::once(old.event_id.clone()),
					None,
					&lock,
				)
				.await
				.unwrap();
			if provisional {
				let last = services
					.rooms
					.timeline
					.last_timeline_count(&room)
					.await
					.unwrap();
				state
					.mark_room_state_provisional(&room, &root, last, old.depth)
					.unwrap();
				// What is not known to be verified must not fail later events.
				let handler = &services.rooms.event_handler;
				assert!(!handler.state_after(&room, first).await.unwrap().1);
			}
			let accessor = &services.rooms.state_accessor;
			assert_eq!(
				accessor
					.user_can_see_event(&bob_user, &room, &old.event_id)
					.await,
				!provisional,
				"provisional state must not open up history"
			);

			let alice_user = slipstream::OwnedUserId::parse(ALICE).unwrap();
			let content =
				|json: &str| RawJson::from_value(&slipstream::json::Value::parse(json).unwrap());
			for builder in [
				PduBuilder {
					event_type: "m.room.message".into(),
					content: content(r#"{"msgtype":"m.text","body":"hello"}"#),
					..PduBuilder::default()
				},
				PduBuilder {
					event_type: "m.room.topic".into(),
					state_key: Some(String::new().into()),
					content: content(r#"{"topic":"new"}"#),
					..PduBuilder::default()
				},
			] {
				let sent = Box::pin(services.rooms.timeline.build_and_append_pdu(
					builder,
					&alice_user,
					Some(&room),
					&lock,
				))
				.await
				.unwrap();
				assert_eq!(state.is_state_association_unverified(&sent), provisional);
				assert!(
					accessor.user_can_see_event(&bob_user, &room, &sent).await,
					"members see what is sent from now on"
				);
				assert_eq!(
					services
						.rooms
						.state_accessor
						.pdu_roothandle_after_event(&sent)
						.await
						.is_err(),
					provisional
				);
			}
			assert_eq!(state.is_room_state_provisional(&room), provisional);
			let topic = services
				.rooms
				.state_accessor
				.room_state_get(&room, &"m.room.topic".into(), "")
				.await
				.unwrap();
			assert_eq!(topic.sender, alice_user);
		}
	}

	/// Rejection and provenance are independent: a rejected or soft-failed event
	/// behind a gap has no known state either, and must not be given that of an
	/// unrelated event. The branch without a gap is not affected by it.
	#[conduwuit_macros::async_test]
	async fn state_rebuild_gives_flagged_events_behind_a_gap_no_state() {
		use slipstream::events::StateEventType;

		use crate::rooms::{
			pdu_metadata::{RejectionCode, SoftFailCode},
			timeline::StateRebuildStatus,
		};

		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
		let missing = &event("missing", ALICE, MESSAGE, "{}", &[c, alice, first], Some(first));
		let rejected =
			&event("rejected", ALICE, MESSAGE, "{}", &[c, alice, first], Some(missing));
		let soft = &event("soft", ALICE, MESSAGE, "{}", &[c, alice, first], Some(missing));
		store(&services, &[c, alice, first, rules, rejected, soft], Some(first)).await;
		let metadata = &services.rooms.pdu_metadata;
		metadata
			.mark_event_rejected(&rejected.event_id, RejectionCode::AuthCheckFailed.tag())
			.unwrap();
		metadata
			.mark_event_soft_failed(&soft.event_id, SoftFailCode::Unknown)
			.unwrap();

		for _ in 0..2 {
			let report = services
				.rooms
				.timeline
				.rebuild_state_report(&room)
				.await
				.unwrap();
			// Neither flagged event is one of the room's latest events.
			assert_eq!(report.status, StateRebuildStatus::Completed);
			assert_eq!((report.verified, report.unverified), (4, 2));
			assert!(!services.rooms.state.is_room_state_provisional(&room));
			services
				.rooms
				.state_accessor
				.room_state_get(&room, &StateEventType::RoomJoinRules, "")
				.await
				.unwrap();
			for event in [rejected, soft] {
				assert!(
					services
						.rooms
						.state
						.is_state_association_unverified(&event.event_id)
				);
				services
					.rooms
					.state_accessor
					.pdu_roothandle_after_event(&event.event_id)
					.await
					.err()
					.unwrap();
			}
			assert!(metadata.is_event_rejected(&rejected.event_id).unwrap());
			assert!(metadata.is_event_soft_failed(&soft.event_id).unwrap());
		}
	}

	/// A rebuild keeps a rejection even if the event would pass authorization,
	/// which says nothing about a failed signature, for example.
	#[conduwuit_macros::async_test]
	async fn state_rebuild_never_clears_a_rejection() {
		use slipstream::events::StateEventType;

		use crate::rooms::pdu_metadata::RejectionCode;

		for code in [RejectionCode::AuthCheckFailed, RejectionCode::SignatureVerificationFailed] {
			let (guard, server, services) = setup_test_services_with("").await;
			let room = room_id!("!room:test.conduwuit.local");
			let member = "m.room.member";
			let topic = ("m.room.topic", Some(""));
			let c = &create();
			let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
			let first =
				&event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
			let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
			let accepted = &event(
				"accepted_topic",
				ALICE,
				topic,
				r#"{"topic":"accepted"}"#,
				&[c, alice, first, rules],
				Some(rules),
			);
			let rejected = &event(
				"rejected_topic",
				ALICE,
				topic,
				r#"{"topic":"rejected"}"#,
				&[c, alice, first, rules],
				Some(accepted),
			);
			store(&services, &[c, alice, first, rules, accepted, rejected], Some(first)).await;
			let metadata = &services.rooms.pdu_metadata;
			metadata
				.mark_event_rejected(&rejected.event_id, code.tag())
				.unwrap();

			let judged = verdicts(&services, std::slice::from_ref(rejected));

			let mut roots = Vec::new();
			for _ in 0..2 {
				services.rooms.timeline.rebuild_state(&room).await.unwrap();
				assert_eq!(verdicts(&services, std::slice::from_ref(rejected)), judged);
				let current = services
					.rooms
					.state_accessor
					.room_state_get(&room, &StateEventType::RoomTopic, "")
					.await
					.unwrap();
				assert_eq!(current.event_id, accepted.event_id);
				roots.push(
					services
						.rooms
						.state
						.get_room_state_hamt(&room)
						.await
						.unwrap(),
				);
			}

			drop(services);
			drop(server);
			let (_server, reopened) =
				crate::rooms::state::tests::reopen_test_services(guard.path(), "");
			assert_eq!(verdicts(&reopened, std::slice::from_ref(rejected)), judged);
			roots.push(
				reopened
					.rooms
					.state
					.get_room_state_hamt(&room)
					.await
					.unwrap(),
			);
			reopened.rooms.timeline.rebuild_state(&room).await.unwrap();
			assert_eq!(verdicts(&reopened, std::slice::from_ref(rejected)), judged);
			roots.push(
				reopened
					.rooms
					.state
					.get_room_state_hamt(&room)
					.await
					.unwrap(),
			);
			assert!(roots.iter().all(|root| *root == roots[0]));
		}
	}

	/// A rebuild or reauthorization attempt keeps a rejection when an auth event
	/// is missing.
	#[conduwuit_macros::async_test]
	async fn state_rebuild_keeps_rejection_when_auth_context_is_missing() {
		use slipstream::events::StateEventType;

		use crate::rooms::pdu_metadata::RejectionCode;

		let (guard, server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let topic = ("m.room.topic", Some(""));
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
		let accepted = &event(
			"accepted_topic",
			ALICE,
			topic,
			r#"{"topic":"accepted"}"#,
			&[c, alice, first, rules],
			Some(rules),
		);
		let extra = event("extra_auth", ALICE, LEVELS, &power(ALICE, ""), &[c], Some(c));
		let body = codec::to_string(&extra.to_canonical_object());
		let adapter = conduwuit_mtxdb::events::EventAdapter::new(services.mtxdb.clone());
		adapter
			.write_event_with_edges(
				room.as_bytes(),
				extra.event_id.as_bytes(),
				body.as_bytes(),
				&[c.event_id.as_bytes()],
				&[c.event_id.as_bytes()],
			)
			.unwrap();
		drop(adapter);
		let rejected = &with_auth_events(
			&event(
				"rejected_topic",
				ALICE,
				topic,
				r#"{"topic":"rejected"}"#,
				&[c, alice, first, rules],
				Some(accepted),
			),
			&[
				c.event_id.as_str(),
				alice.event_id.as_str(),
				first.event_id.as_str(),
				rules.event_id.as_str(),
				extra.event_id.as_str(),
			],
		);
		store(&services, &[c, alice, first, rules, accepted, rejected], Some(first)).await;
		let metadata = &services.rooms.pdu_metadata;
		metadata
			.mark_event_rejected(&rejected.event_id, RejectionCode::AuthCheckFailed.tag())
			.unwrap();

		// Leave the auth edges in place but remove the extra auth event body.
		let node = conduwuit_mtxdb::keys::event_record_id(extra.event_id.as_bytes());
		let collection = conduwuit_mtxdb::keys::room_event_collection_id(room.as_bytes());
		let tx = services.mtxdb.begin_transaction();
		tx.remove(conduwuit_mtxdb::ShardType::EventDag, collection, node)
			.unwrap();
		tx.commit().unwrap();

		services.rooms.timeline.rebuild_state(&room).await.unwrap();
		assert!(metadata.is_event_rejected(&rejected.event_id).unwrap());
		let current = services
			.rooms
			.state_accessor
			.room_state_get(&room, &StateEventType::RoomTopic, "")
			.await
			.unwrap();
		assert_eq!(current.event_id, accepted.event_id);
		assert!(
			!services
				.rooms
				.timeline
				.reauthorize_rejected_event(&room, &rejected.event_id)
				.await
				.unwrap()
		);
		assert!(metadata.is_event_rejected(&rejected.event_id).unwrap());

		let rejected_id = rejected.event_id.clone();
		drop(current);
		drop(services);
		drop(server);
		let (_server, reopened) =
			crate::rooms::state::tests::reopen_test_services(guard.path(), "");
		assert!(
			reopened
				.rooms
				.pdu_metadata
				.is_event_rejected(&rejected_id)
				.unwrap()
		);
	}

	/// Explicit reauthorization clears only eligible rejections after a complete
	/// auth-context recheck, then publishes state matching later rebuilds.
	#[conduwuit_macros::async_test]
	async fn reauthorization_clears_eligible_rejection_and_is_repeatable() {
		use slipstream::events::StateEventType;

		use crate::rooms::pdu_metadata::RejectionCode;

		for code in [RejectionCode::AuthCheckFailed, RejectionCode::MissingAuthEvent] {
			let (guard, server, services) = setup_test_services_with("").await;
			let room = room_id!("!room:test.conduwuit.local");
			let member = "m.room.member";
			let topic = ("m.room.topic", Some(""));
			let c = &create();
			let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
			let first =
				&event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
			let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
			let accepted = &event(
				"accepted_topic",
				ALICE,
				topic,
				r#"{"topic":"accepted"}"#,
				&[c, alice, first, rules],
				Some(rules),
			);
			let rejected = &event(
				"rejected_topic",
				ALICE,
				topic,
				r#"{"topic":"rejected"}"#,
				&[c, alice, first, rules],
				Some(accepted),
			);
			store(&services, &[c, alice, first, rules, accepted, rejected], Some(first)).await;
			let metadata = &services.rooms.pdu_metadata;
			metadata
				.mark_event_rejected(&rejected.event_id, code.tag())
				.unwrap();

			services.rooms.timeline.rebuild_state(&room).await.unwrap();
			assert_eq!(metadata.get_rejection_code(&rejected.event_id).unwrap(), Some(code));

			assert!(
				services
					.rooms
					.timeline
					.reauthorize_rejected_event(&room, &rejected.event_id)
					.await
					.unwrap()
			);
			assert_eq!(metadata.get_rejection_code(&rejected.event_id).unwrap(), None);
			let current = services
				.rooms
				.state_accessor
				.room_state_get(&room, &StateEventType::RoomTopic, "")
				.await
				.unwrap();
			assert_eq!(current.event_id, rejected.event_id);

			// A second explicit call is a no-op.
			assert!(
				!services
					.rooms
					.timeline
					.reauthorize_rejected_event(&room, &rejected.event_id)
					.await
					.unwrap()
			);

			let mut roots = Vec::new();
			for _ in 0..2 {
				services.rooms.timeline.rebuild_state(&room).await.unwrap();
				let current = services
					.rooms
					.state_accessor
					.room_state_get(&room, &StateEventType::RoomTopic, "")
					.await
					.unwrap();
				assert_eq!(current.event_id, rejected.event_id);
				assert_eq!(metadata.get_rejection_code(&rejected.event_id).unwrap(), None);
				roots.push(
					services
						.rooms
						.state
						.get_room_state_hamt(&room)
						.await
						.unwrap(),
				);
			}
			assert!(roots.iter().all(|root| *root == roots[0]));

			let rejected_id = rejected.event_id.clone();
			drop(services);
			drop(server);
			let (_server, reopened) =
				crate::rooms::state::tests::reopen_test_services(guard.path(), "");
			let current = reopened
				.rooms
				.state_accessor
				.room_state_get(&room, &StateEventType::RoomTopic, "")
				.await
				.unwrap();
			assert_eq!(current.event_id, rejected_id);
			assert_eq!(
				reopened
					.rooms
					.pdu_metadata
					.get_rejection_code(&rejected_id)
					.unwrap(),
				None
			);
			assert!(
				reopened
					.rooms
					.state
					.get_room_state_hamt(&room)
					.await
					.unwrap() == roots[0]
			);
			reopened.rooms.timeline.rebuild_state(&room).await.unwrap();
			assert!(
				reopened
					.rooms
					.state
					.get_room_state_hamt(&room)
					.await
					.unwrap() == roots[0]
			);
		}
	}

	/// Explicit reauthorization keeps a rejection when the event still fails
	/// authorization against the state before it.
	#[conduwuit_macros::async_test]
	async fn reauthorization_keeps_rejection_when_auth_fails() {
		use slipstream::events::StateEventType;

		use crate::rooms::pdu_metadata::RejectionCode;

		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let topic = ("m.room.topic", Some(""));
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
		let bob = &event("bob", BOB, (member, Some(BOB)), JOIN, &[c, first, rules], Some(rules));
		let accepted = &event(
			"accepted_topic",
			ALICE,
			topic,
			r#"{"topic":"accepted"}"#,
			&[c, alice, first, rules],
			Some(rules),
		);
		let rejected = &event(
			"rejected_topic",
			BOB,
			topic,
			r#"{"topic":"rejected"}"#,
			&[c, first, rules, bob],
			Some(accepted),
		);
		store(&services, &[c, alice, first, rules, bob, accepted, rejected], Some(first)).await;
		let metadata = &services.rooms.pdu_metadata;
		metadata
			.mark_event_rejected(&rejected.event_id, RejectionCode::AuthCheckFailed.tag())
			.unwrap();
		services.rooms.timeline.rebuild_state(&room).await.unwrap();

		assert!(
			!services
				.rooms
				.timeline
				.reauthorize_rejected_event(&room, &rejected.event_id)
				.await
				.unwrap()
		);
		assert!(metadata.is_event_rejected(&rejected.event_id).unwrap());
		let current = services
			.rooms
			.state_accessor
			.room_state_get(&room, &StateEventType::RoomTopic, "")
			.await
			.unwrap();
		assert_eq!(current.event_id, accepted.event_id);
	}

	/// Explicit reauthorization never clears permanent failure classes, even
	/// when the event itself would pass authorization.
	#[conduwuit_macros::async_test]
	async fn reauthorization_never_clears_permanent_rejections() {
		use slipstream::events::StateEventType;

		use crate::rooms::pdu_metadata::RejectionCode;

		let ineligible = [
			RejectionCode::SignatureVerificationFailed,
			RejectionCode::InvalidPduFormat,
			RejectionCode::DependsOnRejectedAuthEvent,
			RejectionCode::DuplicateAuthEventKey,
			RejectionCode::MissingCreateEvent,
			RejectionCode::Unknown,
		];
		for code in ineligible {
			assert!(!code.is_reauthorizable(), "{}", code.tag());
			let (_guard, _server, services) = setup_test_services_with("").await;
			let room = room_id!("!room:test.conduwuit.local");
			let member = "m.room.member";
			let topic = ("m.room.topic", Some(""));
			let c = &create();
			let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
			let first =
				&event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
			let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
			let accepted = &event(
				"accepted_topic",
				ALICE,
				topic,
				r#"{"topic":"accepted"}"#,
				&[c, alice, first, rules],
				Some(rules),
			);
			let rejected = &event(
				"rejected_topic",
				ALICE,
				topic,
				r#"{"topic":"rejected"}"#,
				&[c, alice, first, rules],
				Some(accepted),
			);
			store(&services, &[c, alice, first, rules, accepted, rejected], Some(first)).await;
			let metadata = &services.rooms.pdu_metadata;
			metadata
				.mark_event_rejected(&rejected.event_id, code.tag())
				.unwrap();

			assert!(
				!services
					.rooms
					.timeline
					.reauthorize_rejected_event(&room, &rejected.event_id)
					.await
					.unwrap(),
				"{}",
				code.tag()
			);
			assert_eq!(
				metadata.get_rejection_code(&rejected.event_id).unwrap(),
				Some(code),
				"{}",
				code.tag()
			);
			services.rooms.timeline.rebuild_state(&room).await.unwrap();
			let current = services
				.rooms
				.state_accessor
				.room_state_get(&room, &StateEventType::RoomTopic, "")
				.await
				.unwrap();
			assert_eq!(current.event_id, accepted.event_id, "{}", code.tag());
		}
	}

	/// An event rejected for another reason during the rebuild stays rejected.
	#[conduwuit_macros::async_test]
	async fn clearing_rejections_skips_events_judged_again() {
		let ((_guard, _server, services), chain) = judged_chain().await;
		let metadata = &services.rooms.pdu_metadata;
		let code = verdicts(&services, &chain)[1]
			.as_ref()
			.and_then(|verdict| verdict.rejection)
			.unwrap();
		let stale = [
			(chain[1].event_id.clone(), code.wrapping_add(1)),
			(chain[5].event_id.clone(), code),
		];
		metadata
			.clear_rejections(&stale.into_iter().collect(), &metadata.watch_rejections())
			.unwrap();
		assert!(metadata.is_event_rejected(&chain[1].event_id).unwrap());
		assert!(!metadata.is_event_rejected(&chain[5].event_id).unwrap());
		assert!(metadata.is_event_soft_failed(&chain[5].event_id).unwrap());
	}

	/// The same goes for an event rejected again for the same reason, which
	/// leaves no trace in its verdict.
	#[conduwuit_macros::async_test]
	async fn clearing_rejections_skips_events_rejected_again_for_the_same_reason() {
		let ((_guard, _server, services), chain) = judged_chain().await;
		let metadata = &services.rooms.pdu_metadata;
		metadata
			.mark_event_rejected(&chain[7].event_id, "test")
			.unwrap();

		let watch = metadata.watch_rejections();
		let before = verdicts(&services, &chain);
		let read = chain
			.iter()
			.zip(&before)
			.filter_map(|(event, verdict)| {
				Some((event.event_id.clone(), verdict.as_ref()?.rejection?))
			})
			.collect();
		metadata
			.mark_event_rejected(&chain[1].event_id, "test")
			.unwrap();
		metadata
			.mark_events_rejected(&[&chain[5].event_id], "test")
			.unwrap();
		assert_eq!(verdicts(&services, &chain), before);

		metadata.clear_rejections(&read, &watch).unwrap();
		assert!(metadata.is_event_rejected(&chain[1].event_id).unwrap());
		assert!(metadata.is_event_rejected(&chain[5].event_id).unwrap());
		assert!(!metadata.is_event_rejected(&chain[7].event_id).unwrap());

		// Rejections from before a rebuild do not hold up the next one.
		metadata
			.clear_rejections(&read, &metadata.watch_rejections())
			.unwrap();
		assert!(!metadata.is_event_rejected(&chain[1].event_id).unwrap());
	}

	/// Repairing a verified mismatch fixes the historical root used for
	/// visibility and authorization, and a second run is a no-op.
	#[conduwuit_macros::async_test]
	async fn state_repair_fixes_visibility_auth_and_is_idempotent() {
		const LATE: &str = "@late:remote.conduwuit.local";
		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
		let bob = &event("bob", BOB, (member, Some(BOB)), JOIN, &[c, first, rules], Some(rules));
		let both = format!(r#"{{"users":{{"{ALICE}":100,"{BOB}":100}}}}"#);
		let promote = &event("promote", ALICE, LEVELS, &both, &[c, alice, first], Some(bob));
		let hide = &event(
			"hide",
			ALICE,
			VISIBILITY,
			r#"{"history_visibility":"joined"}"#,
			&[c, alice, first, rules],
			Some(promote),
		);
		let secret = &event(
			"secret",
			ALICE,
			MESSAGE,
			r#"{"body":"secret"}"#,
			&[c, alice, first, rules],
			Some(hide),
		);
		let late =
			&event("late", LATE, (member, Some(LATE)), JOIN, &[c, first, rules], Some(secret));
		store(
			&services,
			&[c, alice, first, rules, bob, promote, hide, secret, late],
			Some(first),
		)
		.await;

		// Correct roots for all but the three events written with the state
		// from before the promotion/visibility change.
		put_state(&services, c, &[c]).await;
		put_state(&services, alice, &[c, alice]).await;
		put_state(&services, first, &[c, alice, first]).await;
		put_state(&services, rules, &[c, alice, first, rules]).await;
		put_state(&services, bob, &[c, alice, first, rules, bob]).await;
		let pre_change = &[c, alice, first, rules, bob];
		put_state(&services, promote, pre_change).await;
		put_state(&services, hide, pre_change).await;
		put_state(&services, secret, pre_change).await;
		put_state(&services, late, &[c, alice, first, rules, bob, promote, hide, late]).await;

		let late_user = slipstream::OwnedUserId::parse(LATE).unwrap();
		services
			.rooms
			.state_cache
			.mark_as_joined(&late_user, &room)
			.await;
		// The stale root lacks the visibility change, so it looks shared today.
		assert!(
			services
				.rooms
				.state_accessor
				.user_can_see_event(&late_user, &room, &secret.event_id)
				.await,
			"pre-repair stale root should expose the shared-history leak"
		);

		let before_topic = event(
			"topic_before",
			BOB,
			("m.room.topic", Some("")),
			r#"{"topic":"before"}"#,
			&[c, first, rules, bob, promote],
			Some(secret),
		);
		services
			.rooms
			.event_handler
			.verified_state_before(
				&before_topic.sender.server_name(),
				c,
				&room,
				&RoomVersionId::V6,
				&before_topic,
			)
			.await
			.expect_err(
				"pre-repair root lacks Bob's promotion, so Bob's state change must fail auth",
			);

		let report = services
			.rooms
			.timeline
			.repair_state_associations(&room)
			.await
			.unwrap();
		assert_eq!(report.audit.mismatched, 3);
		assert_eq!(report.repaired, 3);
		assert_eq!(report.quarantined, 0);
		assert!(report.fail_closed.is_none());
		assert!(!services.rooms.state.is_state_repair_blocked(&room));

		let hide_root = services
			.rooms
			.state_accessor
			.pdu_roothandle_after_event(&hide.event_id)
			.await
			.unwrap();
		let secret_root = services
			.rooms
			.state_accessor
			.pdu_roothandle_after_event(&secret.event_id)
			.await
			.unwrap();
		assert!(
			hide_root == secret_root,
			"repairing a non-state event should reuse the corrected parent root"
		);
		let hide_lattice = services
			.rooms
			.state_hamt
			.store
			.root_lattice(&hide_root.structural_hash)
			.unwrap()
			.expect("repaired root lattice is published");
		assert!(
			hide_lattice.len() < 2048,
			"a sequential state repair should delta-chain against the verified parent"
		);
		let state = services
			.rooms
			.state_accessor
			.load_full_state_hamt_read_only(&room, &hide_root)
			.unwrap();
		assert!(state.values().any(|id| id == &promote.event_id));
		assert!(state.values().any(|id| id == &hide.event_id));

		assert!(
			!services
				.rooms
				.state_accessor
				.user_can_see_event(&late_user, &room, &secret.event_id)
				.await,
			"the repaired joined-visibility root must deny a later joiner"
		);

		let after_topic = event(
			"topic_after",
			BOB,
			("m.room.topic", Some("")),
			r#"{"topic":"after"}"#,
			&[c, first, rules, bob, promote],
			Some(secret),
		);
		services
			.rooms
			.event_handler
			.verified_state_before(
				&after_topic.sender.server_name(),
				c,
				&room,
				&RoomVersionId::V6,
				&after_topic,
			)
			.await
			.expect("the repaired root grants Bob the power to change the topic");

		let audit = services
			.rooms
			.timeline
			.audit_state_associations(&room)
			.await
			.unwrap();
		assert_eq!(audit.mismatched, 0);
		assert_eq!(audit.verified, 9);
		let second = services
			.rooms
			.timeline
			.repair_state_associations(&room)
			.await
			.unwrap();
		assert_eq!(second.repaired, 0);
		assert_eq!(second.quarantined, 0);
		assert!(second.fail_closed.is_none());
	}

	#[conduwuit_macros::async_test]
	async fn state_repair_remote_join_keeps_descendants_visible() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let c = &create();
		let gap = &event("gap", ALICE, MESSAGE, "{}", &[c], Some(c));
		let join = &event("joined", BOB, ("m.room.member", Some(BOB)), JOIN, &[c], Some(gap));
		let message = &event("message", BOB, MESSAGE, "{}", &[c, join], Some(join));
		// The remote join snapshot is available, but its parent was never backfilled.
		store(&services, &[c, join, message], None).await;
		for pdu in [join, message] {
			put_state(&services, pdu, &[c, join]).await;
		}
		let report = services
			.rooms
			.timeline
			.repair_state_associations(&room)
			.await
			.unwrap();
		assert_eq!(report.audit.unverifiable, 2);
		assert_eq!(report.quarantined, 0);
		assert!(report.fail_closed.is_none());
		let bob = slipstream::OwnedUserId::parse(BOB).unwrap();
		for pdu in [join, message] {
			let state = &services.rooms.state;
			assert!(state.is_state_association_unverified(&pdu.event_id));
			assert!(!state.is_state_association_quarantined(&pdu.event_id));
			// Their recorded state proves nothing, but that does not hide them.
			let accessor = &services.rooms.state_accessor;
			accessor
				.pdu_roothandle_after_event(&pdu.event_id)
				.await
				.err()
				.unwrap();
			assert!(
				accessor
					.user_can_see_event(&bob, &room, &pdu.event_id)
					.await
			);
		}
	}

	/// Unauthorized and tainted events are quarantined fail-closed, and repair
	/// never clears an existing rejection flag.
	#[conduwuit_macros::async_test]
	async fn state_repair_quarantines_bad_associations_without_clearing_flags() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let first = &event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
		let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
		let bob = &event("bob", BOB, (member, Some(BOB)), JOIN, &[c, first, rules], Some(rules));
		let forged = &event("forged", BOB, LEVELS, &power(BOB, ""), &[c, bob], Some(bob));
		let after = &event("after", BOB, MESSAGE, r#"{"body":""}"#, &[c, bob], Some(forged));
		store(&services, &[c, alice, first, rules, bob, forged, after], Some(first)).await;
		services
			.rooms
			.pdu_metadata
			.mark_event_rejected(&after.event_id, RejectionCode::MissingAuthEvent.tag())
			.unwrap();

		let report = services
			.rooms
			.timeline
			.repair_state_associations(&room)
			.await
			.unwrap();
		assert_eq!(report.repaired, 0);
		assert_eq!(report.quarantined, 2);
		assert!(
			services
				.rooms
				.state
				.is_state_association_quarantined(&forged.event_id)
		);
		assert!(
			services
				.rooms
				.state
				.is_state_association_quarantined(&after.event_id)
		);
		assert!(
			services
				.rooms
				.pdu_metadata
				.is_event_rejected(&forged.event_id)
				.unwrap()
		);
		assert_eq!(
			services
				.rooms
				.pdu_metadata
				.get_rejection_reason(&after.event_id)
				.unwrap()
				.as_deref(),
			Some("missing_auth_event")
		);
		let bob_user = slipstream::OwnedUserId::parse(BOB).unwrap();
		assert!(
			!services
				.rooms
				.state_accessor
				.user_can_see_event(&bob_user, &room, &forged.event_id)
				.await,
			"quarantine must deny even the sender"
		);
		services
			.rooms
			.state_accessor
			.pdu_roothandle_after_event(&forged.event_id)
			.await
			.err()
			.unwrap();
		assert!(!services.rooms.state.is_state_repair_blocked(&room));

		let second = services
			.rooms
			.timeline
			.repair_state_associations(&room)
			.await
			.unwrap();
		assert_eq!(second.repaired, 0);
		assert_eq!(second.quarantined, 2);
		assert_eq!(
			services
				.rooms
				.pdu_metadata
				.get_rejection_reason(&after.event_id)
				.unwrap()
				.as_deref(),
			Some("missing_auth_event")
		);
	}

	/// A restart between the two quarantine marker writes stays fail-closed and
	/// the room stays blocked until a rerun reconciles markers and roots.
	#[conduwuit_macros::async_test]
	async fn state_repair_restart_between_markers_reconciles() {
		let (guard, server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		store(&services, &[c, alice], Some(c)).await;
		put_state(&services, c, &[c]).await;
		put_state(&services, alice, &[c, alice]).await;

		// Simulate an interrupted quarantine: only the event marker and room
		// block landed; the short-ID marker never did.
		services.rooms.state.mark_state_repair_blocked(&room);
		let event_key = [b"state_assoc_quarantine_v1:event:", alice.event_id.as_bytes()].concat();
		services.db["global"].insert(&event_key, b"interrupted");
		let short = services
			.rooms
			.short
			.get_shorteventid(&alice.event_id)
			.await
			.unwrap();
		let short_key =
			[b"state_assoc_quarantine_v1:short:".as_slice(), &short.to_be_bytes()].concat();
		let _ = services.db["global"].get(&short_key).await.unwrap_err();
		assert!(
			services
				.rooms
				.state
				.is_short_event_association_quarantined(short)
		);

		drop(services);
		drop(server);
		let (reopened_server, reopened) =
			crate::rooms::state::tests::reopen_test_services(guard.path(), "");
		assert!(
			reopened
				.rooms
				.state
				.is_state_association_quarantined(&alice.event_id)
		);
		assert!(reopened.rooms.state.is_state_repair_blocked(&room));
		reopened
			.rooms
			.state
			.ensure_room_state_rebuilt(&room)
			.await
			.expect_err("an interrupted repair must keep room state writes blocked");
		let short = reopened
			.rooms
			.short
			.get_shorteventid(&alice.event_id)
			.await
			.unwrap();
		reopened
			.rooms
			.state
			.get_roothandle(short)
			.await
			.err()
			.expect("short-ID root reads must also fail closed from the event marker");
		reopened
			.rooms
			.state_accessor
			.pdu_roothandle_after_event(&alice.event_id)
			.await
			.err()
			.unwrap();

		let report = reopened
			.rooms
			.timeline
			.repair_state_associations(&room)
			.await
			.unwrap();
		assert_eq!(report.repaired, 0);
		assert_eq!(report.quarantined, 0);
		assert!(
			!reopened
				.rooms
				.state
				.is_state_association_quarantined(&alice.event_id)
		);
		assert!(!reopened.rooms.state.is_state_repair_blocked(&room));
		reopened
			.rooms
			.state
			.ensure_room_state_rebuilt(&room)
			.await
			.expect("reconciled repair clears the block");
		reopened
			.rooms
			.state_accessor
			.pdu_roothandle_after_event(&alice.event_id)
			.await
			.expect("verified root is readable after reconciliation");
		drop(reopened);
		drop(reopened_server);
	}

	/// A room block set before any event marker is enough to deny visibility
	/// and historical state reads until a complete repair pass succeeds.
	#[conduwuit_macros::async_test]
	async fn state_repair_block_fails_closed_before_markers() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		store(&services, &[c, alice], Some(c)).await;
		put_state(&services, c, &[c]).await;
		put_state(&services, alice, &[c, alice]).await;
		let alice_user = slipstream::OwnedUserId::parse(ALICE).unwrap();
		let local_server = slipstream::OwnedServerName::parse("test.conduwuit.local").unwrap();

		let timeline = &services.rooms.timeline;
		let c_count = timeline.get_pdu_count(&c.event_id).await.unwrap();
		let alice_count = timeline.get_pdu_count(&alice.event_id).await.unwrap();
		timeline
			.prev_root_handle(&room, alice_count.saturating_add(1))
			.await
			.expect("timeline prev root is readable without a repair block");
		timeline
			.next_root_handle(&room, c_count)
			.await
			.expect("timeline next root is readable without a repair block");
		timeline
			.get_root_handle(&room, alice_count)
			.await
			.expect("timeline exact root is readable without a repair block");

		services.rooms.state.mark_state_repair_blocked(&room);
		assert!(
			!services
				.rooms
				.state
				.is_state_association_quarantined(&alice.event_id)
		);
		timeline
			.prev_root_handle(&room, alice_count.saturating_add(1))
			.await
			.err()
			.expect("timeline prev root read must fail closed before event markers exist");
		timeline
			.next_root_handle(&room, c_count)
			.await
			.err()
			.expect("timeline next root read must fail closed before event markers exist");
		timeline
			.get_root_handle(&room, alice_count)
			.await
			.err()
			.expect("timeline root read must fail closed before event markers exist");
		assert!(
			!services
				.rooms
				.state_accessor
				.user_can_see_event(&alice_user, &room, &alice.event_id)
				.await,
			"room block must deny client visibility before any marker is written"
		);
		assert!(
			!services
				.rooms
				.state_accessor
				.server_can_see_event(local_server, room.clone(), alice.event_id.clone())
				.await,
			"room block must deny federation visibility before any marker is written"
		);
		services
			.rooms
			.state_accessor
			.pdu_roothandle_before_event(&alice.event_id)
			.await
			.err()
			.unwrap();
		let _ = services
			.rooms
			.state_accessor
			.state_get_id_hamt(
				&room,
				&services
					.rooms
					.state_accessor
					.pdu_roothandle_after_event_raw(&alice.event_id)
					.await
					.unwrap(),
				&slipstream::events::StateEventType::RoomMember,
				ALICE,
			)
			.await
			.unwrap_err();

		let report = services
			.rooms
			.timeline
			.repair_state_associations(&room)
			.await
			.unwrap();
		assert!(report.fail_closed.is_none());
		assert_eq!(report.repaired, 0);
		assert_eq!(report.quarantined, 0);
		assert!(!services.rooms.state.is_state_repair_blocked(&room));
		assert!(
			services
				.rooms
				.state_accessor
				.user_can_see_event(&alice_user, &room, &alice.event_id)
				.await
		);
		timeline
			.prev_root_handle(&room, alice_count.saturating_add(1))
			.await
			.expect("timeline prev root is readable without a repair block");
		timeline
			.next_root_handle(&room, c_count)
			.await
			.expect("timeline next root is readable without a repair block");
		timeline
			.get_root_handle(&room, alice_count)
			.await
			.expect("timeline exact root is readable without a repair block");
	}

	/// Event-root lookups fail closed when the event body is missing or its
	/// room identity cannot be established, even if a stored root exists.
	#[conduwuit_macros::async_test]
	async fn pdu_roothandle_after_event_fails_closed_without_room_identity() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		store(&services, &[c, alice], Some(c)).await;
		put_state(&services, c, &[c]).await;
		put_state(&services, alice, &[c, alice]).await;

		// A stored root whose event body is absent must not be returned.
		let orphan = event(
			"orphan_root",
			ALICE,
			MESSAGE,
			r#"{"body":"orphan"}"#,
			&[c, alice],
			Some(alice),
		);
		put_state(&services, &orphan, &[c, alice]).await;
		let _ = services
			.rooms
			.timeline
			.get_pdu(&orphan.event_id)
			.unwrap_err();
		services
			.rooms
			.state_accessor
			.pdu_roothandle_after_event(&orphan.event_id)
			.await
			.err()
			.expect("a missing event body must fail closed even with a stored root");
		services.rooms.state.mark_state_repair_blocked(&room);
		services
			.rooms
			.state_accessor
			.pdu_roothandle_after_event(&orphan.event_id)
			.await
			.err()
			.expect("a blocked room must fail closed when the event body is missing");

		// A stored event whose JSON lacks a room_id and is not a v12 create
		// cannot identify its room, so it must fail closed too.
		let roomless =
			event("roomless", ALICE, MESSAGE, r#"{"body":"roomless"}"#, &[c, alice], Some(alice));
		put_state(&services, &roomless, &[c, alice]).await;
		let mut json = roomless.to_canonical_object();
		json.remove("room_id");
		let bytes = codec::to_string(&json);
		let adapter = conduwuit_mtxdb::events::EventAdapter::new(services.mtxdb.clone());
		adapter
			.write_event_with_edges(
				room.as_bytes(),
				roomless.event_id.as_bytes(),
				bytes.as_bytes(),
				&[],
				&[],
			)
			.unwrap();
		assert!(
			services
				.rooms
				.timeline
				.get_pdu(&roomless.event_id)
				.unwrap()
				.room_id_or_hash()
				.is_none()
		);
		services
			.rooms
			.state_accessor
			.pdu_roothandle_after_event(&roomless.event_id)
			.await
			.err()
			.expect("an event without room identity must fail closed");

		services.rooms.state.clear_state_repair_block(&room);
	}

	/// An incomplete inventory fails closed and keeps the room block; only a
	/// later complete pass may clear it.
	#[conduwuit_macros::async_test]
	async fn state_repair_incomplete_inventory_keeps_room_blocked() {
		use conduwuit::matrix::pdu::{PduCount, PduId, RawPduId};

		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let c = &create();
		store(&services, &[c], None).await;
		put_state(&services, c, &[c]).await;
		let shortroomid = services.rooms.short.get_or_create_shortroomid(&room).await;
		let pdu_id: RawPduId = PduId {
			shortroomid,
			shorteventid: PduCount::Normal(654_321),
		}
		.into();
		services.db["room_pducount_eventid"].insert(&pdu_id, b"not-an-event-id");

		let report = services
			.rooms
			.timeline
			.repair_state_associations(&room)
			.await
			.unwrap();
		assert!(report.fail_closed.is_some());
		assert!(services.rooms.state.is_state_repair_blocked(&room));
		services
			.rooms
			.state
			.ensure_room_state_rebuilt(&room)
			.await
			.unwrap_err();

		services.db["room_pducount_eventid"].remove(&pdu_id);
		let complete = services
			.rooms
			.timeline
			.repair_state_associations(&room)
			.await
			.unwrap();
		assert!(complete.fail_closed.is_none());
		assert!(!services.rooms.state.is_state_repair_blocked(&room));
		assert!(
			!services
				.rooms
				.state
				.is_state_association_quarantined(&c.event_id)
		);
		services
			.rooms
			.state
			.ensure_room_state_rebuilt(&room)
			.await
			.expect("a complete pass clears the room block");
	}

	/// A merge whose branch state depends on an incomplete auth chain, and its
	/// descendants, must be quarantined rather than certified or repaired.
	#[conduwuit_macros::async_test]
	async fn state_repair_marks_incomplete_auth_chain_merges_unverifiable() {
		let member = "m.room.member";
		let topic = ("m.room.topic", Some(""));
		for cycle in [false, true] {
			let (_guard, _server, services) = setup_test_services_with("").await;
			let room = room_id!("!room:test.conduwuit.local");
			let c = &create();
			let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
			let first =
				&event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
			let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
			let bob =
				&event("bob", BOB, (member, Some(BOB)), JOIN, &[c, first, rules], Some(rules));

			let branch1 = if cycle {
				let branch2_id = "$branch2:test.conduwuit.local";
				with_auth_events(
					&event(
						"branch1",
						ALICE,
						topic,
						r#"{"topic":"one"}"#,
						&[c, alice, first, rules],
						Some(bob),
					),
					&[
						c.event_id.as_str(),
						alice.event_id.as_str(),
						first.event_id.as_str(),
						rules.event_id.as_str(),
						branch2_id,
					],
				)
			} else {
				with_auth_events(
					&event(
						"branch1",
						ALICE,
						topic,
						r#"{"topic":"one"}"#,
						&[c, alice, first, rules],
						Some(bob),
					),
					&[
						c.event_id.as_str(),
						alice.event_id.as_str(),
						first.event_id.as_str(),
						rules.event_id.as_str(),
						"$missing:remote.conduwuit.local",
					],
				)
			};
			let branch2 = if cycle {
				with_auth_events(
					&event(
						"branch2",
						ALICE,
						topic,
						r#"{"topic":"two"}"#,
						&[c, alice, first, rules],
						Some(bob),
					),
					&[
						c.event_id.as_str(),
						alice.event_id.as_str(),
						first.event_id.as_str(),
						rules.event_id.as_str(),
						branch1.event_id.as_str(),
					],
				)
			} else {
				event(
					"branch2",
					ALICE,
					topic,
					r#"{"topic":"two"}"#,
					&[c, alice, first, rules],
					Some(bob),
				)
			};
			let merge_auth = [
				c.event_id.as_str(),
				alice.event_id.as_str(),
				first.event_id.as_str(),
				rules.event_id.as_str(),
			];
			let merge = merge_event(
				&event(
					"merge",
					ALICE,
					MESSAGE,
					r#"{"body":"merge"}"#,
					&[c, alice, first, rules],
					Some(&branch1),
				),
				&[&branch1, &branch2],
				&merge_auth,
			);
			let after = event(
				"after_merge",
				ALICE,
				MESSAGE,
				r#"{"body":"after"}"#,
				&[c, alice, first, rules],
				Some(&merge),
			);
			let all = [c, alice, first, rules, bob, &branch1, &branch2, &merge, &after];
			store(&services, &all, Some(first)).await;
			let stale = &[c, alice, first, rules, bob];
			put_state(&services, &merge, stale).await;
			put_state(&services, &after, stale).await;

			let report = services
				.rooms
				.timeline
				.repair_state_associations(&room)
				.await
				.unwrap();
			assert_eq!(report.repaired, 0, "cycle={cycle}");
			assert!(
				services
					.rooms
					.state
					.is_state_association_quarantined(&merge.event_id),
				"cycle={cycle}: merge must be quarantined"
			);
			assert!(
				services
					.rooms
					.state
					.is_state_association_quarantined(&after.event_id),
				"cycle={cycle}: merge descendant must be quarantined"
			);
			assert!(
				report.audit.unverifiable_samples.contains(&merge.event_id),
				"cycle={cycle}: merge must be unverifiable"
			);
			assert!(
				report.audit.unverifiable_samples.contains(&after.event_id),
				"cycle={cycle}: descendant must be unverifiable"
			);
		}
	}

	/// A rejected record used by fork resolution must make the merge and its
	/// descendants unverifiable. A soft-failed one takes part as usual.
	#[conduwuit_macros::async_test]
	async fn state_repair_trusts_soft_failed_but_not_rejected_records_in_merges() {
		use crate::rooms::pdu_metadata::{RejectionCode, SoftFailCode};

		let member = "m.room.member";
		let topic = ("m.room.topic", Some(""));
		for soft_fail in [false, true] {
			let (_guard, _server, services) = setup_test_services_with("").await;
			let room = room_id!("!room:test.conduwuit.local");
			let c = &create();
			let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
			let first =
				&event("first", ALICE, LEVELS, &power(ALICE, ""), &[c, alice], Some(alice));
			let rules = &event("rules", ALICE, RULES, PUBLIC, &[c, alice, first], Some(first));
			let bob =
				&event("bob", BOB, (member, Some(BOB)), JOIN, &[c, first, rules], Some(rules));
			let rejected_record = event(
				"rejected_record",
				ALICE,
				topic,
				r#"{"topic":"bad"}"#,
				&[c, alice, first, rules],
				Some(bob),
			);
			let branch1 = with_auth_events(
				&event(
					"branch1",
					ALICE,
					topic,
					r#"{"topic":"one"}"#,
					&[c, alice, first, rules],
					Some(bob),
				),
				&[
					c.event_id.as_str(),
					alice.event_id.as_str(),
					first.event_id.as_str(),
					rules.event_id.as_str(),
					rejected_record.event_id.as_str(),
				],
			);
			let branch2 = event(
				"branch2",
				ALICE,
				topic,
				r#"{"topic":"two"}"#,
				&[c, alice, first, rules],
				Some(bob),
			);
			let merge_auth = [
				c.event_id.as_str(),
				alice.event_id.as_str(),
				first.event_id.as_str(),
				rules.event_id.as_str(),
			];
			let merge = merge_event(
				&event(
					"merge",
					ALICE,
					MESSAGE,
					r#"{"body":"merge"}"#,
					&[c, alice, first, rules],
					Some(&branch1),
				),
				&[&branch1, &branch2],
				&merge_auth,
			);
			let after = event(
				"after_merge",
				ALICE,
				MESSAGE,
				r#"{"body":"after"}"#,
				&[c, alice, first, rules],
				Some(&merge),
			);
			let all = [
				c,
				alice,
				first,
				rules,
				bob,
				&rejected_record,
				&branch1,
				&branch2,
				&merge,
				&after,
			];
			store(&services, &all, Some(first)).await;
			if soft_fail {
				services
					.rooms
					.pdu_metadata
					.mark_event_soft_failed(&rejected_record.event_id, SoftFailCode::Manual)
					.unwrap();
			} else {
				services
					.rooms
					.pdu_metadata
					.mark_event_rejected(
						&rejected_record.event_id,
						RejectionCode::MissingAuthEvent.tag(),
					)
					.unwrap();
			}
			let stale = &[c, alice, first, rules, bob];
			put_state(&services, &merge, stale).await;
			put_state(&services, &after, stale).await;

			let report = services
				.rooms
				.timeline
				.repair_state_associations(&room)
				.await
				.unwrap();
			assert_eq!(report.repaired, if soft_fail { 2 } else { 0 }, "soft_fail={soft_fail}");
			for event in [&merge, &after] {
				assert_eq!(
					services
						.rooms
						.state
						.is_state_association_quarantined(&event.event_id),
					!soft_fail,
					"soft_fail={soft_fail}: {}",
					event.event_id
				);
				assert_eq!(
					report.audit.unverifiable_samples.contains(&event.event_id),
					!soft_fail,
					"soft_fail={soft_fail}: {}",
					event.event_id
				);
			}
		}
	}

	/// Quarantine writes report whether they actually changed a marker, so
	/// repeated repairs do not log unchanged quarantines again.
	#[conduwuit_macros::async_test]
	async fn quarantine_state_association_reports_only_real_changes() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		store(&services, &[c, alice], Some(c)).await;
		put_state(&services, alice, &[c, alice]).await;

		let state = &services.rooms.state;
		assert!(
			state
				.quarantine_state_association(&room, &alice.event_id, "unauthorized")
				.unwrap()
		);
		assert!(
			!state
				.quarantine_state_association(&room, &alice.event_id, "unauthorized")
				.unwrap()
		);
		assert!(
			state
				.quarantine_state_association(&room, &alice.event_id, "unverifiable")
				.unwrap()
		);
		state
			.clear_state_association_quarantine(&alice.event_id)
			.unwrap();
		assert!(
			state
				.quarantine_state_association(&room, &alice.event_id, "unauthorized")
				.unwrap()
		);
	}

	/// A remote join can have timeline events whose predecessors were never
	/// received. Repair leaves those missing-predecessor-only events
	/// unverifiable but does not quarantine or hide their descendants.
	#[conduwuit_macros::async_test]
	async fn state_repair_leaves_missing_predecessor_events_unquarantined() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let remote = "@remote:remote.conduwuit.local";
		let remote_join = &event("remote_join", remote, (member, Some(remote)), JOIN, &[c], None);
		let local_after = &event(
			"local_after_remote_join",
			ALICE,
			MESSAGE,
			r#"{"body":"after"}"#,
			&[c, alice],
			Some(remote_join),
		);
		store(&services, &[c, alice, remote_join, local_after], Some(c)).await;

		let report = services
			.rooms
			.timeline
			.repair_state_associations(&room)
			.await
			.unwrap();
		assert_eq!(report.repaired, 0);
		assert_eq!(report.quarantined, 0);
		assert!(report.fail_closed.is_none());
		assert!(
			report
				.audit
				.unverifiable_samples
				.contains(&remote_join.event_id)
		);
		assert!(
			report
				.audit
				.unverifiable_samples
				.contains(&local_after.event_id)
		);
		assert!(
			!services
				.rooms
				.state
				.is_state_association_quarantined(&remote_join.event_id)
		);
		assert!(
			!services
				.rooms
				.state
				.is_state_association_quarantined(&local_after.event_id)
		);
		assert!(!services.rooms.state.is_state_repair_blocked(&room));
	}

	/// Soft-failed events stay excluded/quarantined but are not reported as
	/// authorization failures or given a permanent rejection marker.
	#[conduwuit_macros::async_test]
	async fn state_repair_keeps_soft_failed_events_unrejected() {
		use crate::rooms::pdu_metadata::SoftFailCode;

		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		let soft =
			&event("soft_failed", ALICE, MESSAGE, r#"{"body":"soft"}"#, &[c, alice], Some(alice));
		store(&services, &[c, alice, soft], Some(c)).await;
		services
			.rooms
			.pdu_metadata
			.mark_event_soft_failed(&soft.event_id, SoftFailCode::Manual)
			.unwrap();

		let report = services
			.rooms
			.timeline
			.repair_state_associations(&room)
			.await
			.unwrap();
		assert_eq!(report.audit.unauthorized, 0);
		assert!(report.audit.unverifiable_samples.contains(&soft.event_id));
		assert!(
			services
				.rooms
				.state
				.is_state_association_quarantined(&soft.event_id)
		);
		assert!(
			!services
				.rooms
				.pdu_metadata
				.is_event_rejected(&soft.event_id)
				.unwrap()
		);
		assert!(
			services
				.rooms
				.pdu_metadata
				.is_event_soft_failed(&soft.event_id)
				.unwrap()
		);
	}

	/// A quarantined missing root is restored from the independently replayed
	/// state on a complete pass instead of staying hidden after the room block
	/// is cleared.
	#[conduwuit_macros::async_test]
	async fn state_repair_restores_quarantined_missing_root() {
		let (_guard, _server, services) = setup_test_services_with("").await;
		let room = room_id!("!room:test.conduwuit.local");
		let member = "m.room.member";
		let c = &create();
		let alice = &event("alice", ALICE, (member, Some(ALICE)), JOIN, &[c], Some(c));
		store(&services, &[c, alice], Some(c)).await;
		put_state(&services, c, &[c]).await;
		services
			.rooms
			.state
			.quarantine_state_association(&room, &alice.event_id, "old quarantine")
			.unwrap();

		let report = services
			.rooms
			.timeline
			.repair_state_associations(&room)
			.await
			.unwrap();
		assert!(report.fail_closed.is_none());
		assert!(report.audit.missing_roots >= 1);
		assert!(
			!services
				.rooms
				.state
				.is_state_association_quarantined(&alice.event_id)
		);
		services
			.rooms
			.state_accessor
			.pdu_roothandle_after_event(&alice.event_id)
			.await
			.unwrap_or_else(|e| panic!("restored root is readable: {e}"));
	}
}
