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
	events::{StateEventType, TimelineEventType, room::create::RoomCreateEventContent},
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
		let event = self
			.state_event(state, &kind, &state_key)
			.await
			.and_then(get)
			.or_else(|| claimed(&kind, &state_key));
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

		if self.knows_state_before(pdu, &auth_events).await {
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
		|| self
			.is_outdated(pdu, room_id, room_version_id, &auth_events)
			.await?
	{
		return Err!(Request(Forbidden(
			"Event is not allowed by the state which was given for it."
		)));
	}

	Ok(state)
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
/// this server knows to have come before the event.
///
/// Someone who was banned did join at some point, so there is a genuine event to
/// prove it. But a state cannot go back to what had been replaced already in the
/// state after any of the previous events. Those of them which are not part of the
/// history, maybe because they were refused as well, have others before them.
#[implement(super::Service)]
async fn is_outdated(
	&self,
	pdu: &PduEvent,
	room_id: &RoomId,
	room_version_id: &RoomVersionId,
	claimed: &HashMap<(StateEventType, StateKey), PduEvent>,
) -> Result<bool> {
	let timeline = &self.services.timeline;
	let mut seen = HashSet::new();
	let mut queue: Vec<OwnedEventId> = pdu.prev_events().map(ToOwned::to_owned).collect();
	while let Some(event_id) = queue.pop() {
		if !seen.insert(event_id.clone()) {
			continue;
		}
		if seen.len() > MAX_KNOWN_EVENTS {
			return Ok(true);
		}
		let Ok(event) = timeline.get_pdu_in_room(room_id, &event_id) else {
			continue;
		};
		let Ok(count) = timeline.get_pdu_count(&event_id).await else {
			queue.extend(event.prev_events().map(ToOwned::to_owned));
			continue;
		};

		let state = self.state_after(room_id, &event).await?;
		let known = self
			.auth_events_of_state(pdu, room_id, room_version_id, &state)
			.await?;
		for (key, known) in known {
			// The state on record for this one may be that of a later moment.
			if !matches!(count, PduCount::Normal(_))
				&& known.event_id != event.event_id
				&& known.depth >= event.depth
			{
				continue;
			}

			let outdated = match claimed.get(&key) {
				| None => true,
				| Some(claimed) if claimed.event_id == known.event_id => false,
				// Unlike others, these do not refer to the ones they replace.
				| Some(claimed)
					if key.0 == StateEventType::RoomJoinRules && claimed.depth < known.depth =>
					true,
				| Some(claimed) => self.was_replaced(room_id, claimed, known).await,
			};
			if outdated {
				return Ok(true);
			}
		}
	}

	Ok(false)
}

/// What is on record as the state after an event, if anything.
#[implement(super::Service)]
async fn state_after(
	&self,
	room_id: &RoomId,
	event: &PduEvent,
) -> Result<HashMap<u64, OwnedEventId>> {
	let accessor = &self.services.state_accessor;
	let root_handle = match accessor.pdu_roothandle_after_event(&event.event_id).await {
		| Ok(root_handle) => root_handle,
		| Err(e) if e.is_not_found() => return Ok(HashMap::new()),
		| Err(e) => return Err(e),
	};
	let mut state: HashMap<_, _> = accessor
		.state_full_ids_hamt(room_id, &root_handle)
		.try_collect()
		.await?;
	if let Some(state_key) = &event.state_key {
		let key = self
			.services
			.short
			.get_or_create_shortstatekey(&event.kind.to_string().into(), state_key)
			.await;
		state.insert(key, event.event_id.clone());
	}

	Ok(state)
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
	auth_events: &HashMap<(StateEventType, StateKey), PduEvent>,
) -> bool {
	for prev_event in pdu.prev_events() {
		if !matches!(
			self.services.timeline.get_pdu_count(prev_event).await,
			Ok(PduCount::Normal(_))
		) {
			return false;
		}
	}

	// Members are missing from the state of rooms which were joined only partially.
	auth_events.contains_key(&(StateEventType::RoomMember, pdu.sender().as_str().into()))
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

	let mut passed = Vec::new();
	let mut first = get(event_id)?;
	loop {
		if let Some(known) = self.first_power_levels_cache.get(&first.event_id) {
			first = get(&known)?;
			break;
		}
		passed.push(first.event_id.clone());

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
	use std::{collections::HashMap, time::Instant};

	use conduwuit::{PduEvent, matrix::Event};
	use slipstream::{CanonicalJsonObject, EventId, OwnedEventId, RoomVersionId, codec, room_id};

	use crate::{Services, rooms::state::tests::setup_test_services_with};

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

	fn power(user: &str, more: &str) -> String {
		format!(r#"{{"users":{{"{user}":100}}{more}}}"#)
	}

	/// Stores events of a room, with `levels` as its power levels.
	async fn store(services: &Services, events: &[&PduEvent], levels: Option<&PduEvent>) {
		let room = room_id!("!room:test.conduwuit.local");
		services
			.rooms
			.short
			.set_room_version(&room, &RoomVersionId::V6)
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

	fn create() -> PduEvent {
		let content = format!(r#"{{"creator":"{ALICE}","room_version":"6"}}"#);
		event("create", ALICE, ("m.room.create", Some("")), &content, &[], None)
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

	/// Rooms do not need to have power levels, in which case anyone can set them. That
	/// is no reason to dismiss what others did before.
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
			// Once there are any, all of them have to go back to these.
			for (event, claimed) in
				[(coup, &[c, alice, rules, bob][..]), (after, &[c, alice, rules, bob, coup][..])]
			{
				let believed = believes(&services, event, claimed).await;
				assert_eq!(believed, current.is_none(), "{}", event.event_id);
			}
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
}
