use std::{collections::HashMap, sync::Arc};

use conduwuit::{
	Error, Result, debug, err, implement,
	state_res::StateMap,
	trace,
	utils::stream::{IterStream, ReadyExt, WidebandExt},
	warn,
};
use conduwuit_mtxdb::lattice::LatticeDelta;
use futures::{StreamExt, TryFutureExt, TryStreamExt};
use parking_lot::RwLock;
use slipstream::{OwnedEventId, RoomId, RoomVersionId, events::StateEventType};

use crate::rooms::state_hamt::{StateHamtKey, StateHamtValue, hamt_key};

/// Pre-loaded event cache to avoid per-event RocksDB lookups during
/// state resolution. Populated once at the start of bulk operations
/// like rebuild_state.
pub(crate) type PduCache = Arc<RwLock<HashMap<OwnedEventId, Arc<conduwuit_core::PduEvent>>>>;

struct LocalArenaProvider<'a, F> {
	global_cache:
		&'a moka::sync::Cache<OwnedEventId, Arc<rezzy::LeanEvent<String, rezzy::JsonValue>>>,
	arena: typed_arena::Arena<Arc<rezzy::LeanEvent<String, rezzy::JsonValue>>>,
	version: rezzy::StateResVersion,
	fetch_pdu: F,
}

impl<F> rezzy::basespec::rezzy_types::EventProvider<String, rezzy::JsonValue>
	for LocalArenaProvider<'_, F>
where
	F: Fn(&OwnedEventId) -> Option<conduwuit_core::PduEvent>,
{
	fn get_event(&self, id: &String) -> Option<&rezzy::LeanEvent<String, rezzy::JsonValue>> {
		let event_id = OwnedEventId::parse(id.as_str()).ok()?;

		if let Some(cached_arc) = self.global_cache.get(&event_id) {
			let local_arc = self.arena.alloc(cached_arc);
			return Some(&**local_arc);
		}

		let pdu = (self.fetch_pdu)(&event_id)?;
		// The result is cached, so it must not depend on which auth events happen
		// to be available now.
		let power_level = sender_power_level_from_auth(self.version, &pdu, |auth_event_id| {
			let auth_pdu = (self.fetch_pdu)(auth_event_id);
			if auth_pdu.is_none() {
				debug!(%event_id, %auth_event_id, "Auth event is unavailable for state resolution");
			}
			auth_pdu
		})?;
		let lean = Arc::new(pdu_to_lean(&pdu, power_level));

		self.global_cache.insert(event_id, lean.clone());

		let local_arc = self.arena.alloc(lean);
		Some(&**local_arc)
	}
}

fn copy_state_map(map: &StateMap<OwnedEventId>) -> StateMap<OwnedEventId> {
	map.iter()
		.map(|((ty, key), event_id)| {
			((StateEventType::from(ty.as_str()), key.clone()), event_id.clone())
		})
		.collect()
}

#[implement(super::Service)]
pub async fn resolve_state(
	&self,
	room_id: &RoomId,
	room_version_id: &RoomVersionId,
	incomingstate: HashMap<u64, OwnedEventId>,
) -> Result<(rezzy::hamt::RootHandle, Vec<crate::rooms::state_hamt::store::PendingNode>)> {
	trace!("Loading current room state ids");
	let current_root_handle = self
		.services
		.state
		.get_room_state_hamt(room_id)
		.map_err(|e| err!(Database(error!("No state for {room_id:?}: {e:?}"))))
		.await?;

	let currentstate_ids: HashMap<_, _> = self
		.services
		.state_accessor
		.state_full_ids_hamt(room_id, &current_root_handle)
		.try_collect()
		.await?;

	trace!("Loading fork states");
	let forkstates = [currentstate_ids, incomingstate];

	let forkstates = forkstates
		.iter()
		.stream()
		.wide_then(|forkstate| {
			let shortstatekeys = forkstate.keys().copied().stream();
			let event_ids = forkstate.values().cloned().stream();
			self.services
				.short
				.multi_get_statekey_from_short(shortstatekeys)
				.zip(event_ids)
				.ready_filter_map(|(ty_sk, id): (Result<_>, _)| Some((ty_sk.ok()?, id)))
				.collect()
		})
		.map(Ok::<_, Error>)
		.try_collect::<Vec<StateMap<OwnedEventId>>>();
	let forkstates = forkstates.await?;

	trace!("Resolving state");
	let state: StateMap<OwnedEventId> =
		self.state_resolution(room_id, room_version_id, forkstates.iter(), None)?;

	trace!("State resolution done.");

	// `forkstates[0]` is the current state in `(type, state_key)` space, which
	// is the same space `state` resolves into, so it doubles as the diff base
	// for deciding which leaves actually changed.
	let previous_statemap = &forkstates[0];

	// Only the changed leaves become mutations, so this stays proportional to
	// the state delta rather than the state size. The same changes become the
	// lattice delta used to avoid writing a full checkpoint on every event.
	let mut mutations: Vec<(StateHamtKey, Option<StateHamtValue>)> = Vec::new();
	let mut deltas: Vec<LatticeDelta> = Vec::new();

	for ((ty, sk), id) in &state {
		let previous = previous_statemap.get(&(ty.clone(), sk.clone()));
		if previous == Some(id) {
			continue;
		}

		if let Some(previous_id) = previous {
			deltas.push(LatticeDelta::Remove {
				event_type: ty.to_string(),
				state_key: sk.to_string(),
				event_id: previous_id.to_string(),
			});
		}
		deltas.push(LatticeDelta::Insert {
			event_type: ty.to_string(),
			state_key: sk.to_string(),
			event_id: id.to_string(),
		});
		let value = self
			.services
			.state_hamt
			.leaf_value_in(room_version_id, id.as_str())?;
		mutations.push((hamt_key(ty, sk), Some(value)));
	}

	// Resolution picks a winner per `(type, state_key)` from the union of the
	// forks, so it should not drop a key the previous root carried. Handle it
	// anyway rather than silently leaving a stale leaf behind.
	for ((ty, sk), previous_id) in previous_statemap {
		if !state.contains_key(&(ty.clone(), sk.clone())) {
			mutations.push((hamt_key(ty, sk), None));
			deltas.push(LatticeDelta::Remove {
				event_type: ty.to_string(),
				state_key: sk.to_string(),
				event_id: previous_id.to_string(),
			});
		}
	}

	let structural_key = crate::rooms::state_hamt::room_structural_key(room_id);

	// Start from the current root's lattice and apply only the changed entries.
	// Re-hashing the full resolved state would make every state event O(S) even
	// though the tree mutation itself is only O(D log32 S).
	let base_lattice = self
		.services
		.state
		.get_root_lattice(&current_root_handle)
		.await;
	let lattice = match base_lattice {
		| Some(mut lattice) => {
			for delta in &deltas {
				delta.apply(&mut lattice);
			}
			lattice
		},
		| None => {
			// No usable base lattice: rebuild from the resolved state.
			let mut lattice = rezzy::incremental::LtHash::default();
			for ((ty, sk), id) in &state {
				lattice.insert(ty.to_string().as_str(), sk.as_str(), id.as_str());
			}
			lattice
		},
	};

	// Copy-on-write from the current root: only the changed spines are written.
	// Materializing the whole tree here would rewrite every node on every
	// incoming state event.
	self.services.globals.with_cork_and_flush(|| {
		self.services.state.persist_state_hamt_mutations(
			room_id,
			&structural_key,
			&current_root_handle,
			mutations,
			&lattice,
			&deltas,
		)
	})
}

#[implement(super::Service)]
pub fn state_resolution<'a, StateSets>(
	&'a self,
	room_id: &RoomId,
	room_version: &'a RoomVersionId,
	state_sets: StateSets,
	prefetch_cache: Option<&PduCache>,
) -> Result<StateMap<OwnedEventId>>
where
	StateSets: Iterator<Item = &'a StateMap<OwnedEventId>> + Clone + Send,
{
	let state_sets_vec: Vec<&StateMap<OwnedEventId>> = state_sets.collect();
	let num_maps = state_sets_vec.len();

	if num_maps == 0 {
		return Ok(StateMap::new());
	}
	if num_maps == 1 {
		return Ok(copy_state_map(state_sets_vec[0]));
	}

	let lean_state_sets: Vec<rezzy::SharedState<String>> = state_sets_vec
		.iter()
		.map(|map| {
			let mut ss = rezzy::SharedState::new();
			for ((ty, sk), id) in *map {
				ss.insert((ty.to_string().into(), sk.to_string()), id.to_string());
			}
			ss
		})
		.collect();

	// Map room version early
	let version = crate::rooms::auth_adapter::try_state_res_version(room_version)?;

	let timeline = &self.services.timeline;
	let prefetch_cache_ref = prefetch_cache;
	let meta = &self.services.pdu_metadata;
	let prefetched_auth_context: HashMap<OwnedEventId, conduwuit_core::PduEvent> =
		if version.is_v2_1_plus() {
			let starting_events: Vec<OwnedEventId> = lean_state_sets
				.iter()
				.flat_map(rezzy::PersistentOrdMap::values)
				.filter_map(|event_id| OwnedEventId::parse(event_id.as_str()).ok())
				.collect();
			match timeline.get_mtxdb_auth_context(room_id, &starting_events) {
				| Ok(events) => events
					.into_iter()
					.map(|event| (event.event_id.clone(), event))
					.collect(),
				| Err(error) => {
					debug!(
						%error,
						room_id = %room_id,
						"Failed to preload mtxdb auth context; using event-by-event lookup"
					);
					HashMap::new()
				},
			}
		} else {
			HashMap::new()
		};
	let prefetched_auth_context_ref = &prefetched_auth_context;
	let fetch_pdu = move |eid: &OwnedEventId| -> Option<conduwuit_core::PduEvent> {
		// This synchronous provider may block only on database-pool I/O. The
		// prefetch cache uses a synchronous lock so cache hits never depend on
		// another executor task making progress.
		let do_fetch = |eid: &OwnedEventId| {
			smol::block_on(async {
				if let Some(cache) = prefetch_cache_ref {
					let cached = cache.read().get(eid).cloned();
					if let Some(pdu) = cached {
						return Some(pdu.as_ref().clone());
					}
				}

				let mut pdu = prefetched_auth_context_ref
					.get(eid)
					.cloned()
					.or_else(|| timeline.get_pdu_in_room(room_id, eid).ok())?;
				let rejected = match meta.is_event_rejected(&pdu.event_id) {
					| Ok(rejected) => rejected,
					| Err(error) => {
						warn!(
							%error,
							event_id = %pdu.event_id,
							"state_res: failed to read rejection flag; treating event as unavailable"
						);
						return None;
					},
				};
				if rejected {
					// An auth failure is a verdict about the event; keep it, like
					// Synapse does, and keep the event out of resolved state.
					// Rejections of another kind on a timeline event are stale.
					// If the reason can't be read, keep the rejection.
					let auth_failed =
						meta.get_rejection_reason(&pdu.event_id)
							.map_or(true, |reason| {
								reason.is_some_and(|reason| {
									reason
									== crate::rooms::pdu_metadata::RejectionCode::AuthCheckFailed
										.tag()
								})
							});
					if !auth_failed && timeline.non_outlier_pdu_exists(&pdu.event_id).await {
						warn!(
							event_id = %pdu.event_id,
							"state_res: clearing stale rejection flag on timeline event"
						);
						if let Err(error) = meta.unmark_event_rejected(&pdu.event_id) {
							warn!(%error, event_id = %pdu.event_id, "state_res: failed to clear stale rejection flag");
						}
						pdu.rejected = false;
					} else {
						pdu.rejected = true;
					}
				}
				Some(pdu)
			})
		};

		do_fetch(eid)
	};

	let provider = LocalArenaProvider {
		global_cache: &self.services.short.leanevent_cache,
		arena: typed_arena::Arena::new(),
		version,
		fetch_pdu,
	};

	let resolved_lean = resolve_complete(room_version, version, &lean_state_sets, |eid| {
		<_ as rezzy::basespec::rezzy_types::EventProvider<String, rezzy::JsonValue>>::get_event(
			&provider, eid,
		)
		.cloned()
	})
	.inspect_err(|error| {
		warn!(%room_id, %error, "State resolution requires a complete auth context");
	})?;

	// Convert back to Ruma StateMap
	let mut resolved = StateMap::new();
	for ((ty_str, sk_str), eid_str) in resolved_lean {
		let ty: StateEventType = ty_str.to_string().into();
		let sk: conduwuit_core::matrix::StateKey = sk_str.into();
		if let Ok(eid) = OwnedEventId::parse(eid_str.as_str()) {
			resolved.insert((ty, sk), eid);
		}
	}

	Ok(resolved)
}

/// Resolve state after loading everything the resolver will read. Rezzy panics
/// if an event it needs is missing, or for some events silently resolves without
/// it, so a gap has to be found before it runs.
fn resolve_complete<F>(
	room_version: &RoomVersionId,
	version: rezzy::StateResVersion,
	state_sets: &[rezzy::SharedState<String>],
	fetch: F,
) -> Result<rezzy::SharedState<String>>
where
	F: FnMut(&String) -> Option<rezzy::LeanEvent<String, rezzy::JsonValue>>,
{
	if let Some((first, others)) = state_sets.split_first()
		&& others.iter().all(|state| state == first)
	{
		return Ok(first.clone());
	}

	let starting: Vec<String> = if version == rezzy::StateResVersion::V1 {
		// V1 has no auth difference, so it never reads the unconflicted state.
		rezzy::resolve::multi::partition_state_maps(
			state_sets.iter().map(|state| state.iter()),
			state_sets.len(),
		)
		.1
	} else {
		state_sets
			.iter()
			.flat_map(|state| state.values().cloned())
			.collect()
	};
	let context = collect_auth_context(starting, fetch)?;

	Ok(if version.is_v2_1_plus() {
		rezzy::resolve::multi::resolve_state_maps(state_sets, &context, version)
	} else {
		resolve_lazy(room_version, version, state_sets, &context)
	})
}

/// Resolve V2-and-below state. Rezzy's stable rules reject every event of an
/// MSC3389 room, so those rooms name their own rules.
fn resolve_lazy(
	room_version: &RoomVersionId,
	version: rezzy::StateResVersion,
	state_sets: &[rezzy::SharedState<String>],
	provider: &impl rezzy::basespec::rezzy_types::EventProvider<String, rezzy::JsonValue>,
) -> rezzy::SharedState<String> {
	use rezzy::resolve::multi;

	let auth_diff = None::<Vec<String>>;
	if conduwuit_core::info::room_version::is_msc3389(room_version) {
		multi::resolve_state_maps_lazy_with_diff_with(
			rezzy::unstable::msc3389::Msc3389,
			state_sets,
			provider,
			auth_diff,
			version,
		)
	} else {
		multi::resolve_state_maps_lazy_with_diff(state_sets, provider, auth_diff, version)
	}
}

// The given events and their complete auth chains, or an error naming an event
// that cannot be fetched.
fn collect_auth_context<I, F>(
	starting: I,
	mut fetch: F,
) -> Result<HashMap<String, rezzy::LeanEvent<String, rezzy::JsonValue>>>
where
	I: IntoIterator<Item = String>,
	F: FnMut(&String) -> Option<rezzy::LeanEvent<String, rezzy::JsonValue>>,
{
	let mut context = HashMap::new();
	let mut queue: std::collections::VecDeque<String> = starting.into_iter().collect();
	while let Some(id) = queue.pop_front() {
		if context.contains_key(&id) {
			continue;
		}
		let event = fetch(&id)
			.ok_or_else(|| err!(Database("State resolution auth context is incomplete: {id}")))?;
		for parent in &event.auth_events {
			if !context.contains_key(parent) {
				queue.push_back(parent.clone());
			}
		}
		context.insert(id, event);
	}
	Ok(context)
}

/// The power level of an event's sender according to its auth events, or `None`
/// if one that may decide it cannot be fetched.
fn sender_power_level_from_auth<F>(
	version: rezzy::StateResVersion,
	pdu: &conduwuit_core::PduEvent,
	mut fetch_auth: F,
) -> Option<i64>
where
	F: FnMut(&OwnedEventId) -> Option<conduwuit_core::PduEvent>,
{
	if pdu.kind == slipstream::events::TimelineEventType::RoomCreate {
		return Some(i64::MAX);
	}

	// Room version 12+ ("explicitly privilege room creators", see
	// `RoomVersion::explicitly_privilege_room_creators` and the auth-rules
	// checks in `state_res::event_auth`): the room creator, and any user
	// listed in the create event's `additional_creators`, always sort with
	// `i64::MAX` power for state-resolution purposes -- this overrides
	// whatever (if anything) the power-levels event says about them.
	let explicitly_privilege_room_creators = version.is_v2_1_plus();

	// Scan the full auth chain up-front so both the create event and a
	// power-levels event can be found regardless of which order they appear
	// in `auth_events` -- a PL-bearing event must not return before the
	// creator-privilege override below has had a chance to apply.
	let mut create_pdu = None;
	let mut pl_level = None;

	for auth_event_id in &pdu.auth_events {
		if create_pdu.is_some() && pl_level.is_some() {
			break;
		}

		let auth_pdu = fetch_auth(auth_event_id)?;

		if auth_pdu.kind == slipstream::events::TimelineEventType::RoomCreate
			&& auth_pdu.state_key.as_deref() == Some("")
		{
			create_pdu = Some(auth_pdu);
			continue;
		}

		if pl_level.is_some()
			|| auth_pdu.kind != slipstream::events::TimelineEventType::RoomPowerLevels
			|| auth_pdu.state_key.as_deref() != Some("")
		{
			continue;
		}

		let content_val: slipstream::json::Value =
			slipstream::codec::from_str(auth_pdu.content.get())
				.unwrap_or(slipstream::json::Value::Null);
		let parse_intlike = |value: &slipstream::json::Value| {
			value
				.as_i64()
				.or_else(|| value.as_str().and_then(|s| s.parse().ok()))
		};

		let level = content_val
			.get("users")
			.and_then(slipstream::json::Value::as_object)
			.and_then(|users| users.get(pdu.sender.as_str()))
			.and_then(parse_intlike)
			.or_else(|| content_val.get("users_default").and_then(parse_intlike))
			.unwrap_or(0);

		pl_level = Some(level);
	}

	let Some(create_pdu) = create_pdu.as_ref() else {
		return Some(pl_level.unwrap_or(0));
	};

	if explicitly_privilege_room_creators {
		// Room version 12+: creator status is determined solely by "sent the
		// create event" or "listed in `additional_creators`" -- the deprecated
		// `creator` content field is a pre-v11 concept and irrelevant here (see
		// `state_res::event_auth`'s identical v12 check on `sender_power_level`).
		let is_v12_creator = create_pdu.sender == pdu.sender
			|| slipstream::codec::from_str::<
				slipstream::events::room::create::RoomCreateEventContent,
			>(create_pdu.content.get())
			.is_ok_and(|create_content| {
				create_content
					.additional_creators
					.as_ref()
					.is_some_and(|creators| creators.iter().any(|creator| creator == &pdu.sender))
			});

		if is_v12_creator {
			return Some(i64::MAX);
		}

		return Some(pl_level.unwrap_or(0));
	}

	if pl_level.is_some() {
		return pl_level;
	}

	// Pre-v12 fallback: with no power-levels event found in the auth chain,
	// only the room's original creator gets an implicit power level of 100.
	#[allow(deprecated)]
	let is_pre_v12_creator =
		create_pdu.sender == pdu.sender
			|| slipstream::codec::from_str::<
				slipstream::events::room::create::RoomCreateEventContent,
			>(create_pdu.content.get())
			.is_ok_and(|create_content| {
				create_content
					.creator
					.as_ref()
					.is_some_and(|creator| creator == &pdu.sender)
			});

	Some(if is_pre_v12_creator { 100 } else { 0 })
}

fn pdu_to_lean(
	pdu: &conduwuit_core::PduEvent,
	power_level: i64,
) -> rezzy::LeanEvent<String, rezzy::JsonValue> {
	let content_val =
		rezzy::JsonValue::parse(pdu.content.get()).expect("PDU content must be valid JSON");
	rezzy::LeanEvent {
		event_id: pdu.event_id.to_string(),
		event_type: pdu.kind.to_string(),
		state_key: pdu.state_key.as_ref().map(|k| format!("{k}")),
		power_level,
		origin_server_ts: pdu.origin_server_ts,
		sender: pdu.sender.to_string(),
		content: content_val,
		prev_events: pdu.prev_events.iter().map(|id| format!("{id}")).collect(),
		auth_events: pdu.auth_events.iter().map(|id| format!("{id}")).collect(),
		depth: pdu.depth,
		rejected: pdu.rejected,
		..Default::default()
	}
}

#[cfg(test)]
mod auth_context_tests {
	use super::*;

	fn event(id: &str, parents: &[&str]) -> rezzy::LeanEvent<String, rezzy::JsonValue> {
		rezzy::LeanEvent {
			event_id: id.to_owned(),
			auth_events: parents.iter().map(|id| (*id).to_owned()).collect(),
			..Default::default()
		}
	}

	#[test]
	fn a_forked_msc3389_room_resolves_like_v10() {
		use crate::rooms::auth_adapter::{forked_room, to_state_res_version};

		for id in ["10", "org.matrix.msc3389.10"] {
			let version = RoomVersionId::try_from(id).unwrap();
			let events = forked_room::events(id);
			let resolved = resolve_lazy(
				&version,
				to_state_res_version(&version),
				&forked_room::states(&events),
				&events,
			);
			let topic = resolved.get(&("m.room.topic".into(), String::new()));
			assert_eq!(topic.map(String::as_str), Some(forked_room::WINNER), "version {id}");
			assert_eq!(resolved.len(), 4, "version {id}");
		}
	}

	/// The resolver panics on most of these, and resolves without the others.
	#[test]
	fn a_missing_event_fails_resolution_in_every_room_version() {
		use crate::rooms::auth_adapter::{forked_room, to_state_res_version};

		for id in ["1", "6", "10", "org.matrix.msc3389.10", "12"] {
			let version = RoomVersionId::try_from(id).unwrap();
			let resolver = to_state_res_version(&version);
			let events = forked_room::events(id);
			let states = forked_room::states(&events);
			let resolve = |missing: &str| {
				resolve_complete(&version, resolver, &states, |id| {
					(id != missing).then(|| events.get(id).cloned()).flatten()
				})
			};
			resolve("").unwrap();
			for missing in ["create", "join", "power", "topic_a", "topic_b"] {
				let missing = format!("${missing}:example.org");
				let error = resolve(&missing).map(|_| ()).unwrap_err().to_string();
				assert!(error.contains(&missing), "version {id}: {error}");
			}
		}
	}

	/// States which agree need no events at all.
	#[test]
	fn identical_states_resolve_without_events() {
		use crate::rooms::auth_adapter::{forked_room, to_state_res_version};

		let version = RoomVersionId::V10;
		let state = forked_room::states(&forked_room::events("10")).remove(0);
		let resolved = resolve_complete(
			&version,
			to_state_res_version(&version),
			&[state.clone(), state.clone()],
			|_| None,
		)
		.unwrap();
		assert!(resolved == state);
	}

	/// A sender's power is not guessed from an incomplete set of auth events.
	#[test]
	fn power_level_is_unknown_while_an_auth_event_is_missing() {
		let pdu = |id: &str, kind: &str, content: &str, auth: &str| {
			let event_id = OwnedEventId::parse(format!("${id}:example.org")).unwrap();
			let json = slipstream::codec::from_str(&format!(
				r#"{{"room_id":"!r:example.org","sender":"@alice:example.org","type":"{kind}",
				"state_key":"","content":{content},"origin_server_ts":1,"depth":1,
				"prev_events":[],"auth_events":[{auth}],"hashes":{{"sha256":""}},
				"signatures":{{}}}}"#
			))
			.unwrap();
			conduwuit_core::PduEvent::from_id_val(&event_id, json, None).unwrap()
		};
		let create = pdu("create", "m.room.create", r#"{"creator":"@alice:example.org"}"#, "");
		let power =
			pdu("power", "m.room.power_levels", r#"{"users":{"@alice:example.org":50}}"#, "");
		let topic = pdu(
			"topic",
			"m.room.topic",
			"{}",
			r#""$create:example.org","$power:example.org""#,
		);
		let level = |known: &[&conduwuit_core::PduEvent]| {
			sender_power_level_from_auth(rezzy::StateResVersion::V2, &topic, |id| {
				known
					.iter()
					.find(|event| event.event_id == *id)
					.map(|event| (*event).clone())
			})
		};
		assert_eq!(level(&[&create, &power]), Some(50));
		// Without the power levels, the creator would seem to have 100.
		assert_eq!(level(&[&create]), None);
	}

	#[test]
	fn missing_transitive_ancestor_errors_with_all_starting_bodies_present() {
		let events = HashMap::from([
			("left".to_owned(), event("left", &["parent"])),
			("right".to_owned(), event("right", &["parent"])),
			("parent".to_owned(), event("parent", &["missing"])),
		]);
		let error = collect_auth_context(["left".to_owned(), "right".to_owned()], |id| {
			events.get(id).cloned()
		})
		.unwrap_err();
		assert!(error.to_string().contains("missing"));
	}

	#[test]
	fn missing_starting_event_returns_error_instead_of_reaching_resolver() {
		collect_auth_context(["missing".to_owned()], |_| None)
			.map(|_| ())
			.unwrap_err();
	}

	#[test]
	fn shared_ancestors_and_duplicate_roots_are_fetched_once() {
		let events = HashMap::from([
			("left".to_owned(), event("left", &["parent", "root"])),
			("right".to_owned(), event("right", &["parent"])),
			("parent".to_owned(), event("parent", &["root"])),
			("root".to_owned(), event("root", &[])),
		]);
		let mut reads = HashMap::<String, usize>::new();
		let context = collect_auth_context(["left", "right", "left"].map(str::to_owned), |id| {
			*reads.entry(id.clone()).or_default() += 1;
			events.get(id).cloned()
		})
		.unwrap();
		assert_eq!(context.len(), events.len());
		assert!(reads.values().all(|count| *count == 1));
		rezzy::auth::roaring::AuthGraph::try_build(&context).unwrap();
	}
}
