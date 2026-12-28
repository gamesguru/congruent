//! Adapter layer bridging continuwuity's `PduEvent` types to rezzy's
//! `LeanEvent` and `StateProvider` interfaces.
//!
//! This enables using `rezzy::auth::check_auth` as a drop-in replacement
//! for slipstream's `state_res::event_auth::auth_check` throughout the codebase.
//!
//! `Pdu` implements `rezzy::RawEvent` directly (in `pdu.rs`), so
//! `ParsedEvent::new(&pdu)` gives you `DagNode + EventLike` with zero
//! boilerplate.

use std::collections::HashMap;

use conduwuit_core::{
	Result,
	matrix::{Event, PduEvent, state_key::StateKey, state_res::RoomVersion},
};
use rezzy::{LeanEvent, StateResVersion, auth::StateProvider};
use slipstream::{RoomVersionId, events::StateEventType};

/// Map a slipstream `RoomVersionId` to rezzy's `StateResVersion`.
///
/// Delegates to `RoomVersion::new()` which already has the canonical
/// version→state_res mapping, then converts to rezzy's enum.
///
/// # Errors
///
/// Returns an error on unrecognized room versions (via `RoomVersion::new()`).
pub fn try_state_res_version(room_version_id: &RoomVersionId) -> Result<StateResVersion> {
	let rv = RoomVersion::new(room_version_id)?;

	Ok(if rv.state_res == RoomVersion::V1.state_res {
		StateResVersion::V1
	} else if rv.state_res == RoomVersion::V12.state_res {
		StateResVersion::V2_1
	} else {
		StateResVersion::V2
	})
}

/// Infallible form of [`try_state_res_version`], for callers that have already
/// checked that the room version is supported.
///
/// # Panics
///
/// Panics on unrecognized room versions (via `RoomVersion::new()`).
#[must_use]
pub fn to_state_res_version(room_version_id: &RoomVersionId) -> StateResVersion {
	try_state_res_version(room_version_id).expect("unsupported room version")
}

/// Convert any `Event` into a `LeanEvent<String>` suitable for rezzy's
/// auth checking and state resolution APIs.
#[must_use]
pub fn pdu_to_lean<E: Event>(pdu: &E) -> LeanEvent<String> {
	let content =
		rezzy::JsonValue::parse(pdu.content().get()).expect("PDU content must be valid JSON");
	LeanEvent {
		event_id: pdu.event_id().to_string(),
		event_type: pdu.kind().to_string(),
		sender: pdu.sender().to_string(),
		state_key: pdu.state_key().map(str::to_owned),
		content,
		prev_events: pdu.prev_events().map(|id| format!("{id}")).collect(),
		auth_events: pdu.auth_events().map(|id| format!("{id}")).collect(),
		origin_server_ts: pdu.origin_server_ts().get(),
		depth: pdu.depth(),
		..Default::default()
	}
}

/// A `StateProvider` backed by a pre-built HashMap of auth events,
/// keyed by `(event_type, state_key)`.
///
/// This is the primary adapter for all auth check callsites that already
/// have their auth events collected (handle_outlier_pdu, upgrade_outlier_pdu,
/// create.rs).
pub struct PduStateProvider {
	/// Auth events converted to LeanEvent, keyed by (type, state_key).
	events: HashMap<(String, Option<String>), LeanEvent<String>>,
}

impl PduStateProvider {
	/// Build a state provider from a HashMap keyed by `(StateEventType,
	/// StateKey)`.
	///
	/// This is the format used by slipstream's auth_check callsites.
	#[must_use]
	pub fn from_ruma_map(auth_events: &HashMap<(StateEventType, StateKey), PduEvent>) -> Self {
		let events = auth_events
			.iter()
			.map(|((ty, sk), pdu)| {
				let key = (ty.to_string(), Some(sk.to_string()));
				(key, pdu_to_lean(pdu))
			})
			.collect();

		Self { events }
	}

	/// Build a state provider from a HashMap keyed by
	/// `(StateEventType, SmallString)` (the format used in create.rs).
	#[must_use]
	pub fn from_smallstr_map(
		auth_events: &HashMap<
			(StateEventType, conduwuit_core::smallstr::SmallString<[u8; 48]>),
			PduEvent,
		>,
	) -> Self {
		let events = auth_events
			.iter()
			.map(|((ty, sk), pdu)| {
				let key = (ty.to_string(), Some(sk.to_string()));
				(key, pdu_to_lean(pdu))
			})
			.collect();

		Self { events }
	}

	/// Add the `m.room.create` event explicitly to the state provider.
	///
	/// This is necessary for Room Versions 11/12 (v12+), where `m.room.create`
	/// is omitted from the event's `auth_events` list but is still required by
	/// state resolution and auth checks.
	#[must_use]
	pub fn with_create_event<E: Event>(mut self, create_event: Option<&E>) -> Self {
		if let Some(pdu) = create_event {
			let key = (StateEventType::RoomCreate.to_string(), Some(String::new()));
			self.events.insert(key, pdu_to_lean(pdu));
		}
		self
	}

	/// Build a state provider from the current room state by fetching key
	/// auth events from the database.
	///
	/// Fetches `m.room.create`, `m.room.power_levels`, and `m.room.join_rules`
	/// from the room's current state snapshot. This is useful for query-style
	/// checks (e.g. `rezzy::auth::user::user_can_invite`) where a pre-built
	/// auth events map is not available.
	pub async fn from_room_state(
		room_id: &slipstream::RoomId,
		state_accessor: &crate::rooms::state_accessor::Service,
	) -> Self {
		let mut events = HashMap::new();

		// Fetch power levels (most important for PL queries)
		if let Ok(pdu) = state_accessor
			.room_state_get(room_id, &StateEventType::RoomPowerLevels, "")
			.await
		{
			let key = (StateEventType::RoomPowerLevels.to_string(), Some(String::new()));
			events.insert(key, pdu_to_lean(&pdu));
		}

		// Fetch create event (needed for V12+ implicit creator PL)
		if let Ok(pdu) = state_accessor
			.room_state_get(room_id, &StateEventType::RoomCreate, "")
			.await
		{
			let key = (StateEventType::RoomCreate.to_string(), Some(String::new()));
			events.insert(key, pdu_to_lean(&pdu));
		}

		// Fetch join rules (needed for restricted join checks)
		if let Ok(pdu) = state_accessor
			.room_state_get(room_id, &StateEventType::RoomJoinRules, "")
			.await
		{
			let key = (StateEventType::RoomJoinRules.to_string(), Some(String::new()));
			events.insert(key, pdu_to_lean(&pdu));
		}

		Self { events }
	}
}

impl StateProvider<String> for PduStateProvider {
	fn get_event(&self, event_type: &str, state_key: &str) -> Option<&LeanEvent<String>> {
		let key_owned = (event_type.to_owned(), Some(state_key.to_owned()));
		self.events.get(&key_owned)
	}
}

/// Run Rezzy's auth check on a PDU and log the reason for rejection.
pub fn rezzy_auth_check<S: StateProvider<String>>(
	pdu: &PduEvent,
	state: &S,
	room_version: &RoomVersionId,
) -> bool {
	match check_auth(&pdu_to_lean(pdu), state, room_version) {
		| Ok(()) => true,
		| Err(e) => {
			conduwuit::error!("rezzy auth check failed: {e}");
			false
		},
	}
}

/// The room version whose auth-event selection applies to `room_version`.
///
/// Rezzy's `auth_types_for_event` only knows stable versions, and leaves the
/// authorising user out of restricted joins for any other. MSC3389 selects auth
/// events exactly as v10 does.
#[must_use]
pub fn auth_selection_version(room_version: &RoomVersionId) -> &str {
	if conduwuit_core::info::room_version::is_msc3389(room_version) {
		RoomVersionId::V10.as_str()
	} else {
		room_version.as_str()
	}
}

fn check_auth(
	event: &LeanEvent,
	state: &impl StateProvider<String>,
	room_version: &RoomVersionId,
) -> Result<(), rezzy::auth::AuthError<String>> {
	let version = to_state_res_version(room_version);
	// V2 selects the resolver, but auth also checks the declared version in m.room.create.
	if conduwuit_core::info::room_version::is_msc3389(room_version) {
		rezzy::auth::check_auth_with_rules::<rezzy::unstable::msc3389::Msc3389, _>(
			event, state, version, None,
		)
	} else {
		rezzy::auth::check_auth(event, state, version, None)
	}
}

/// Convenience wrapper bundling a [`PduStateProvider`] with the resolved
/// [`StateResVersion`] for a room.  Eliminates boilerplate at call sites
/// that need both.
pub struct RoomStateProvider {
	pub provider: PduStateProvider,
	pub version: StateResVersion,
}

impl RoomStateProvider {
	/// Build from the current room state.
	///
	/// # Errors
	///
	/// Returns an error if the room version cannot be determined (missing
	/// create event, DB corruption, or nonexistent room).
	pub async fn new(
		room_id: &slipstream::RoomId,
		state_accessor: &crate::rooms::state_accessor::Service,
	) -> Result<Self> {
		let provider = PduStateProvider::from_room_state(room_id, state_accessor).await;

		let version = state_accessor.get_state_res_version(room_id).await?;

		Ok(Self { provider, version })
	}
}

/// A room whose topic was set twice at once, for testing state resolution.
#[cfg(test)]
pub(crate) mod forked_room {
	use std::collections::HashMap;

	use rezzy::{LeanEvent, SharedState};

	pub(crate) const MERGE: &str = "$merge:example.org";
	pub(crate) const FORKS: [&str; 2] = ["$topic_a:example.org", "$topic_b:example.org"];
	/// Both topics have the same power behind them, so the later one wins.
	pub(crate) const WINNER: &str = FORKS[1];

	pub(crate) fn events(room_version: &str) -> HashMap<String, LeanEvent> {
		const ALICE: &str = "@alice:example.org";
		let create = format!(r#"{{"creator":"{ALICE}","room_version":"{room_version}"}}"#);
		let power = format!(r#"{{"users":{{"{ALICE}":100}}}}"#);
		let topic = |name: &str| format!(r#"{{"topic":"{name}"}}"#);
		let join = r#"{"membership":"join"}"#.to_owned();
		let auth: &[&str] = &["create", "join", "power"];
		[
			("create", "m.room.create", Some(""), create, &[][..], &[][..]),
			("join", "m.room.member", Some(ALICE), join, &["create"], &["create"]),
			("power", "m.room.power_levels", Some(""), power, &["join"], &["create", "join"]),
			("topic_a", "m.room.topic", Some(""), topic("a"), &["power"], auth),
			("topic_b", "m.room.topic", Some(""), topic("b"), &["power"], auth),
			("merge", "m.room.message", None, "{}".to_owned(), &["topic_a", "topic_b"], auth),
		]
		.into_iter()
		.zip(1_u32..)
		.map(|((name, kind, state_key, content, prev, auth), position)| {
			let id = |name: &&str| format!("${name}:example.org");
			let event = LeanEvent {
				event_id: id(&name),
				event_type: kind.to_owned(),
				sender: ALICE.to_owned(),
				state_key: state_key.map(str::to_owned),
				content: rezzy::JsonValue::parse(&content).unwrap(),
				prev_events: prev.iter().map(id).collect(),
				auth_events: auth.iter().map(id).collect(),
				power_level: 100,
				origin_server_ts: position.into(),
				depth: position.into(),
				..Default::default()
			};
			(event.event_id.clone(), event)
		})
		.collect()
	}

	/// The room state on each side of the fork.
	pub(crate) fn states(events: &HashMap<String, LeanEvent>) -> Vec<SharedState<String>> {
		FORKS
			.iter()
			.map(|topic| {
				let mut state = SharedState::new();
				for id in
					["$create:example.org", "$join:example.org", "$power:example.org", topic]
				{
					let event = &events[id];
					state.insert(
						(event.event_type.clone().into(), event.state_key.clone().unwrap()),
						id.to_owned(),
					);
				}
				state
			})
			.collect()
	}
}

#[cfg(test)]
mod tests {
	use std::collections::HashMap;

	use rezzy::{LeanEvent, StateResVersion, auth::StateProvider};

	use super::*;

	/// Build a minimal LeanEvent for testing.
	fn make_lean(event_type: &str, state_key: Option<&str>, sender: &str) -> LeanEvent<String> {
		LeanEvent {
			event_id: format!("$test_{event_type}:example.org"),
			event_type: event_type.to_owned(),
			sender: sender.to_owned(),
			state_key: state_key.map(str::to_owned),
			content: rezzy::JsonValue::Object(std::collections::BTreeMap::default()),
			prev_events: vec![],
			auth_events: vec![],
			origin_server_ts: 1_000_000,
			depth: 1,
			..Default::default()
		}
	}

	#[test]
	fn msc3389_restricted_join_cites_the_authorising_user() {
		let content = rezzy::JsonValue::parse(
			r#"{"membership":"join","join_authorised_via_users_server":"@admin:example.org"}"#,
		)
		.unwrap();
		let cites_admin = |id: &str| {
			let version = RoomVersionId::try_from(id).unwrap();
			rezzy::auth::auth_types_for_event(
				"m.room.member",
				"@bob:example.org",
				Some("@bob:example.org"),
				&content,
				to_state_res_version(&version),
				auth_selection_version(&version),
			)
			.contains(&("m.room.member".to_owned(), "@admin:example.org".to_owned()))
		};
		assert!(cites_admin("org.matrix.msc3389.10"));
		assert!(cites_admin("10"));
		assert!(!cites_admin("7"), "restricted joins start at v8");
	}

	#[test]
	fn msc3389_create_and_join_pass_auth() {
		let sender = "@alice:example.org";
		let mut create = make_lean("m.room.create", Some(""), sender);
		create.content = rezzy::JsonValue::parse(
			r#"{"creator":"@alice:example.org","room_version":"org.matrix.msc3389.10"}"#,
		)
		.unwrap();
		let mut provider = PduStateProvider { events: HashMap::new() };
		let version = RoomVersionId::try_from("org.matrix.msc3389.10").unwrap();
		assert!(check_auth(&create, &provider, &RoomVersionId::V10).is_err());
		check_auth(&create, &provider, &version).unwrap();
		provider
			.events
			.insert(("m.room.create".into(), Some(String::new())), create.clone());
		let mut join = make_lean("m.room.member", Some(sender), sender);
		join.content = rezzy::JsonValue::parse(r#"{"membership":"join"}"#).unwrap();
		join.prev_events.push(create.event_id.clone());
		join.auth_events.push(create.event_id);
		check_auth(&join, &provider, &version).unwrap();
	}

	// -----------------------------------------------------------------
	// Regression: state resolution matched raw version strings and sent the
	// experimental V10-based room versions to the V12 algorithm.
	// -----------------------------------------------------------------
	#[test]
	fn state_res_version_covers_every_known_room_version() {
		let version = |id: &str| {
			try_state_res_version(&RoomVersionId::try_from(id).expect("valid room version"))
		};

		assert_eq!(version("1").unwrap(), StateResVersion::V1);
		for id in ["2", "3", "4", "5", "6", "7", "8", "9", "10", "11"] {
			assert_eq!(version(id).unwrap(), StateResVersion::V2, "room version {id}");
		}
		assert_eq!(version("12").unwrap(), StateResVersion::V2_1);

		for id in ["org.matrix.msc3389.10", "org.matrix.msc4311.10"] {
			assert_eq!(version(id).unwrap(), StateResVersion::V2, "room version {id}");
		}

		assert!(version("org.example.unknown").is_err(), "unknown versions must not be guessed");
	}

	// -----------------------------------------------------------------
	// Regression: PduStateProvider lookups must not panic on missing keys
	// -----------------------------------------------------------------
	// The `check_current_state_auth` bug (fixed in the `.unwrap_or(false)`
	// change) was caused by error propagation turning auth lookup failures
	// into hard rejections. This test verifies the StateProvider impl
	// gracefully returns None for missing state keys instead of panicking.
	#[test]
	fn state_provider_returns_none_for_missing_keys() {
		let provider = PduStateProvider { events: HashMap::new() };

		assert!(
			provider.get_event("m.room.create", "").is_none(),
			"empty state provider must return None, not panic"
		);
		assert!(
			provider.get_event("m.room.power_levels", "").is_none(),
			"missing power levels must return None"
		);
		assert!(
			provider
				.get_event("m.room.member", "@alice:example.org")
				.is_none(),
			"missing member must return None"
		);
	}

	// -----------------------------------------------------------------
	// Regression: rezzy_auth_check must return false (not panic) on
	// completely empty state — matching the old slipstream .unwrap_or(false)
	// -----------------------------------------------------------------
	// When check_current_state_auth encounters an error building the
	// state provider (e.g. room version lookup fails during federation
	// join setup), the contract is: return false → soft-fail. The auth
	// check itself must also handle degenerate inputs gracefully.
	#[test]
	fn auth_check_with_empty_state_returns_false() {
		let provider = PduStateProvider { events: HashMap::new() };

		// A non-create event with no auth state should fail auth, not panic
		let lean = make_lean("m.room.message", None, "@alice:example.org");

		// We can't easily construct a PduEvent here without the full
		// deserialization pipeline, but we CAN verify the StateProvider +
		// rezzy contract directly:
		let result = rezzy::auth::check_auth(&lean, &provider, StateResVersion::V2, None);

		// Must be Err (auth fails), not panic
		assert!(result.is_err(), "auth check with no state must fail gracefully, got Ok");
	}

	// -----------------------------------------------------------------
	// Verify state_key mapping: Some("") must NOT become None
	// -----------------------------------------------------------------
	// The rezzy migration had a bug where empty state_keys were mapped
	// to None instead of Some(""). This test ensures the PduStateProvider
	// always wraps state_keys as Some().
	#[test]
	fn state_provider_maps_empty_state_key_as_some() {
		let mut events = HashMap::new();
		let lean = make_lean("m.room.create", Some(""), "@alice:example.org");
		events.insert(("m.room.create".to_owned(), Some(String::new())), lean);

		let provider = PduStateProvider { events };

		// Lookup with empty string must find the event
		assert!(
			provider.get_event("m.room.create", "").is_some(),
			"empty state_key must be stored as Some(\"\"), not None"
		);
	}
}
