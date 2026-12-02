//! MSC4499 event-backed key retention: pin the key bodies that verified an
//! event before the event is recorded as accepted.

use std::sync::{Arc, RwLock};

use conduwuit::{Result, err, implement, warn};
use conduwuit_mtxdb::{
	StorageError,
	server_keys::{KeySighting, ObservedKey, PinEvidence, PinnedKey, ServerKeysAdapter},
};
use slipstream::{
	CanonicalJsonObject, EventId, OwnedEventId, OwnedServerName, RoomVersionId,
	signatures::{required_keys, verify_event},
};

use super::{
	PubKeyMap,
	get::{KeyHistoryCache, invalidate_key_history_cache},
	verify::isolate_origin_signatures,
};

/// Whether `error` is a deferral rather than a rejection.
#[must_use]
pub fn is_deferral(error: &conduwuit::Error) -> bool {
	matches!(error, conduwuit::Error::ServerKeyEvidenceDeferred(_))
}

/// A freshly fetched signed response offered as proof for a pin.
///
/// Owned so the pin can move it to a blocking thread. The payload's signature
/// must have been checked before it is offered.
#[derive(Clone, Debug)]
pub struct KeyPinEvidence {
	pub origin: OwnedServerName,
	pub sighting: KeySighting,
	pub received_ms: u64,
	pub payload: Vec<u8>,
	pub observed: Vec<ObservedKey>,
}

impl KeyPinEvidence {
	fn view(&self) -> PinEvidence<'_> {
		PinEvidence {
			origin: self.origin.as_bytes(),
			sighting: self.sighting,
			received_ms: self.received_ms,
			payload: &self.payload,
			observed: &self.observed,
		}
	}
}

/// Drop every key that `keys` still verifies the event without. Each key left
/// is one the verification cannot do without.
fn needed_keys(
	mut keys: PubKeyMap,
	event: &CanonicalJsonObject,
	room_version: &RoomVersionId,
) -> PubKeyMap {
	let candidates: Vec<_> = keys
		.iter()
		.flat_map(|(origin, set)| {
			set.keys()
				.map(move |key_id| (origin.clone(), key_id.clone()))
		})
		.collect();
	for (origin, key_id) in candidates {
		let mut without = keys.clone();
		if let Some(set) = without.get_mut(&origin) {
			set.remove(&key_id);
			if set.is_empty() {
				without.remove(&origin);
			}
		}
		if verify_event(&without, event, room_version).is_ok() {
			keys = without;
		}
	}
	keys
}

/// Pin the remote key bodies that verify `json`, and sync them to disk.
///
/// Call this once the event has passed signature and auth checks, and before it
/// is recorded as accepted. It only reads local key records and never fetches.
///
/// An error means the event must not be accepted yet: either no retained body
/// verifies it, or the body that does has no retained signed payload. Neither
/// says the event's signature is bad. Events that need only this server's keys,
/// carry no signatures, or bypass signature checks by configuration have
/// nothing to pin.
#[implement(super::Service)]
pub async fn pin_accepted_event(
	&self,
	event_id: &EventId,
	json: &CanonicalJsonObject,
	room_version: &RoomVersionId,
) -> Result {
	self.pin_accepted_event_with_evidence(event_id, json, room_version, &[])
		.await
}

/// Like [`pin_accepted_event`], but a body with no retained signed payload may
/// be proven by one of `evidence`, which is stored in the same transaction as
/// the pin. Use this after fetching a fresh response when the retained history
/// and the pending copies both lack the body.
#[implement(super::Service)]
pub async fn pin_accepted_event_with_evidence(
	&self,
	event_id: &EventId,
	json: &CanonicalJsonObject,
	room_version: &RoomVersionId,
	evidence: &[KeyPinEvidence],
) -> Result {
	let Some(pins) = self
		.event_key_pins(event_id, json, room_version, evidence)
		.await?
	else {
		return Ok(());
	};
	self.commit_event_pins(vec![pins], evidence).await
}

/// Pin the key bodies of several accepted events with one disk sync.
///
/// Every event is verified and its pins computed before anything is written,
/// so a missing body defers the whole call and a caller cannot publish state
/// whose authorization evidence was only partly verified. The pins are then
/// written one event at a time; a storage failure part-way can leave the
/// earlier events' pins in place. That only retains keys longer than necessary
/// and the caller still sees the failure.
#[implement(super::Service)]
pub async fn pin_accepted_events(
	&self,
	events: &[(OwnedEventId, CanonicalJsonObject)],
	room_version: &RoomVersionId,
) -> Result {
	let mut pins = Vec::with_capacity(events.len());
	for (event_id, json) in events {
		if let Some(event_pins) = self
			.event_key_pins(event_id, json, room_version, &[])
			.await?
		{
			pins.push(event_pins);
		}
	}
	self.commit_event_pins(pins, &[]).await
}

/// The key bodies one event needs pinned.
struct EventKeyPins {
	event_id: OwnedEventId,
	pins: Vec<PinnedKey>,
	origins: Vec<OwnedServerName>,
}

/// Verify `json` and collect the pins it needs. `None` means the event needs
/// no pins: it is bypassed, signed only by this server, or carries no
/// signatures.
#[implement(super::Service)]
async fn event_key_pins(
	&self,
	event_id: &EventId,
	json: &CanonicalJsonObject,
	room_version: &RoomVersionId,
	evidence: &[KeyPinEvidence],
) -> Result<Option<EventKeyPins>> {
	if self
		.services
		.server
		.config
		.bypassed_signature_events
		.iter()
		.any(|bypassed| bypassed.as_str() == event_id.as_str())
	{
		return Ok(None);
	}

	let mut event = json.clone();
	if !matches!(room_version, RoomVersionId::V1 | RoomVersionId::V2) {
		event.remove("event_id");
	}
	let event = isolate_origin_signatures(&event, room_version);
	let Ok(required) = required_keys(&event, room_version) else {
		return Ok(None);
	};
	if required
		.keys()
		.all(|origin| self.services.globals.server_is_ours(origin))
	{
		return Ok(None);
	}

	// The bound bodies; the retained alternatives are added by the search.
	// Apply the event-time validity and retirement policy here too: a record
	// that is merely unexpired now must not be used for an event outside its
	// validity window just because it is the current binding.
	let event_ts = json
		.get("origin_server_ts")
		.and_then(slipstream::json::Value::as_i64)
		.and_then(|ts| u64::try_from(ts).ok())
		.map(slipstream::MilliSecondsSinceUnixEpoch);
	let validity_policy = super::get::validity_policy_for_version(room_version);
	let mut bound = PubKeyMap::new();
	for (origin, key_ids) in &required {
		for key_id in key_ids {
			let body = if self.services.globals.server_is_ours(origin) {
				self.verify_keys.get(key_id).map(|key| key.key.clone())
			} else {
				self.db
					.mtxdb_keys
					.read_key(origin.as_bytes(), key_id.as_str().as_bytes())
					.map_err(|error| {
						err!(Database("Failed to read signing key of {origin}: {error}"))
					})?
					.filter(|key| !key.is_evicted())
					.filter(|key| {
						let Some(event_ts) = event_ts else {
							return false;
						};
						match key.retirement_ts() {
							| Some(expired_ts) => event_ts.0 <= expired_ts,
							| None =>
								validity_policy != super::get::ValidUntilPolicy::Enforce
									|| key.valid_until_ts >= event_ts.0,
						}
					})
					.map(|key| slipstream::sswire::Base64::new(key.key))
			};
			if let Some(body) = body {
				bound
					.entry(origin.clone())
					.or_default()
					.insert(key_id.clone(), body);
			}
		}
	}

	// The fresh response may carry a body that is not bound locally, for
	// example because the key store declined it. It came from the origin and
	// its signature was checked, so let verification consider it too.
	let Some((_, verified_with)) = self
		.verify_with_retained_key_bodies_and_evidence(&event, room_version, &bound, evidence)
		.await
	else {
		return Err(conduwuit::Error::ServerKeyEvidenceDeferred(
			format!("{event_id}: no retained key body verifies it").into(),
		));
	};

	let keys = {
		let event = event.clone();
		let room_version = room_version.clone();
		self.services
			.server
			.runtime()
			.spawn_blocking(move || needed_keys(verified_with, &event, &room_version))
			.await?
	};
	let pins: Vec<PinnedKey> = keys
		.iter()
		.filter(|(origin, _)| !self.services.globals.server_is_ours(origin))
		.flat_map(|(origin, set)| {
			set.iter().map(move |(key_id, body)| PinnedKey {
				origin: origin.as_bytes().to_vec(),
				key_id: key_id.as_str().as_bytes().to_vec(),
				body: body.as_bytes().to_vec(),
			})
		})
		.collect();
	if pins.is_empty() {
		return Ok(None);
	}

	let origins = required
		.keys()
		.filter(|origin| !self.services.globals.server_is_ours(origin))
		.cloned()
		.collect();
	Ok(Some(EventKeyPins {
		event_id: event_id.to_owned(),
		pins,
		origins,
	}))
}

/// Commit `events` in one blocking task. Every event's evidence is offered to
/// its own pin, and the key-history cache is cleared for every origin after
/// the batch, whatever it returns.
#[implement(super::Service)]
async fn commit_event_pins(
	&self,
	events: Vec<EventKeyPins>,
	evidence: &[KeyPinEvidence],
) -> Result {
	if events.is_empty() {
		return Ok(());
	}
	let adapter = self.db.mtxdb_keys.clone();
	let key_history = self.key_history.clone();
	let evidence = evidence.to_vec();
	self.services
		.server
		.runtime()
		.spawn_blocking(move || {
			if evidence.is_empty() {
				// No fresh response to offer: every event can use the plain
				// native pin, and one sync covers the whole batch.
				let batch: Vec<(Vec<u8>, Vec<PinnedKey>)> = events
					.iter()
					.map(|event| (event.event_id.as_bytes().to_vec(), event.pins.clone()))
					.collect();
				let result = adapter.pin_events(&batch);
				for event in &events {
					for origin in &event.origins {
						invalidate_key_history_cache(&key_history, origin);
					}
				}
				return result;
			}
			let evidence: Vec<PinEvidence<'_>> =
				evidence.iter().map(KeyPinEvidence::view).collect();
			events.iter().try_for_each(|event| {
				pin_and_invalidate(
					&adapter,
					&key_history,
					event.event_id.as_bytes(),
					&event.pins,
					&event.origins,
					&evidence,
				)
			})
		})
		.await?
		.map_err(|error| match error {
			// Only missing evidence is a deferral. A failed commit, sync or
			// corrupt record must still abort the transaction.
			| StorageError::NotFound(_) => conduwuit::Error::ServerKeyEvidenceDeferred(
				format!("cannot pin accepted event keys: {error}").into(),
			),
			| other => err!(Database("Failed to pin accepted event keys: {other}")),
		})
}

/// Drop the pins of an event that will not be accepted.
///
/// A body stays pinned while another event references it. The key-history
/// cache is cleared for every origin the released pins named, so a later
/// lookup cannot keep using a body whose evidence was removed.
#[implement(super::Service)]
pub async fn release_event_keys(&self, event_id: &EventId) -> Result {
	self.release_event_keys_in_room(event_id, None).await
}

/// Release event pins while retaining the room id for a durable retry if the
/// storage operation fails after the event body has been deleted.
#[implement(super::Service)]
pub async fn release_event_keys_in_room(
	&self,
	event_id: &EventId,
	room_id: Option<&slipstream::RoomId>,
) -> Result {
	let room_id = room_id.map(slipstream::OwnedRoomId::from);
	let adapter = self.db.mtxdb_keys.clone();
	let key_history = self.key_history.clone();
	let id = event_id.to_owned();
	let result = self
		.services
		.server
		.runtime()
		.spawn_blocking(move || release_event_keys_blocking(&adapter, &key_history, &id))
		.await?;
	if let Err(error) = &result {
		self.defer_pin_release(event_id, room_id.as_ref(), error);
	}
	result.map_err(|error| err!(Database("Failed to release keys for {event_id}: {error}")))
}

/// Whether any key body is currently pinned for `event_id`. A release drops all
/// of an event's pins together, so `true` means none have been released.
#[implement(super::Service)]
pub fn has_event_pins(&self, event_id: &EventId) -> Result<bool> {
	self.db
		.mtxdb_keys
		.read_event_pins(event_id.as_bytes())
		.map(|pins| !pins.is_empty())
		.map_err(|error| err!(Database("Failed to read key pins of {event_id}: {error}")))
}

/// Release an event's pins without queueing another retry on failure.
///
/// The deferred worker already owns this event's retry schedule. Calling
/// [`Self::release_event_keys`] from the worker would write a fresh entry that
/// the worker immediately replaces with its own reschedule, so the extra write
/// is redundant; if the worker's write then failed, the fresh record would also
/// have reset the attempt count and delay.
#[implement(super::Service)]
pub async fn release_event_keys_for_retry(&self, event_id: &EventId) -> Result {
	let adapter = self.db.mtxdb_keys.clone();
	let key_history = self.key_history.clone();
	let id = event_id.to_owned();
	self.services
		.server
		.runtime()
		.spawn_blocking(move || release_event_keys_blocking(&adapter, &key_history, &id))
		.await?
		.map_err(|error| err!(Database("Failed to release keys for {event_id}: {error}")))
}

impl super::Service {
	/// Persist a release request for [`mark_event_rejected`], which is itself
	/// synchronous. The worker performs the release under the room locks after
	/// rechecking that the event is still rejected or no longer retained.
	///
	/// Events that never had pins are the common case and are left alone, so
	/// rejections cannot fill the release queue. If the pin lookup fails, the
	/// release is queued to be safe.
	///
	/// If queuing fails, the same locked check and release runs in a spawned
	/// task, because this caller may already hold a room lock. That fallback is
	/// best effort: if it fails or the server stops first, it is not retried and
	/// the pins stay.
	///
	/// [`mark_event_rejected`]: crate::rooms::pdu_metadata::Service::mark_event_rejected
	pub fn release_event_keys_now(&self, event_id: &EventId) -> Result {
		// Most rejected events were never pinned. Queueing a release for every
		// one would let unrelated rejections fill the release queue and compete
		// with events waiting for key evidence, so check first. A read failure
		// means we cannot tell and must queue to be safe.
		match self.db.mtxdb_keys.read_event_pins(event_id.as_bytes()) {
			| Ok(pins) if pins.is_empty() => return Ok(()),
			| Ok(_) => (),
			| Err(error) => warn!(
				%event_id,
				"Cannot read signing-key pins before rejecting; queueing a release: {error}"
			),
		}
		if let Err(error) = self
			.services
			.event_handler
			.defer_pin_release_in_room(event_id, None)
		{
			// If the release queue is full or storage failed, try the release
			// once now instead of leaving the pins with no attempt.
			warn!(
				%event_id,
				"Could not queue signing-key pin release; releasing in the background: {error}"
			);
			let event_handler = Arc::clone(&self.services.event_handler);
			let event_id = event_id.to_owned();
			// Dropping the handle detaches the task.
			drop(self.services.server.runtime().spawn(async move {
				let room_id = event_handler.event_room_id(&event_id);
				if let Err(error) = event_handler
					.release_unneeded_pins(&event_id, room_id.as_ref())
					.await
				{
					warn!(
						%event_id,
						"Failed to release signing-key pins after queueing failed: {error}"
					);
				}
			}));
		}
		Ok(())
	}

	fn defer_pin_release(
		&self,
		event_id: &EventId,
		room_id: Option<&slipstream::RoomId>,
		cause: &StorageError,
	) {
		if let Err(error) = self
			.services
			.event_handler
			.defer_pin_release_in_room(event_id, room_id)
		{
			warn!(
				%event_id,
				?cause,
				"Could not queue a retry for failed signing-key pin release: {error}"
			);
		}
	}
}

/// Shared body of the blocking and synchronous release paths.
fn release_event_keys_blocking(
	adapter: &ServerKeysAdapter,
	key_history: &RwLock<KeyHistoryCache>,
	event_id: &EventId,
) -> Result<(), StorageError> {
	let pins = adapter.read_event_pins(event_id.as_bytes())?;
	// Most rejected events were never pinned, and skipping the sync keeps that
	// common case cheap.
	if pins.is_empty() {
		return Ok(());
	}
	adapter.release_event_keys(event_id.as_bytes())?;
	for pin in &pins {
		let Ok(origin) = std::str::from_utf8(&pin.origin) else {
			continue;
		};
		let Ok(origin) = OwnedServerName::parse(origin) else {
			continue;
		};
		invalidate_key_history_cache(key_history, &origin);
	}
	Ok(())
}

/// Pin `pins`, which may move pending copies into the history, then drop the
/// cached history of `origins`.
///
/// The cache is cleared whatever the pin returns. A failed commit costs one
/// extra history read; a failed sync after the commit may already have moved a
/// copy, and a retry could not verify the event from the stale cache.
fn pin_and_invalidate(
	adapter: &ServerKeysAdapter,
	key_history: &RwLock<KeyHistoryCache>,
	event_id: &[u8],
	pins: &[PinnedKey],
	origins: &[OwnedServerName],
	evidence: &[PinEvidence<'_>],
) -> Result<(), StorageError> {
	let result = adapter.pin_event_keys_with_evidence(event_id, pins, evidence);
	for origin in origins {
		invalidate_key_history_cache(key_history, origin);
	}
	result
}

#[cfg(test)]
mod tests {
	use std::{
		path::PathBuf,
		sync::{
			Arc,
			atomic::{AtomicU64, Ordering},
		},
	};

	use conduwuit::{
		Server,
		config::{Config, RawConfig},
		log::{Log, LogLevelReloadHandles, capture},
	};
	use conduwuit_mtxdb::server_keys::{
		KeyIssueKind, KeyLimits, KeySighting, KeyUpdate, ObservedKey, PinnedKey,
	};
	use slipstream::{
		MilliSecondsSinceUnixEpoch, OwnedServerName, OwnedServerSigningKeyId, RoomVersionId,
		api::federation::discovery::{ServerSigningKeys, VerifyKey},
		sswire::{Base64, Raw},
	};

	use super::{super::get::validity_policy_for_version, pin_and_invalidate};
	use crate::Services;

	static TEST_DB_COUNTER: AtomicU64 = AtomicU64::new(0);

	struct TestDb(PathBuf);

	impl Drop for TestDb {
		fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.0); }
	}

	// A body held only by a pending copy must still be found after the first pin
	// moves the copy into the history, with no key update or restart between.
	#[conduwuit_macros::async_test]
	async fn a_second_event_finds_a_body_the_first_pin_moved_from_pending() {
		let _serial = crate::DB_TEST_MUTEX.lock().await;
		let _ = rustls::crypto::ring::default_provider().install_default();
		let count = TEST_DB_COUNTER.fetch_add(1, Ordering::Relaxed);
		let db_path = std::env::temp_dir()
			.join(format!("conduwuit_pending_pin_test_{}_{count}", std::process::id()));
		let _ = std::fs::remove_dir_all(&db_path);
		let _guard = TestDb(db_path.clone());
		let config_raw = RawConfig::from_toml(&format!(
			r#"
				server_name = "test.conduwuit.local"
				database_path = "{}"
				"#,
			db_path.to_string_lossy().replace('\\', "/")
		))
		.expect("failed to parse test config");
		let config = Config::new(&config_raw).expect("failed to validate test config");
		let runtime_handle = ();
		let server = Arc::new(Server::new(config, Some(&runtime_handle), Log {
			reload: LogLevelReloadHandles,
			capture: Arc::new(capture::State),
		}));
		let services = Services::build(server).expect("failed to build test services");
		let service = &services.server_keys;

		let origin: OwnedServerName = "origin.example".try_into().unwrap();
		let now = MilliSecondsSinceUnixEpoch::now().0;
		let valid_until_ts = now.saturating_add(3_600_000);
		// Store a response listing one key, with room for one retained payload.
		let publish = |key_id: &OwnedServerSigningKeyId, body: &Base64| {
			let mut keys = ServerSigningKeys::new(
				origin.clone(),
				MilliSecondsSinceUnixEpoch(valid_until_ts),
			);
			keys.verify_keys
				.insert(key_id.clone(), VerifyKey::new(body.clone()));
			let raw = Raw::new(&keys).unwrap();
			let observed = [ObservedKey {
				key_id: key_id.as_str().as_bytes().to_vec(),
				key: body.as_bytes().to_vec(),
				valid_until_ts,
				expired_ts: None,
			}];
			service
				.db
				.mtxdb_keys
				.update(&KeyUpdate {
					origin: origin.as_bytes(),
					sighting: KeySighting::Notary,
					source: b"notary",
					observed: &observed,
					now_ms: now,
					notary: Some(raw.get().as_bytes()),
					promotion_window_ms: 1_000,
					snapshot: false,
					limits: KeyLimits {
						signed_payloads: 1,
						..KeyLimits::default()
					},
				})
				.unwrap()
		};
		publish(&"ed25519:a".try_into().unwrap(), &Base64::new(vec![1_u8; 32]));
		let key_id: OwnedServerSigningKeyId = "ed25519:b".try_into().unwrap();
		let body = Base64::new(vec![2_u8; 32]);
		assert!(
			publish(&key_id, &body)
				.issues
				.iter()
				.any(|issue| issue.kind == KeyIssueKind::PayloadDeclined),
			"the second payload must only be pending"
		);

		let lookup = || {
			service.retained_event_key_bodies(
				&origin,
				&key_id,
				MilliSecondsSinceUnixEpoch(now),
				validity_policy_for_version(&RoomVersionId::V12),
				&[],
			)
		};
		let pins = [PinnedKey {
			origin: origin.as_bytes().to_vec(),
			key_id: key_id.as_str().as_bytes().to_vec(),
			body: body.as_bytes().to_vec(),
		}];
		let pin = |event_id: &[u8]| {
			pin_and_invalidate(
				&service.db.mtxdb_keys,
				&service.key_history,
				event_id,
				&pins,
				std::slice::from_ref(&origin),
				&[],
			)
		};

		let expected = std::slice::from_ref(&body);
		// Found in the pending copy; this also caches a history without it.
		assert_eq!(lookup().as_slice(), expected);
		pin(b"$one").unwrap();
		// The copy has moved, so a stale cache would find nothing here.
		assert_eq!(lookup().as_slice(), expected);
		pin(b"$two").unwrap();

		// Releasing one event's pins must drop only its reference: the other
		// event still needs the same body.
		let event_id = slipstream::EventId::parse("$one").unwrap();
		assert_eq!(
			service
				.db
				.mtxdb_keys
				.read_event_pins(event_id.as_bytes())
				.unwrap()
				.len(),
			1
		);
		service.release_event_keys(&event_id).await.unwrap();
		assert!(
			service
				.db
				.mtxdb_keys
				.read_event_pins(event_id.as_bytes())
				.unwrap()
				.is_empty()
		);
		// The other event still references the body, so its pin must survive.
		assert_eq!(
			service
				.db
				.mtxdb_keys
				.read_event_pins(b"$two")
				.unwrap()
				.len(),
			1
		);
		assert_eq!(lookup().as_slice(), expected);
	}
}
