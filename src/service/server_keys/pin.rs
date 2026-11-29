//! MSC4499 event-backed key retention: pin the key bodies that verified an
//! event before the event is recorded as accepted.

use std::sync::RwLock;

use conduwuit::{Result, err, implement};
use conduwuit_mtxdb::{
	StorageError,
	server_keys::{KeySighting, ObservedKey, PinEvidence, PinnedKey, ServerKeysAdapter},
};
use slipstream::{
	CanonicalJsonObject, EventId, OwnedServerName, RoomVersionId,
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
	if self
		.services
		.server
		.config
		.bypassed_signature_events
		.iter()
		.any(|bypassed| bypassed.as_str() == event_id.as_str())
	{
		return Ok(());
	}

	let mut event = json.clone();
	if !matches!(room_version, RoomVersionId::V1 | RoomVersionId::V2) {
		event.remove("event_id");
	}
	let event = isolate_origin_signatures(&event, room_version);
	let Ok(required) = required_keys(&event, room_version) else {
		return Ok(());
	};
	if required
		.keys()
		.all(|origin| self.services.globals.server_is_ours(origin))
	{
		return Ok(());
	}

	// The bound bodies; the retained alternatives are added by the search.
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
		return Ok(());
	}

	let adapter = self.db.mtxdb_keys.clone();
	let id = event_id.to_owned();
	let key_history = self.key_history.clone();
	let origins: Vec<_> = required
		.keys()
		.filter(|origin| !self.services.globals.server_is_ours(origin))
		.cloned()
		.collect();
	let evidence = evidence.to_vec();
	self.services
		.server
		.runtime()
		.spawn_blocking(move || {
			let evidence: Vec<PinEvidence<'_>> =
				evidence.iter().map(KeyPinEvidence::view).collect();
			pin_and_invalidate(&adapter, &key_history, id.as_bytes(), &pins, &origins, &evidence)
		})
		.await?
		.map_err(|error| match error {
			// Only missing evidence is a deferral. A failed commit, sync or
			// corrupt record must still abort the transaction.
			| StorageError::NotFound(_) => conduwuit::Error::ServerKeyEvidenceDeferred(
				format!("{event_id}: cannot pin its keys: {error}").into(),
			),
			| other => err!(Database("Failed to pin keys for {event_id}: {other}")),
		})
}

/// Drop the pins of an event that will not be accepted.
///
/// A body stays pinned while another event references it. The key-history
/// cache is cleared for every origin the released pins named, so a later
/// lookup cannot keep using a body whose evidence was removed.
#[implement(super::Service)]
pub async fn release_event_keys(&self, event_id: &EventId) -> Result {
	let adapter = self.db.mtxdb_keys.clone();
	let key_history = self.key_history.clone();
	let id = event_id.to_owned();
	self.services
		.server
		.runtime()
		.spawn_blocking(move || {
			let pins = adapter.read_event_pins(id.as_bytes())?;
			adapter.release_event_keys(id.as_bytes())?;
			for pin in &pins {
				let Ok(origin) = std::str::from_utf8(&pin.origin) else {
					continue;
				};
				let Ok(origin) = OwnedServerName::parse(origin) else {
					continue;
				};
				invalidate_key_history_cache(&key_history, &origin);
			}
			Ok::<(), StorageError>(())
		})
		.await?
		.map_err(|error| err!(Database("Failed to release keys for {event_id}: {error}")))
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
	}
}
