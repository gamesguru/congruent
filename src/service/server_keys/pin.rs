//! MSC4499 event-backed key retention: pin the key bodies that verified an
//! event before the event is recorded as accepted.

use conduwuit::{Result, err, implement};
use conduwuit_mtxdb::server_keys::PinnedKey;
use slipstream::{
	CanonicalJsonObject, EventId, RoomVersionId,
	signatures::{required_keys, verify_event},
};

use super::{PubKeyMap, verify::isolate_origin_signatures};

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

	let Some((_, verified_with)) = self
		.verify_with_retained_key_bodies(&event, room_version, &bound)
		.await
	else {
		return Err(err!(Database("Deferring {event_id}: no retained key body verifies it")));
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
	self.services
		.server
		.runtime()
		.spawn_blocking(move || adapter.pin_event_keys(id.as_bytes(), &pins))
		.await?
		.map_err(|error| err!(Database("Deferring {event_id}: cannot pin its keys: {error}")))
}
