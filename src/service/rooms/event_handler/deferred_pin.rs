//! Events deferred until their MSC4499 signing-key evidence can be pinned.
//!
//! A pin failure is not a bad signature: the key body or its signed payload is
//! simply not available yet. Instead of failing the whole federation
//! transaction, the event is recorded here and retried with capped backoff.
//! Each retry re-enters the normal incoming-PDU path, which fetches missing
//! keys as part of verification.

use std::{
	str::FromStr,
	sync::atomic::{AtomicBool, Ordering},
};

use conduwuit::{Result, debug_warn, err, warn};
use database::Json;
use futures::StreamExt;
use slipstream::{
	CanonicalJsonObject, EventId, MilliSecondsSinceUnixEpoch, OwnedServerSigningKeyId, RoomId,
	RoomVersionId, ServerName,
	codec::{DeError, Deserialize as CodecDeserialize, Serialize as CodecSerialize},
	endpoint::body_field,
	json::Value,
};

use super::Service;

/// Refuse new deferrals past either bound, so both record count and retained
/// bytes stay finite. At capacity, the sender gets a transient response.
const MAX_DEFERRED: usize = 4_096;
const MAX_DEFERRED_BYTES: usize = 256 * 1024 * 1024;
const MAX_DEFERRED_ENTRY_BYTES: usize = 128 * 1024;
const MAX_RETRIES_PER_PASS: usize = 100;
const BASE_DELAY_SECS: u64 = 2;
const MAX_DELAY_SECS: u64 = 3_600;
static QUEUE_FULL_WARNED: AtomicBool = AtomicBool::new(false);

type DeferredEvent = (EventId, RoomId, ServerName, RoomVersionId, CanonicalJsonObject);

#[derive(Clone, Debug)]
struct DeferredPin {
	room_id: String,
	origin: String,
	event: String,
	room_version: String,
	attempts: u32,
	created_ms: u64,
	next_ms: u64,
}

impl CodecSerialize for DeferredPin {
	fn to_json(&self) -> Value {
		let mut object = slipstream::ObjectBuilder::new();
		object.field("room_id", &self.room_id);
		object.field("origin", &self.origin);
		object.field("event", &self.event);
		object.field("room_version", &self.room_version);
		object.field("attempts", &self.attempts);
		object.field("created_ms", &self.created_ms);
		object.field("next_ms", &self.next_ms);
		object.finish()
	}
}

impl CodecDeserialize for DeferredPin {
	fn from_json(value: &Value) -> Result<Self, DeError> {
		Ok(Self {
			room_id: body_field(Some(value), "room_id")?,
			origin: body_field(Some(value), "origin")?,
			event: body_field(Some(value), "event")?,
			room_version: body_field(Some(value), "room_version")?,
			attempts: body_field(Some(value), "attempts")?,
			created_ms: body_field(Some(value), "created_ms")?,
			next_ms: body_field(Some(value), "next_ms")?,
		})
	}
}

database::codec_value_impls!(DeferredPin);

impl Service {
	/// Record an event whose key evidence is not available yet.
	pub async fn defer_pin_event(
		&self,
		event_id: &EventId,
		room_id: &RoomId,
		origin: &ServerName,
		event: &CanonicalJsonObject,
		room_version: &RoomVersionId,
	) -> Result<()> {
		let _guard = self.db.deferred_pin_lock.lock().await;

		let now = MilliSecondsSinceUnixEpoch::now().0;
		let record = DeferredPin {
			room_id: room_id.to_string(),
			origin: origin.to_string(),
			event: slipstream::codec::to_string(event),
			room_version: room_version.to_string(),
			attempts: 0,
			created_ms: now,
			next_ms: now,
		};
		let encoded_len = slipstream::codec::to_string(&record).len();
		if encoded_len > MAX_DEFERRED_ENTRY_BYTES {
			return Err(err!(Database("deferred key-pin entry exceeds its size limit")));
		}

		let entries = self.db.deferred_pins.raw_entries()?;
		// A redelivery must not consume another slot or reset an existing
		// retry schedule. Database keys for event IDs are their UTF-8 bytes.
		if entries
			.iter()
			.any(|(key, _)| key.as_slice() == event_id.as_str().as_bytes())
		{
			return Ok(());
		}
		let bytes = entries
			.iter()
			.fold(0_usize, |sum, (_, value)| sum.saturating_add(value.len()));
		if entries.len() >= MAX_DEFERRED || bytes.saturating_add(encoded_len) > MAX_DEFERRED_BYTES
		{
			if !QUEUE_FULL_WARNED.swap(true, Ordering::Relaxed) {
				warn!(
					"Deferred key-pin queue is full; new events will be retried by their sender"
				);
			}
			return Err(err!(Database("deferred key-pin queue is full")));
		}

		self.db
			.deferred_pins
			.try_put(event_id.as_str(), Json(record))
			.map_err(|error| err!(Database("failed to persist deferred key pin: {error}")))?;
		QUEUE_FULL_WARNED.store(false, Ordering::Relaxed);

		Ok(())
	}

	/// Retry every entry that is due, oldest deadline first.
	pub(super) async fn retry_deferred_pins(&self) -> Result<()> {
		let now = MilliSecondsSinceUnixEpoch::now().0;
		let mut due = Vec::new();
		{
			let mut stream = self.db.deferred_pins.stream::<'_, String, DeferredPin>();
			while let Some(item) = stream.next().await {
				match item {
					| Ok((key, record)) if record.next_ms <= now => due.push((key, record)),
					| Ok(_) => (),
					| Err(error) => warn!("Failed to read deferred key-pin entry: {error}"),
				}
			}
		}

		due.sort_by_key(|(_, record)| record.next_ms);
		due.truncate(MAX_RETRIES_PER_PASS);
		for (key, record) in due {
			self.retry_one_pin(&key, record, now).await;
		}

		Ok(())
	}

	async fn retry_one_pin(&self, key: &str, record: DeferredPin, now: u64) {
		let (event_id, room_id, origin, room_version, event) = match parse_record(key, &record) {
			| Ok(parsed) => parsed,
			| Err(error) => {
				if let Err(remove_error) = self.db.deferred_pins.try_remove(&key) {
					warn!(%key, "Failed to remove undecodable deferred key-pin entry: {remove_error}");
				}
				warn!(%key, "Dropping undecodable deferred key-pin entry: {error}");
				return;
			},
		};

		// Force a fresh signed response before taking the room lock.
		// `get_event_keys` and `server_request_coalesced` can both return a
		// locally stored key without contacting the origin, which is exactly
		// the case where the signed payload evidence is missing. A rollover
		// request always contacts the origin, and the response itself is kept
		// as evidence for a pin the retained history cannot prove.
		let mut evidence = Vec::new();
		if let Ok(required) = slipstream::signatures::required_keys(&event, &room_version) {
			for (key_origin, key_ids) in &required {
				if self.services.globals.server_is_ours(key_origin) {
					continue;
				}
				let needed = key_ids;
				evidence.extend(
					self.refresh_deferred_keys(&event_id, key_origin, needed)
						.await,
				);
			}
		}

		let _guard = self.mutex_federation.lock(&room_id).await;
		let event_for_pin = event.clone();
		let result = self
			.handle_incoming_pdu(&origin, &room_id, &event_id, event, true, &room_version)
			.await;
		// The handler reached the pin only after its signature and room-auth
		// checks, so a deferral here means those passed. Prove the pin with the
		// freshly fetched response and let the handler finish the append.
		let result = match result {
			| Err(error) if crate::server_keys::is_deferral(&error) && !evidence.is_empty() =>
				match self
					.services
					.server_keys
					.pin_accepted_event_with_evidence(
						&event_id,
						&event_for_pin,
						&room_version,
						&evidence,
					)
					.await
				{
					| Ok(()) =>
						self.handle_incoming_pdu(
							&origin,
							&room_id,
							&event_id,
							event_for_pin,
							true,
							&room_version,
						)
						.await,
					| Err(pin_error) => Err(pin_error),
				},
			| other => other,
		};
		match result {
			| Ok(Some(_)) =>
				if !self.finish(key, &event_id).await {
					self.reschedule(key, record, now, &event_id);
				},
			| Ok(None) =>
				if self.event_finished(&event_id).await {
					if !self.finish(key, &event_id).await {
						self.reschedule(key, record, now, &event_id);
					}
				} else {
					self.reschedule(key, record, now, &event_id);
				},
			| Err(error) if crate::server_keys::is_deferral(&error) => {
				self.reschedule(key, record, now, &event_id);
			},
			| Err(error) =>
				if self.event_finished(&event_id).await {
					if !self.finish(key, &event_id).await {
						self.reschedule(key, record, now, &event_id);
					}
				} else {
					debug_warn!(
						%event_id,
						"Deferred event failed for a non-deferral reason; keeping it: {error}"
					);
					self.reschedule(key, record, now, &event_id);
				},
		}
	}

	/// Force a fresh signed response from `origin`, falling back to the
	/// configured notaries when the origin is offline or its response does not
	/// carry a key the event needs. The response is stored through the normal
	/// update path, and returned as evidence for a pin the retained history
	/// cannot prove.
	async fn refresh_deferred_keys(
		&self,
		event_id: &EventId,
		origin: &ServerName,
		needed: &[OwnedServerSigningKeyId],
	) -> Vec<crate::server_keys::KeyPinEvidence> {
		let mut evidence = Vec::new();
		// With notary-only key resolution configured, the origin must not be
		// contacted even as a recovery backstop.
		if !self.services.server.config.only_query_trusted_key_servers {
			let direct = self
				.services
				.server_keys
				.server_request_rollover_coalesced(origin)
				.await;
			match direct {
				| Ok(raw) => {
					let received_ms = MilliSecondsSinceUnixEpoch::now().0;
					match self
						.services
						.server_keys
						.add_signing_keys(&raw, crate::server_keys::FetchSource::Direct)
						.await
					{
						| Ok(_) => {
							match self.services.server_keys.pin_evidence(
								&raw,
								crate::server_keys::FetchSource::Direct,
								received_ms,
							) {
								| Ok(offer) => evidence.push(offer),
								| Err(error) => debug_warn!(
									%event_id,
									"Deferred key response from {origin} cannot be offered as \
									 evidence: {error}"
								),
							}
						},
						| Err(error) => {
							debug_warn!(
								%event_id,
								"Deferred key response from {origin} was not stored: {error}"
							);
						},
					}
				},
				| Err(error) => {
					debug_warn!(%event_id, "Deferred key fetch from {origin} failed: {error}");
				},
			}
		}

		if self.evidence_covers(&evidence, needed, origin).await {
			return evidence;
		}
		for notary in self.services.globals.trusted_servers() {
			let Ok(responses) = self
				.services
				.server_keys
				.notary_request(notary, origin)
				.await
			else {
				continue;
			};
			for raw in responses {
				let received_ms = MilliSecondsSinceUnixEpoch::now().0;
				if self
					.services
					.server_keys
					.add_signing_keys(&raw, crate::server_keys::FetchSource::Notary)
					.await
					.is_ok()
				{
					if let Ok(offer) = self.services.server_keys.pin_evidence(
						&raw,
						crate::server_keys::FetchSource::Notary,
						received_ms,
					) {
						evidence.push(offer);
					}
				}
			}
			if self.evidence_covers(&evidence, needed, origin).await {
				return evidence;
			}
		}
		evidence
	}

	/// Whether the evidence seen so far carries, for `origin`, every key the
	/// event needs. A response for another server, or one with a different body
	/// under the same key id, cannot prove this event even if it was stored.
	async fn evidence_covers(
		&self,
		evidence: &[crate::server_keys::KeyPinEvidence],
		needed: &[OwnedServerSigningKeyId],
		origin: &ServerName,
	) -> bool {
		let bound = self.services.server_keys.verify_keys_for(origin).await;
		needed.iter().all(|key_id| {
			evidence.iter().any(|offer| {
				offer.origin.as_str() == origin.as_str()
					&& offer.observed.iter().any(|observed| {
						observed.key_id.as_slice() == key_id.as_str().as_bytes()
							&& bound
								.get(key_id)
								.is_none_or(|key| key.key.as_bytes() == observed.key.as_slice())
					})
			})
		})
	}

	/// Whether the event has reached a final state, so the entry can be
	/// removed. A failed pin alone leaves `is_event_accepted` true, so that
	/// must not be used as “finished”.
	async fn event_finished(&self, event_id: &EventId) -> bool {
		self.services.timeline.get_pdu_id(event_id).await.is_ok()
			// Retryable rejections (for example a missing auth event or a
			// processing timeout) must stay queued.
			|| self
				.services
				.pdu_metadata
				.is_event_permanently_rejected(event_id)
				.unwrap_or(false)
			|| self
				.services
				.pdu_metadata
				.is_event_soft_failed(event_id)
				.unwrap_or(false)
	}

	/// Remove the entry once the event is settled and every required pin
	/// release succeeded. Returns `false` when the entry must be retried
	/// instead, so a failed release can never lose the event.
	async fn finish(&self, key: &str, event_id: &EventId) -> bool {
		// A permanently rejected event must not keep key bodies pinned. A
		// soft-failed event still uses them for authorization, so it keeps
		// them.
		match self
			.services
			.pdu_metadata
			.is_event_permanently_rejected(event_id)
		{
			| Ok(true) =>
				if let Err(error) = self.services.server_keys.release_event_keys(event_id).await {
					warn!(
						%event_id,
						"Failed to release keys of rejected deferred event; keeping it: {error}"
					);
					return false;
				},
			| Ok(false) => (),
			| Err(error) => {
				warn!(
					%event_id,
					"Cannot check whether the deferred event is rejected; keeping it: {error}"
				);
				return false;
			},
		}
		if let Err(error) = self.db.deferred_pins.try_remove(&key) {
			warn!(%event_id, "Failed to remove finished deferred key-pin entry: {error}");
			return false;
		}
		true
	}

	/// Keep the entry until it is resolved. Evidence that never arrives must
	/// not make the event disappear, so there is no attempt or age cutoff; the
	/// backoff is capped and the queue bounds refuse new entries instead.
	fn reschedule(&self, key: &str, mut record: DeferredPin, now: u64, event_id: &EventId) {
		record.attempts = record.attempts.saturating_add(1);
		record.next_ms = now.saturating_add(backoff_ms(record.attempts));
		if let Err(error) = self.db.deferred_pins.try_put(key, Json(record)) {
			warn!(%event_id, "Failed to reschedule deferred key-pin entry: {error}");
		}
	}
}

fn parse_record(key: &str, record: &DeferredPin) -> Result<DeferredEvent> {
	let event_id = EventId::parse(key)
		.map_err(|error| err!(Database("Invalid deferred event id: {error}")))?;
	let room_id = RoomId::parse(&record.room_id)
		.map_err(|error| err!(Database("Invalid deferred room id: {error}")))?;
	let origin = ServerName::parse(&record.origin)
		.map_err(|error| err!(Database("Invalid deferred origin: {error}")))?;
	let room_version = RoomVersionId::from_str(&record.room_version)
		.map_err(|error| err!(Database("Invalid deferred room version: {error}")))?;
	let event = slipstream::codec::from_str::<CanonicalJsonObject>(&record.event)
		.map_err(|error| err!(Database("Invalid deferred event: {error}")))?;

	Ok((event_id, room_id, origin, room_version, event))
}

fn backoff_ms(attempts: u32) -> u64 {
	let factor = 1_u64.checked_shl(attempts.min(10)).unwrap_or(u64::MAX);
	let secs = BASE_DELAY_SECS.saturating_mul(factor).min(MAX_DELAY_SECS);
	let jitter = rand::random_range(0..=secs.saturating_div(4));
	secs.saturating_add(jitter).saturating_mul(1_000)
}
