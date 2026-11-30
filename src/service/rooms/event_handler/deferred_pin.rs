//! Events deferred until their MSC4499 signing-key evidence can be pinned.
//!
//! A pin failure is not a bad signature: the key body or its signed payload is
//! simply not available yet. Instead of failing the whole federation
//! transaction, the event is recorded here and retried with capped backoff.
//! The retry refreshes the origin's keys first, then re-enters the path the
//! event came from: incoming PDU, outlier promotion, or backfill insert.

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
/// Releases have their own capacity so rejected events cannot fill the queue
/// that events waiting for key evidence need.
const MAX_DEFERRED_RELEASES: usize = 4_096;
const MAX_DEFERRED_RELEASE_BYTES: usize = 32 * 1024 * 1024;
/// Keep release retries from consuming the whole pass budget. Each kind gets
/// its own budget instead of competing for one.
const MAX_RETRIES_PER_PASS: usize = 100;
const MAX_RELEASE_RETRIES_PER_PASS: usize = 100;
const BASE_DELAY_SECS: u64 = 2;
const MAX_DELAY_SECS: u64 = 3_600;
/// A key-update wake may bypass an entry's backoff, but no more often than
/// this, so repeated updates cannot retry the same events in a tight loop or
/// spend their attempt budget unreasonably fast.
const MIN_FORCED_RETRY_MS: u64 = 30_000;
/// An event seen through `/send`, retried through the incoming-PDU path.
const KIND_INCOMING: u8 = 0;
/// A validated outlier, retried through promotion into the timeline.
const KIND_PROMOTE: u8 = 1;
/// A validated backfill event, retried through the backfill insert so its
/// historical count and resolved state-at-event are preserved.
const KIND_BACKFILL: u8 = 2;
/// A pin release failed after rejection or deletion and needs another attempt.
const KIND_RELEASE: u8 = 3;
/// Release retries use their own key so they never replace or hide a
/// processing retry for the same event (and vice versa).
const RELEASE_KEY_PREFIX: &str = "release:";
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
	/// When the last retry began. A key wake bypasses `next_ms`, but never
	/// this, so repeated key updates cannot retry one entry in a tight loop.
	last_ms: u64,
	/// How the retry re-enters the pipeline; see [`KIND_INCOMING`].
	kind: u8,
	/// Original server-assigned position for backfill retries.
	backfill_count: Option<u64>,
	/// Every server whose signing key this event needs. `origin` can be the
	/// server that relayed the event, so a key update must be matched against
	/// these too. Empty on entries written before the field existed.
	signing_origins: Vec<String>,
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
		object.field("last_ms", &self.last_ms);
		object.field("kind", &self.kind);
		object.field("backfill_count", &self.backfill_count);
		object.field("signing_origins", &self.signing_origins);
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
			// Entries written before this field existed behave as if their
			// last attempt was long ago, so one wake may still force them.
			last_ms: body_field(Some(value), "last_ms").unwrap_or(0),
			// Entries written before the kind was recorded came from /send.
			kind: body_field(Some(value), "kind").unwrap_or(KIND_INCOMING),
			backfill_count: body_field(Some(value), "backfill_count").unwrap_or(None),
			signing_origins: body_field(Some(value), "signing_origins").unwrap_or_default(),
		})
	}
}

database::codec_value_impls!(DeferredPin);

impl Service {
	/// Persist a pin-release retry under its own key. Releases and processing
	/// retries for one event can coexist, so neither can hide or overwrite the
	/// other.
	pub fn defer_pin_release(&self, event_id: &EventId) -> Result<()> {
		let key = release_key(event_id);
		let room_id = self
			.services
			.timeline
			.get_pdu_json(event_id)
			.or_else(|_| self.services.timeline.get_outlier_pdu_json(event_id))
			.ok()
			.and_then(|json| {
				json.get("room_id")
					.and_then(|value| value.as_str())
					.map(str::to_owned)
			})
			.unwrap_or_default();
		let mut totals = self
			.db
			.deferred_release_totals
			.lock()
			.unwrap_or_else(std::sync::PoisonError::into_inner);
		let now = MilliSecondsSinceUnixEpoch::now().0;
		let record = DeferredPin {
			room_id,
			origin: String::new(),
			event: String::new(),
			room_version: String::new(),
			attempts: 0,
			created_ms: now,
			next_ms: now,
			last_ms: 0,
			kind: KIND_RELEASE,
			backfill_count: None,
			signing_origins: Vec::new(),
		};
		let encoded_len = slipstream::codec::to_string(&record).len();
		let old_len = match self.db.deferred_pins.get_blocking(key.as_bytes()) {
			| Ok(handle) => Some(handle.len()),
			| Err(error) if error.is_not_found() => None,
			| Err(error) => {
				return Err(err!(Database("failed to inspect deferred pin release: {error}")));
			},
		};
		let new_count = totals.0.saturating_add(usize::from(old_len.is_none()));
		let new_bytes = totals
			.1
			.saturating_sub(old_len.unwrap_or_default())
			.saturating_add(encoded_len);
		if new_count > MAX_DEFERRED_RELEASES || new_bytes > MAX_DEFERRED_RELEASE_BYTES {
			return Err(err!(Database("deferred pin-release queue is full")));
		}
		self.db
			.deferred_pins
			.try_put(key.as_str(), Json(record))
			.map_err(|error| err!(Database("failed to persist deferred pin release: {error}")))?;
		totals.0 = new_count;
		totals.1 = new_bytes;
		Ok(())
	}

	/// Record an event whose key evidence is not available yet.
	pub async fn defer_pin_event(
		&self,
		event_id: &EventId,
		room_id: &RoomId,
		origin: &ServerName,
		event: &CanonicalJsonObject,
		room_version: &RoomVersionId,
	) -> Result<()> {
		self.enqueue_pin(event_id, room_id, origin, event, room_version, KIND_INCOMING, None)
			.await
	}

	/// Record a validated outlier whose keys cannot be pinned yet. The retry
	/// promotes it into the timeline once the evidence is available; it must
	/// not go through the incoming-PDU path, which would assign a forward
	/// count instead of the historical one.
	pub async fn defer_pin_promotion(
		&self,
		event_id: &EventId,
		room_id: &RoomId,
		origin: &ServerName,
		event: &CanonicalJsonObject,
		room_version: &RoomVersionId,
	) -> Result<()> {
		self.enqueue_pin(event_id, room_id, origin, event, room_version, KIND_PROMOTE, None)
			.await
	}

	/// Record a backfill event whose keys cannot be pinned yet. The retry
	/// repeats the backfill insert, preserving the negative count and the
	/// resolved state-at-event that promotion would not reproduce.
	pub async fn defer_pin_backfill(
		&self,
		event_id: &EventId,
		room_id: &RoomId,
		origin: &ServerName,
		event: &CanonicalJsonObject,
		room_version: &RoomVersionId,
		count: Option<u64>,
	) -> Result<()> {
		self.enqueue_pin(event_id, room_id, origin, event, room_version, KIND_BACKFILL, count)
			.await
	}

	#[allow(clippy::too_many_arguments)]
	async fn enqueue_pin(
		&self,
		event_id: &EventId,
		room_id: &RoomId,
		origin: &ServerName,
		event: &CanonicalJsonObject,
		room_version: &RoomVersionId,
		kind: u8,
		backfill_count: Option<u64>,
	) -> Result<()> {
		let _guard = self.db.deferred_pin_lock.lock().await;

		let now = MilliSecondsSinceUnixEpoch::now().0;
		// A relayed or backfilled event's `origin` may not be the server whose
		// key is missing, so record every signing server a key update could
		// wake this entry for.
		let signing_origins = slipstream::signatures::required_keys(event, room_version)
			.map(|required| required.keys().map(ToString::to_string).collect())
			.unwrap_or_default();
		let record = DeferredPin {
			room_id: room_id.to_string(),
			origin: origin.to_string(),
			event: slipstream::codec::to_string(event),
			room_version: room_version.to_string(),
			attempts: 0,
			created_ms: now,
			next_ms: now,
			last_ms: 0,
			kind,
			backfill_count,
			signing_origins,
		};
		let encoded_len = slipstream::codec::to_string(&record).len();
		if encoded_len > MAX_DEFERRED_ENTRY_BYTES {
			return Err(err!(Database("deferred key-pin entry exceeds its size limit")));
		}

		let mut totals = self
			.db
			.deferred_totals
			.lock()
			.unwrap_or_else(std::sync::PoisonError::into_inner);
		// A redelivery must not consume another slot or reset an existing
		// retry schedule. Check under the same totals lock used by release
		// entries so the two enqueue paths cannot overwrite each other.
		match self
			.db
			.deferred_pins
			.exists_blocking(event_id.as_str().as_bytes())
		{
			| Ok(()) => return Ok(()),
			| Err(error) if error.is_not_found() => (),
			| Err(error) => {
				return Err(err!(Database("failed to check deferred key-pin entry: {error}")));
			},
		}
		if totals.0 >= MAX_DEFERRED || totals.1.saturating_add(encoded_len) > MAX_DEFERRED_BYTES {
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
		totals.0 = totals.0.saturating_add(1);
		totals.1 = totals.1.saturating_add(encoded_len);
		QUEUE_FULL_WARNED.store(false, Ordering::Relaxed);

		Ok(())
	}

	/// Retry due entries, plus entries for origins with newly stored evidence,
	/// oldest deadline first.
	pub(super) async fn retry_deferred_pins(
		&self,
		wake_origins: Option<&std::collections::BTreeSet<String>>,
	) -> Result<()> {
		let now = MilliSecondsSinceUnixEpoch::now().0;
		let mut due_events = Vec::new();
		let mut due_releases = Vec::new();
		{
			let mut stream = self.db.deferred_pins.stream::<'_, String, DeferredPin>();
			while let Some(item) = stream.next().await {
				match item {
					| Ok((key, record)) if retry_due(&record, now, wake_origins) => {
						if record.kind == KIND_RELEASE {
							due_releases.push((key, record));
						} else {
							due_events.push((key, record));
						}
					},
					| Ok(_) => (),
					| Err(error) => warn!("Failed to read deferred key-pin entry: {error}"),
				}
			}
		}

		due_events.sort_by_key(|(_, record)| record.next_ms);
		due_releases.sort_by_key(|(_, record)| record.next_ms);
		// A wake is consumed by this pass. Entries it made due but which do not
		// fit the pass budget would otherwise sleep out their full backoff, so
		// mark them due for the next pass instead. Already-overdue entries keep
		// their existing deadline and FIFO position. Releases have no signing
		// origins, so a wake never names them.
		for (key, record) in due_events.iter().skip(MAX_RETRIES_PER_PASS) {
			if should_make_due(record, now, wake_origins) {
				self.make_due(key, record.clone(), now);
			}
		}
		due_events.truncate(MAX_RETRIES_PER_PASS);
		due_releases.truncate(MAX_RELEASE_RETRIES_PER_PASS);
		for (key, record) in due_events {
			self.retry_one_pin(&key, record, now).await;
		}
		for (key, record) in due_releases {
			self.retry_one_pin(&key, record, now).await;
		}

		Ok(())
	}

	async fn retry_one_pin(&self, key: &str, record: DeferredPin, now: u64) {
		if record.kind == KIND_RELEASE {
			let event_id = match key.strip_prefix(RELEASE_KEY_PREFIX).map(EventId::parse) {
				| Some(Ok(event_id)) => event_id,
				| Some(Err(error)) => {
					self.remove_queue_entry(key);
					warn!(%key, "Dropping invalid deferred pin-release entry: {error}");
					return;
				},
				| None => {
					self.remove_queue_entry(key);
					warn!(%key, "Dropping malformed deferred pin-release key");
					return;
				},
			};
			let room_id = if record.room_id.is_empty() {
				self.services
					.timeline
					.get_pdu_json(&event_id)
					.or_else(|_| self.services.timeline.get_outlier_pdu_json(&event_id))
					.ok()
					.and_then(|json| {
						json.get("room_id")
							.and_then(|value| value.as_str())
							.and_then(|id| RoomId::parse(id).ok())
					})
			} else {
				RoomId::parse(&record.room_id).ok()
			};
			let Some(room_id) = room_id else {
				// No saved room id can be recovered. Apply the same retention and
				// rejection rules as the locked path, but without the room lock:
				// an accepted event keeps its pins, and a permanently rejected
				// event releases them even though its room is unknown.
				let accepted = match self.services.timeline.get_pdu_id(&event_id).await {
					| Ok(_) => true,
					| Err(error) if error.is_not_found() => false,
					| Err(error) => {
						warn!(
							%event_id,
							"Cannot check timeline state before pin release; keeping it: {error}"
						);
						self.reschedule(key, record, now, &event_id);
						return;
					},
				};
				let retained = match self.services.timeline.get_event_metadata(&event_id).await {
					| Ok(_) => true,
					| Err(error) if error.is_not_found() => false,
					| Err(error) => {
						warn!(
							%event_id,
							"Cannot check whether a roomless deferred pin release is still \
							 retained; keeping it: {error}"
						);
						self.reschedule(key, record, now, &event_id);
						return;
					},
				};
				let rejected = match self
					.services
					.pdu_metadata
					.is_event_permanently_rejected(&event_id)
				{
					| Ok(rejected) => rejected,
					| Err(error) => {
						warn!(
							%event_id,
							"Cannot check whether a roomless deferred pin release is still \
							 needed; keeping it: {error}"
						);
						self.reschedule(key, record, now, &event_id);
						return;
					},
				};
				if !release_is_needed(accepted, retained, rejected) {
					self.remove_queue_entry(key);
					return;
				}
				if let Err(error) = self
					.services
					.server_keys
					.release_event_keys_for_retry(&event_id)
					.await
				{
					warn!(%event_id, "Deferred signing-key pin release failed; retrying: {error}");
					self.reschedule(key, record, now, &event_id);
				} else {
					self.remove_queue_entry(key);
				}
				return;
			};
			// Federation `/send` acceptance and the deferred incoming retry hold
			// this lock across validation, pinning and persistence. Backfill
			// releases it before inserting, and not every join path takes it, so
			// this narrows the release/acceptance race rather than closing it.
			let _room_guard = self.mutex_federation.lock(&room_id).await;
			// The event may have been accepted again (or re-stored as an
			// outlier) after the release was queued. Only an event that is gone
			// or permanently rejected should lose its pins.
			//
			// Retention is the metadata row, not the saved event body: the body
			// can remain after the metadata is gone, which must still release the
			// pins. A row that is not flagged as an outlier is a demotion in
			// progress and also keeps them.
			let accepted = match self.services.timeline.get_pdu_id(&event_id).await {
				| Ok(_) => true,
				| Err(error) if error.is_not_found() => false,
				| Err(error) => {
					warn!(%event_id, "Cannot check timeline state before pin release; keeping it: {error}");
					self.reschedule(key, record, now, &event_id);
					return;
				},
			};
			let retained = match self.services.timeline.get_event_metadata(&event_id).await {
				// Any metadata row means the event is still stored as an outlier
				// or is being demoted to one. Keep its pins until the event is
				// gone or permanently rejected.
				| Ok(_) => true,
				| Err(error) if error.is_not_found() => false,
				| Err(error) => {
					warn!(
						%event_id,
						"Cannot check whether the removed event is still an outlier; keeping its \
						 pin release queued: {error}"
					);
					self.reschedule(key, record, now, &event_id);
					return;
				},
			};
			let rejected = match self
				.services
				.pdu_metadata
				.is_event_permanently_rejected(&event_id)
			{
				| Ok(rejected) => rejected,
				| Err(error) => {
					warn!(
						%event_id,
						"Cannot check whether deferred pin release is still needed; keeping it: \
						 {error}"
					);
					self.reschedule(key, record, now, &event_id);
					return;
				},
			};
			if !release_is_needed(accepted, retained, rejected) {
				self.remove_queue_entry(key);
				return;
			}
			if let Err(error) = self
				.services
				.server_keys
				.release_event_keys_for_retry(&event_id)
				.await
			{
				warn!(%event_id, "Deferred signing-key pin release failed; retrying: {error}");
				self.reschedule(key, record, now, &event_id);
			} else {
				self.remove_queue_entry(key);
			}
			return;
		}

		let (event_id, room_id, origin, room_version, event) = match parse_record(key, &record) {
			| Ok(parsed) => parsed,
			| Err(error) => {
				self.remove_queue_entry(key);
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
					self.refresh_deferred_keys(
						&event,
						&room_version,
						&event_id,
						key_origin,
						needed,
					)
					.await,
				);
			}
		}

		let kind = record.kind;
		let event_for_pin = event.clone();
		let result: Result<Option<()>> = if kind == KIND_BACKFILL {
			// `backfill_pdu` takes the federation lock itself, so this branch
			// must not hold it.
			self.retry_backfill(
				&origin,
				&event_id,
				&event_for_pin,
				&room_version,
				record.backfill_count,
				&evidence,
			)
			.await
			.map(Some)
		} else {
			let _guard = self.mutex_federation.lock(&room_id).await;
			if kind == KIND_PROMOTE {
				// The event is already a validated outlier. Pinning it with
				// fresh evidence makes the promotion's own pin pass from
				// history.
				self.retry_promotion(
					&room_id,
					&event_id,
					&event_for_pin,
					&room_version,
					&evidence,
				)
				.await
				.map(Some)
			} else {
				let result = self
					.handle_incoming_pdu(&origin, &room_id, &event_id, event, true, &room_version)
					.await;
				// The handler reached the pin only after its signature and
				// room-auth checks, so a deferral here means those passed. Prove
				// the pin with the freshly fetched response and let the handler
				// finish the append.
				match result {
					| Err(error)
						if crate::server_keys::is_deferral(&error) && !evidence.is_empty() =>
					{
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
						}
					},
					| other => other,
				}
				.map(|option| option.map(|_| ()))
			}
		};
		let completed = matches!(result, Ok(Some(())))
			&& (kind != KIND_BACKFILL
				|| self.services.timeline.get_pdu_id(&event_id).await.is_ok());
		let finished = completed
			|| match self.event_finished(&event_id).await {
				| Ok(finished) => finished,
				| Err(error) => {
					warn!(%event_id, "Cannot check deferred-event completion; keeping it: {error}");
					false
				},
			};
		match retry_step(completed, finished) {
			| RetryStep::Finish =>
				if !self.finish(key, &event_id).await {
					self.reschedule(key, record, now, &event_id);
				},
			| RetryStep::Keep => {
				if let Err(error) = &result {
					if !crate::server_keys::is_deferral(error) {
						debug_warn!(
							%event_id,
							"Deferred event failed for a non-deferral reason; keeping it: {error}"
						);
					}
				}
				self.reschedule(key, record, now, &event_id);
			},
		}
	}

	/// Pin an already-validated outlier with `evidence`, then promote it into
	/// the timeline. Promotion pins again; the bodies pinned here are now in
	/// history, so that second pin succeeds without another fetch.
	async fn retry_promotion(
		&self,
		room_id: &RoomId,
		event_id: &EventId,
		event: &CanonicalJsonObject,
		room_version: &RoomVersionId,
		evidence: &[crate::server_keys::KeyPinEvidence],
	) -> Result<()> {
		match self.services.timeline.get_pdu_id(event_id).await {
			| Ok(_) => return Ok(()),
			| Err(error) if error.is_not_found() => (),
			| Err(error) => return Err(error),
		}

		// A queued promotion is valid only while the validated outlier remains
		// retained. The event body can outlive its outlier metadata; using that
		// body alone would resurrect an event an administrator purged.
		match self.services.timeline.get_event_metadata(event_id).await {
			| Ok(metadata) if metadata.is_outlier => (),
			| Ok(_) => return Ok(()),
			| Err(error) if error.is_not_found() => return Ok(()),
			| Err(error) => return Err(error),
		}
		self.services
			.server_keys
			.pin_accepted_event_with_evidence(event_id, event, room_version, evidence)
			.await?;
		let outcome = self
			.services
			.timeline
			.promote_outlier(room_id, event_id)
			.await?;
		match outcome {
			| crate::rooms::timeline::PromoteOutlierOutcome::Queued => Ok(()),
			| crate::rooms::timeline::PromoteOutlierOutcome::Skipped
				if self.services.timeline.get_pdu_id(event_id).await.is_ok() =>
				Ok(()),
			| crate::rooms::timeline::PromoteOutlierOutcome::Skipped => Err(err!(Database(
				"Deferred outlier promotion for {event_id} was skipped before completion"
			))),
		}
	}

	/// Pin a backfill event with `evidence`, then repeat the backfill insert.
	/// `backfill_pdu` re-validates under the federation lock and preserves the
	/// historical count and the resolved state-at-event.
	async fn retry_backfill(
		&self,
		origin: &ServerName,
		event_id: &EventId,
		event: &CanonicalJsonObject,
		room_version: &RoomVersionId,
		count: Option<u64>,
		evidence: &[crate::server_keys::KeyPinEvidence],
	) -> Result<()> {
		if self.services.timeline.get_pdu_id(event_id).await.is_ok() {
			return Ok(());
		}
		self.services
			.server_keys
			.pin_accepted_event_with_evidence(event_id, event, room_version, evidence)
			.await?;
		let raw = slipstream::sswire::Raw::from_value(event);
		self.services
			.timeline
			.backfill_pdu(origin, raw, count)
			.await
	}

	/// Force a fresh signed response from `origin`, falling back to the
	/// configured notaries when the origin is offline or its response does not
	/// carry a key the event needs. The response is stored through the normal
	/// update path, and returned as evidence for a pin the retained history
	/// cannot prove.
	async fn refresh_deferred_keys(
		&self,
		event: &CanonicalJsonObject,
		room_version: &RoomVersionId,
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
						.add_signing_keys_for_deferred_retry(
							&raw,
							crate::server_keys::FetchSource::Direct,
						)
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

		if self.evidence_covers(event, room_version, &evidence, needed, origin) {
			return evidence;
		}
		for notary in self.services.globals.trusted_servers() {
			let responses = match self
				.services
				.server_keys
				.notary_request_historical(notary, origin, needed)
				.await
			{
				| Ok(responses) => responses,
				// An older notary may reject the historical field. Fall back to
				// its ordinary answer once rather than losing its evidence.
				| Err(error) => {
					debug_warn!(
						%event_id,
						"Historical key query to {notary} failed: {error}"
					);
					match self
						.services
						.server_keys
						.notary_request(notary, origin)
						.await
					{
						| Ok(responses) => responses.collect(),
						| Err(error) => {
							debug_warn!(
								%event_id,
								"Deferred key query to {notary} failed: {error}"
							);
							continue;
						},
					}
				},
			};
			for raw in responses {
				let received_ms = MilliSecondsSinceUnixEpoch::now().0;
				if self
					.services
					.server_keys
					.add_signing_keys_for_deferred_retry(
						&raw,
						crate::server_keys::FetchSource::Notary,
					)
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
			if self.evidence_covers(event, room_version, &evidence, needed, origin) {
				return evidence;
			}
		}
		evidence
	}

	/// Whether each key the event needs from `origin` is proven by a
	/// payload-backed body that actually validates the event's signature from
	/// that origin. This binds the body and the signature together, so a
	/// matching key id with a different body cannot stop the notary search.
	fn evidence_covers(
		&self,
		event: &CanonicalJsonObject,
		room_version: &RoomVersionId,
		evidence: &[crate::server_keys::KeyPinEvidence],
		needed: &[OwnedServerSigningKeyId],
		origin: &ServerName,
	) -> bool {
		for key_id in needed {
			if !self.services.server_keys.event_signature_is_backed(
				event,
				room_version,
				origin,
				key_id,
				evidence,
			) {
				return false;
			}
		}
		true
	}

	/// Whether the event has reached a final state, so the entry can be
	/// removed. A failed pin alone leaves `is_event_accepted` true, so that
	/// must not be used as “finished”.
	async fn event_finished(&self, event_id: &EventId) -> Result<bool> {
		match self.services.timeline.get_pdu_id(event_id).await {
			| Ok(_) => return Ok(true),
			| Err(error) if error.is_not_found() => (),
			| Err(error) => return Err(error),
		}

		// Retryable rejections (for example a missing auth event or a
		// processing timeout) must stay queued. Storage errors also propagate
		// so the caller keeps the queue entry.
		Ok(self
			.services
			.pdu_metadata
			.is_event_permanently_rejected(event_id)?
			|| self.services.pdu_metadata.is_event_soft_failed(event_id)?)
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
		self.remove_queue_entry(key)
	}

	/// Remove one persisted entry and keep the in-memory capacity totals in
	/// sync. Returns false if storage could not confirm the removal.
	fn remove_queue_entry(&self, key: &str) -> bool {
		let mut totals = if key.starts_with(RELEASE_KEY_PREFIX) {
			self.db
				.deferred_release_totals
				.lock()
				.unwrap_or_else(std::sync::PoisonError::into_inner)
		} else {
			self.db
				.deferred_totals
				.lock()
				.unwrap_or_else(std::sync::PoisonError::into_inner)
		};
		let removed_len = match self.db.deferred_pins.get_blocking(key.as_bytes()) {
			| Ok(handle) => Some(handle.len()),
			| Err(error) if error.is_not_found() => None,
			| Err(error) => {
				warn!(%key, "Failed to inspect deferred key-pin entry before removal: {error}");
				return false;
			},
		};
		if let Err(error) = self.db.deferred_pins.try_remove(&key) {
			warn!(%key, "Failed to remove deferred key-pin entry: {error}");
			return false;
		}
		if let Some(len) = removed_len {
			totals.0 = totals.0.saturating_sub(1);
			totals.1 = totals.1.saturating_sub(len);
		}
		true
	}

	/// Keep the entry until it is resolved. Evidence that never arrives must
	/// not make the event disappear, so there is no attempt or age cutoff; the
	/// backoff is capped and the queue bounds refuse new entries instead.
	fn reschedule(&self, key: &str, mut record: DeferredPin, now: u64, event_id: &EventId) {
		record.attempts = record.attempts.saturating_add(1);
		record.last_ms = now;
		record.next_ms = now.saturating_add(backoff_ms(record.attempts));
		let mut totals = if key.starts_with(RELEASE_KEY_PREFIX) {
			self.db
				.deferred_release_totals
				.lock()
				.unwrap_or_else(std::sync::PoisonError::into_inner)
		} else {
			self.db
				.deferred_totals
				.lock()
				.unwrap_or_else(std::sync::PoisonError::into_inner)
		};
		let existing = match self.db.deferred_pins.get_blocking(key.as_bytes()) {
			| Ok(handle) => Some(handle.len()),
			| Err(error) if error.is_not_found() => None,
			| Err(error) => {
				warn!(%event_id, "Failed to inspect deferred key-pin entry before rescheduling: {error}");
				return;
			},
		};
		let encoded_len = slipstream::codec::to_string(&record).len();
		if let Err(error) = self.db.deferred_pins.try_put(key, Json(record)) {
			warn!(%event_id, "Failed to reschedule deferred key-pin entry: {error}");
			return;
		}
		match existing {
			| Some(previous) => {
				totals.1 = totals
					.1
					.saturating_sub(previous)
					.saturating_add(encoded_len);
			},
			| None => {
				totals.0 = totals.0.saturating_add(1);
				totals.1 = totals.1.saturating_add(encoded_len);
			},
		}
	}

	/// Bring an entry a wake made due forward to the next pass without
	/// counting an attempt. A wake is consumed by the pass that read it, so an
	/// entry beyond the pass budget must not fall back to its full backoff.
	fn make_due(&self, key: &str, mut record: DeferredPin, now: u64) {
		record.next_ms = now;
		let mut totals = if key.starts_with(RELEASE_KEY_PREFIX) {
			self.db
				.deferred_release_totals
				.lock()
				.unwrap_or_else(std::sync::PoisonError::into_inner)
		} else {
			self.db
				.deferred_totals
				.lock()
				.unwrap_or_else(std::sync::PoisonError::into_inner)
		};
		let existing = match self.db.deferred_pins.get_blocking(key.as_bytes()) {
			| Ok(handle) => Some(handle.len()),
			// The entry was removed after this pass read it; do not resurrect it.
			| Err(error) if error.is_not_found() => return,
			| Err(error) => {
				warn!(%key, "Failed to inspect deferred key-pin entry before marking it due: {error}");
				return;
			},
		};
		let encoded_len = slipstream::codec::to_string(&record).len();
		if let Err(error) = self.db.deferred_pins.try_put(key, Json(record)) {
			warn!(%key, "Failed to mark deferred key-pin entry due: {error}");
			return;
		}
		if let Some(previous) = existing {
			totals.1 = totals
				.1
				.saturating_sub(previous)
				.saturating_add(encoded_len);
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
	let factor = 1_u64.checked_shl(attempts.min(11)).unwrap_or(u64::MAX);
	let secs = BASE_DELAY_SECS.saturating_mul(factor).min(MAX_DELAY_SECS);
	let jitter = rand::random_range(0..=secs.saturating_div(4));
	secs.saturating_add(jitter).saturating_mul(1_000)
}

/// What a retry pass does with one queued entry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum RetryStep {
	/// The event is accepted, permanently rejected, or soft-failed. Remove the
	/// entry (after releasing any pins a permanent rejection requires).
	Finish,
	/// The event is still unresolved. Keep it and try again later, however
	/// many attempts have already failed.
	Keep,
}

fn retry_step(completed: bool, finished: bool) -> RetryStep {
	if completed || finished {
		RetryStep::Finish
	} else {
		RetryStep::Keep
	}
}

/// Whether a release retry should drop the event's pins. An accepted event
/// keeps them, and so does a retained event unless it is permanently rejected.
fn release_is_needed(accepted: bool, retained: bool, rejected: bool) -> bool {
	!accepted && (!retained || rejected)
}

/// Whether an entry a wake named but the pass did not reach should be brought
/// forward. Entries already due keep their older deadline and FIFO position.
fn should_make_due(
	record: &DeferredPin,
	now: u64,
	wake_origins: Option<&std::collections::BTreeSet<String>>,
) -> bool {
	record.next_ms > now && woke_for_entry(record, wake_origins)
}

/// Whether an entry is due in this pass. `next_ms` governs the normal timer;
/// a wake for the entry's origin may bypass it, but only once per
/// [`MIN_FORCED_RETRY_MS`], so an update cannot retry one event repeatedly.
fn retry_due(
	record: &DeferredPin,
	now: u64,
	wake_origins: Option<&std::collections::BTreeSet<String>>,
) -> bool {
	record.next_ms <= now
		|| (woke_for_entry(record, wake_origins)
			&& record.last_ms.saturating_add(MIN_FORCED_RETRY_MS) <= now)
}

/// Whether a key-update wake names a signing server this entry needs.
fn woke_for_entry(
	record: &DeferredPin,
	wake_origins: Option<&std::collections::BTreeSet<String>>,
) -> bool {
	wake_origins.is_some_and(|origins| {
		if record.signing_origins.is_empty() {
			// Entries written before signing origins were recorded can only
			// match the server that supplied the event.
			origins.contains(&record.origin)
		} else {
			record
				.signing_origins
				.iter()
				.any(|origin| origins.contains(origin))
		}
	})
}

/// The queue key of a pin-release retry. Kept distinct from the event's
/// processing entry.
fn release_key(event_id: &EventId) -> String {
	format!("{RELEASE_KEY_PREFIX}{}", event_id.as_str())
}

/// Whether a queue key belongs to a pin release rather than event processing.
pub(super) fn is_release_key(key: &[u8]) -> bool {
	key.starts_with(RELEASE_KEY_PREFIX.as_bytes())
}

#[cfg(test)]
mod tests {
	use slipstream::EventId;

	use super::{
		DeferredPin, KIND_BACKFILL, KIND_INCOMING, KIND_PROMOTE, KIND_RELEASE, MAX_DELAY_SECS,
		MIN_FORCED_RETRY_MS, RELEASE_KEY_PREFIX, RetryStep, backoff_ms, parse_record,
		release_is_needed, release_key, retry_due, retry_step, should_make_due,
	};

	#[test]
	fn a_release_is_needed_only_for_gone_or_permanently_rejected_events() {
		// Gone, with no metadata: release.
		assert!(release_is_needed(false, false, false));
		// Gone, but still marked rejected: release.
		assert!(release_is_needed(false, false, true));
		// Retained as an outlier but permanently rejected: release.
		assert!(release_is_needed(false, true, true));
		// Retained and not rejected (an outlier or demotion): keep.
		assert!(!release_is_needed(false, true, false));
		// Accepted: keep, even if an old rejection row also remains.
		assert!(!release_is_needed(true, false, false));
		assert!(!release_is_needed(true, true, true));
	}

	#[test]
	fn a_woken_entry_past_the_pass_limit_is_made_due_without_moving_overdue_ones() {
		use std::collections::BTreeSet;

		let mut record = DeferredPin {
			room_id: "!room:example".to_owned(),
			origin: "relay.example".to_owned(),
			event: "{}".to_owned(),
			room_version: slipstream::RoomVersionId::V12.to_string(),
			attempts: 0,
			created_ms: 1,
			next_ms: 100_000,
			last_ms: 0,
			kind: KIND_INCOMING,
			backfill_count: None,
			signing_origins: vec!["signer.example".to_owned()],
		};
		let signer: BTreeSet<String> = ["signer.example".to_owned()].into();

		// A future entry the wake named is brought forward.
		assert!(should_make_due(&record, 50_000, Some(&signer)));
		// An entry already due keeps its deadline and FIFO position.
		record.next_ms = 40_000;
		assert!(!should_make_due(&record, 50_000, Some(&signer)));
		// A future entry the wake did not name is left alone.
		record.next_ms = 100_000;
		let other: BTreeSet<String> = ["other.example".to_owned()].into();
		assert!(!should_make_due(&record, 50_000, Some(&other)));
	}

	#[test]
	fn backoff_is_capped() {
		let ceiling = MAX_DELAY_SECS
			.saturating_add(MAX_DELAY_SECS / 4)
			.saturating_mul(1_000);
		for attempts in [0, 1, 5, 10, 64, u32::MAX] {
			assert!(backoff_ms(attempts) <= ceiling);
		}
		assert!(backoff_ms(64) >= MAX_DELAY_SECS * 1_000);
	}

	#[test]
	fn an_unfinished_event_stays_queued() {
		assert_eq!(retry_step(false, false), RetryStep::Keep);
	}

	#[test]
	fn a_completed_or_settled_event_finishes() {
		assert_eq!(retry_step(true, true), RetryStep::Finish);
		assert_eq!(retry_step(false, true), RetryStep::Finish);
	}

	#[test]
	fn a_wake_for_its_origin_bypasses_backoff_but_not_the_retry_floor() {
		use std::collections::BTreeSet;

		let mut record = DeferredPin {
			room_id: "!room:example".to_owned(),
			origin: "origin.example".to_owned(),
			event: "{}".to_owned(),
			room_version: slipstream::RoomVersionId::V12.to_string(),
			attempts: 0,
			created_ms: 1,
			next_ms: 100_000,
			last_ms: 10_000,
			kind: KIND_INCOMING,
			backfill_count: None,
			signing_origins: Vec::new(),
		};
		let its_origin: BTreeSet<String> = ["origin.example".to_owned()].into();
		let other_origin: BTreeSet<String> = ["other.example".to_owned()].into();

		// Not due by time, but a wake for its origin bypasses the deadline.
		assert!(retry_due(&record, 50_000, Some(&its_origin)));
		// A wake for a different server must not retry it.
		assert!(!retry_due(&record, 50_000, Some(&other_origin)));
		// The floor stops repeated wakes from retrying the same entry.
		record.last_ms = 40_000;
		assert!(!retry_due(&record, 50_000, Some(&its_origin)));
		assert!(record.last_ms + MIN_FORCED_RETRY_MS > 50_000);
		// The normal schedule still applies without a wake.
		assert!(retry_due(&record, 100_000, None));
	}

	#[test]
	fn a_wake_matches_a_signing_server_not_only_the_supplier() {
		use std::collections::BTreeSet;

		let record = DeferredPin {
			room_id: "!room:example".to_owned(),
			origin: "relay.example".to_owned(),
			event: "{}".to_owned(),
			room_version: slipstream::RoomVersionId::V12.to_string(),
			attempts: 0,
			created_ms: 1,
			next_ms: 100_000,
			last_ms: 0,
			kind: KIND_INCOMING,
			backfill_count: None,
			signing_origins: vec!["signer.example".to_owned()],
		};
		let signer: BTreeSet<String> = ["signer.example".to_owned()].into();
		let relay: BTreeSet<String> = ["relay.example".to_owned()].into();

		assert!(retry_due(&record, 50_000, Some(&signer)));
		// The supplier's key update is not the evidence this event needs.
		assert!(!retry_due(&record, 50_000, Some(&relay)));
	}

	#[test]
	fn a_release_retry_has_its_own_queue_key() {
		let event = EventId::parse("$event:origin.example").unwrap();
		assert_ne!(release_key(&event), event.as_str());
		assert!(release_key(&event).starts_with(RELEASE_KEY_PREFIX));
	}

	#[test]
	fn a_promotion_entry_round_trips_with_its_kind() {
		let record = DeferredPin {
			room_id: "!room:example".to_owned(),
			origin: "origin.example".to_owned(),
			event: "{}".to_owned(),
			room_version: slipstream::RoomVersionId::V12.to_string(),
			attempts: 3,
			created_ms: 1,
			next_ms: 2,
			last_ms: 1,
			kind: KIND_PROMOTE,
			backfill_count: None,
			signing_origins: Vec::new(),
		};
		let encoded = slipstream::codec::to_string(&record);
		let decoded: DeferredPin = slipstream::codec::from_str(&encoded).unwrap();
		assert_eq!(decoded.kind, KIND_PROMOTE);
		assert_eq!(decoded.attempts, 3);
		assert_ne!(decoded.kind, KIND_INCOMING);

		let parsed = parse_record("$event:origin.example", &decoded).unwrap();
		assert_eq!(parsed.0.as_str(), "$event:origin.example");
		assert_eq!(parsed.2.as_str(), "origin.example");
	}

	#[test]
	fn a_backfill_entry_preserves_its_original_count() {
		let record = DeferredPin {
			room_id: "!room:example".to_owned(),
			origin: "origin.example".to_owned(),
			event: "{}".to_owned(),
			room_version: slipstream::RoomVersionId::V12.to_string(),
			attempts: 0,
			created_ms: 1,
			next_ms: 2,
			last_ms: 1,
			kind: KIND_BACKFILL,
			backfill_count: Some(42),
			signing_origins: Vec::new(),
		};
		let encoded = slipstream::codec::to_string(&record);
		let decoded: DeferredPin = slipstream::codec::from_str(&encoded).unwrap();
		assert_eq!(decoded.kind, KIND_BACKFILL);
		assert_eq!(decoded.backfill_count, Some(42));
	}

	#[test]
	fn a_pin_release_entry_needs_only_its_event_id() {
		let record = DeferredPin {
			room_id: String::new(),
			origin: String::new(),
			event: String::new(),
			room_version: String::new(),
			attempts: 0,
			created_ms: 1,
			next_ms: 2,
			last_ms: 1,
			kind: KIND_RELEASE,
			backfill_count: None,
			signing_origins: Vec::new(),
		};
		let encoded = slipstream::codec::to_string(&record);
		let decoded: DeferredPin = slipstream::codec::from_str(&encoded).unwrap();
		assert_eq!(decoded.kind, KIND_RELEASE);
		EventId::parse("$event:origin.example").unwrap();
	}
}
