use std::sync::Arc;

use conduwuit::{
	Result, implement, info,
	matrix::{Event, PduEvent},
	utils::{
		ReadyExt,
		stream::{BroadbandExt, TryIgnore},
	},
	warn,
};
use database::Map;
use futures::{FutureExt, Stream, StreamExt};
use slipstream::{
	CanonicalJsonObject, CanonicalJsonValue, EventId, OwnedEventId, OwnedRoomId, RoomId,
};

use crate::{Dep, rooms, rooms::short::ShortRoomId, server_keys};

pub struct Service {
	db: Data,
	services: Services,
}

struct Data {
	eventid_metadata: Arc<Map>,
	shorteventid_shortprevevents: Arc<Map>,
	mtxdb_events: conduwuit_mtxdb::events::EventAdapter,
	mtxdb_room_flags: conduwuit_mtxdb::room_flags::RoomFlagsAdapter,
	mtxdb_verdicts: conduwuit_mtxdb::verdicts::VerdictAdapter,
}

struct Services {
	short: Dep<rooms::short::Service>,
	timeline: Dep<rooms::timeline::Service>,
	server_keys: Dep<server_keys::Service>,
}

impl crate::Service for Service {
	fn build(args: crate::Args<'_>) -> Result<Arc<Self>> {
		Ok(Arc::new(Self {
			db: Data {
				eventid_metadata: args.db["eventid_metadata"].clone(),
				shorteventid_shortprevevents: args.db["shorteventid_shortprevevents"].clone(),
				mtxdb_events: conduwuit_mtxdb::events::EventAdapter::new(args.mtxdb.clone()),
				mtxdb_room_flags: conduwuit_mtxdb::room_flags::RoomFlagsAdapter::new(
					args.mtxdb.clone(),
				),
				mtxdb_verdicts: conduwuit_mtxdb::verdicts::VerdictAdapter::new(
					args.mtxdb.clone(),
				),
			},
			services: Services {
				short: args.depend::<rooms::short::Service>("rooms::short"),
				timeline: args.depend::<rooms::timeline::Service>("rooms::timeline"),
				server_keys: args.depend::<server_keys::Service>("server_keys"),
			},
		}))
	}

	fn name(&self) -> &str { crate::service::make_name(std::module_path!()) }
}

/// Returns the pdu from the outlier tree.
#[implement(Service)]
pub fn get_outlier_pdu_json(&self, event_id: &EventId) -> Result<CanonicalJsonObject> {
	let room_id = self
		.db
		.mtxdb_events
		.locate_event(event_id.as_bytes())
		.map_err(|error| conduwuit::err!(Database("mtxdb event lookup failed: {error}")))?
		.ok_or_else(|| conduwuit::err!(Request(NotFound("event not found in mtxdb"))))?;
	let bytes = self
		.db
		.mtxdb_events
		.get_event(&room_id, event_id.as_bytes())
		.map_err(|error| conduwuit::err!(Database("mtxdb event lookup failed: {error}")))?
		.ok_or_else(|| conduwuit::err!(Request(NotFound("event body not found in mtxdb"))))?;
	let bytes = rooms::stored_event::with_event_id(event_id.as_bytes(), bytes)?;
	database::from_json_slice(&bytes)
}

/// Returns the pdu from the outlier tree.
#[implement(Service)]
pub fn get_pdu_outlier(&self, event_id: &EventId) -> Result<PduEvent> {
	let json = self.get_outlier_pdu_json(event_id)?;
	Ok(slipstream::codec::from_value(&slipstream::json::Value::Object(json))?)
}

#[implement(Service)]
pub fn stream_keys(&self) -> impl Stream<Item = OwnedEventId> + Send + '_ {
	self.db
		.eventid_metadata
		.raw_stream()
		.ignore_err()
		.ready_filter_map(|(key, val)| {
			let eid = OwnedEventId::parse(std::str::from_utf8(&key).ok()?).ok()?;
			let meta = rooms::timeline::EventMetadata::from_bincode(&val).ok()?;
			meta.is_outlier.then_some(eid)
		})
}

#[implement(Service)]
pub fn stream(&self) -> impl Stream<Item = (OwnedEventId, PduEvent)> + Send + '_ {
	self.stream_keys().broad_filter_map(move |eid| async move {
		let pdu = self.get_pdu_outlier(&eid).ok()?;
		Some((eid, pdu))
	})
}

#[implement(Service)]
pub fn room_stream<'a>(
	&'a self,
	room_id: &'a RoomId,
) -> impl Stream<Item = (OwnedEventId, PduEvent)> + Send + 'a {
	let short_room_id = self
		.services
		.short
		.get_shortroomid(room_id)
		.map(std::result::Result::ok);

	let room_id_clone = room_id.to_owned();

	futures::stream::once(short_room_id)
		.filter_map(|opt| async move { opt })
		.flat_map(move |target_short: ShortRoomId| {
			self.db
				.eventid_metadata
				.raw_stream()
				.ignore_err()
				.ready_filter_map(move |(key, val)| {
					let eid = OwnedEventId::parse(std::str::from_utf8(&key).ok()?).ok()?;
					let meta: rooms::timeline::EventMetadata = bincode::deserialize(&val).ok()?;
					if !meta.is_outlier {
						return None;
					}
					// If short_room_id is 0, we must defer the check to when we load the PDU JSON
					if meta.short_room_id != 0 && meta.short_room_id != target_short {
						return None;
					}
					Some((eid, meta.short_room_id))
				})
		})
		.broad_filter_map(move |(eid, meta_short_room_id)| {
			let room_id = room_id_clone.clone();
			async move {
				let pdu = self.get_pdu_outlier(&eid).ok()?;
				// If metadata had a 0 short_room_id, we must check the actual PDU room_id
				if meta_short_room_id == 0
					&& pdu.room_id().map(OwnedRoomId::as_str) != Some(&*room_id)
				{
					return None;
				}
				Some((eid, pdu))
			}
		})
}

/// Append the PDU as an outlier.
///
/// Holds the same per-room `mutex_insert` lock that
/// `append_pdu`/`backfill_pdu`/`promote_outlier`/`force_insert_pdu` use for
/// their own check-then-insert of `eventid_metadata`. Without this, the
/// guard in `add_pdu_outlier_batch` (skip if the event is already in the
/// timeline) is a plain read-then-write with nothing stopping a concurrent
/// timeline insert from landing between the read and the write, letting
/// this call clobber a just-appended timeline event back into an outlier.
#[implement(Service)]
pub async fn add_pdu_outlier(
	&self,
	event_id: &EventId,
	pdu: &CanonicalJsonObject,
	room_id: Option<&RoomId>,
) {
	let room_id_for_lock = derive_room_id(pdu, room_id, event_id);
	let _guard = match room_id_for_lock.as_deref() {
		| Some(room_id) => Some(self.services.timeline.mutex_insert.lock(room_id).await),
		// No determinable room_id (should be rare/impossible outside of malformed
		// input); nothing else can be racing writes for a room we can't identify.
		| None => None,
	};

	self.add_pdu_outlier_inner(event_id, pdu, room_id);
}

/// Same as `add_pdu_outlier`, but for callers that already hold
/// `rooms::timeline::Service::mutex_insert` for this room (e.g.
/// `force_state` invoked from inside `append_pdu`). `mutex_insert` is not
/// reentrant, so re-locking here from the same call stack would deadlock;
/// the `&InsertMutexGuard` parameter is unused beyond proving at the call
/// site that the lock is genuinely already held.
#[implement(Service)]
pub fn add_pdu_outlier_locked(
	&self,
	event_id: &EventId,
	pdu: &CanonicalJsonObject,
	room_id: Option<&RoomId>,
	_insert_lock: &rooms::timeline::InsertMutexGuard,
) {
	self.add_pdu_outlier_inner(event_id, pdu, room_id);
}

#[implement(Service)]
fn add_pdu_outlier_inner(
	&self,
	event_id: &EventId,
	pdu: &CanonicalJsonObject,
	room_id: Option<&RoomId>,
) {
	let mut batch = database::Batch::new();
	self.add_pdu_outlier_batch(&mut batch, event_id, pdu, room_id);
	self.db.eventid_metadata.apply_batch(batch);
}

/// Determine the room a PDU belongs to, mirroring the priority order used in
/// `add_pdu_outlier_batch`'s `room_id_from_pdu`: the PDU's own `room_id`
/// field first (authoritative once present), then the caller-supplied hint,
/// then (for `m.room.create` only) the room id derivable from the event id
/// itself.
fn derive_room_id(
	pdu: &CanonicalJsonObject,
	room_id: Option<&RoomId>,
	event_id: &EventId,
) -> Option<OwnedRoomId> {
	let mut pdu = pdu.clone();
	pdu.entry("event_id".to_owned())
		.or_insert_with(|| CanonicalJsonValue::String(event_id.as_str().to_owned()));
	conduwuit::matrix::event::room_id_from_pdu(&pdu, room_id).ok()
}

/// Append the PDU as an outlier using a Batch.
#[implement(Service)]
pub fn add_pdu_outlier_batch<'a>(
	&'a self,
	batch: &mut database::Batch<'a>,
	event_id: &EventId,
	pdu: &CanonicalJsonObject,
	room_id: Option<&RoomId>,
) {
	self.add_pdu_outlier_batch_impl(batch, event_id, pdu, room_id, false);
}

/// Append the PDU as an outlier during demotion of a timeline event.
///
/// Bypasses the `!meta.is_outlier` guard because the event's timeline pointers
/// are being removed in the same `Batch`.
#[implement(Service)]
pub fn add_pdu_outlier_batch_demote<'a>(
	&'a self,
	batch: &mut database::Batch<'a>,
	event_id: &EventId,
	pdu: &CanonicalJsonObject,
	room_id: Option<&RoomId>,
) {
	self.add_pdu_outlier_batch_impl(batch, event_id, pdu, room_id, true);
}

/// Stage an outlier body and, when it parses, metadata and legacy prev edges.
/// `room_id` supplies room context; `demote` permits replacing timeline metadata.
/// Otherwise, a known timeline event is left untouched.
///
/// When the room version can be resolved through the local fallback chain
/// (mtxdb metadata, collection metadata, then the legacy room-version map),
/// also write the event and edges to mtxdb separately from `batch`. A missing
/// version (after those fallbacks) or an mtxdb write failure skips staging the
/// outlier, because mtxdb is authoritative. Short-ID allocation failures panic.
#[implement(Service)]
fn add_pdu_outlier_batch_impl<'a>(
	&'a self,
	batch: &mut database::Batch<'a>,
	event_id: &EventId,
	pdu: &CanonicalJsonObject,
	room_id: Option<&RoomId>,
	demote: bool,
) {
	// Guard: never overwrite an event that already has a timeline entry.
	// Event metadata is shared between timeline and outlier paths. Re-adding a
	// timeline event as an outlier would set
	// is_outlier=true and zero out deprecated_local_topo_depth, making the event
	// invisible to /sync's timeline iterator (the "stuck state" bug).
	if let Ok(existing_meta) = self.db.eventid_metadata.get_blocking(event_id.as_bytes()) {
		if let Ok(meta) = rooms::timeline::EventMetadata::from_bincode(&existing_meta) {
			if !demote && !meta.is_outlier {
				info!(
					%event_id,
					"add_pdu_outlier: skipping, event already in timeline"
				);
				return;
			}
		}
	}

	let mut pdu = pdu.clone();
	pdu.insert("event_id".to_owned(), CanonicalJsonValue::String(event_id.as_str().to_owned()));

	let room_id_from_pdu = derive_room_id(&pdu, room_id, event_id);
	let Some(room_id) = room_id_from_pdu.as_ref() else {
		warn!(%event_id, "Skipping outlier without a room ID; mtxdb is authoritative");
		return;
	};

	// --- Phase 1: Write ---
	if let Ok(parsed_pdu) =
		slipstream::codec::from_value::<PduEvent>(&slipstream::json::Value::Object(pdu.clone()))
	{
		let json = slipstream::codec::to_string(&pdu);
		let prev: Vec<_> = parsed_pdu.prev_events().map(EventId::as_bytes).collect();
		let auth: Vec<_> = parsed_pdu.auth_events().map(EventId::as_bytes).collect();
		// A create event names its own room version; it is committed in the
		// same mtxdb transaction as the event body below, never before it.
		let create_version =
			if parsed_pdu.kind == slipstream::events::TimelineEventType::RoomCreate {
				match parsed_pdu
					.get_content::<slipstream::events::room::create::RoomCreateEventContent>()
				{
					| Ok(content) => Some(content.room_version),
					| Err(error) => {
						warn!(?error, %room_id, %event_id, "Skipping invalid room-create outlier");
						return;
					},
				}
			} else {
				None
			};
		if create_version.is_none() {
			if let Err(error) = self.services.short.get_room_version_blocking(room_id) {
				if error.is_not_found() {
					warn!(
						%room_id,
						%event_id,
						"Skipping outlier before room version is established"
					);
				} else {
					warn!(
						?error,
						%room_id,
						%event_id,
						"Room-version lookup failed; skipping outlier"
					);
				}
				return;
			}
		}
		for auth_event in parsed_pdu.auth_events() {
			let _ = self
				.services
				.short
				.get_or_create_shorteventid_blocking(auth_event);
		}
		// A matching body and auth-edge row means the event write already
		// completed atomically. Repair a partial write instead of skipping it.
		let already_stored = self
			.db
			.mtxdb_events
			.event_matches_with_edges(room_id.as_bytes(), event_id.as_bytes(), json.as_bytes())
			.unwrap_or(false);
		if !already_stored {
			if let Err(error) =
				rooms::timeline::retry::retry_stale_blocking(|| match create_version.as_ref() {
					| Some(version) => self.db.mtxdb_events.write_create_event_with_room_version(
						room_id.as_bytes(),
						event_id.as_bytes(),
						json.as_bytes(),
						&prev,
						&auth,
						version.as_str(),
					),
					| None => self.db.mtxdb_events.write_event_with_edges(
						room_id.as_bytes(),
						event_id.as_bytes(),
						json.as_bytes(),
						&prev,
						&auth,
					),
				}) {
				warn!(
					?error,
					%room_id,
					%event_id,
					"Failed to write outlier event and auth edges to mtxdb; not storing the event"
				);
				return;
			}
		}
		if let Err(error) =
			self.db
				.mtxdb_room_flags
				.mark_present(room_id.as_bytes(), event_id.as_bytes(), true)
		{
			warn!(?error, %room_id, %event_id, "Failed to update room flags for outlier");
		}
		// The mtxdb record is already committed with the create event (or was
		// from an earlier write); this idempotent call refreshes the legacy map
		// and the in-memory cache, and repairs a create stored before the
		// version was bundled with it.
		if let Some(version) = create_version.as_ref() {
			if let Err(error) = self.services.short.set_room_version(room_id, version) {
				warn!(?error, %room_id, %event_id, "Skipping outlier without mtxdb room-version metadata");
				return;
			}
		}
		let short_room_id = self
			.services
			.short
			.get_or_create_shortroomid_blocking(room_id);

		// `PduEvent::rejected` is `#[serde(skip)]` (bookkeeping only, never on
		// the wire), so a freshly-parsed `parsed_pdu` always reports
		// `rejected() == false` here. Rejection/soft-fail verdicts live in
		// the independent mtxdb verdict collection, which this function never
		// touches, so a rejection recorded
		// by `mark_event_rejected()` is preserved across the outlier write.
		let metadata = rooms::timeline::EventMetadata {
			short_room_id,
			is_outlier: true,
			origin_server_ts: parsed_pdu.origin_server_ts().0,
			depth: parsed_pdu.depth(),
			redacted_by: parsed_pdu.redacts().map(ToOwned::to_owned),
			short_state_hash: None,
			deprecated_local_topo_depth: 0,
			pdu_count: None,
		};
		if let Ok(metadata_bytes) = bincode::serialize(&metadata) {
			self.db
				.eventid_metadata
				.batch_put(batch, event_id.as_bytes(), &metadata_bytes);
		}

		let short_event_id = self
			.services
			.short
			.get_or_create_shorteventid_blocking(event_id);
		let prev_shorts: Vec<rooms::short::ShortEventId> = parsed_pdu
			.prev_events()
			.map(|prev| {
				self.services
					.short
					.get_or_create_shorteventid_blocking(prev)
			})
			.collect();

		let key_bytes = short_event_id.to_be_bytes();
		let val_bytes = prev_shorts
			.iter()
			.flat_map(|s| s.to_be_bytes())
			.collect::<Vec<u8>>();

		self.db
			.shorteventid_shortprevevents
			.batch_put(batch, &key_bytes, &val_bytes);
	}
}

/// Apply a batch of outlier insertions
#[implement(Service)]
pub fn apply_outlier_batch(&self, batch: database::Batch<'_>) {
	self.db.eventid_metadata.apply_batch(batch);
}

/// Remove the PDU from the outlier tree.
///
/// Returns `true` when the event was actually removed, meaning it can no longer
/// be used for authorization. That releases its key pins. An event that is in
/// the timeline is only unflagged and keeps them.
#[implement(Service)]
pub async fn remove_outlier(&self, event_id: &EventId, room_id: Option<&RoomId>) -> bool {
	if !self
		.services
		.timeline
		.non_outlier_pdu_exists(event_id)
		.await
	{
		self.db.eventid_metadata.remove(event_id.as_bytes());
		// The event body and its auth edges remain in mtxdb, so they could still
		// be loaded as authorization context. Record an authoritative permanent
		// rejection before releasing the pins that would otherwise keep those
		// keys verifiable.
		let rejection = rooms::pdu_metadata::RejectionCode::AuthCheckFailed;
		self.services.short.leanevent_cache.invalidate(event_id);
		if let Err(error) = self
			.db
			.mtxdb_verdicts
			.update(event_id.as_bytes(), |verdict| {
				if verdict.rejection.is_none_or(|old| {
					rooms::pdu_metadata::RejectionCode::from_u8(old).is_retryable()
				}) {
					verdict.rejection = Some(rejection.to_u8());
				}
			}) {
			warn!(?error, %event_id, "Failed to record rejection for purged outlier");
		} else if let Some(room_id) = room_id
			&& let Ok(Some(verdict)) = self.db.mtxdb_verdicts.get(event_id.as_bytes())
		{
			if let Err(error) = self.db.mtxdb_room_flags.refresh_verdict_flags(
				room_id.as_bytes(),
				event_id.as_bytes(),
				Some(&verdict),
			) {
				warn!(?error, %event_id, "Failed to refresh flags for purged outlier");
			}
		}
		if let Err(error) = self
			.services
			.server_keys
			.release_event_keys_in_room(event_id, room_id)
			.await
		{
			warn!(
				%event_id,
				"Failed to release keys of removed outlier: {error}"
			);
		}
		true
	} else {
		self.clear_outlier_flag(event_id);
		false
	}
}

/// Clears the outlier flag from an event's metadata.
/// This is used when an event is promoted to or already exists in the timeline.
#[implement(Service)]
pub fn clear_outlier_flag(&self, event_id: &EventId) {
	if let Ok(metadata_bytes) = self.db.eventid_metadata.get_blocking(event_id.as_bytes()) {
		if let Ok(mut meta) = rooms::timeline::EventMetadata::from_bincode(&metadata_bytes) {
			if meta.is_outlier {
				meta.is_outlier = false;
				if let Ok(new_bytes) = bincode::serialize(&meta) {
					self.db
						.eventid_metadata
						.insert(event_id.as_bytes(), &new_bytes);
				}
			}
		}
	}
}

#[implement(Service)]
pub fn fix_pdu_event_ids(&self) -> Result<usize> { Ok(0) }

#[implement(Service)]
pub async fn startup_janitor(&self) {
	info!("Outlier janitor is disabled.");
}
