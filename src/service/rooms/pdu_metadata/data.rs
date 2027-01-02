use std::{
	collections::HashSet,
	sync::{Arc, Weak},
};

use conduwuit::{
	Result, SyncMutex,
	arrayvec::ArrayVec,
	debug, err,
	matrix::{Event, PduCount},
	utils::{TryReadyExt, stream::TryIgnore, string_from_bytes, u64_from_u8},
	warn,
};
use database::{Batch, Interfix, Map, serialize_key};
use futures::{Stream, StreamExt, TryStreamExt};
use slipstream::{EventId, OwnedEventId, RoomId, UserId, api::Direction};

use crate::{
	Dep,
	rooms::{
		self,
		pdu_metadata::{RejectionCode, SoftFailCode},
		short::{ShortEventId, ShortRoomId},
		timeline::{PduId, PdusIterItem, RawPduId},
	},
};

/// The events rejected since [`Data::watch_rejections`] returned this.
///
/// Rejecting an event again for the same reason leaves its verdict as it was,
/// so the stored verdict alone does not show that it was judged again.
pub struct RejectionWatch(Arc<SyncMutex<HashSet<OwnedEventId>>>);

pub(super) struct Data {
	tofrom_relation: Arc<Map>,
	referencedevents: Arc<Map>,
	msc2836_children: Arc<Map>,
	msc2836_reported_children: Arc<Map>,
	mtxdb_verdicts: conduwuit_mtxdb::verdicts::VerdictAdapter,
	mtxdb_room_flags: conduwuit_mtxdb::room_flags::RoomFlagsAdapter,
	rejection_watches: SyncMutex<Vec<Weak<SyncMutex<HashSet<OwnedEventId>>>>>,
	/// Serializes rejection writes with watch registration, so a rejection
	/// cannot start before a watch and write after it was registered without
	/// being seen by that watch.
	rejection_gate: SyncMutex<()>,
	services: Services,
}

/// MSC2836: children counts + hash as reported by a remote server's
/// `/event_relationships` response, kept when it exceeds what we know
/// ourselves. See [`Data::msc2836_get_reported_children`].
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
pub(super) struct Msc2836ReportedChildren {
	pub(super) counts: std::collections::BTreeMap<String, u64>,
	pub(super) hash: String,
}

struct Services {
	timeline: Dep<rooms::timeline::Service>,
}

impl Data {
	pub(super) fn new(args: &crate::Args<'_>) -> Self {
		let db = &args.db;
		Self {
			tofrom_relation: db["tofrom_relation"].clone(),
			referencedevents: db["referencedevents"].clone(),
			msc2836_children: db["msc2836_children"].clone(),
			msc2836_reported_children: db["msc2836_reported_children"].clone(),
			mtxdb_verdicts: conduwuit_mtxdb::verdicts::VerdictAdapter::new(args.mtxdb.clone()),
			mtxdb_room_flags: conduwuit_mtxdb::room_flags::RoomFlagsAdapter::new(
				args.mtxdb.clone(),
			),
			rejection_watches: SyncMutex::default(),
			rejection_gate: SyncMutex::default(),
			services: Services {
				timeline: args.depend::<rooms::timeline::Service>("rooms::timeline"),
			},
		}
	}

	/// Returns storage errors, so that no caller loses a relation silently.
	pub(super) fn try_add_relation(&self, from: u64, to: u64) -> Result<()> {
		let key: &[u64] = &[to, from];
		self.tofrom_relation.try_put::<&[u64], [u8; 0]>(key, [])
	}

	pub(super) fn get_relations_checked<'a>(
		&'a self,
		user_id: &'a UserId,
		shortroomid: ShortRoomId,
		target: ShortEventId,
		from: PduCount,
		dir: Direction,
	) -> impl Stream<Item = Result<PdusIterItem>> + Send + 'a {
		let from_unsigned = match (dir, from) {
			| (Direction::Forward, PduCount::Backfilled(_)) => 0,
			| _ => from.into_unsigned(),
		};
		let mut current = ArrayVec::<u8, 16>::new();
		current.extend(target.to_be_bytes());
		current.extend(from_unsigned.to_be_bytes());
		let current = current.as_slice();
		let target_bytes = target.to_be_bytes();
		let stream = match dir {
			| Direction::Forward => self.tofrom_relation.raw_keys_from(current).boxed(),
			| Direction::Backward => self.tofrom_relation.rev_raw_keys_from(current).boxed(),
		};
		stream
			.ready_try_take_while(move |key| Ok(key.starts_with(&target_bytes)))
			.ready_try_filter_map(move |key| {
				let count = PduCount::from_unsigned(u64_from_u8(&key[8..16]));
				let keep = if from == PduCount::min() || from == PduCount::max() {
					true
				} else {
					let count_unsigned = count.into_unsigned();
					match dir {
						| Direction::Forward => count_unsigned > from_unsigned,
						| Direction::Backward => count_unsigned < from_unsigned,
					}
				};
				Ok(keep.then_some(count))
			})
			.and_then(move |shorteventid| async move {
				let pdu_id: RawPduId = PduId { shortroomid, shorteventid }.into();
				let mut pdu = self.services.timeline.get_pdu_from_id(&pdu_id).await?;
				pdu.as_mut_pdu().set_unsigned(Some(user_id));
				Ok((shorteventid, pdu))
			})
	}

	#[inline]
	pub(super) fn mark_as_referenced<'a, I>(&self, room_id: &RoomId, event_ids: I)
	where
		I: Iterator<Item = &'a EventId>,
	{
		for prev in event_ids {
			let key = (room_id, prev);
			self.referencedevents.put_raw(key, []);
		}
	}

	/// Batch variant of [`Self::mark_as_referenced`]: one metadata commit per
	/// batch instead of one per predecessor edge.
	pub(super) fn mark_as_referenced_batch<'a, I>(
		&self,
		room_id: &RoomId,
		event_ids: I,
	) -> Result<()>
	where
		I: IntoIterator<Item = &'a EventId>,
	{
		let mut batch = Batch::new();
		let mut any = false;
		for prev in event_ids {
			let key = serialize_key((room_id, prev)).expect("failed to serialize edge key");
			self.referencedevents.batch_put(&mut batch, &key, []);
			any = true;
		}
		if any {
			self.referencedevents.try_apply_batch(batch)?;
		}
		Ok(())
	}

	pub(super) async fn is_event_referenced(&self, room_id: &RoomId, event_id: &EventId) -> bool {
		let key = (room_id, event_id);
		self.referencedevents.qry(&key).await.is_ok()
	}

	/// Persist an authoritative mtxdb verdict change. A failure must stop
	/// processing rather than falling back to legacy RocksDB marker maps.
	pub(super) fn update_verdict<F>(&self, event_id: &EventId, change: F) -> Result<()>
	where
		F: FnMut(&mut conduwuit_mtxdb::verdicts::Verdict),
	{
		let started = std::time::Instant::now();
		let changed = self
			.mtxdb_verdicts
			.update(event_id.as_bytes(), change)
			.map_err(|error| {
				err!(Database("Failed to persist mtxdb verdict for {event_id}: {error}"))
			})?;
		debug!(
			target: "timeline_debug",
			%event_id, changed,
			elapsed = ?started.elapsed(),
			ts_ms = slipstream::MilliSecondsSinceUnixEpoch::now().get(),
			"verdict update committed"
		);
		// Refresh derived flags even when the verdict bytes did not change. The
		// previous refresh is best-effort and may have failed transiently, so a
		// no-op verdict update is still the caller's chance to repair them.
		let flags_started = std::time::Instant::now();
		if let Err(error) = self.refresh_room_flags(event_id) {
			warn!(?error, %event_id, "Failed to refresh derived room flags after verdict update");
		}
		debug!(
			target: "timeline_debug",
			%event_id,
			elapsed = ?flags_started.elapsed(),
			ts_ms = slipstream::MilliSecondsSinceUnixEpoch::now().get(),
			"room flags refreshed after verdict update"
		);
		Ok(())
	}

	fn refresh_room_flags(&self, event_id: &EventId) -> Result<()> {
		let Some(room_id) = self
			.mtxdb_verdicts
			.locate_event(event_id.as_bytes())
			.map_err(|error| {
				err!(Database("Failed to locate event for room flag update: {error}"))
			})?
		else {
			return Ok(());
		};
		let room_id = RoomId::parse(std::str::from_utf8(&room_id).map_err(|error| {
			err!(Database("Invalid room ID bytes for room flag update: {error}"))
		})?)
		.map_err(|error| err!(Database("Invalid room ID for room flag update: {error}")))?;
		let verdict = self
			.mtxdb_verdicts
			.get(event_id.as_bytes())
			.map_err(|error| {
				err!(Database("Failed to read event verdict for room flags: {error}"))
			})?;
		self.mtxdb_room_flags
			.refresh_verdict_flags(room_id.as_bytes(), event_id.as_bytes(), verdict.as_ref())
			.map_err(|error| err!(Database("Failed to refresh room event flags: {error}")))?;
		Ok(())
	}

	pub(super) fn mark_event_soft_failed(
		&self,
		event_id: &EventId,
		code: SoftFailCode,
	) -> Result<()> {
		self.update_verdict(event_id, |v| {
			v.soft_fail = Some(code.to_u8());
			// A previous soft-fail with an arrival ordering must not leave that
			// ordering attached when the event is marked again without one.
			v.arrival_ordering = None;
		})
	}

	/// Record when soft-fail finished, for events kept out of the timeline.
	/// The value is the server's global counter, so it is comparable with the
	/// timeline stream ordering. Only soft-failed events carry this.
	pub(super) fn mark_event_soft_failed_at(
		&self,
		event_id: &EventId,
		code: SoftFailCode,
		ordering: u64,
	) -> Result<()> {
		self.update_verdict(event_id, |v| {
			v.soft_fail = Some(code.to_u8());
			v.arrival_ordering = Some(ordering);
		})
	}

	pub(super) fn get_arrival_ordering(&self, event_id: &EventId) -> Result<Option<u64>> {
		self.mtxdb_verdicts
			.get(event_id.as_bytes())
			.map(|verdict| verdict.and_then(|value| value.arrival_ordering))
			.map_err(|error| {
				err!(Database("Failed to read mtxdb arrival ordering for {event_id}: {error}"))
			})
	}

	pub(super) fn is_event_soft_failed(&self, event_id: &EventId) -> Result<bool> {
		Ok(self.get_soft_fail_code(event_id)?.is_some())
	}

	pub(super) fn get_soft_fail_reason(&self, event_id: &EventId) -> Result<Option<String>> {
		Ok(self
			.get_soft_fail_code(event_id)?
			.map(|code| code.tag().to_owned()))
	}

	pub(super) fn get_redacted_by(&self, event_id: &EventId) -> Result<Option<OwnedEventId>> {
		let redacted_by = self
			.mtxdb_verdicts
			.get(event_id.as_bytes())
			.map_err(|error| {
				err!(Database("Failed to read mtxdb redaction for {event_id}: {error}"))
			})?
			.and_then(|verdict| verdict.redacted_by);

		redacted_by
			.map(|bytes| {
				OwnedEventId::parse(std::str::from_utf8(&bytes).map_err(|error| {
					err!(Database("Invalid redaction event ID bytes for {event_id}: {error}"))
				})?)
				.map_err(|error| {
					err!(Database("Invalid redaction event ID for {event_id}: {error}"))
				})
			})
			.transpose()
	}

	pub(super) fn unmark_event_soft_failed(&self, event_id: &EventId) -> Result<()> {
		self.update_verdict(event_id, |v| {
			v.soft_fail = None;
			v.arrival_ordering = None;
		})
	}

	pub(super) fn watch_rejections(&self) -> RejectionWatch {
		let _gate = self.rejection_gate.lock();
		let rejected = Arc::new(SyncMutex::default());
		self.rejection_watches
			.lock()
			.push(Arc::downgrade(&rejected));
		RejectionWatch(rejected)
	}

	/// Must come before the verdict is written. [`Self::clear_rejections`] looks
	/// at the watch while it holds the verdict's write lock, so it either sees
	/// the event here or commits before the new rejection is written.
	fn note_rejections(&self, event_ids: &[&EventId]) {
		self.rejection_watches.lock().retain(|watch| {
			let Some(rejected) = watch.upgrade() else {
				return false;
			};
			rejected
				.lock()
				.extend(event_ids.iter().map(|&event_id| event_id.to_owned()));
			true
		});
	}

	pub(super) fn mark_event_rejected(&self, event_id: &EventId, reason: &str) -> Result<()> {
		let new_code = RejectionCode::parse(reason).unwrap_or(RejectionCode::Unknown);
		let _gate = self.rejection_gate.lock();
		self.note_rejections(&[event_id]);
		self.update_verdict(event_id, |verdict| {
			if verdict.rejection.is_some_and(|old| {
				!RejectionCode::from_u8(old).is_retryable() && new_code.is_retryable()
			}) {
				return;
			}
			verdict.rejection = Some(new_code.to_u8());
		})
	}

	/// Batch variant of [`Self::mark_event_rejected`]. Stages the markers in
	/// one transaction per verdict bucket instead of one per event, while
	/// preserving the "don't overwrite a non-retryable rejection with a
	/// retryable one" rule.
	pub(super) fn mark_events_rejected(
		&self,
		event_ids: &[&EventId],
		reason: &str,
	) -> Result<()> {
		let new_code = RejectionCode::parse(reason).unwrap_or(RejectionCode::Unknown);
		let ids: Vec<&[u8]> = event_ids
			.iter()
			.map(|event_id| event_id.as_bytes())
			.collect();
		let _gate = self.rejection_gate.lock();
		self.note_rejections(event_ids);
		self.mtxdb_verdicts
			.update_many(&ids, |_event_id, verdict| {
				if verdict.rejection.is_some_and(|old| {
					!RejectionCode::from_u8(old).is_retryable() && new_code.is_retryable()
				}) {
					return;
				}
				verdict.rejection = Some(new_code.to_u8());
			})
			.map_err(|error| {
				err!(Database("Failed to batch persist mtxdb rejection verdicts: {error}"))
			})
	}

	pub(super) fn is_event_rejected(&self, event_id: &EventId) -> Result<bool> {
		Ok(self.get_rejection_code(event_id)?.is_some())
	}

	/// Read the event's rejection marker from the authoritative mtxdb verdict.
	pub(super) fn get_rejection_code(&self, event_id: &EventId) -> Result<Option<RejectionCode>> {
		self.mtxdb_verdicts
			.get(event_id.as_bytes())
			.map(|verdict| {
				verdict
					.and_then(|value| value.rejection)
					.map(RejectionCode::from_u8)
			})
			.map_err(|error| {
				err!(Database("Failed to read mtxdb rejection for {event_id}: {error}"))
			})
	}

	/// Read the event's soft-fail marker from the authoritative mtxdb verdict.
	pub(super) fn get_soft_fail_code(&self, event_id: &EventId) -> Result<Option<SoftFailCode>> {
		self.mtxdb_verdicts
			.get(event_id.as_bytes())
			.map(|verdict| {
				verdict
					.and_then(|value| value.soft_fail)
					.map(SoftFailCode::from_u8)
			})
			.map_err(|error| {
				err!(Database("Failed to read mtxdb soft-fail for {event_id}: {error}"))
			})
	}

	/// Read authoritative mtxdb verdicts for multiple event IDs in one batch.
	pub(super) fn get_verdicts<'a, I>(
		&self,
		event_ids: I,
	) -> Result<Vec<Option<conduwuit_mtxdb::verdicts::Verdict>>>
	where
		I: IntoIterator<Item = &'a EventId>,
	{
		let event_id_refs: Vec<&[u8]> = event_ids.into_iter().map(EventId::as_bytes).collect();
		if event_id_refs.is_empty() {
			return Ok(Vec::new());
		}
		self.mtxdb_verdicts
			.get_many(&event_id_refs)
			.map_err(|error| err!(Database("Failed to batch-read mtxdb verdicts: {error}")))
	}

	/// Returns the event IDs carrying a rejection or soft-fail marker.
	pub(super) fn verdict_flagged_batch(
		&self,
		event_ids: &[OwnedEventId],
	) -> Result<HashSet<OwnedEventId>> {
		if event_ids.is_empty() {
			return Ok(HashSet::new());
		}

		let verdicts = self.get_verdicts(event_ids)?;

		let mut flagged = HashSet::new();
		for (event_id, verdict) in event_ids.iter().zip(verdicts) {
			if verdict.is_some_and(|value| value.rejection.is_some() || value.soft_fail.is_some())
			{
				flagged.insert(event_id.clone());
			}
		}

		Ok(flagged)
	}

	pub(super) fn unmark_event_rejected(&self, event_id: &EventId) -> Result<()> {
		self.update_verdict(event_id, |v| v.rejection = None)
	}

	pub(super) fn restore_rejection_if_absent(
		&self,
		event_id: &EventId,
		code: RejectionCode,
	) -> Result<()> {
		let _gate = self.rejection_gate.lock();
		self.note_rejections(&[event_id]);
		self.update_verdict(event_id, |verdict| {
			if verdict.rejection.is_none() {
				verdict.rejection = Some(code.to_u8());
			}
		})
	}

	pub(super) fn clear_rejections(
		&self,
		rejections: &std::collections::HashMap<OwnedEventId, u8>,
		watch: &RejectionWatch,
	) -> Result<()> {
		if rejections.is_empty() {
			return Ok(());
		}
		let expected: std::collections::HashMap<&[u8], (&OwnedEventId, u8)> = rejections
			.iter()
			.map(|(event_id, code)| (event_id.as_bytes(), (event_id, *code)))
			.collect();
		let ids: Vec<&[u8]> = expected.keys().copied().collect();
		let result = self
			.mtxdb_verdicts
			.update_many(&ids, |event_id, verdict| {
				if let Some((event_id, code)) = expected.get(event_id)
					&& verdict.rejection == Some(*code)
					&& !watch.0.lock().contains(*event_id)
				{
					verdict.rejection = None;
				}
			})
			.map_err(|error| err!(Database("Failed to clear mtxdb rejections: {error}")));
		// Refresh even after a failure: earlier buckets may have committed.
		for event_id in rejections.keys() {
			if let Err(error) = self.refresh_room_flags(event_id) {
				warn!(?error, %event_id, "Failed to refresh derived room flags after verdict update");
			}
		}
		result
	}

	/// Removes any soft-fail or rejection markers applied to the target PDU
	pub(super) fn clear_pdu_markers(&self, event_id: &EventId) -> Result<()> {
		self.update_verdict(event_id, |v| {
			v.soft_fail = None;
			v.arrival_ordering = None;
			v.rejection = None;
		})
	}

	/// MSC2836: index `child` as a relationship-child of `parent` with the
	/// given `rel_type` (from `content.m.relationship`).
	pub(super) fn msc2836_add_child(&self, parent: &EventId, child: &EventId, rel_type: &str) {
		let key = (parent, child);
		self.msc2836_children.put_raw(key, rel_type.as_bytes());
	}

	/// MSC2836: all known children of `parent`, as (child event ID, rel_type)
	/// pairs.
	pub(super) async fn msc2836_get_children(
		&self,
		parent: &EventId,
	) -> Vec<(OwnedEventId, String)> {
		let prefix = (parent, Interfix);
		self.msc2836_children
			.stream_prefix_raw(&prefix)
			.ignore_err()
			.filter_map(|(key, rel_type)| async move {
				let child_bytes = key.rsplit(|&b| b == database::SEP).next()?;
				let child = string_from_bytes(child_bytes).ok()?;
				let child = EventId::parse(&child).ok()?;
				let rel_type = string_from_bytes(&rel_type).ok()?;
				Some((child, rel_type))
			})
			.collect()
			.await
	}

	/// MSC2836: remember `counts`/`hash` as reported by a remote server for
	/// `event_id`, but only if their total exceeds what's already stored
	/// (spec: "the event with the higher children count should be
	/// persisted").
	pub(super) fn msc2836_set_reported_children(
		&self,
		event_id: &EventId,
		counts: &std::collections::BTreeMap<String, u64>,
		hash: &str,
	) {
		let new_total: u64 = counts.values().sum();
		let existing = self
			.msc2836_reported_children
			.get_blocking(event_id)
			.ok()
			.and_then(|bytes| bincode::deserialize::<Msc2836ReportedChildren>(&bytes).ok());
		let should_replace = existing.as_ref().is_none_or(|existing| {
			new_total > existing.counts.values().sum::<u64>()
				|| (new_total == existing.counts.values().sum::<u64>() && existing.hash != hash)
		});

		if should_replace {
			let record = Msc2836ReportedChildren {
				counts: counts.clone(),
				hash: hash.to_owned(),
			};
			if let Ok(bytes) = bincode::serialize(&record) {
				self.msc2836_reported_children.insert(event_id, bytes);
			}
		}
	}

	/// MSC2836: the remembered reported children (if any) for `event_id`.
	pub(super) async fn msc2836_get_reported_children(
		&self,
		event_id: &EventId,
	) -> Option<(std::collections::BTreeMap<String, u64>, String)> {
		let bytes = self.msc2836_reported_children.get(event_id).await.ok()?;
		let record = bincode::deserialize::<Msc2836ReportedChildren>(&bytes).ok()?;
		Some((record.counts, record.hash))
	}
}
