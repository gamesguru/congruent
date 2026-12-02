//! Domain adapter for per-room event flags.

use std::sync::Arc;

pub use mtxdb::room_flag::{Flag, FlagChange};
use mtxdb::{csr_adjacency::CsrAdjacency, room_flag::RoomFlagIndex};

use crate::{StorageError, store::MtxdbStore};

#[derive(Clone)]
pub struct RoomFlagsAdapter {
	store: Arc<MtxdbStore>,
}

impl RoomFlagsAdapter {
	#[must_use]
	pub fn new(store: Arc<MtxdbStore>) -> Self { Self { store } }

	/// Apply event flag updates to the room's derived bitmap index.
	///
	/// # Errors
	/// Returns storage errors from `RoomFlagIndex`.
	pub fn update(&self, room_id: &[u8], changes: &[FlagChange]) -> Result<(), StorageError> {
		RoomFlagIndex::new(room_id).update(self.store.database(), changes)
	}

	/// Refresh verdict-backed flags for an event already recorded in a room.
	///
	/// # Errors
	/// Returns a storage error if the verdict, CSR ID, or flag index cannot be read or updated.
	pub fn refresh_verdict_flags(
		&self,
		room_id: &[u8],
		event_id: &[u8],
		verdict: Option<&mtxdb::interop::Verdict>,
	) -> Result<(), StorageError> {
		let room = std::str::from_utf8(room_id)
			.map_err(|_| StorageError::Corrupt("room id is not UTF-8".to_owned()))?;
		let event = std::str::from_utf8(event_id)
			.map_err(|_| StorageError::Corrupt("event id is not UTF-8".to_owned()))?;
		let Some(short_id) = CsrAdjacency::new(room)
			.events_index()
			.lookup(self.store.database().as_ref(), event.as_bytes())?
		else {
			return Ok(());
		};
		let changes = verdict_flag_changes(short_id, verdict);
		self.update(room_id, &changes)
	}

	/// Mark an existing room event as present and either a timeline event or
	/// an outlier.
	///
	/// # Errors
	/// Returns storage errors from the CSR or flag index writes.
	pub fn mark_present(
		&self,
		room_id: &[u8],
		event_id: &[u8],
		outlier: bool,
	) -> Result<(), StorageError> {
		let room = std::str::from_utf8(room_id)
			.map_err(|_| StorageError::Corrupt("room id is not UTF-8".to_owned()))?;
		let event = std::str::from_utf8(event_id)
			.map_err(|_| StorageError::Corrupt("event id is not UTF-8".to_owned()))?;
		let adjacency = CsrAdjacency::new(room);
		let short_id = adjacency
			.events_index()
			.lookup(self.store.database().as_ref(), event.as_bytes())?
			.ok_or_else(|| {
				StorageError::Corrupt("present event has no CSR short id".to_owned())
			})?;
		let verdict =
			crate::verdicts::VerdictAdapter::new(self.store.clone()).get(event.as_bytes())?;
		let mut changes = vec![FlagChange::set(short_id, Flag::Present)];
		if outlier {
			changes.push(FlagChange::set(short_id, Flag::Outlier));
			changes.push(FlagChange::clear(short_id, Flag::Timeline));
		} else {
			changes.push(FlagChange::clear(short_id, Flag::Outlier));
			changes.push(FlagChange::set(short_id, Flag::Timeline));
		}
		changes.extend(verdict_flag_changes(short_id, verdict.as_ref()));
		self.update(room_id, &changes)?;
		Ok(())
	}

	/// Mark an already indexed event as promoted into the timeline.
	///
	/// # Errors
	/// Returns a storage error if the flag update fails.
	pub fn promote(&self, room_id: &[u8], event_id: &[u8]) -> Result<(), StorageError> {
		let room = std::str::from_utf8(room_id)
			.map_err(|_| StorageError::Corrupt("room id is not UTF-8".to_owned()))?;
		let event = std::str::from_utf8(event_id)
			.map_err(|_| StorageError::Corrupt("event id is not UTF-8".to_owned()))?;
		let short_id = CsrAdjacency::new(room)
			.events_index()
			.lookup(self.store.database().as_ref(), event.as_bytes())?
			.ok_or_else(|| {
				StorageError::Corrupt("promoted event has no CSR short id".to_owned())
			})?;
		let verdict =
			crate::verdicts::VerdictAdapter::new(self.store.clone()).get(event.as_bytes())?;
		let mut changes = vec![
			FlagChange::set(short_id, Flag::Present),
			FlagChange::set(short_id, Flag::Timeline),
			FlagChange::clear(short_id, Flag::Outlier),
		];
		changes.extend(verdict_flag_changes(short_id, verdict.as_ref()));
		self.update(room_id, &changes)
	}
}

fn verdict_flag_changes(
	short_id: u32,
	verdict: Option<&mtxdb::interop::Verdict>,
) -> Vec<FlagChange> {
	let verdict = verdict.cloned().unwrap_or_default();
	[
		(verdict.rejection.is_some(), Flag::Rejected),
		(verdict.soft_fail.is_some(), Flag::SoftFailed),
		(verdict.redacted_by.is_some(), Flag::Redacted),
	]
	.into_iter()
	.map(|(set, flag)| {
		if set {
			FlagChange::set(short_id, flag)
		} else {
			FlagChange::clear(short_id, flag)
		}
	})
	.collect()
}
