//! Domain adapter for per-room event flags.

use std::sync::Arc;

use mtxdb::room_flag::RoomFlagIndex;
pub use mtxdb::room_flag::{Flag, FlagChange};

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
}
