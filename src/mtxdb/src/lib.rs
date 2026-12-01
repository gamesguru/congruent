//! Conduwuit's integration boundary for [`mtxdb`].
//!
//! This crate deliberately owns the mtxdb dependency and its lifecycle. Higher
//! layers should depend on this crate rather than importing mtxdb directly, so
//! storage policy and the eventual HAMT adapter can evolve independently of
//! room and service code.

use std::{
	path::{Path, PathBuf},
	sync::Arc,
};

pub mod events;
pub mod keys;
pub mod marker;
pub mod room_flags;
pub mod room_metadata;
pub mod server_keys;
pub mod shortids;
pub mod state;
pub mod store;
pub mod timeline;
pub mod verdicts;

/// Database shard type.
pub use mtxdb::ShardType;
/// Wire schema of the `mtxdb-export/v1` interchange, shared with the importer.
pub use mtxdb::export_schema;
/// Content-addressed state lattice checkpoint/chain codec, owned by mtxdb.
pub use mtxdb::lattice;
/// Read-plan policy for cold packfile reads (prefetch vs. random advice).
pub use mtxdb::ReadPlanPolicy;
/// Errors returned while opening or operating the mtxdb database.
pub use mtxdb::storage::StorageError;

/// An opened conduwuit mtxdb instance.
pub struct Database {
	inner: Arc<mtxdb::Database>,
}

impl Database {
	/// Open or create a writable mtxdb database rooted at `path`.
	pub fn open<P: AsRef<Path>>(path: P) -> Result<Self, StorageError> {
		let inner = mtxdb::Database::open(PathBuf::from(path.as_ref()))?;
		Ok(Self { inner: Arc::new(inner) })
	}

	/// Access the underlying shared database for adapter implementation code.
	#[must_use]
	pub fn shared(&self) -> &Arc<mtxdb::Database> { &self.inner }
}

impl Clone for Database {
	fn clone(&self) -> Self { Self { inner: Arc::clone(&self.inner) } }
}
