//! Domain adapter for Matrix timeline ordering indexes.
//!
//! This module keeps Congruent's room-scoped API while storing ordering in
//! mtxdb's shared topological and stream indexes.

use std::sync::Arc;

use mtxdb::{
	ShardType,
	event_timeline::{
		EventTimelineEntry as MtxdbTimelineEntry, EventTopoCursor, open_event_timeline_indexes,
		stage_event_timeline_batch,
	},
	interop::event_record_id,
	ordered_index::{ORDERED_HEAD_ID, ordered_collection_id},
};

use crate::{
	StorageError,
	events::EventAdapter,
	store::{MtxdbStore, MtxdbTransaction, NodeId},
};

const INDEX_NAME: &str = "event-timeline-v2";

/// Compatibility name for the ordered-index head record.
pub const TIMELINE_HEAD_ID: NodeId = ORDERED_HEAD_ID;
/// Cursor for a room's topological timeline index.
pub type TimelineCursor = EventTopoCursor;

/// Stable topological index collection ID, retained for callers that inspect
/// its metadata or inject a malformed head in storage recovery tests.
#[must_use]
pub fn timeline_collection_id(_room_id: &str) -> [u8; 16] {
	ordered_collection_id::<mtxdb::event_timeline::EventTopoKey>(INDEX_NAME)
}

/// Stable hash of an event ID used by existing timeline callers.
pub use mtxdb::interop::event_id_ref;
/// Stable room scope used by the shared timeline indexes.
pub use mtxdb::interop::room_scope_id;

/// One event in a room's timeline, in Congruent's existing adapter shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimelineEntry {
	pub room_scope: [u8; 16],
	pub topological_ordering: i64,
	pub stream_ordering: i64,
	pub node_id: NodeId,
	pub event_ref: [u8; 32],
}

impl TimelineEntry {
	fn from_mtxdb(entry: mtxdb::event_timeline::EventTopoKey, event_ref: [u8; 32]) -> Self {
		Self {
			room_scope: entry.room_scope,
			topological_ordering: entry.topological_ordering,
			stream_ordering: 0,
			node_id: entry.event_node_id,
			event_ref,
		}
	}
}

/// Cursor-preserving page from the topological ordering index.
pub struct TimelinePage {
	pub entries: Vec<TimelineEntry>,
	pub next_cursor: Option<EventTopoCursor>,
}

/// Adapter providing room-scoped access to mtxdb's shared timeline indexes.
#[derive(Clone)]
pub struct TimelineAdapter {
	store: Arc<MtxdbStore>,
	shard: ShardType,
}

impl TimelineAdapter {
	#[must_use]
	pub fn new(store: Arc<MtxdbStore>) -> Self { Self::with_shard(store, ShardType::EventDag) }

	#[must_use]
	pub fn with_shard(store: Arc<MtxdbStore>, shard: ShardType) -> Self { Self { store, shard } }

	fn indexes(
		&self,
	) -> (
		mtxdb::event_timeline::EventTopoIndex<'_, mtxdb::packfile::storage::PackfileStorage>,
		mtxdb::event_timeline::EventStreamIndex<'_, mtxdb::packfile::storage::PackfileStorage>,
	) {
		open_event_timeline_indexes(self.store.database().pool(self.shard).as_ref())
	}

	pub fn ensure_room_metadata(&self, _room_id: &[u8]) -> Result<(), StorageError> {
		let (topo, stream) = self.indexes();
		topo.ensure_metadata()?;
		stream.ensure_metadata()
	}

	pub fn append_room(
		&self,
		room_id: &[u8],
		entries: &[TimelineEntry],
	) -> Result<NodeId, StorageError> {
		let _write_lock = self
			.store
			.write_lock(self.shard, timeline_collection_id(""));
		let (topo, stream) = self.indexes();
		let rows: Vec<_> = entries
			.iter()
			.map(|entry| {
				MtxdbTimelineEntry::new(
					room_scope_id(room_id),
					entry.topological_ordering,
					0,
					entry.stream_ordering,
					entry.node_id,
				)
			})
			.collect();
		let tx = self.store.database().begin_transaction();
		let root =
			stage_event_timeline_batch(&tx, self.shard, [0; 16], &[], &topo, &stream, &rows)?
				.map_or(TIMELINE_HEAD_ID, |(topo, _)| topo);
		tx.commit()?;
		Ok(root)
	}

	pub fn stage_append_room(
		&self,
		room_id: &[u8],
		tx: &MtxdbTransaction<'_>,
		entries: &[TimelineEntry],
	) -> Result<NodeId, StorageError> {
		let (topo, stream) = self.indexes();
		let rows: Vec<_> = entries
			.iter()
			.map(|entry| {
				MtxdbTimelineEntry::new(
					room_scope_id(room_id),
					entry.topological_ordering,
					0,
					entry.stream_ordering,
					entry.node_id,
				)
			})
			.collect();
		Ok(stage_event_timeline_batch(
			tx.as_database_transaction(),
			self.shard,
			[0; 16],
			&[],
			&topo,
			&stream,
			&rows,
		)?
		.map_or(TIMELINE_HEAD_ID, |(topo, _)| topo))
	}

	#[must_use]
	pub fn make_entry(
		room_id: &[u8],
		topological_ordering: i64,
		stream_ordering: i64,
		event_id: &[u8],
	) -> TimelineEntry {
		TimelineEntry {
			room_scope: room_scope_id(room_id),
			topological_ordering,
			stream_ordering,
			node_id: event_record_id(event_id),
			event_ref: event_id_ref(event_id),
		}
	}

	pub fn page_room(
		&self,
		room_id: &[u8],
		cursor: Option<&EventTopoCursor>,
		forward: bool,
		limit: usize,
	) -> Result<TimelinePage, StorageError> {
		let (topo, stream) = self.indexes();
		let scope = room_scope_id(room_id);
		let page = topo.page(&scope, cursor, forward, limit)?;
		let stream_page = stream.page(&scope, None, true, usize::MAX)?;
		let stream_orderings: std::collections::HashMap<_, _> = stream_page
			.entries
			.into_iter()
			.map(|key| (key.event_node_id, key.stream_ordering))
			.collect();
		let events = EventAdapter::new(Arc::clone(&self.store));
		let entries = page
			.entries
			.into_iter()
			.map(|key| {
				let event_ref = events
					.locate_event_by_node(&key.event_node_id)?
					.map_or([0; 32], |(event_id, _)| event_id_ref(&event_id));
				let mut entry = TimelineEntry::from_mtxdb(key, event_ref);
				entry.stream_ordering = stream_orderings
					.get(&key.event_node_id)
					.copied()
					.unwrap_or_default();
				Ok(entry)
			})
			.collect::<Result<_, StorageError>>()?;
		Ok(TimelinePage { entries, next_cursor: page.next_cursor })
	}

	pub fn latest_entry(&self, room_id: &[u8]) -> Result<Option<TimelineEntry>, StorageError> {
		let page = self.page_room(room_id, None, false, 1)?;
		Ok(page.entries.into_iter().next())
	}

	pub fn find_entry_at_depth(
		&self,
		room_id: &[u8],
		event_id: &[u8],
		depth: i64,
	) -> Result<Option<TimelineEntry>, StorageError> {
		const PAGE: usize = 256;
		let target = event_id_ref(event_id);
		let mut cursor = None;
		loop {
			let page = self.page_room(room_id, cursor.as_ref(), false, PAGE)?;
			if page.entries.is_empty() {
				return Ok(None);
			}
			if let Some(entry) = page.entries.iter().find(|entry| entry.event_ref == target) {
				return Ok(Some(*entry));
			}
			if page
				.entries
				.last()
				.is_some_and(|entry| entry.topological_ordering < depth)
			{
				return Ok(None);
			}
			cursor = page.next_cursor;
			if cursor.is_none() {
				return Ok(None);
			}
		}
	}
}
