use std::{
	collections::{BTreeMap, HashMap},
	fmt::Write,
	iter::once,
	sync::Arc,
};

use async_trait::async_trait;
use conduwuit::{RoomVersion, debug, error, matrix::StateKey};
use conduwuit_core::{
	Event, PduEvent, Result, err, info,
	matrix::pdu::PduCount,
	state_res::StateMap,
	utils::{
		IterStream, MutexMap, MutexMapGuard, ReadyExt,
		stream::{BroadbandExt, TryIgnore},
	},
	warn,
};
use conduwuit_database::{Batch, Ignore, Interfix, Map, serialize_to_vec};
use conduwuit_mtxdb::lattice::{
	CHECKPOINT_INTERVAL, CachedLattice, LatticeChain, LatticeDelta, LatticeRecord, decode_record,
	encode_chain, encode_checkpoint, extend_chain,
};

/// A (add, rem) pair of state-HAMT leaves from a HAMT delta.
type HamtDelta = (
	Vec<(rooms::state_hamt::StateHamtKey, rooms::state_hamt::StateHamtValue)>,
	Vec<(rooms::state_hamt::StateHamtKey, rooms::state_hamt::StateHamtValue)>,
);

const CODEC_VERSION_LEN: usize = 1;
const ROUTING_VERSION_LEN: usize = 1;
const ROUTING_PARAMS_LEN: usize = 4;
const STRUCTURAL_HASH_LEN: usize = size_of::<rezzy::hamt::StructuralHash>();
const STATE_GROUP_ID_LEN: usize = size_of::<rezzy::hamt::StateGroupId>();

const CODEC_VERSION_AT: usize = 0;
const ROUTING_VERSION_AT: usize = CODEC_VERSION_AT + CODEC_VERSION_LEN;
const ROUTING_PARAMS_AT: usize = ROUTING_VERSION_AT + ROUTING_VERSION_LEN;
const STRUCTURAL_HASH_AT: usize = ROUTING_PARAMS_AT + ROUTING_PARAMS_LEN;
const STATE_GROUP_ID_AT: usize = STRUCTURAL_HASH_AT + STRUCTURAL_HASH_LEN;

/// Byte length of the persisted [`rezzy::hamt::RootHandle`] encoding.
pub(crate) const ROOT_HANDLE_LEN: usize = STATE_GROUP_ID_AT + STATE_GROUP_ID_LEN;

/// Copies the fixed-width array `N` starting at `offset`.
///
/// The caller has already checked `bytes.len() == ROOT_HANDLE_LEN`, so every
/// offset above is in range and this cannot fail.
fn fixed<const N: usize>(bytes: &[u8], offset: usize) -> [u8; N] {
	let end = offset
		.checked_add(N)
		.expect("fixed-width RootHandle field offset overflow");
	bytes[offset..end]
		.try_into()
		.expect("length-checked fixed-width RootHandle field")
}

/// Serializes a `RootHandle` for `roomid_roothandle` / `shorteventid_roothandle`.
///
/// These maps hold flat bytes because the database serde format cannot represent
/// `[u8; N]` arrays (nested-tuple separator assert and `deserialize_u8` is
/// unimplemented).
///
/// Every field of the handle is written, including the codec and routing
/// versions. Persisting only the two hashes left the decoder filling those in
/// with the *running* build's values, so a handle read back under a different
/// codec would claim a version it was never written with.
pub(crate) fn root_handle_to_bytes(handle: &rezzy::hamt::RootHandle) -> Vec<u8> {
	let mut out = Vec::with_capacity(ROOT_HANDLE_LEN);
	out.push(handle.codec_version);
	out.push(handle.routing_version);
	out.extend_from_slice(&handle.routing_params);
	out.extend_from_slice(&handle.structural_hash);
	out.extend_from_slice(&handle.state_group_id);
	out
}

/// Returns a compact diagnostic fingerprint for a HAMT root.
#[must_use]
pub fn root_handle_fingerprint(handle: &rezzy::hamt::RootHandle) -> u64 {
	u64::from_be_bytes(
		handle.structural_hash[..8]
			.try_into()
			.expect("structural hash is at least 8 bytes"),
	)
}

/// Parses a [`rezzy::hamt::RootHandle`] written by [`root_handle_to_bytes`].
pub(crate) fn root_handle_from_bytes(bytes: &[u8]) -> Result<rezzy::hamt::RootHandle> {
	if bytes.len() != ROOT_HANDLE_LEN {
		return Err(err!(error!(
			"RootHandle value invalid length: expected {ROOT_HANDLE_LEN} bytes, got {}",
			bytes.len()
		)));
	}

	Ok(rezzy::hamt::RootHandle {
		codec_version: bytes[CODEC_VERSION_AT],
		routing_version: bytes[ROUTING_VERSION_AT],
		routing_params: fixed(bytes, ROUTING_PARAMS_AT),
		structural_hash: fixed(bytes, STRUCTURAL_HASH_AT),
		state_group_id: fixed(bytes, STATE_GROUP_ID_AT),
	})
}

/// True when [`Service::set_event_state_with_root`] advances the room's
/// current-state pointer (`roomid_roothandle`) inside its atomic write batch.
///
/// Callers must not follow that call with a standalone
/// [`Service::set_room_state_hamt`] for the same PDU when this holds: the batch
/// has already committed the byte-identical pointer, so the second write is pure
/// amplification outside the batch the timeline write is committed with.
#[must_use]
pub(crate) fn is_state_event(pdu: &PduEvent) -> bool { pdu.state_key().is_some() }

use futures::{FutureExt, Stream, StreamExt, TryStreamExt, future::join_all};
use slipstream::{
	EventId, OwnedEventId, OwnedRoomId, RoomId, RoomVersionId, UserId,
	events::{
		AnyStrippedStateEvent, StateEventType, TimelineEventType,
		room::create::RoomCreateEventContent,
	},
	sswire::Raw,
};

use crate::{Dep, globals, rooms, rooms::short::ShortEventId};

pub struct Service {
	pub mutex: RoomMutexMap,
	services: Services,
	db: Data,
}

struct Services {
	globals: Dep<globals::Service>,
	short: Dep<rooms::short::Service>,
	state_accessor: Dep<rooms::state_accessor::Service>,
	state_cache: Dep<rooms::state_cache::Service>,
	state_hamt: Dep<rooms::state_hamt::Service>,
	timeline: Dep<rooms::timeline::Service>,
	pdu_metadata: Dep<rooms::pdu_metadata::Service>,
	outlier: Dep<rooms::outlier::Service>,
}

struct Data {
	roomid_pduleaves: Arc<Map>,
	roomid_roothandle: Arc<Map>,
	shorteventid_roothandle: Arc<Map>,
	state_hamt_root_lattices: Arc<Map>,
	/// Durable blocks for rooms whose v23 state rebuild failed.
	state_rebuild_pending: Arc<Map>,
	/// Quarantined historical state associations, shared with the global map.
	quarantine: Arc<Map>,
	/// Bounded cache of root lattices and their checkpoint/chain records,
	/// keyed by structural hash. Lattices are immutable and content-addressed,
	/// so entries never go stale.
	lattice_cache: moka::sync::Cache<[u8; 32], CachedLattice>,
	/// Records staged between [`Service::persist_root_lattice`] and the mtxdb
	/// transaction that publishes the root. A record is removed only after its
	/// publication succeeds, so a failed publish can be retried without losing
	/// the lattice.
	pending_lattice_records: parking_lot::Mutex<PendingLatticeRecords>,
}

/// Upper bound on staged lattice records.
///
/// The map exists only for records between persist and publish, so its normal
/// size is bounded by the number of in-flight writes. A path that persists and
/// then never publishes would otherwise grow it without limit for the life of
/// the process, so the oldest entries are dropped past this cap with a loud
/// warning. Dropping a staged record is a correctness failure, not a cache
/// eviction: it is only preferable to unbounded growth.
const MAX_PENDING_LATTICE_RECORDS: usize = 8_192;

/// Staged lattice records, evicted oldest-first past
/// [`MAX_PENDING_LATTICE_RECORDS`].
#[derive(Default)]
struct PendingLatticeRecords {
	entries: HashMap<[u8; 32], (u64, Arc<[u8]>)>,
	/// Monotonic insertion sequence to entry hash. Removing from both maps
	/// keeps the order structure proportional to the live entries rather than
	/// to every publication since startup.
	order: BTreeMap<u64, [u8; 32]>,
	next_sequence: u64,
}

impl PendingLatticeRecords {
	fn insert(&mut self, structural_hash: [u8; 32], record: Arc<[u8]>) {
		if let Some((_, slot)) = self.entries.get_mut(&structural_hash) {
			*slot = record;
			return;
		}

		let sequence = self.next_sequence;
		self.next_sequence = self.next_sequence.saturating_add(1);
		self.entries.insert(structural_hash, (sequence, record));
		self.order.insert(sequence, structural_hash);

		while self.entries.len() > MAX_PENDING_LATTICE_RECORDS {
			let Some((&oldest_sequence, &oldest)) = self.order.iter().next() else {
				break;
			};
			self.order.remove(&oldest_sequence);
			self.entries.remove(&oldest);
			warn!(
				target: "rooms",
				?oldest,
				"dropping unpublished state lattice record; a persist path is not \
				 publishing its root"
			);
		}
	}

	fn get(&self, structural_hash: &[u8; 32]) -> Option<Arc<[u8]>> {
		self.entries
			.get(structural_hash)
			.map(|(_, record)| Arc::clone(record))
	}

	fn remove(&mut self, structural_hash: &[u8; 32]) {
		if let Some((sequence, _)) = self.entries.remove(structural_hash) {
			self.order.remove(&sequence);
		}
	}
}

const STATE_REBUILD_PENDING_PREFIX: &[u8] = b"state_rebuild_pending_v23:";
const STATE_QUARANTINE_EVENT_PREFIX: &[u8] = b"state_assoc_quarantine_v1:event:";
const STATE_QUARANTINE_SHORT_PREFIX: &[u8] = b"state_assoc_quarantine_v1:short:";
const STATE_REPAIR_BLOCK_PREFIX: &[u8] = b"state_assoc_repair_block_v1:";
const STATE_ASSOC_VERIFIED_PREFIX: &[u8] = b"state_assoc_verified_v1:event:";
const STATE_ASSOC_UNVERIFIED_EVENT_PREFIX: &[u8] = b"state_assoc_unverified_v1:event:";
const STATE_ASSOC_UNVERIFIED_SHORT_PREFIX: &[u8] = b"state_assoc_unverified_v1:short:";
/// Room-level marker: the room's current state was kept from before a rebuild
/// which could not verify it. It is not historical authorization evidence, and
/// neither is any state built on it, so this stays until a rebuild succeeds.
const STATE_PROVISIONAL_ROOM_PREFIX: &[u8] = b"state_provisional_v1:room:";

type RoomMutexMap = MutexMap<OwnedRoomId, ()>;
pub type RoomMutexGuard = MutexMapGuard<OwnedRoomId, ()>;

#[async_trait]
impl crate::Service for Service {
	fn build(args: crate::Args<'_>) -> Result<Arc<Self>> {
		Ok(Arc::new(Self {
			mutex: RoomMutexMap::new(),
			services: Services {
				globals: args.depend::<globals::Service>("globals"),
				short: args.depend::<rooms::short::Service>("rooms::short"),
				state_accessor: args
					.depend::<rooms::state_accessor::Service>("rooms::state_accessor"),
				state_cache: args.depend::<rooms::state_cache::Service>("rooms::state_cache"),
				state_hamt: args.depend::<rooms::state_hamt::Service>("rooms::state_hamt"),
				timeline: args.depend::<rooms::timeline::Service>("rooms::timeline"),
				pdu_metadata: args.depend::<rooms::pdu_metadata::Service>("rooms::pdu_metadata"),
				outlier: args.depend::<rooms::outlier::Service>("rooms::outlier"),
			},
			db: Data {
				roomid_pduleaves: args.db["roomid_pduleaves"].clone(),
				roomid_roothandle: args.db["roomid_roothandle"].clone(),
				shorteventid_roothandle: args.db["shorteventid_roothandle"].clone(),
				state_hamt_root_lattices: args.db["state_hamt_root_lattices"].clone(),
				state_rebuild_pending: args.db["global"].clone(),
				quarantine: args.db["global"].clone(),
				lattice_cache: moka::sync::Cache::builder()
					.max_capacity(u64::from(args.server.config.lthash_cache_capacity))
					.build(),
				pending_lattice_records: parking_lot::Mutex::new(PendingLatticeRecords::default()),
			},
		}))
	}

	async fn memory_usage(&self, out: &mut (dyn Write + Send)) -> Result {
		let mutex = self.mutex.len();
		writeln!(out, "state_mutex: {mutex}")?;

		Ok(())
	}

	fn name(&self) -> &str { crate::service::make_name(module_path!()) }
}

impl Service {
	fn state_rebuild_pending_key(room_id: &RoomId) -> Vec<u8> {
		[STATE_REBUILD_PENDING_PREFIX, room_id.as_bytes()].concat()
	}

	fn quarantine_event_key(event_id: &EventId) -> Vec<u8> {
		[STATE_QUARANTINE_EVENT_PREFIX, event_id.as_bytes()].concat()
	}

	fn quarantine_short_key(shorteventid: ShortEventId) -> Vec<u8> {
		let mut key = Vec::with_capacity(STATE_QUARANTINE_SHORT_PREFIX.len().saturating_add(8));
		key.extend_from_slice(STATE_QUARANTINE_SHORT_PREFIX);
		key.extend_from_slice(&shorteventid.to_be_bytes());
		key
	}

	fn state_repair_block_key(room_id: &RoomId) -> Vec<u8> {
		[STATE_REPAIR_BLOCK_PREFIX, room_id.as_bytes()].concat()
	}

	fn quarantine_marker_present(&self, key: &[u8]) -> bool {
		match self.db.quarantine.get_blocking(key) {
			| Err(error) if error.is_not_found() => false,
			| Ok(_) | Err(_) => true,
		}
	}

	/// Mark an event's stored state association as quarantined. State reads and
	/// visibility checks fail closed for quarantined events without clearing or
	/// replacing any existing rejection/soft-fail flags. Both the event and
	/// short-ID markers are written when a short mapping exists; readers check
	/// both views so a restart between writes stays fail-closed.
	pub(crate) fn quarantine_state_association(
		&self,
		room_id: &RoomId,
		event_id: &EventId,
		reason: &str,
	) -> Result<bool> {
		let value = format!("{room_id}\0{reason}");
		let event_key = Self::quarantine_event_key(event_id);
		let mut changed = !self.quarantine_marker_matches(&event_key, value.as_bytes());
		self.db.quarantine.insert(&event_key, value.as_bytes());
		match self.services.short.get_shorteventid_blocking(event_id) {
			| Ok(short) => {
				let key = Self::quarantine_short_key(short);
				changed |= !self.quarantine_marker_matches(&key, event_id.as_bytes());
				self.db.quarantine.insert(&key, event_id.as_bytes());
			},
			| Err(error) if error.is_not_found() => {},
			| Err(error) => return Err(error),
		}
		Ok(changed)
	}

	fn quarantine_marker_matches(&self, key: &[u8], expected: &[u8]) -> bool {
		match self.db.quarantine.get_blocking(key) {
			| Ok(value) => &*value == expected,
			| Err(_) => false,
		}
	}

	fn unverified_event_key(event_id: &EventId) -> Vec<u8> {
		[STATE_ASSOC_UNVERIFIED_EVENT_PREFIX, event_id.as_bytes()].concat()
	}

	fn unverified_short_key(shorteventid: ShortEventId) -> Vec<u8> {
		let mut key =
			Vec::with_capacity(STATE_ASSOC_UNVERIFIED_SHORT_PREFIX.len().saturating_add(8));
		key.extend_from_slice(STATE_ASSOC_UNVERIFIED_SHORT_PREFIX);
		key.extend_from_slice(&shorteventid.to_be_bytes());
		key
	}

	fn provisional_room_key(room_id: &RoomId) -> Vec<u8> {
		[STATE_PROVISIONAL_ROOM_PREFIX, room_id.as_bytes()].concat()
	}

	/// Mark an event's historical state association as unverified because its
	/// predecessors are missing or themselves unverified. This is a separate
	/// marker from quarantine: it blocks use of the stored state association
	/// without hiding the event. Any earlier verification is invalidated before
	/// callers replace the associated root.
	pub(crate) fn mark_state_association_unverified(
		&self,
		room_id: &RoomId,
		event_id: &EventId,
		detail: &str,
	) -> Result<bool> {
		let value = format!("{room_id}\0{detail}");
		let event_key = Self::unverified_event_key(event_id);
		let mut changed = !self.quarantine_marker_matches(&event_key, value.as_bytes());
		self.db.quarantine.insert(&event_key, value.as_bytes());
		match self.services.short.get_shorteventid_blocking(event_id) {
			| Ok(short) => {
				let key = Self::unverified_short_key(short);
				changed |= !self.quarantine_marker_matches(&key, event_id.as_bytes());
				self.db.quarantine.insert(&key, event_id.as_bytes());
			},
			| Err(error) if error.is_not_found() => {},
			| Err(error) => return Err(error),
		}
		// The unverified marker is already visible to readers, so removing the
		// verification marker now cannot open a crash window.
		self.db
			.quarantine
			.remove(&Self::verified_event_key(event_id));
		Ok(changed)
	}

	pub(crate) fn is_state_association_unverified(&self, event_id: &EventId) -> bool {
		self.quarantine_marker_present(&Self::unverified_event_key(event_id))
	}

	pub(crate) fn is_short_event_association_unverified(
		&self,
		shorteventid: ShortEventId,
	) -> bool {
		if self.quarantine_marker_present(&Self::unverified_short_key(shorteventid)) {
			return true;
		}
		match self
			.services
			.short
			.get_eventid_from_short_blocking::<OwnedEventId>(shorteventid)
		{
			| Ok(event_id) =>
				self.quarantine_marker_present(&Self::unverified_event_key(&event_id)),
			| Err(error) if error.is_not_found() => false,
			| Err(_) => true,
		}
	}

	/// Mark events as unverified, or as verified, in batches which apply as a
	/// whole. Each event comes with its short ID. Once this returns, the markers
	/// are durable.
	pub(crate) fn mark_state_associations<'a>(
		&self,
		room_id: &RoomId,
		events: impl Iterator<Item = (&'a EventId, ShortEventId)>,
		verified: bool,
	) -> Result<()> {
		const EVENTS_PER_BATCH: usize = 4096;

		let map = &self.db.quarantine;
		let value = format!("{room_id}\0missing or unverified predecessor");
		let mut events = events.peekable();
		while events.peek().is_some() {
			let mut batch = Batch::new();
			for (event_id, short) in events.by_ref().take(EVENTS_PER_BATCH) {
				let event_key = Self::unverified_event_key(event_id);
				let short_key = Self::unverified_short_key(short);
				let verified_key = Self::verified_event_key(event_id);
				if verified {
					map.batch_put(&mut batch, &verified_key, []);
					map.batch_delete(&mut batch, &event_key);
					map.batch_delete(&mut batch, &short_key);
				} else {
					map.batch_put(&mut batch, &event_key, value.as_bytes());
					map.batch_put(&mut batch, &short_key, event_id.as_bytes());
					map.batch_delete(&mut batch, &verified_key);
				}
			}
			map.try_apply_batch(batch)?;
		}
		Ok(())
	}

	/// Mark a new event as unverified if the state recorded for it comes from
	/// provisional current state, which must not become history. To be called
	/// before the state is recorded. `from_current` tells that the room's current
	/// state went into `root_handle`; the same root gives it away otherwise.
	pub(crate) async fn withhold_provisional_state(
		&self,
		room_id: &RoomId,
		event_id: &EventId,
		root_handle: Option<&rezzy::hamt::RootHandle>,
		from_current: bool,
	) -> Result<()> {
		if !self.is_room_state_provisional(room_id) {
			return Ok(());
		}
		if !from_current
			&& let Some(root_handle) = root_handle
			&& self.get_room_state_hamt(room_id).await? != *root_handle
		{
			return Ok(());
		}
		self.services
			.short
			.get_or_create_shorteventid(event_id)
			.await;
		self.mark_state_association_unverified(
			room_id,
			event_id,
			"derived from provisional current state",
		)?;
		Ok(())
	}

	/// Clear only the unverified-history marker, leaving quarantine and any
	/// other marker intact. Returns whether an unverified marker was removed.
	pub(crate) fn clear_state_association_unverified(&self, event_id: &EventId) -> Result<bool> {
		let mut changed = false;
		// Remove the short-ID marker first so an interruption cannot leave the
		// short view clear while the event view still blocks (or vice versa with
		// a stale verification marker). Either incomplete view stays fail-closed.
		match self.services.short.get_shorteventid_blocking(event_id) {
			| Ok(short) => {
				let key = Self::unverified_short_key(short);
				if self.quarantine_marker_present(&key) {
					self.db.quarantine.remove(&key);
					changed = true;
				}
			},
			| Err(error) if error.is_not_found() => {},
			| Err(error) => return Err(error),
		}
		let event_key = Self::unverified_event_key(event_id);
		if self.quarantine_marker_present(&event_key) {
			self.db.quarantine.remove(&event_key);
			changed = true;
		}
		Ok(changed)
	}

	/// Mark a room's current state as provisional. The value records which root
	/// was kept, but the marker also covers the roots which are later built on it:
	/// a new event does not make up for the history missing below it.
	///
	/// It also records the last event in the timeline and how deep the room was,
	/// see [`Self::is_after_provisional_state`]. Those stay as they are if the room
	/// is already marked, since it has been in use from then on.
	pub(crate) fn mark_room_state_provisional(
		&self,
		room_id: &RoomId,
		root_handle: &rezzy::hamt::RootHandle,
		last: PduCount,
		depth: u64,
	) -> Result<()> {
		let (last, depth) = self
			.provisional_since(room_id)?
			.unwrap_or_else(|| (last.into_signed(), depth));
		let mut data = root_handle_to_bytes(root_handle);
		data.extend_from_slice(&last.to_be_bytes());
		data.extend_from_slice(&depth.to_be_bytes());
		self.db
			.quarantine
			.insert(&Self::provisional_room_key(room_id), &data);
		Ok(())
	}

	/// The last position and the depth at which a room's state became provisional.
	fn provisional_since(&self, room_id: &RoomId) -> Result<Option<(i64, u64)>> {
		let data = match self
			.db
			.quarantine
			.get_blocking(&Self::provisional_room_key(room_id))
		{
			| Ok(data) => data,
			| Err(error) if error.is_not_found() => return Ok(None),
			| Err(error) => return Err(error),
		};
		let Some((last, depth)) = data
			.get(ROOT_HANDLE_LEN..)
			.and_then(|since| since.split_first_chunk::<8>())
			.and_then(|(last, depth)| Some((last, depth.first_chunk::<8>()?)))
		else {
			return Ok(None);
		};

		Ok(Some((i64::from_be_bytes(*last), u64::from_be_bytes(*depth))))
	}

	/// Whether an event was received as it was sent, after the room's state became
	/// provisional. Who can see it is then up to who is in the room now, and not a
	/// matter of history. An older event which only arrived later does not count.
	pub(crate) async fn is_after_provisional_state(
		&self,
		room_id: &RoomId,
		event: &PduEvent,
	) -> bool {
		let Ok(Some((last, depth))) = self.provisional_since(room_id) else {
			return false;
		};

		event.depth >= depth
			&& matches!(
				self.services.timeline.get_pdu_count(&event.event_id).await,
				Ok(count @ PduCount::Normal(_)) if count.into_signed() > last
			)
	}

	pub(crate) fn clear_room_state_provisional(&self, room_id: &RoomId) {
		self.db
			.quarantine
			.remove(&Self::provisional_room_key(room_id));
	}

	pub(crate) fn is_room_state_provisional(&self, room_id: &RoomId) -> bool {
		self.quarantine_marker_present(&Self::provisional_room_key(room_id))
	}

	pub(crate) fn clear_state_association_quarantine(&self, event_id: &EventId) -> Result<()> {
		self.db
			.quarantine
			.remove(&Self::quarantine_event_key(event_id));
		match self.services.short.get_shorteventid_blocking(event_id) {
			| Ok(short) => {
				let key = Self::quarantine_short_key(short);
				self.db.quarantine.remove(&key);
			},
			| Err(error) if error.is_not_found() => {},
			| Err(error) => return Err(error),
		}
		Ok(())
	}

	pub(crate) fn mark_state_association_verified(&self, event_id: &EventId) {
		self.db
			.quarantine
			.insert(&Self::verified_event_key(event_id), []);
	}

	pub(crate) fn is_state_association_verified(&self, event_id: &EventId) -> bool {
		!self.is_state_association_unverified(event_id)
			&& self
				.db
				.quarantine
				.get_blocking(&Self::verified_event_key(event_id))
				.is_ok()
	}

	fn verified_event_key(event_id: &EventId) -> Vec<u8> {
		[STATE_ASSOC_VERIFIED_PREFIX, event_id.as_bytes()].concat()
	}

	pub(crate) fn is_state_association_quarantined(&self, event_id: &EventId) -> bool {
		if self.quarantine_marker_present(&Self::quarantine_event_key(event_id)) {
			return true;
		}
		match self.services.short.get_shorteventid_blocking(event_id) {
			| Ok(short) => self.quarantine_marker_present(&Self::quarantine_short_key(short)),
			| Err(error) if error.is_not_found() => false,
			| Err(_) => true,
		}
	}

	pub(crate) fn is_short_event_association_quarantined(
		&self,
		shorteventid: ShortEventId,
	) -> bool {
		if self.quarantine_marker_present(&Self::quarantine_short_key(shorteventid)) {
			return true;
		}
		match self
			.services
			.short
			.get_eventid_from_short_blocking::<OwnedEventId>(shorteventid)
		{
			| Ok(event_id) =>
				self.quarantine_marker_present(&Self::quarantine_event_key(&event_id)),
			| Err(error) if error.is_not_found() => false,
			| Err(_) => true,
		}
	}

	/// Persist a room-level block while a repair may have written only part of
	/// its quarantine markers or roots. The block is cleared only after the
	/// repair rerun has reconciled every marker and root.
	pub(crate) fn mark_state_repair_blocked(&self, room_id: &RoomId) {
		self.db
			.quarantine
			.insert(&Self::state_repair_block_key(room_id), []);
	}

	pub(crate) fn clear_state_repair_block(&self, room_id: &RoomId) {
		self.db
			.quarantine
			.remove(&Self::state_repair_block_key(room_id));
	}

	pub(crate) fn is_state_repair_blocked(&self, room_id: &RoomId) -> bool {
		self.quarantine_marker_present(&Self::state_repair_block_key(room_id))
	}

	/// Whether a repair has to leave this event alone, because it is quarantined, or
	/// in a room whose repairs are blocked or whose state could not be rebuilt.
	/// Unlike the checks for readers, this tells a failure to read the markers from
	/// their presence.
	pub(crate) fn is_repair_withheld(
		&self,
		room_id: &RoomId,
		event_id: &EventId,
	) -> Result<bool> {
		let is_in = |map: &Map, key: &[u8]| match map.get_blocking(key) {
			| Ok(_) => Ok(true),
			| Err(error) if error.is_not_found() => Ok(false),
			| Err(error) => Err(error),
		};
		let is_marked = |key: &[u8]| is_in(&self.db.quarantine, key);
		if is_marked(&Self::state_repair_block_key(room_id))?
			|| is_in(&self.db.state_rebuild_pending, &Self::state_rebuild_pending_key(room_id))?
			|| is_marked(&Self::quarantine_event_key(event_id))?
		{
			return Ok(true);
		}
		match self.services.short.get_shorteventid_blocking(event_id) {
			| Ok(short) => is_marked(&Self::quarantine_short_key(short)),
			| Err(error) if error.is_not_found() => Ok(false),
			| Err(error) => Err(error),
		}
	}

	pub(crate) fn mark_state_rebuild_pending(&self, room_id: &RoomId) {
		self.db
			.state_rebuild_pending
			.insert(&Self::state_rebuild_pending_key(room_id), []);
	}

	pub(crate) fn clear_state_rebuild_pending(&self, room_id: &RoomId) {
		self.db
			.state_rebuild_pending
			.remove(&Self::state_rebuild_pending_key(room_id));
	}

	pub async fn ensure_room_state_rebuilt(&self, room_id: &RoomId) -> Result<()> {
		if self.is_state_repair_blocked(room_id) {
			return Err(err!(Request(Unknown(
				"Room state is blocked by an incomplete historical state repair; run `yolo \
				 repair-state` first"
			))));
		}
		let key = Self::state_rebuild_pending_key(room_id);
		match self.db.state_rebuild_pending.get(&key).await {
			| Ok(_) => Err(err!(Request(Unknown(
				"Room state is blocked after a failed v23 rebuild; run `yolo rebuild-state` \
				 first"
			)))),
			| Err(error) if error.is_not_found() => Ok(()),
			| Err(error) => Err(error),
		}
	}

	/// Set the room to the given state root and update caches.
	pub async fn force_state(
		&self,
		room_id: &RoomId,
		new_root_handle: &rezzy::hamt::RootHandle,
		state_lock: &RoomMutexGuard,
	) -> Result<()> {
		self.ensure_room_state_rebuilt(room_id).await?;
		let current_root = match self.get_room_state_hamt(room_id).await {
			| Ok(root) => Some(root),
			| Err(error) if error.is_not_found() => None,
			| Err(error) => return Err(error),
		};

		Box::pin(self.update_caches_for_state_delta_between(
			room_id,
			current_root.as_ref(),
			new_root_handle,
		))
		.await?;

		self.set_room_state_hamt(room_id, new_root_handle, state_lock)
			.await
	}

	/// Computes the HAMT delta between `from_root` (default: empty state) and
	/// `to_root`, resolves the added/removed PDUs, and updates the derived
	/// membership and participation caches (`roomserverids` etc.).
	///
	/// This is the cache-update half of the legacy `force_state`. It must be
	/// run whenever the room state transitions to a new root so that joined
	/// members and their servers are registered for outbound federation
	/// fan-out. The caller is responsible for committing the new root to the
	/// room's current-state pointer (via `set_room_state_hamt` /
	/// `set_event_state_with_root`).
	pub async fn update_caches_for_state_delta_between(
		&self,
		room_id: &RoomId,
		from_root: Option<&rezzy::hamt::RootHandle>,
		to_root: &rezzy::hamt::RootHandle,
	) -> Result<()> {
		let structural_key = rooms::state_hamt::room_structural_key(room_id);
		let store = &self.services.state_hamt.store;
		let old_node = match from_root {
			| Some(root) =>
				store.get_node(room_id.as_bytes(), &structural_key, &root.structural_hash)?,
			| None => Arc::new(rooms::state_hamt::StateHamtNode {
				datamap: 0,
				nodemap: 0,
				leaves: vec![],
				children: vec![],
				structural_hash: rezzy::hamt::StructuralHash::default(),
			}),
		};
		let new_node = if to_root.structural_hash == rezzy::hamt::StructuralHash::default() {
			let empty_node = Arc::new(rooms::state_hamt::StateHamtNode {
				datamap: 0,
				nodemap: 0,
				leaves: vec![],
				children: vec![],
				structural_hash: rezzy::hamt::StructuralHash::default(),
			});
			self.services
				.state_hamt
				.store
				.put_node(room_id.as_bytes(), empty_node.clone())?;
			empty_node
		} else {
			store.get_node(room_id.as_bytes(), &structural_key, &to_root.structural_hash)?
		};

		let mut resolver = store.get_room_resolver(room_id.as_bytes(), &structural_key);
		let (added, removed): HamtDelta = rezzy::hamt::delta::diff_hamt_nodes::<
			rooms::state_hamt::StateHamtKey,
			rooms::state_hamt::StateHamtValue,
			_,
			conduwuit::Error,
		>(&old_node, &new_node, &mut resolver)
		.map_err(|e| match e {
			| rezzy::hamt::delta::HamtTraversalError::Resolve(inner) => inner,
			| rezzy::hamt::delta::HamtTraversalError::CorruptNode(reason) => {
				err!(error!("HAMT diff found corrupt node: {reason}"))
			},
			| rezzy::hamt::delta::HamtTraversalError::MaxDepthExceeded { depth } => {
				err!(error!("HAMT diff exceeded max depth at {depth}"))
			},
		})?;

		// Only membership, encryption and space-child changes feed the caches.
		let relevant = |(event_type, _): &rooms::state_hamt::StateHamtKey| {
			matches!(
				StateEventType::from(event_type.as_str()),
				StateEventType::RoomMember
					| StateEventType::RoomEncryption
					| StateEventType::SpaceChild
			)
		};
		let added: Vec<_> = added.into_iter().filter(|(key, _)| relevant(key)).collect();
		let removed: Vec<_> = removed
			.into_iter()
			.filter(|(key, _)| relevant(key))
			.collect();
		// Only a relevant leaf needs its event ID, and so the room version.
		let room_version = if added.is_empty() && removed.is_empty() {
			None
		} else {
			Some(self.services.short.get_room_version_blocking(room_id)?)
		};
		let load_pdus = |leaves: Vec<(
			rooms::state_hamt::StateHamtKey,
			rooms::state_hamt::StateHamtValue,
		)>|
		 -> Result<Vec<Arc<PduEvent>>> {
			leaves
				.into_iter()
				.map(|(_, value)| {
					// Only relevant leaves are passed here, so the room version was
					// resolved above. Propagate a missing leaf mapping instead of
					// updating the caches from an incomplete delta.
					let room_version = room_version
						.as_ref()
						.expect("relevant leaf needs a room version");
					let event_id = self
						.services
						.state_hamt
						.leaf_event_id_in(room_version, &value)?;
					self.services
						.timeline
						.get_pdu_in_room(room_id, &event_id)
						.map(Arc::new)
				})
				.collect()
		};
		let added_pdus = load_pdus(added)?;
		let removed_pdus = load_pdus(removed)?;

		self.services
			.state_cache
			.update_caches_for_state_delta(room_id, to_root, removed_pdus, added_pdus)
			.await?;

		Ok(())
	}

	/// Generates a new HAMT RootHandle for the incoming event's state.
	///
	/// Appends the incoming event to the room's current HAMT state (if it is a
	/// state event) and returns the resulting root handle.
	pub async fn set_event_state(
		&self,
		room_id: &RoomId,
		new_pdu: &PduEvent,
		state_lock: &RoomMutexGuard,
	) -> Result<rezzy::hamt::RootHandle> {
		let previous_root = match self.get_room_state_hamt(room_id).await {
			| Ok(root) => Some(root),
			| Err(error) if error.is_not_found() => None,
			| Err(error) => return Err(error),
		};
		Box::pin(self.set_event_state_with_root(
			room_id,
			new_pdu,
			state_lock,
			None,
			previous_root.as_ref(),
			&[],
		))
		.await
	}

	pub async fn set_event_state_with_root(
		&self,
		room_id: &RoomId,
		new_pdu: &PduEvent,
		state_lock: &RoomMutexGuard,
		state_root_handle: Option<&rezzy::hamt::RootHandle>,
		prev_root_handle: Option<&rezzy::hamt::RootHandle>,
		pre_persisted_nodes: &[rooms::state_hamt::store::PendingNode],
	) -> Result<rezzy::hamt::RootHandle> {
		self.ensure_room_state_rebuilt(room_id).await?;
		let shorteventid = self
			.services
			.short
			.get_or_create_shorteventid(new_pdu.event_id())
			.await;

		let is_state = is_state_event(new_pdu);
		// A supplied `state_root_handle` is the *post*-event root: callers have
		// already applied the event (and any state resolution) and persisted its
		// nodes. Appending the event again would clobber a resolution winner, so
		// only append when no post-event root was provided.
		let (root_handle, mut deferred_nodes) = if is_state && state_root_handle.is_none() {
			let (handle, _node, nodes) = self
				.append_to_state(new_pdu, room_id, state_lock, None)
				.await?;
			(handle, nodes)
		} else if let Some(root) = state_root_handle {
			(root.clone(), Vec::new())
		} else {
			let root = self.get_room_state_hamt(room_id).await?;
			(root, Vec::new())
		};

		deferred_nodes.extend_from_slice(pre_persisted_nodes);

		let serialized = root_handle_to_bytes(&root_handle);

		// One mtxdb transaction for the new nodes and both roots, committed
		// before the RocksDB index batch below, so a failure leaves at worst
		// unreferenced nodes and never an index entry pointing at nothing.
		let lattice = self.lattice_record_for_publish(&root_handle.structural_hash);
		self.services.state_hamt.store.publish_roots_with_short(
			room_id.as_bytes(),
			&deferred_nodes,
			new_pdu.event_id().as_bytes(),
			shorteventid,
			&serialized,
			is_state.then_some(serialized.as_slice()),
			lattice
				.as_ref()
				.map(|record| (&root_handle.structural_hash, record.as_ref())),
		)?;
		self.finish_lattice_publish(&root_handle.structural_hash);

		let mut batch = Batch::new();

		// Atomically map the new PDU's shortevent ID to its RootHandle,
		// and for state events, advance the room's current-state pointer.
		self.db.shorteventid_roothandle.batch_put(
			&mut batch,
			&shorteventid.to_be_bytes(),
			serialized.as_slice(),
		);
		if is_state {
			self.db.roomid_roothandle.batch_put(
				&mut batch,
				room_id.as_bytes(),
				serialized.as_slice(),
			);
		}

		self.db.shorteventid_roothandle.apply_batch(batch);

		// Update the derived membership/participation caches for the state
		// transition. `state_root_handle` is the *post*-event root, so the delta
		// must be computed against `prev_root_handle` (the state before this
		// event was applied), otherwise the diff is empty and joined members /
		// their servers are never registered for outbound federation fan-out.
		if is_state {
			if let Some(prev_root) = prev_root_handle {
				Box::pin(self.update_caches_for_state_delta_between(
					room_id,
					Some(prev_root),
					&root_handle,
				))
				.await?;
			}
		}

		Ok(root_handle)
	}

	/// Appends a state event to the room's HAMT state and returns the new root.
	///
	/// Builds a new HAMT root handle (and its root node) representing the
	/// room's current state plus the incoming state event. Only state events
	/// may be appended; non-state events are rejected.
	pub async fn append_to_state(
		&self,
		new_pdu: &PduEvent,
		room_id: &RoomId,
		_state_lock: &RoomMutexGuard,
		state_root_handle: Option<&rezzy::hamt::RootHandle>,
	) -> Result<(
		rezzy::hamt::RootHandle,
		Arc<rooms::state_hamt::StateHamtNode>,
		Vec<rooms::state_hamt::store::PendingNode>,
	)> {
		self.ensure_room_state_rebuilt(room_id).await?;
		let Some(state_key) = new_pdu.state_key() else {
			return Err(err!(Request(InvalidParam("append_to_state called on non-state event"))));
		};

		let event_type: StateEventType = new_pdu.kind().to_string().into();
		let new_key = rooms::state_hamt::hamt_key(&event_type, state_key);

		let base = match state_root_handle {
			| Some(root) => Some(root.clone()),
			| None => self.get_room_state_hamt(room_id).await.ok(),
		};
		if let Some(base) = base {
			if let Some(mut lattice) = self.get_root_lattice(&base).await {
				let structural_key = rooms::state_hamt::room_structural_key(room_id);
				let store = &self.services.state_hamt.store;
				let old =
					store.get_node(room_id.as_bytes(), &structural_key, &base.structural_hash)?;
				let mut resolver = store.get_room_resolver(room_id.as_bytes(), &structural_key);
				let (new_node, displaced, created) = rooms::state_hamt::persist_mutation(
					&old,
					&structural_key,
					new_key,
					Some(self.services.state_hamt.leaf_value_in(
						&self.services.short.get_room_version_blocking(room_id)?,
						new_pdu.event_id().as_str(),
					)?),
					&mut resolver,
				)
				.map_err(|e| err!(error!("HAMT mutation failed: {e:?}")))?;
				let mut deltas = Vec::with_capacity(2);
				if let Some(old_value) = displaced {
					let old_id = self
						.services
						.state_hamt
						.leaf_event_id(room_id, &old_value)?
						.to_string();
					deltas.push(LatticeDelta::Remove {
						event_type: event_type.as_ref().to_owned(),
						state_key: state_key.to_owned(),
						event_id: old_id.clone(),
					});
					deltas.push(LatticeDelta::Insert {
						event_type: event_type.as_ref().to_owned(),
						state_key: state_key.to_owned(),
						event_id: new_pdu.event_id().to_string(),
					});
					lattice.replace(
						event_type.as_ref(),
						state_key,
						old_id.as_str(),
						new_pdu.event_id().as_str(),
					);
				} else {
					deltas.push(LatticeDelta::Insert {
						event_type: event_type.as_ref().to_owned(),
						state_key: state_key.to_owned(),
						event_id: new_pdu.event_id().to_string(),
					});
					lattice.insert(event_type.as_ref(), state_key, new_pdu.event_id().as_str());
				}
				let mut deferred_nodes = Vec::with_capacity(created.len());
				for (hash, bytes) in created {
					deferred_nodes.extend(
						self.services.state_hamt.store.put_encoded_node_deferred(
							room_id.as_bytes(),
							hash,
							&bytes,
						)?,
					);
				}
				let handle = self
					.services
					.state_hamt
					.store
					.root_handle(new_node.structural_hash, &lattice);
				self.persist_root_lattice(&handle, &lattice, Some(&base), &deltas);
				return Ok((handle, new_node, deferred_nodes));
			}
		}

		let base_root = match state_root_handle {
			| Some(root_handle) => Some(root_handle.clone()),
			| None => match self.get_room_state_hamt(room_id).await {
				| Ok(root_handle) => Some(root_handle),
				| Err(e) if e.is_not_found() => None,
				| Err(e) => return Err(e),
			},
		};
		let mut current = match base_root {
			| Some(root_handle) => self
				.services
				.state_accessor
				.load_full_state_hamt(room_id, &root_handle)?,
			| None => HashMap::new(),
		};
		current.insert((event_type, state_key.into()), new_pdu.event_id().to_owned());

		let room_version = self.services.short.get_room_version_blocking(room_id)?;
		let mut lattice = rezzy::incremental::LtHash::default();
		let mut entries = Vec::with_capacity(current.len());
		for ((ty, sk), event_id) in &current {
			lattice.insert(ty.to_string().as_str(), sk.as_str(), event_id.as_str());
			entries.push((
				rooms::state_hamt::hamt_key(ty, sk),
				self.services
					.state_hamt
					.leaf_value_in(&room_version, event_id.as_str())?,
			));
		}

		let structural_key = rooms::state_hamt::room_structural_key(room_id);
		let (root_handle, root_node) =
			rooms::state_hamt::build_root(&structural_key, &lattice, entries)
				.map_err(|e| err!(error!("Failed to build HAMT in append_to_state: {e:?}")))?;
		self.persist_root_lattice(&root_handle, &lattice, None, &[]);

		let deferred_nodes = self
			.services
			.state_hamt
			.store
			.persist_node_recursive_deferred(room_id.as_bytes(), root_node.clone())?;

		Ok((root_handle, root_node, deferred_nodes))
	}

	/// Applies `mutations` on top of `prev` with copy-on-write path copying and
	/// persists only the nodes along the changed spines, returning the new root
	/// handle.
	///
	/// This is the bulk counterpart to the single-key fast path in
	/// [`Self::append_to_state`]: `K` changed state keys cost `O(K log₃₂ S)`
	/// node writes instead of the `O(S)` of materializing and rewriting the
	/// whole tree. `lattice` must already describe the post-mutation state, and
	/// is persisted alongside the nodes so a root never references a node that
	/// is not durable yet.
	pub fn persist_state_hamt_mutations(
		&self,
		room_id: &RoomId,
		structural_key: &[u8],
		prev: &rezzy::hamt::RootHandle,
		mutations: Vec<(
			rooms::state_hamt::StateHamtKey,
			Option<rooms::state_hamt::StateHamtValue>,
		)>,
		lattice: &rezzy::incremental::LtHash,
		deltas: &[LatticeDelta],
	) -> Result<(rezzy::hamt::RootHandle, Vec<rooms::state_hamt::store::PendingNode>)> {
		let store = &self.services.state_hamt.store;
		let old = store.get_node(room_id.as_bytes(), structural_key, &prev.structural_hash)?;
		let mut resolver = store.get_room_resolver(room_id.as_bytes(), structural_key);

		// Displaced values are unused: callers pass a lattice already computed
		// from the resolved post-mutation state, so there is no need to replay
		// per-key insert/replace arithmetic here.
		let (new_node, _displaced, created) =
			rooms::state_hamt::persist_mutations(&old, structural_key, mutations, &mut resolver)
				.map_err(|e| err!(error!("HAMT batch mutation failed: {e:?}")))?;

		let mut deferred_nodes = Vec::with_capacity(created.len());
		for (hash, bytes) in created {
			deferred_nodes.extend(self.services.state_hamt.store.put_encoded_node_deferred(
				room_id.as_bytes(),
				hash,
				&bytes,
			)?);
		}

		let handle = self
			.services
			.state_hamt
			.store
			.root_handle(new_node.structural_hash, lattice);
		self.persist_root_lattice(&handle, lattice, Some(prev), deltas);

		Ok((handle, deferred_nodes))
	}

	/// Persists the lattice record for a root and populates the lattice cache.
	///
	/// `base` is the root this state was derived from and `deltas` are the
	/// lattice operations that connect them. When the chain is still below
	/// [`conduwuit_mtxdb::lattice::CHECKPOINT_INTERVAL`], only a small delta
	/// record is staged; at the interval the full 2 KiB lattice is written
	/// instead. A missing base or an empty delta list falls back to a
	/// checkpoint, so the record is always self-sufficient from the previous
	/// durable checkpoint.
	pub fn persist_root_lattice(
		&self,
		root_handle: &rezzy::hamt::RootHandle,
		lattice: &rezzy::incremental::LtHash,
		base: Option<&rezzy::hamt::RootHandle>,
		deltas: &[LatticeDelta],
	) {
		let encoded = Arc::<[u8]>::from(&*lattice.to_bytes());
		let record = base
			.and_then(|base| self.build_lattice_chain(base, deltas, lattice))
			.unwrap_or_else(|| {
				encode_checkpoint(&encoded).expect("an LtHash lattice is always 2048 bytes")
			});
		let record = Arc::<[u8]>::from(&*record);
		self.db
			.pending_lattice_records
			.lock()
			.insert(root_handle.structural_hash, Arc::clone(&record));
		self.db
			.lattice_cache
			.insert(root_handle.structural_hash, CachedLattice::new(encoded, record));
	}

	/// Returns the record staged for a root, falling back to the bounded cache.
	///
	/// The record is not consumed here: it stays staged until its publication
	/// succeeds, so a failed transaction can be retried.
	fn lattice_record_for_publish(&self, structural_hash: &[u8; 32]) -> Option<Arc<[u8]>> {
		self.db
			.pending_lattice_records
			.lock()
			.get(structural_hash)
			.or_else(|| {
				self.db
					.lattice_cache
					.get(structural_hash)
					.map(|entry| entry.record)
			})
	}

	/// Drops a root's staged record after its publication commits.
	fn finish_lattice_publish(&self, structural_hash: &[u8; 32]) {
		self.db
			.pending_lattice_records
			.lock()
			.remove(structural_hash);
	}

	/// Builds a delta record against `base`, or `None` when the caller should
	/// write a full checkpoint instead.
	///
	/// A chain is only produced when the base lattice is available and
	/// `base + deltas` actually equals the supplied `lattice`. That cross-check
	/// keeps hot (cache) and cold (replayed) reads in agreement: a mismatched
	/// caller falls back to a self-contained checkpoint rather than persisting
	/// a chain that describes a different state.
	fn build_lattice_chain(
		&self,
		base: &rezzy::hamt::RootHandle,
		deltas: &[LatticeDelta],
		lattice: &rezzy::incremental::LtHash,
	) -> Option<Vec<u8>> {
		if deltas.is_empty() {
			return None;
		}

		let entry = self.db.lattice_cache.get(&base.structural_hash)?;
		let base_lattice = rezzy::incremental::LtHash::from_bytes(&entry.lattice)?;
		let mut expected = base_lattice;
		for delta in deltas {
			delta.apply(&mut expected);
		}
		if expected.digest() != lattice.digest() {
			warn!(
				target: "rooms",
				"state lattice deltas do not produce the supplied lattice; writing a checkpoint"
			);
			return None;
		}

		let base_record = decode_record(&entry.record)?;
		let chain = extend_chain(Some(&base_record), base.structural_hash, deltas)?;

		// Both links must already be durable in mtxdb. Accepting a checkpoint
		// that exists only in the legacy redb mirror, or a parent that has not
		// been published yet, would create a chain that cannot be replayed.
		let durable = |structural_hash: &[u8; 32]| {
			self.services
				.state_hamt
				.store
				.root_lattice(structural_hash)
				.ok()
				.flatten()
				.is_some()
		};
		if !durable(&chain.base) || !durable(&chain.parent) {
			return None;
		}

		encode_chain(&chain)
	}

	/// Returns the lattice persisted for a root, if any. Served from the
	/// bounded cache, falling back to mtxdb, then the legacy redb mirror.
	///
	/// The replayed lattice is verified against `root_handle.state_group_id`;
	/// a mismatch is logged and treated as missing so callers rebuild rather
	/// than acting on a lattice that does not describe the root.
	pub async fn get_root_lattice(
		&self,
		root_handle: &rezzy::hamt::RootHandle,
	) -> Option<rezzy::incremental::LtHash> {
		let lattice = if let Some(entry) = self.db.lattice_cache.get(&root_handle.structural_hash)
		{
			rezzy::incremental::LtHash::from_bytes(&entry.lattice)?
		} else {
			self.get_lattice_by_hash(&root_handle.structural_hash)
				.await?
		};

		if lattice.digest() == root_handle.state_group_id {
			return Some(lattice);
		}

		warn!(
			target: "rooms",
			"state lattice does not match the root's state-group id; discarding it"
		);

		// The legacy mirror may still hold the last known-good full lattice.
		self.db
			.lattice_cache
			.invalidate(&root_handle.structural_hash);
		let raw = self
			.db
			.state_hamt_root_lattices
			.get(&root_handle.structural_hash)
			.await
			.ok()
			.map(|raw| raw.to_vec())?;
		let lattice = rezzy::incremental::LtHash::from_bytes(&raw)?;
		if lattice.digest() != root_handle.state_group_id {
			return None;
		}
		let record = encode_checkpoint(&raw)?;
		self.db.lattice_cache.insert(
			root_handle.structural_hash,
			CachedLattice::new(Arc::<[u8]>::from(&*raw), Arc::<[u8]>::from(&*record)),
		);
		Some(lattice)
	}

	/// Resolves a lattice by structural hash, caching the full lattice and the
	/// record that would be staged on the next write.
	///
	/// A chain is a linked list of one-transition links. Walk it back to the
	/// checkpoint, then replay the links forward. The walk is bounded by
	/// [`CHECKPOINT_INTERVAL`], so a corrupt cycle cannot spin forever.
	async fn get_lattice_by_hash(
		&self,
		structural_hash: &[u8; 32],
	) -> Option<rezzy::incremental::LtHash> {
		if let Some(entry) = self.db.lattice_cache.get(structural_hash) {
			return rezzy::incremental::LtHash::from_bytes(&entry.lattice);
		}

		let mut links: Vec<([u8; 32], LatticeChain)> = Vec::new();
		let mut current = *structural_hash;
		let mut target_record = None;
		// `stored_checkpoint` distinguishes stopping at a real checkpoint record
		// from stopping at an already-cached intermediate root.
		let (checkpoint_hash, checkpoint, stored_checkpoint) = loop {
			if let Some(entry) = self.db.lattice_cache.get(&current) {
				break (current, rezzy::incremental::LtHash::from_bytes(&entry.lattice)?, false);
			}

			let raw = self.read_lattice_record(&current).await?;
			if target_record.is_none() {
				target_record = Some(raw.clone());
			}

			match decode_record(&raw)? {
				| LatticeRecord::Checkpoint(lattice) => {
					let lattice = rezzy::incremental::LtHash::from_bytes(&lattice)?;
					let encoded = lattice.to_bytes();
					let record = encode_checkpoint(&encoded)?;
					self.db.lattice_cache.insert(
						current,
						CachedLattice::new(
							Arc::<[u8]>::from(&*encoded),
							Arc::<[u8]>::from(&*record),
						),
					);
					break (current, lattice, true);
				},
				| LatticeRecord::Chain(chain) => {
					if links.len() >= usize::try_from(CHECKPOINT_INTERVAL).ok()? {
						return None;
					}
					let parent = chain.parent;
					links.push((current, chain));
					current = parent;
				},
			}
		};

		// Replay forward, caching every intermediate lattice. A later read of
		// any root on this chain then hits the cache instead of walking the
		// whole prefix again.
		let declared_base = links.last().map(|(_, link)| link.base);
		if stored_checkpoint {
			if let Some(base) = declared_base {
				if base != checkpoint_hash {
					warn!(
						target: "rooms",
						"state lattice chain names a different checkpoint; discarding it"
					);
					return None;
				}
			}
		}

		let mut lattice = checkpoint;
		for (hash, link) in links.iter().rev() {
			if Some(link.base) != declared_base {
				warn!(
					target: "rooms",
					"state lattice chain links disagree on their checkpoint; discarding it"
				);
				return None;
			}
			lattice = link.apply(&lattice);
			let encoded = lattice.to_bytes();
			let record = encode_chain(link)?;
			self.db.lattice_cache.insert(
				*hash,
				CachedLattice::new(Arc::<[u8]>::from(&*encoded), Arc::<[u8]>::from(&*record)),
			);
		}

		let encoded = lattice.to_bytes();
		let record = target_record.unwrap_or_else(|| {
			encode_checkpoint(&encoded).expect("an LtHash lattice is always 2048 bytes")
		});
		self.db.lattice_cache.insert(
			*structural_hash,
			CachedLattice::new(Arc::<[u8]>::from(&*encoded), Arc::<[u8]>::from(&*record)),
		);
		Some(lattice)
	}

	/// Reads one root's encoded lattice record from the cache, mtxdb, or the
	/// legacy redb mirror.
	async fn read_lattice_record(&self, structural_hash: &[u8; 32]) -> Option<Vec<u8>> {
		if let Some(entry) = self.db.lattice_cache.get(structural_hash) {
			return Some(entry.record.to_vec());
		}
		if let Ok(Some(raw)) = self.services.state_hamt.store.root_lattice(structural_hash) {
			return Some(raw);
		}

		let raw = self
			.db
			.state_hamt_root_lattices
			.get(structural_hash)
			.await
			.ok()
			.map(|raw| raw.to_vec())?;

		// Migrate the legacy record into mtxdb as it is read. Otherwise a new
		// chain could keep referring to a checkpoint that only ever existed in
		// the redb mirror, and retiring that mirror would strand the chain.
		if decode_record(&raw).is_some() {
			if let Err(error) = self
				.services
				.state_hamt
				.store
				.put_root_lattice(structural_hash, &raw)
			{
				warn!(%error, "failed to migrate legacy state lattice record to mtxdb");
			}
		}
		Some(raw)
	}

	pub async fn summary_stripped<'a, E>(
		&self,
		event: &'a E,
		room_id: &RoomId,
	) -> Vec<Raw<AnyStrippedStateEvent>>
	where
		E: Event + Send + Sync,
		&'a E: Event + Send,
	{
		let cells = [
			(&StateEventType::RoomCreate, ""),
			(&StateEventType::RoomJoinRules, ""),
			(&StateEventType::RoomCanonicalAlias, ""),
			(&StateEventType::RoomName, ""),
			(&StateEventType::RoomAvatar, ""),
			(&StateEventType::RoomMember, event.sender().as_str()), // Add recommended events
			(&StateEventType::RoomEncryption, ""),
			(&StateEventType::RoomTopic, ""),
		];

		let fetches = cells.into_iter().map(|(event_type, state_key)| {
			self.services
				.state_accessor
				.room_state_get(room_id, event_type, state_key)
		});

		join_all(fetches)
			.await
			.into_iter()
			.filter_map(Result::ok)
			.map(Event::into_format)
			.chain(once(event.to_format()))
			.collect()
	}

	/// Set the state HAMT RootHandle to a new version.
	pub async fn set_room_state_hamt(
		&self,
		room_id: &RoomId,
		root_handle: &rezzy::hamt::RootHandle,
		// Take mutex guard to make sure users get the room state mutex
		_mutex_lock: &RoomMutexGuard,
	) -> Result<()> {
		self.set_room_state_hamt_with_nodes(room_id, root_handle, &[])
			.await
	}

	/// Set the current room root, publishing any nodes created while building it
	/// in the same mtxdb transaction.
	pub async fn set_room_state_hamt_with_nodes(
		&self,
		room_id: &RoomId,
		root_handle: &rezzy::hamt::RootHandle,
		nodes: &[rooms::state_hamt::store::PendingNode],
	) -> Result<()> {
		self.ensure_room_state_rebuilt(room_id).await?;
		self.publish_room_state_hamt_with_nodes(room_id, root_handle, nodes)
	}

	/// Publish a root after a successful rebuild, which is the operation that
	/// repairs and clears a pending v23 rebuild block.
	pub(crate) fn set_room_state_hamt_after_rebuild(
		&self,
		room_id: &RoomId,
		root_handle: &rezzy::hamt::RootHandle,
		_mutex_lock: &RoomMutexGuard,
		nodes: &[rooms::state_hamt::store::PendingNode],
	) -> Result<()> {
		self.publish_room_state_hamt_with_nodes(room_id, root_handle, nodes)
	}

	fn publish_room_state_hamt_with_nodes(
		&self,
		room_id: &RoomId,
		root_handle: &rezzy::hamt::RootHandle,
		nodes: &[rooms::state_hamt::store::PendingNode],
	) -> Result<()> {
		let data = root_handle_to_bytes(root_handle);
		let lattice = self.lattice_record_for_publish(&root_handle.structural_hash);
		self.services.state_hamt.store.publish_roots_with_lattice(
			room_id.as_bytes(),
			nodes,
			&[],
			Some(&data),
			lattice
				.as_ref()
				.map(|record| (&root_handle.structural_hash, record.as_ref())),
		)?;
		self.finish_lattice_publish(&root_handle.structural_hash);
		self.db
			.roomid_roothandle
			.insert(room_id.as_str().as_bytes(), &data);
		Ok(())
	}

	/// Returns the room's current HAMT RootHandle.
	pub async fn get_room_state_hamt(&self, room_id: &RoomId) -> Result<rezzy::hamt::RootHandle> {
		if self.is_state_repair_blocked(room_id) {
			return Err(err!(Request(Forbidden(
				"Room state is blocked by an incomplete historical state repair"
			))));
		}
		if let Ok(Some(data)) = self
			.services
			.state_hamt
			.store
			.root_for_room(room_id.as_bytes())
		{
			return root_handle_from_bytes(&data);
		}

		let data = self.db.roomid_roothandle.get(room_id).await?;
		root_handle_from_bytes(&data)
	}

	/// The room's state root as it is stored, or `None` if there is none or it was
	/// written in another format. Fails if the database cannot be read.
	pub(crate) async fn stored_room_root(
		&self,
		room_id: &RoomId,
	) -> Result<Option<rezzy::hamt::RootHandle>> {
		let root = match self
			.services
			.state_hamt
			.store
			.root_for_room(room_id.as_bytes())?
		{
			| Some(data) => root_handle_from_bytes(&data),
			| None => match self.db.roomid_roothandle.get(room_id).await {
				| Ok(data) => root_handle_from_bytes(&data),
				| Err(error) if error.is_not_found() => return Ok(None),
				| Err(error) => return Err(error),
			},
		};

		Ok(root.ok().filter(|root| {
			root.codec_version == rezzy::hamt::HAMT_CODEC_VERSION
				&& root.routing_version == rezzy::hamt::HAMT_ROUTING_VERSION
		}))
	}

	/// Returns the room's version, falling back from direct lookup to the create
	/// event in current state and then outliers. Fallback versions are persisted.
	/// Lookup failures are ignored while searching; persistence errors propagate.
	/// Returns `NotFound` if no usable version is found.
	pub async fn get_room_version(&self, room_id: &RoomId) -> Result<RoomVersionId> {
		if let Ok(version) = self.services.short.get_room_version(room_id).await {
			return Ok(version);
		}

		info!(target: "rooms", "Could not get room_version by direct lookup for {}", room_id);
		// Try the current room state snapshot first.
		if let Ok(content) = self
			.services
			.state_accessor
			.room_state_get_content::<RoomCreateEventContent>(
				room_id,
				&StateEventType::RoomCreate,
				"",
			)
			.await
		{
			let version = content.room_version;
			self.services.short.set_room_version(room_id, &version)?;
			return Ok(version);
		}

		warn!(target: "rooms", "Could not get room_version via state for {}", room_id);
		// Fallback: the create event might be an outlier (not in the state
		// snapshot). Scan outliers for this room to find it.
		let mut outlier_stream = Box::pin(self.services.timeline.room_outlier_stream(room_id));
		while let Some((_eid, pdu)) = outlier_stream.next().await {
			if pdu.kind == TimelineEventType::RoomCreate {
				if let Ok(content) = pdu.get_content::<RoomCreateEventContent>() {
					let version = content.room_version;
					self.services.short.set_room_version(room_id, &version)?;
					return Ok(version);
				}
			}
		}

		Err(err!(Request(NotFound(
			"No create event found for room (checked db, state, and outliers)"
		))))
	}

	pub async fn get_roothandle(
		&self,
		shorteventid: ShortEventId,
	) -> Result<rezzy::hamt::RootHandle> {
		if self.is_short_event_association_quarantined(shorteventid) {
			return Err(err!(Request(Forbidden("Event state association is quarantined"))));
		}
		if self.is_short_event_association_unverified(shorteventid) {
			return Err(err!(Request(Forbidden("Event state association is unverified"))));
		}
		self.get_roothandle_raw(shorteventid).await
	}

	/// Raw stored-root read for audit/repair verification. This deliberately
	/// bypasses quarantine so an independent replay can verify and reconcile a
	/// quarantined association; normal readers must use `get_roothandle`.
	pub(crate) async fn get_roothandle_raw(
		&self,
		shorteventid: ShortEventId,
	) -> Result<rezzy::hamt::RootHandle> {
		if let Some(data) = self
			.services
			.state_hamt
			.store
			.root_for_short_event(shorteventid)?
		{
			return root_handle_from_bytes(&data);
		}

		let legacy = self.db.shorteventid_roothandle.qry(&shorteventid).await;
		if let Ok(data) = &legacy {
			return root_handle_from_bytes(data);
		}

		// Imported event roots can predate the short-ID index and lack the redb
		// mirror. Preserve that migration read path until they are backfilled.
		if let Ok(event_id) = self
			.services
			.short
			.get_eventid_from_short::<OwnedEventId>(shorteventid)
			.await
		{
			if let Some(data) = self
				.services
				.state_hamt
				.store
				.root_for_event(event_id.as_bytes())?
			{
				return root_handle_from_bytes(&data);
			}
		}

		let data = legacy?;
		root_handle_from_bytes(&data)
	}

	/// Build and persist a repaired full HAMT root, optionally chaining its
	/// lattice record against a verified base root.
	pub(crate) fn persist_repaired_hamt_root(
		&self,
		room_id: &RoomId,
		entries: Vec<(rooms::state_hamt::StateHamtKey, rooms::state_hamt::StateHamtValue)>,
		lattice: &rezzy::incremental::LtHash,
		base: Option<&rezzy::hamt::RootHandle>,
		deltas: &[LatticeDelta],
	) -> Result<(rezzy::hamt::RootHandle, Vec<rooms::state_hamt::store::PendingNode>)> {
		let structural_key = rooms::state_hamt::room_structural_key(room_id);
		let (root_handle, root_node) =
			rooms::state_hamt::build_root(&structural_key, lattice, entries)
				.map_err(|e| err!(error!("repair: failed to build HAMT root: {e:?}")))?;
		let nodes = self
			.services
			.state_hamt
			.store
			.persist_node_recursive_deferred(room_id.as_bytes(), root_node)?;
		self.persist_root_lattice(&root_handle, lattice, base, deltas);
		Ok((root_handle, nodes))
	}

	/// Publish a current state recovered from the legacy near-term state maps.
	/// It is only ever current state, never historical authorization evidence.
	///
	/// The provisional marker is written before the root replaces the current
	/// one, so a crash between the two leaves the room untrusted rather than
	/// exposing the recovered root as verified current state.
	pub(crate) fn publish_legacy_provisional_state(
		&self,
		room_id: &RoomId,
		entries: Vec<(rooms::state_hamt::StateHamtKey, rooms::state_hamt::StateHamtValue)>,
		lattice: &rezzy::incremental::LtHash,
		last: PduCount,
		depth: u64,
	) -> Result<rezzy::hamt::RootHandle> {
		let (root_handle, nodes) =
			self.persist_repaired_hamt_root(room_id, entries, lattice, None, &[])?;
		self.mark_room_state_provisional(room_id, &root_handle, last, depth)?;
		self.publish_room_state_hamt_with_nodes(room_id, &root_handle, &nodes)?;
		Ok(root_handle)
	}

	/// Publish a repaired per-event root and its staged nodes/lattice record
	/// without touching the room's current-state pointer. The mtxdb write is
	/// one transaction; the legacy redb root mirror is updated afterwards just
	/// like the normal event-root path.
	pub(crate) fn publish_repaired_event_root(
		&self,
		room_id: &RoomId,
		event_id: &EventId,
		shorteventid: ShortEventId,
		root_handle: &rezzy::hamt::RootHandle,
		nodes: &[rooms::state_hamt::store::PendingNode],
	) -> Result<()> {
		let data = root_handle_to_bytes(root_handle);
		let lattice = self.lattice_record_for_publish(&root_handle.structural_hash);
		self.services.state_hamt.store.publish_roots_with_short(
			room_id.as_bytes(),
			nodes,
			event_id.as_bytes(),
			shorteventid,
			&data,
			None,
			lattice
				.as_ref()
				.map(|record| (&root_handle.structural_hash, record.as_ref())),
		)?;
		self.finish_lattice_publish(&root_handle.structural_hash);
		self.db
			.shorteventid_roothandle
			.insert(&shorteventid.to_be_bytes(), &data);
		Ok(())
	}

	/// Associates an event with a HAMT `RootHandle` without advancing the
	/// room's current-state pointer (`roomid_roothandle`).
	///
	/// Used when attaching a resolved historical state snapshot to a
	/// backfilled event: the event's own state association must be recorded,
	/// but the room's live current state must not be touched.
	pub async fn set_event_roothandle(
		&self,
		room_id: &RoomId,
		event_id: &EventId,
		root_handle: &rezzy::hamt::RootHandle,
	) -> Result<()> {
		self.set_event_roothandle_with_nodes(room_id, event_id, root_handle, &[])
			.await
	}

	/// Record an event's root, publishing the nodes created while building it in
	/// the same mtxdb transaction.
	pub async fn set_event_roothandle_with_nodes(
		&self,
		room_id: &RoomId,
		event_id: &EventId,
		root_handle: &rezzy::hamt::RootHandle,
		nodes: &[rooms::state_hamt::store::PendingNode],
	) -> Result<()> {
		let shorteventid = self
			.services
			.short
			.get_or_create_shorteventid(event_id)
			.await;
		let data = root_handle_to_bytes(root_handle);
		let lattice = self.lattice_record_for_publish(&root_handle.structural_hash);
		self.services.state_hamt.store.publish_roots_with_short(
			room_id.as_bytes(),
			nodes,
			event_id.as_bytes(),
			shorteventid,
			&data,
			None,
			lattice
				.as_ref()
				.map(|record| (&root_handle.structural_hash, record.as_ref())),
		)?;
		self.finish_lattice_publish(&root_handle.structural_hash);
		self.db
			.shorteventid_roothandle
			.insert(&shorteventid.to_be_bytes(), &data);
		Ok(())
	}

	/// Atomically publish one event root, the current room root, and their
	/// deferred nodes to mtxdb.
	pub async fn set_event_and_room_roothandles_with_nodes(
		&self,
		room_id: &RoomId,
		event_id: &EventId,
		root_handle: &rezzy::hamt::RootHandle,
		nodes: &[rooms::state_hamt::store::PendingNode],
	) -> Result<()> {
		let shorteventid = self
			.services
			.short
			.get_or_create_shorteventid(event_id)
			.await;
		let data = root_handle_to_bytes(root_handle);
		let lattice = self.lattice_record_for_publish(&root_handle.structural_hash);
		self.services.state_hamt.store.publish_roots_with_short(
			room_id.as_bytes(),
			nodes,
			event_id.as_bytes(),
			shorteventid,
			&data,
			Some(&data),
			lattice
				.as_ref()
				.map(|record| (&root_handle.structural_hash, record.as_ref())),
		)?;
		self.finish_lattice_publish(&root_handle.structural_hash);
		let mut batch = Batch::new();
		self.db
			.shorteventid_roothandle
			.batch_put(&mut batch, &shorteventid.to_be_bytes(), &data);
		self.db
			.roomid_roothandle
			.batch_put(&mut batch, room_id.as_bytes(), &data);
		self.db.shorteventid_roothandle.apply_batch(batch);
		Ok(())
	}

	/// Returns every recorded root handle in the database.
	///
	/// This is the complete set of roots recorded in the RocksDB index: both the
	/// current per-room `roomid_roothandle` pointers and every per-event
	/// `shorteventid_roothandle` snapshot.
	///
	/// Reads both maps through `raw_stream` rather than any prefix scan, because
	/// the two maps are keyed differently (room ID bytes and a big-endian
	/// short-event ID) and neither has a prefix that isolates its own entries
	/// from keys of the other shape. A key that does not decode to a
	/// [`ROOT_HANDLE_LEN`]-byte value is skipped rather than treated as an error:
	/// the map is not expected to hold anything else, and refusing to sweep
	/// because of one unrecognised entry would leave orphans alive forever.
	pub async fn live_root_handles(&self) -> Result<Vec<rezzy::hamt::RootHandle>> {
		let mut handles = Vec::new();

		for map in [&self.db.roomid_roothandle, &self.db.shorteventid_roothandle] {
			let mut stream = map.raw_stream();
			while let Some(kv) = stream.next().await {
				let (_, value): database::KeyVal<'_> = kv?;
				if value.len() != ROOT_HANDLE_LEN {
					warn!(target: "state_hamt", "skipping unrecognized root handle record");
					continue;
				}
				handles.push(root_handle_from_bytes(&value)?);
			}
		}

		Ok(handles)
	}

	/// Returns rooms with a persisted current-state root.
	pub async fn rooms_with_roots(&self) -> Result<Vec<OwnedRoomId>> {
		let mut rooms = Vec::new();
		let mut stream = self.db.roomid_roothandle.raw_stream();
		while let Some(kv) = stream.next().await {
			let (key, _): database::KeyVal<'_> = kv?;
			if let Ok(text) = std::str::from_utf8(&key) {
				if let Ok(room_id) = OwnedRoomId::parse(text) {
					rooms.push(room_id);
				}
			}
		}
		Ok(rooms)
	}

	/// Dry run of an orphan sweep over mtxdb: lists, per room, the HAMT nodes no
	/// root of that room reaches. Reads and reports only; nothing is deleted
	/// because standalone node writes can still land before their roots.
	///
	/// Rooms come from `roomid_roothandle`, whose key is the room id mtxdb is
	/// also keyed by.
	pub async fn scan_hamt_orphans(
		&self,
	) -> Result<rooms::state_hamt::orphan_scan::OrphanReport> {
		let mut rooms = Vec::new();
		let mut bad_room_ids = 0_usize;
		let mut stream = self.db.roomid_roothandle.raw_stream();
		while let Some(kv) = stream.next().await {
			let (key, _): database::KeyVal<'_> = kv?;
			let Some(room_id) = std::str::from_utf8(&key)
				.ok()
				.and_then(|text| OwnedRoomId::parse(text).ok())
			else {
				bad_room_ids = bad_room_ids.saturating_add(1);
				continue;
			};
			rooms.push(rooms::state_hamt::orphan_scan::RoomInput {
				room_id: key,
				structural_key: rooms::state_hamt::room_structural_key(&room_id),
			});
		}

		Ok(self
			.services
			.state_hamt
			.store
			.orphan_scan_dry_run(&rooms, bad_room_ids))
	}

	pub fn get_forward_extremities<'a>(
		&'a self,
		room_id: &'a RoomId,
	) -> impl Stream<Item = OwnedEventId> + Send + 'a {
		let prefix = (room_id, Interfix);

		self.db
			.roomid_pduleaves
			.keys_prefix(&prefix)
			.map_ok(|(_, event_id): (Ignore, OwnedEventId)| event_id)
			.ignore_err()
	}

	/// The room's forward extremities, or an error if they cannot all be read.
	pub(crate) async fn try_get_forward_extremities(
		&self,
		room_id: &RoomId,
	) -> Result<Vec<OwnedEventId>> {
		let prefix = (room_id, Interfix);

		self.db
			.roomid_pduleaves
			.keys_prefix(&prefix)
			.map_ok(|(_, event_id): (Ignore, OwnedEventId)| event_id)
			.try_collect()
			.await
	}

	/// Returns true if the given event_id is a current forward extremity
	/// (DAG tip) for the room.
	pub async fn is_forward_extremity(&self, room_id: &RoomId, event_id: &EventId) -> bool {
		self.get_forward_extremities(room_id)
			.any(|eid| futures::future::ready(eid == *event_id))
			.await
	}

	pub async fn set_forward_extremities<'a, I>(
		&'a self,
		room_id: &'a RoomId,
		event_ids: I,
		trusted_new_event: Option<&'a EventId>,
		_state_lock: &'a RoomMutexGuard,
	) -> Result<()>
	where
		I: Iterator<Item = OwnedEventId> + Send + 'a,
	{
		// Only events that are actually accepted into the timeline may become
		// citable forward extremities. Outliers, rejected, and soft-failed
		// events cannot be relied upon to ever converge, so admitting them
		// here means every future event/state-res pass in this room pays to
		// re-walk their dependencies indefinitely. This is the single write
		// path to `roomid_pduleaves`, so enforcing eligibility here covers
		// all callers (including `recalculate_extremities` and reorder).
		//
		// `trusted_new_event`, if given, is the one event currently being
		// appended by this same operation: its `eventid_metadata` entry is
		// written moments after this call returns (see
		// `timeline::append_pdu`), so a metadata lookup for it here would
		// always miss. It is exempted from the DB check and trusted
		// directly, since by construction it is being newly accepted into
		// the timeline right now, not an outlier/rejected/soft-failed event.
		let mut eligible: Vec<OwnedEventId> = Vec::new();
		for event_id in event_ids {
			if trusted_new_event.is_some_and(|trusted| trusted.as_str() == event_id.as_str()) {
				eligible.push(event_id);
				continue;
			}

			// Only events actually accepted into the timeline may become citable
			// forward extremities. A non-outlier event is not automatically
			// acceptable: its rejection/soft-fail verdict lives in mtxdb
			// (`pdu_metadata`), not in `EventMetadata`, and a non-outlier event
			// can carry one (mirroring the checks `recalculate_extremities`
			// performs). Admit it only if it is not an outlier, rejected, or
			// soft-failed. A read error aborts the update; a missing metadata
			// row means the event is unknown and is skipped.
			let verdicts = self
				.services
				.pdu_metadata
				.is_event_rejected(&event_id)
				.and_then(|rejected| {
					self.services
						.pdu_metadata
						.is_event_soft_failed(&event_id)
						.map(|soft_failed| rejected || soft_failed)
				});
			let flagged = match verdicts {
				| Ok(flagged) => flagged,
				| Err(error) => {
					error!(
						%room_id, %event_id, %error,
						"set_forward_extremities: could not read verdicts",
					);
					return Err(err!(Database(
						"Failed to read verdicts for forward extremity {event_id}: {error}"
					)));
				},
			};
			if flagged {
				debug!(
					%room_id, %event_id,
					"Refusing to persist rejected/soft-failed event as a forward extremity",
				);
				continue;
			}

			let metadata = match self.services.timeline.get_event_metadata(&event_id).await {
				| Ok(metadata) => metadata,
				| Err(error) if error.is_not_found() => {
					warn!(
						%room_id, %event_id,
						"Refusing to persist forward extremity with unknown event metadata",
					);
					continue;
				},
				| Err(error) => {
					error!(
						?error, %room_id, %event_id,
						"Aborting forward-extremity update because event metadata is unreadable",
					);
					return Err(err!(Database(
						"Failed to read metadata for forward extremity {event_id}: {error}"
					)));
				},
			};
			if metadata.is_outlier {
				debug!(
					%room_id, %event_id,
					"Refusing to persist outlier event as a forward extremity",
				);
			} else {
				eligible.push(event_id);
			}
		}

		if eligible.is_empty() {
			warn!(
				%room_id,
				"set_forward_extremities: all candidate tips were ineligible \
				 (outlier/rejected/soft-failed/unknown); leaving existing forward \
				 extremities unchanged",
			);
			return Ok(());
		}

		// Replace the stored set in one batch so a crash cannot leave the room
		// with no forward extremities between the delete and the puts.
		let leaves = &self.db.roomid_pduleaves;
		let mut batch = Batch::new();
		let prefix = (room_id, Interfix);
		leaves
			.keys_prefix_raw(&prefix)
			.ignore_err()
			.ready_for_each(|key| leaves.batch_delete(&mut batch, &key))
			.await;

		// Enforce a hard cap at the DB writer level. Callers may pass more
		// tips than this (e.g. from recalculate_extremities),
		// Keeping the newest tips is preferred since they are most likely to
		// be merged by future events.
		let max_extremities = self.services.globals.max_forward_extremities();
		let start = eligible.len().saturating_sub(max_extremities);
		for event_id in &eligible[start..] {
			let key = serialize_to_vec((room_id, event_id))?;
			leaves.batch_put(&mut batch, &key, event_id.as_bytes());
		}
		leaves.apply_batch(batch);

		Ok(())
	}

	/// This fetches auth events from the current state.
	#[allow(clippy::too_many_arguments)]
	pub async fn get_auth_events(
		&self,
		room_id: &RoomId,
		kind: &TimelineEventType,
		sender: &UserId,
		state_key: Option<&str>,
		content: &conduwuit::matrix::pdu::RawJson,
		room_version: &RoomVersion,
		room_version_id: &RoomVersionId,
	) -> Result<StateMap<PduEvent>> {
		let Ok(root_handle) = self.get_room_state_hamt(room_id).await else {
			return Ok(HashMap::new());
		};

		let content_val =
			rezzy::JsonValue::parse(content.get()).expect("PDU content must be valid JSON");
		// For auth_types_for_event, V2 vs V2_1+ is the only distinction
		// (whether `m.room.create` is included).
		let version = if room_version.room_ids_as_hashes {
			rezzy::StateResVersion::V2_1
		} else {
			// TODO: what about StateRes V1? V1 rooms?
			rezzy::StateResVersion::V2
		};
		let auth_types_raw = rezzy::auth::auth_types_for_event(
			kind.as_ref(),
			sender.as_str(),
			state_key,
			&content_val,
			// MSC4291 (v12+): auth_events must NOT reference m.room.create
			version,
			rooms::auth_adapter::auth_selection_version(room_version_id),
		);
		let auth_types: Vec<(StateEventType, StateKey)> = auth_types_raw
			.into_iter()
			.map(|(ty, sk)| (ty.into(), sk.into()))
			.collect();
		debug!(?auth_types, "Auth types for event");
		// The leaves are keyed by `(event_type, state_key)`, so each auth type
		// is a point lookup rather than a scan of the whole state.
		auth_types
			.into_iter()
			.stream()
			.broad_filter_map(|(event_type, state_key)| {
				let root_handle = &root_handle;
				async move {
					let event_id = self
						.services
						.state_accessor
						.state_get_event_id_hamt(room_id, root_handle, &event_type, &state_key)
						.await
						.ok()?;
					self.services
						.timeline
						.get_pdu_in_room(room_id, &event_id)
						.map(move |pdu| ((event_type, state_key), pdu))
						.inspect_err(|e| warn!("Failed to get auth event {event_id}: {e:?}"))
						.ok()
				}
			})
			.collect()
			.map(Ok)
			.await
	}
}

mod export;
pub use export::{EXPORT_FORMAT, ExportCounts};

#[cfg(test)]
pub(crate) mod tests;
