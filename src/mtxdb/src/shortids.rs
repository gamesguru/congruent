//! Domain adapter for short ids: the `u64` handles HAMT leaves use for event
//! ids and `(type, state_key)` pairs.
//!
//! Six maps (event id <-> short event id, state key <-> short state key, and
//! room id <-> short room id) plus one allocation counter live in the
//! `ServerInfo` shard. Every allocation
//! commits its mappings and the advanced counter in one transaction, so a
//! crash cannot leave the counter behind a mapped id. The adapter is the only
//! allocator: the server and the offline importer both allocate through it, so
//! the ids in imported HAMT leaves are the ids the server resolves.
//!
//! Ids are handed out as `counter + 1`, so `0` is never a valid short id.

use std::{
	collections::HashMap,
	sync::{Arc, Mutex, PoisonError},
};

use mtxdb::ShardType;

use crate::{
	StorageError,
	keys::{EVENT_LOCATOR_BUCKETS, derive_id, encode_state_key_v1, event_record_id},
	store::{CollectionId, MtxdbStore, MtxdbTransaction, NodeId, ReclaimOutcome},
};

const SHORT: usize = size_of::<u64>();

#[derive(Clone, Copy)]
enum Map {
	EventForward,
	EventReverse,
	StateKeyForward,
	StateKeyReverse,
	RoomForward,
	RoomReverse,
}

impl Map {
	const fn name(self) -> &'static str {
		match self {
			| Self::EventForward => "short-eid",
			| Self::EventReverse => "short-eid-rev",
			| Self::StateKeyForward => "short-sk",
			| Self::StateKeyReverse => "short-sk-rev",
			| Self::RoomForward => "short-room",
			| Self::RoomReverse => "short-room-rev",
		}
	}

	/// Bucketed like the verdict collections, so no single collection holds
	/// every record of a map.
	fn collection(self, node: &NodeId) -> CollectionId {
		let bucket =
			u32::from_le_bytes([node[0], node[1], node[2], node[3]]) % EVENT_LOCATOR_BUCKETS;
		derive_id(b"sys", format!("{}:{bucket}", self.name()).as_bytes())
	}
}

fn counter_collection() -> CollectionId { derive_id(b"sys", b"short-counter") }

fn counter_node() -> NodeId { derive_id(b"short", b"counter") }

fn legacy_import_collection() -> CollectionId { derive_id(b"sys", b"short-id-import") }

fn legacy_import_node() -> NodeId { derive_id(b"short", b"legacy-import-v1") }

fn forward_event_node(event_id: &[u8]) -> NodeId { event_record_id(event_id) }

fn reverse_node(domain: &[u8], short: u64) -> NodeId { derive_id(domain, &short.to_be_bytes()) }

fn forward_state_key_node(encoded: &[u8]) -> NodeId { derive_id(b"short-statekey", encoded) }

fn with_prefix(short: u64, tail: &[u8]) -> Vec<u8> {
	let mut value = Vec::with_capacity(SHORT.saturating_add(tail.len()));
	value.extend_from_slice(&short.to_be_bytes());
	value.extend_from_slice(tail);
	value
}

fn split_prefix(bytes: &[u8]) -> Result<(u64, &[u8]), StorageError> {
	let (head, tail) = bytes
		.split_first_chunk::<SHORT>()
		.ok_or_else(|| StorageError::Corrupt("short id record is truncated".to_owned()))?;
	Ok((u64::from_be_bytes(*head), tail))
}

fn decode_state_key(encoded: &[u8]) -> Result<(String, String), StorageError> {
	let corrupt = || StorageError::Corrupt("state key record is malformed".to_owned());
	let Some((1, rest)) = encoded.split_first() else {
		return Err(corrupt());
	};
	let (type_len, rest) = rest.split_first_chunk::<4>().ok_or_else(corrupt)?;
	let type_len = usize::try_from(u32::from_le_bytes(*type_len)).map_err(|_| corrupt())?;
	let (event_type, rest) = rest.split_at_checked(type_len).ok_or_else(corrupt)?;
	let (key_len, rest) = rest.split_first_chunk::<4>().ok_or_else(corrupt)?;
	let key_len = usize::try_from(u32::from_le_bytes(*key_len)).map_err(|_| corrupt())?;
	if rest.len() != key_len {
		return Err(corrupt());
	}
	Ok((
		String::from_utf8(event_type.to_vec()).map_err(|_| corrupt())?,
		String::from_utf8(rest.to_vec()).map_err(|_| corrupt())?,
	))
}

#[derive(Clone)]
pub struct ShortIdAdapter {
	store: Arc<MtxdbStore>,
	/// The highest allocated short id. Held across an allocation so concurrent
	/// allocators cannot hand out the same id; advanced only after the
	/// allocation committed.
	counter: Arc<Mutex<u64>>,
}

impl ShortIdAdapter {
	/// Whether any short-id mapping or allocation counter exists. Used during
	/// startup to reject an interrupted import even if its counter is missing.
	pub fn has_any_records(store: &MtxdbStore) -> Result<bool, StorageError> {
		if store.has_records(ShardType::ServerInfo, &counter_collection())? {
			return Ok(true);
		}

		for map in [
			Map::EventForward,
			Map::EventReverse,
			Map::StateKeyForward,
			Map::StateKeyReverse,
			Map::RoomForward,
			Map::RoomReverse,
		] {
			for bucket in 0..EVENT_LOCATOR_BUCKETS {
				let mut node = [0_u8; 16];
				node[..4].copy_from_slice(&bucket.to_le_bytes());
				if store.has_records(ShardType::ServerInfo, &map.collection(&node))? {
					return Ok(true);
				}
			}
		}

		Ok(false)
	}

	/// Open the adapter, resuming the persisted counter.
	pub fn new(store: Arc<MtxdbStore>) -> Result<Self, StorageError> {
		let counter =
			match store.get(ShardType::ServerInfo, &counter_collection(), counter_node())? {
				| Some(bytes) =>
					u64::from_be_bytes(bytes.as_slice().try_into().map_err(|_| {
						StorageError::Corrupt("short id counter record is malformed".to_owned())
					})?),
				| None => 0,
			};
		Ok(Self {
			store,
			counter: Arc::new(Mutex::new(counter)),
		})
	}

	/// The highest short id allocated so far.
	#[must_use]
	pub fn last_allocated(&self) -> u64 {
		*self.counter.lock().unwrap_or_else(PoisonError::into_inner)
	}

	/// Sync the `ServerInfo` shard and wait for the checkpoint tail, so the
	/// coverage it reports is durable before more mappings are committed.
	pub fn sync(&self) -> Result<(), StorageError> {
		self.store.sync_and_wait(ShardType::ServerInfo)
	}

	/// Reclaim the shared journal when it reaches its trigger.
	///
	/// Every mapping this adapter writes lives in `ServerInfo`, so syncing that
	/// shard reports the only coverage a long import needs. The outcome carries
	/// the post-sync segment length so a caller can back off when another pool
	/// still pins the segment.
	pub fn reclaim_if_needed(&self) -> Result<ReclaimOutcome, StorageError> {
		self.store.reclaim_if_needed(ShardType::ServerInfo)
	}

	/// Current length of the shared journal segment.
	#[must_use]
	pub fn journal_segment_len(&self) -> u64 { self.store.journal_segment_len() }

	/// Sync every pool and wait for their checkpoint tails.
	pub fn checkpoint_all(&self) -> Result<(), StorageError> { self.store.checkpoint_all() }

	/// Advance the allocator past IDs issued by the legacy global counter.
	/// This is used during the room-ID migration so new IDs cannot collide with
	/// room IDs that have not been copied from the legacy map yet.
	pub fn advance_counter(&self, minimum: u64) -> Result<(), StorageError> {
		let mut counter = self.counter.lock().unwrap_or_else(PoisonError::into_inner);
		if minimum <= *counter {
			return Ok(());
		}
		let tx = self.store.begin_transaction();
		Self::put_counter(&tx, minimum)?;
		tx.commit()?;
		*counter = minimum;
		Ok(())
	}

	/// Whether the one-time import of the legacy server short-ID maps completed.
	pub fn legacy_import_complete(&self) -> Result<bool, StorageError> {
		Ok(self
			.store
			.get(ShardType::ServerInfo, &legacy_import_collection(), legacy_import_node())?
			.is_some_and(|bytes| bytes.as_slice() == b"v1"))
	}

	/// Mark the legacy map import complete after every mapping has committed.
	pub fn mark_legacy_import_complete(&self) -> Result<(), StorageError> {
		let tx = self.store.begin_transaction();
		tx.put(ShardType::ServerInfo, legacy_import_collection(), legacy_import_node(), b"v1")?;
		tx.commit()
	}

	fn read(&self, map: Map, node: NodeId) -> Result<Option<Vec<u8>>, StorageError> {
		self.store
			.get(ShardType::ServerInfo, &map.collection(&node), node)
	}

	/// The short id of an event, or `None` when none was allocated. A record
	/// stored for a different event under the same 128-bit record id is a miss.
	pub fn get_event(&self, event_id: &[u8]) -> Result<Option<u64>, StorageError> {
		self.read(Map::EventForward, forward_event_node(event_id))?
			.map_or(Ok(None), |bytes| {
				let (short, stored) = split_prefix(&bytes)?;
				Ok((stored == event_id).then_some(short))
			})
	}

	/// The event id a short id was allocated for.
	pub fn get_event_id(&self, short: u64) -> Result<Option<Vec<u8>>, StorageError> {
		self.read(Map::EventReverse, reverse_node(b"short-eid-rev", short))
	}

	/// The short id of `(event_type, state_key)`, or `None`.
	pub fn get_state_key(
		&self,
		event_type: &str,
		state_key: &str,
	) -> Result<Option<u64>, StorageError> {
		let encoded = encode_state_key_v1(event_type, state_key)
			.map_err(|e| StorageError::Corrupt(e.to_owned()))?;
		self.read(Map::StateKeyForward, forward_state_key_node(&encoded))?
			.map_or(Ok(None), |bytes| {
				let (short, stored) = split_prefix(&bytes)?;
				Ok((stored == encoded).then_some(short))
			})
	}

	/// The `(event_type, state_key)` a short id was allocated for.
	pub fn get_state_key_from_short(
		&self,
		short: u64,
	) -> Result<Option<(String, String)>, StorageError> {
		self.read(Map::StateKeyReverse, reverse_node(b"short-sk-rev", short))?
			.map_or(Ok(None), |bytes| decode_state_key(&bytes).map(Some))
	}

	/// Resolve a room ID to its stable short room ID.
	pub fn get_room(&self, room_id: &[u8]) -> Result<Option<u64>, StorageError> {
		self.read(Map::RoomForward, derive_id(b"short-room", room_id))?
			.map_or(Ok(None), |bytes| {
				let (short, stored) = split_prefix(&bytes)?;
				Ok((stored == room_id).then_some(short))
			})
	}

	/// Resolve a short room ID to its room ID.
	pub fn get_room_id(&self, short: u64) -> Result<Option<Vec<u8>>, StorageError> {
		self.read(Map::RoomReverse, derive_id(b"short-room-rev", &short.to_be_bytes()))
	}

	/// Get or allocate a room ID. `legacy_short` preserves an existing room ID
	/// during migration; new rooms use the shared short-ID counter. An existing
	/// mapping takes precedence over `legacy_short`.
	///
	/// Both directions and any counter advance commit together. Zero IDs,
	/// conflicting mappings, malformed records, and counter overflow return
	/// `StorageError::Corrupt`; storage errors propagate.
	pub fn allocate_room(
		&self,
		room_id: &[u8],
		legacy_short: Option<u64>,
	) -> Result<u64, StorageError> {
		// Take the counter lock first: `remove_room` holds it too, so a lookup
		// result cannot be invalidated by a removal before we return it.
		let mut counter = self.counter.lock().unwrap_or_else(PoisonError::into_inner);
		if let Some(short) = self.get_room(room_id)? {
			return Ok(short);
		}
		let node = derive_id(b"short-room", room_id);
		if let Some(bytes) = self.read(Map::RoomForward, node)? {
			let (short, stored) = split_prefix(&bytes)?;
			if stored != room_id {
				return Err(StorageError::Corrupt(
					"room record id collision in short ids".to_owned(),
				));
			}
			return Ok(short);
		}

		let short = match legacy_short {
			| Some(short) => short,
			| None => counter
				.checked_add(1)
				.ok_or_else(|| StorageError::Corrupt("short id counter overflow".to_owned()))?,
		};
		if short == 0 {
			return Err(StorageError::Corrupt("short room id zero is invalid".to_owned()));
		}
		let reverse = derive_id(b"short-room-rev", &short.to_be_bytes());
		if let Some(existing) = self.read(Map::RoomReverse, reverse)? {
			if existing != room_id {
				return Err(StorageError::Corrupt(
					"short room id is already assigned".to_owned(),
				));
			}
		}
		let next = (*counter).max(short);
		let tx = self.store.begin_transaction();
		Self::put(&tx, Map::RoomForward, node, &with_prefix(short, room_id))?;
		Self::put(&tx, Map::RoomReverse, reverse, room_id)?;
		Self::put_counter(&tx, next)?;
		tx.commit()?;
		*counter = next;
		Ok(short)
	}

	/// Remove both directions of a room short-ID mapping in one transaction.
	/// A missing mapping is a no-op; the allocation counter is not reduced.
	/// Mapping read and transaction errors propagate.
	pub fn remove_room(&self, room_id: &[u8]) -> Result<(), StorageError> {
		// Serialize with allocate_room so a concurrent allocation cannot return
		// the mapping this removal is about to delete.
		let _guard = self.counter.lock().unwrap_or_else(PoisonError::into_inner);
		let Some(short) = self.get_room(room_id)? else { return Ok(()) };
		let tx = self.store.begin_transaction();
		tx.remove(
			ShardType::ServerInfo,
			Map::RoomForward.collection(&derive_id(b"short-room", room_id)),
			derive_id(b"short-room", room_id),
		)?;
		tx.remove(
			ShardType::ServerInfo,
			Map::RoomReverse.collection(&derive_id(b"short-room-rev", &short.to_be_bytes())),
			derive_id(b"short-room-rev", &short.to_be_bytes()),
		)?;
		tx.commit()
	}

	/// Enumerate room IDs from their reverse mappings.
	pub fn room_ids(&self) -> Result<Vec<Vec<u8>>, StorageError> {
		let mut rooms = Vec::new();
		for bucket in 0..EVENT_LOCATOR_BUCKETS {
			let mut node = [0_u8; 16];
			node[..4].copy_from_slice(&bucket.to_le_bytes());
			for (_, room) in self
				.store
				.scan(ShardType::ServerInfo, &Map::RoomReverse.collection(&node))?
			{
				rooms.push(room);
			}
		}
		Ok(rooms)
	}

	/// Get or allocate a short id for each event, in one transaction. Ids for
	/// events not yet mapped are assigned in input order; repeating an id in
	/// `event_ids` yields the same short id. The result matches `event_ids`
	/// positionally.
	pub fn allocate_events(&self, event_ids: &[&[u8]]) -> Result<Vec<u64>, StorageError> {
		let mut counter = self.counter.lock().unwrap_or_else(PoisonError::into_inner);
		let mut resolved: HashMap<&[u8], u64> = HashMap::new();
		let mut next = *counter;
		let tx = self.store.begin_transaction();
		let mut allocated = false;

		for &event_id in event_ids {
			if resolved.contains_key(event_id) {
				continue;
			}
			let node = forward_event_node(event_id);
			let short = if let Some(bytes) = self.read(Map::EventForward, node)? {
				let (short, stored) = split_prefix(&bytes)?;
				if stored != event_id {
					return Err(StorageError::Corrupt(
						"event record id collision in short ids".to_owned(),
					));
				}
				short
			} else {
				next = next.checked_add(1).ok_or_else(|| {
					StorageError::Corrupt("short id counter overflow".to_owned())
				})?;
				Self::put(&tx, Map::EventForward, node, &with_prefix(next, event_id))?;
				Self::put(
					&tx,
					Map::EventReverse,
					reverse_node(b"short-eid-rev", next),
					event_id,
				)?;
				allocated = true;
				next
			};
			resolved.insert(event_id, short);
		}

		if allocated {
			Self::put_counter(&tx, next)?;
			tx.commit()?;
			*counter = next;
		}
		Ok(event_ids.iter().map(|id| resolved[id]).collect())
	}

	/// Import pre-existing event mappings without changing their short IDs.
	/// The normal allocator and these imports share the counter lock.
	///
	/// Missing directions and any counter advance commit together. Zero IDs,
	/// malformed records, and conflicts with committed mappings return
	/// `StorageError::Corrupt`; storage errors propagate.
	pub fn import_event_mappings(&self, mappings: &[(&[u8], u64)]) -> Result<(), StorageError> {
		let mut counter = self.counter.lock().unwrap_or_else(PoisonError::into_inner);
		let mut next = *counter;
		let tx = self.store.begin_transaction();
		let mut changed = false;
		let mut seen_short: HashMap<u64, &[u8]> = HashMap::new();
		let mut seen_event: HashMap<&[u8], u64> = HashMap::new();
		for &(event_id, short) in mappings {
			if short == 0 {
				return Err(StorageError::Corrupt("short event id zero is invalid".to_owned()));
			}
			if let Some(previous) = seen_short.insert(short, event_id)
				&& previous != event_id
			{
				return Err(StorageError::Corrupt(
					"duplicate legacy event short ID for different events".to_owned(),
				));
			}
			if let Some(previous) = seen_event.insert(event_id, short)
				&& previous != short
			{
				return Err(StorageError::Corrupt(
					"legacy event has conflicting short IDs in one import".to_owned(),
				));
			}
			let forward = forward_event_node(event_id);
			let reverse = reverse_node(b"short-eid-rev", short);
			if let Some(bytes) = self.read(Map::EventForward, forward)? {
				let (stored_short, stored_event) = split_prefix(&bytes)?;
				if stored_event != event_id || stored_short != short {
					return Err(StorageError::Corrupt(
						"conflicting legacy event short ID".to_owned(),
					));
				}
			} else {
				Self::put(&tx, Map::EventForward, forward, &with_prefix(short, event_id))?;
				changed = true;
			}
			if let Some(stored_event) = self.read(Map::EventReverse, reverse)? {
				if stored_event != event_id {
					return Err(StorageError::Corrupt(
						"legacy event short ID is already assigned".to_owned(),
					));
				}
			} else {
				Self::put(&tx, Map::EventReverse, reverse, event_id)?;
				changed = true;
			}
			next = next.max(short);
		}
		if next > *counter {
			Self::put_counter(&tx, next)?;
			changed = true;
		}
		if changed {
			tx.commit()?;
			*counter = next;
		}
		Ok(())
	}

	/// Import reverse `(event_id, short_id)` rows, after the forward rows. An ID
	/// other than the one in the forward row still resolves to its event, but is
	/// never handed out again. See [`Self::import_reverse_state_key_mappings`].
	pub fn import_reverse_event_mappings(
		&self,
		mappings: &[(&[u8], u64)],
	) -> Result<usize, StorageError> {
		let mut regular = Vec::with_capacity(mappings.len());
		let mut aliases = Vec::new();
		let mut chosen: HashMap<&[u8], u64> = HashMap::new();
		for &(event_id, short) in mappings {
			let in_use = match chosen.get(event_id) {
				| Some(in_use) => *in_use,
				| None => self.get_event(event_id)?.unwrap_or(short),
			};
			chosen.insert(event_id, in_use);
			if in_use == short {
				regular.push((event_id, short));
			} else {
				aliases.push((event_id, short));
			}
		}
		self.import_event_mappings(&regular)?;
		if aliases.is_empty() {
			return Ok(0);
		}

		let mut counter = self.counter.lock().unwrap_or_else(PoisonError::into_inner);
		let mut next = *counter;
		let tx = self.store.begin_transaction();
		let mut seen: HashMap<u64, &[u8]> = HashMap::new();
		for &(event_id, short) in &aliases {
			if short == 0 {
				return Err(StorageError::Corrupt("short event id zero is invalid".to_owned()));
			}
			if seen
				.insert(short, event_id)
				.is_some_and(|other| other != event_id)
				|| self
					.get_event_id(short)?
					.is_some_and(|stored| stored != event_id)
			{
				return Err(StorageError::Corrupt(
					"legacy event short ID is already assigned".to_owned(),
				));
			}
			Self::put(&tx, Map::EventReverse, reverse_node(b"short-eid-rev", short), event_id)?;
			next = next.max(short);
		}
		Self::put_counter(&tx, next)?;
		tx.commit()?;
		*counter = next;
		Ok(aliases.len())
	}

	/// Get or allocate the short id of `(event_type, state_key)`.
	pub fn allocate_state_key(
		&self,
		event_type: &str,
		state_key: &str,
	) -> Result<u64, StorageError> {
		let encoded = encode_state_key_v1(event_type, state_key)
			.map_err(|e| StorageError::Corrupt(e.to_owned()))?;
		let mut counter = self.counter.lock().unwrap_or_else(PoisonError::into_inner);
		let node = forward_state_key_node(&encoded);
		if let Some(bytes) = self.read(Map::StateKeyForward, node)? {
			let (short, stored) = split_prefix(&bytes)?;
			if stored != encoded {
				return Err(StorageError::Corrupt(
					"state key record id collision in short ids".to_owned(),
				));
			}
			return Ok(short);
		}

		let next = counter
			.checked_add(1)
			.ok_or_else(|| StorageError::Corrupt("short id counter overflow".to_owned()))?;
		let tx = self.store.begin_transaction();
		Self::put(&tx, Map::StateKeyForward, node, &with_prefix(next, &encoded))?;
		Self::put(&tx, Map::StateKeyReverse, reverse_node(b"short-sk-rev", next), &encoded)?;
		Self::put_counter(&tx, next)?;
		tx.commit()?;
		*counter = next;
		Ok(next)
	}

	/// Import pre-existing `(event_type, state_key, short_id)` mappings without
	/// changing their short IDs. Missing directions and any counter advance
	/// commit together.
	///
	/// Zero IDs, unencodable keys, malformed records, and conflicts with committed
	/// mappings return `StorageError::Corrupt`; storage errors propagate.
	pub fn import_state_key_mappings(
		&self,
		mappings: &[(String, String, u64)],
	) -> Result<(), StorageError> {
		let mut counter = self.counter.lock().unwrap_or_else(PoisonError::into_inner);
		let mut next = *counter;
		let tx = self.store.begin_transaction();
		let mut changed = false;
		let mut seen_short: HashMap<u64, (&str, &str)> = HashMap::new();
		let mut seen_key: HashMap<(&str, &str), u64> = HashMap::new();
		for (event_type, state_key, short) in mappings {
			if *short == 0 {
				return Err(StorageError::Corrupt("short state key zero is invalid".to_owned()));
			}
			let key = (event_type.as_str(), state_key.as_str());
			if let Some(previous) = seen_short.insert(*short, key)
				&& previous != key
			{
				return Err(StorageError::Corrupt(
					"duplicate legacy state-key short ID for different keys".to_owned(),
				));
			}
			if let Some(previous) = seen_key.insert(key, *short)
				&& previous != *short
			{
				return Err(StorageError::Corrupt(
					"legacy state key has conflicting short IDs in one import".to_owned(),
				));
			}
			let encoded = encode_state_key_v1(event_type, state_key)
				.map_err(|error| StorageError::Corrupt(error.to_owned()))?;
			let forward = forward_state_key_node(&encoded);
			let reverse = reverse_node(b"short-sk-rev", *short);
			if let Some(bytes) = self.read(Map::StateKeyForward, forward)? {
				let (stored_short, stored_key) = split_prefix(&bytes)?;
				if stored_key != encoded || stored_short != *short {
					return Err(StorageError::Corrupt(
						"conflicting legacy state-key short ID".to_owned(),
					));
				}
			} else {
				Self::put(&tx, Map::StateKeyForward, forward, &with_prefix(*short, &encoded))?;
				changed = true;
			}
			if let Some(bytes) = self.read(Map::StateKeyReverse, reverse)? {
				let (stored_type, stored_key) = decode_state_key(&bytes)?;
				if stored_type != *event_type || stored_key != *state_key {
					return Err(StorageError::Corrupt(
						"legacy state-key short ID is already assigned".to_owned(),
					));
				}
			} else {
				Self::put(&tx, Map::StateKeyReverse, reverse, &encoded)?;
				changed = true;
			}
			next = next.max(*short);
		}
		if next > *counter {
			Self::put_counter(&tx, next)?;
			changed = true;
		}
		if changed {
			tx.commit()?;
			*counter = next;
		}
		Ok(())
	}

	/// Import reverse `(event_type, state_key, short_id)` rows, after the forward
	/// rows. Legacy servers could allocate two short IDs for one state key at the
	/// same time, and then used both. The forward row names the one in use; any
	/// other still resolves to its state key, but is never handed out again.
	///
	/// Returns the number of such additional IDs. An ID which stands for two
	/// different state keys is a conflict like in
	/// [`Self::import_state_key_mappings`].
	pub fn import_reverse_state_key_mappings(
		&self,
		mappings: &[(String, String, u64)],
	) -> Result<usize, StorageError> {
		let mut regular: Vec<(String, String, u64)> = Vec::with_capacity(mappings.len());
		let mut aliases = Vec::new();
		let mut chosen: HashMap<(&str, &str), u64> = HashMap::new();
		for mapping in mappings {
			let (event_type, state_key, short) = mapping;
			let key = (event_type.as_str(), state_key.as_str());
			let in_use = match chosen.get(&key) {
				| Some(in_use) => *in_use,
				| None => self.get_state_key(event_type, state_key)?.unwrap_or(*short),
			};
			chosen.insert(key, in_use);
			if in_use == *short {
				regular.push(mapping.clone());
			} else {
				aliases.push(mapping);
			}
		}
		self.import_state_key_mappings(&regular)?;
		if aliases.is_empty() {
			return Ok(0);
		}

		let mut counter = self.counter.lock().unwrap_or_else(PoisonError::into_inner);
		let mut next = *counter;
		let tx = self.store.begin_transaction();
		let mut seen: HashMap<u64, (&str, &str)> = HashMap::new();
		for (event_type, state_key, short) in &aliases {
			if *short == 0 {
				return Err(StorageError::Corrupt("short state key zero is invalid".to_owned()));
			}
			let key = (event_type.as_str(), state_key.as_str());
			let stored = self.get_state_key_from_short(*short)?;
			if seen.insert(*short, key).is_some_and(|other| other != key)
				|| stored
					.as_ref()
					.is_some_and(|(kind, name)| (kind.as_str(), name.as_str()) != key)
			{
				return Err(StorageError::Corrupt(
					"legacy state-key short ID is already assigned".to_owned(),
				));
			}
			let encoded = encode_state_key_v1(event_type, state_key)
				.map_err(|error| StorageError::Corrupt(error.to_owned()))?;
			Self::put(
				&tx,
				Map::StateKeyReverse,
				reverse_node(b"short-sk-rev", *short),
				&encoded,
			)?;
			next = next.max(*short);
		}
		Self::put_counter(&tx, next)?;
		tx.commit()?;
		*counter = next;
		Ok(aliases.len())
	}

	fn put(
		tx: &MtxdbTransaction<'_>,
		map: Map,
		node: NodeId,
		data: &[u8],
	) -> Result<(), StorageError> {
		tx.put(ShardType::ServerInfo, map.collection(&node), node, data)
	}

	fn put_counter(tx: &MtxdbTransaction<'_>, value: u64) -> Result<(), StorageError> {
		tx.put(
			ShardType::ServerInfo,
			counter_collection(),
			counter_node(),
			&value.to_be_bytes(),
		)
	}
}

#[cfg(test)]
mod tests {
	use std::{fs, path::PathBuf};

	use super::*;

	fn test_path(name: &str) -> PathBuf {
		std::env::temp_dir()
			.join(format!("conduwuit-mtxdb-shortids-{name}-{}", std::process::id()))
	}

	#[test]
	fn event_ids_allocate_once_resolve_both_ways_and_survive_restart() {
		let path = test_path("events");
		let _ = fs::remove_dir_all(&path);
		let (a, b): (&[u8], &[u8]) = (b"$a:example.com", b"$b:example.com");

		let shorts = {
			let adapter =
				ShortIdAdapter::new(Arc::new(MtxdbStore::open(&path).unwrap())).unwrap();
			assert_eq!(adapter.get_event(a).unwrap(), None);
			let shorts = adapter.allocate_events(&[a, b, a]).unwrap();
			assert_eq!(shorts[0], shorts[2]);
			assert_ne!(shorts[0], shorts[1]);
			assert_eq!(adapter.last_allocated(), 2);
			assert_eq!(adapter.allocate_events(&[b]).unwrap(), vec![shorts[1]]);
			assert_eq!(adapter.last_allocated(), 2);
			assert_eq!(adapter.get_event(a).unwrap(), Some(shorts[0]));
			assert_eq!(adapter.get_event_id(shorts[1]).unwrap().as_deref(), Some(b));
			assert_eq!(adapter.get_event_id(99).unwrap(), None);
			shorts
		};

		let adapter = ShortIdAdapter::new(Arc::new(MtxdbStore::open(&path).unwrap())).unwrap();
		assert_eq!(adapter.last_allocated(), 2);
		assert_eq!(adapter.get_event(b).unwrap(), Some(shorts[1]));
		let c = adapter.allocate_events(&[b"$c:example.com"]).unwrap();
		assert_eq!(c, vec![3]);
		fs::remove_dir_all(&path).unwrap();
	}

	#[test]
	fn state_keys_allocate_once_and_resolve_both_ways() {
		let path = test_path("state-keys");
		let _ = fs::remove_dir_all(&path);
		let adapter = ShortIdAdapter::new(Arc::new(MtxdbStore::open(&path).unwrap())).unwrap();

		assert_eq!(adapter.get_state_key("m.room.name", "").unwrap(), None);
		let name = adapter.allocate_state_key("m.room.name", "").unwrap();
		let member = adapter
			.allocate_state_key("m.room.member", "@u:example.com")
			.unwrap();
		assert_ne!(name, member);
		assert_eq!(adapter.allocate_state_key("m.room.name", "").unwrap(), name);
		assert_eq!(adapter.get_state_key("m.room.name", "").unwrap(), Some(name));
		assert_eq!(
			adapter.get_state_key_from_short(member).unwrap(),
			Some(("m.room.member".to_owned(), "@u:example.com".to_owned()))
		);
		assert_eq!(adapter.get_state_key_from_short(999).unwrap(), None);

		// Events and state keys draw from one counter, so no id is reused.
		let event = adapter.allocate_events(&[b"$a:example.com"]).unwrap()[0];
		assert!(event > member);
		fs::remove_dir_all(&path).unwrap();
	}

	#[test]
	fn a_second_legacy_short_id_of_a_state_key_stays_readable() {
		let path = test_path("state-key-aliases");
		let _ = fs::remove_dir_all(&path);
		let adapter = ShortIdAdapter::new(Arc::new(MtxdbStore::open(&path).unwrap())).unwrap();
		let member = |user: &str, short| ("m.room.member".to_owned(), user.to_owned(), short);
		adapter
			.import_state_key_mappings(&[member("@a:x", 12), member("@b:x", 13)])
			.unwrap();
		// The same again, as after an interrupted import.
		for _ in 0..2 {
			let rows = [member("@a:x", 10), member("@a:x", 12), member("@b:x", 13)];
			assert_eq!(adapter.import_reverse_state_key_mappings(&rows).unwrap(), 1);
			for short in [10, 12] {
				let key = adapter.get_state_key_from_short(short).unwrap().unwrap();
				assert_eq!(key.1, "@a:x");
			}
			assert_eq!(adapter.get_state_key("m.room.member", "@a:x").unwrap(), Some(12));
			assert_eq!(adapter.allocate_state_key("m.room.member", "@a:x").unwrap(), 12);
			assert_eq!(adapter.last_allocated(), 13);
		}
		// An ID must not stand for two state keys.
		for rows in [
			vec![member("@a:x", 13)],
			vec![member("@a:x", 20), member("@b:x", 20)],
			vec![member("@c:x", 12)],
			vec![member("@a:x", 0)],
		] {
			assert!(adapter.import_reverse_state_key_mappings(&rows).is_err(), "{rows:?}");
		}
		assert_eq!(adapter.get_state_key_from_short(20).unwrap(), None);
		fs::remove_dir_all(&path).unwrap();
	}

	#[test]
	fn a_second_legacy_short_id_of_an_event_stays_readable() {
		let path = test_path("event-aliases");
		let _ = fs::remove_dir_all(&path);
		let adapter = ShortIdAdapter::new(Arc::new(MtxdbStore::open(&path).unwrap())).unwrap();
		let (a, b): (&[u8], &[u8]) = (b"$a:x", b"$b:x");
		adapter.import_event_mappings(&[(a, 12), (b, 13)]).unwrap();
		// The same again, as after an interrupted import.
		for _ in 0..2 {
			let rows = [(a, 10), (a, 11), (a, 12), (b, 13)];
			assert_eq!(adapter.import_reverse_event_mappings(&rows).unwrap(), 2);
			for short in [10, 11, 12] {
				assert_eq!(adapter.get_event_id(short).unwrap().as_deref(), Some(a));
			}
			assert_eq!(adapter.allocate_events(&[a]).unwrap(), vec![12]);
			assert_eq!(adapter.last_allocated(), 13);
		}
		// An ID must not stand for two events.
		for rows in [vec![(a, 13)], vec![(a, 20), (b, 20)], vec![(a, 0)]] {
			assert!(adapter.import_reverse_event_mappings(&rows).is_err(), "{rows:?}");
		}
		assert_eq!(adapter.get_event_id(20).unwrap(), None);
		fs::remove_dir_all(&path).unwrap();
	}

	#[test]
	fn reclaim_is_a_no_op_below_the_trigger() {
		let path = test_path("reclaim-noop");
		let _ = fs::remove_dir_all(&path);
		let store = Arc::new(MtxdbStore::open(&path).unwrap());
		let adapter = ShortIdAdapter::new(Arc::clone(&store)).unwrap();

		let outcome = adapter.reclaim_if_needed().unwrap();
		assert!(!outcome.synced);
		assert!(outcome.reclaimed());
		adapter.sync().unwrap();

		drop(adapter);
		drop(store);
		fs::remove_dir_all(&path).unwrap();
	}

	#[test]
	fn has_any_records_detects_maps_even_without_counter() {
		let path = test_path("has-records");
		let _ = fs::remove_dir_all(&path);
		let store = Arc::new(MtxdbStore::open(&path).unwrap());
		assert!(!ShortIdAdapter::has_any_records(&store).unwrap());

		ShortIdAdapter::new(Arc::clone(&store))
			.unwrap()
			.allocate_state_key("m.room.name", "")
			.unwrap();
		let tx = store.begin_transaction();
		tx.remove(ShardType::ServerInfo, counter_collection(), counter_node())
			.unwrap();
		tx.commit().unwrap();
		assert!(ShortIdAdapter::has_any_records(&store).unwrap());
		fs::remove_dir_all(&path).unwrap();
	}
}
