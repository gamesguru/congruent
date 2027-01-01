use std::{borrow::Borrow, mem::size_of, str::FromStr, sync::Arc};

pub use conduwuit::matrix::pdu::{ShortEventId, ShortId, ShortRoomId, ShortStateKey};
use conduwuit::{
	Result, err, implement, info,
	matrix::StateKey,
	pair_of,
	utils::{self, IterStream, ReadyExt, stream::TryIgnore},
};
use conduwuit_mtxdb::shortids::ShortIdAdapter;
use database::{Deserialized, Map};
use futures::{
	Stream, StreamExt,
	stream::{self},
};
use slipstream::{
	EventId, OwnedEventId, OwnedRoomId, RoomId, RoomVersionId, codec::Deserialize,
	events::StateEventType,
};

use crate::globals;

/// Short ids for events and state keys. They are allocated and stored by
/// mtxdb, which is also where the HAMT leaves that carry them live; the
/// caches only sit in front of that.
pub struct Service {
	db: Data,
	shortids: ShortIdAdapter,
	pub eventid_shorteventid_cache: moka::sync::Cache<OwnedEventId, ShortEventId>,
	pub shorteventid_eventid_cache: moka::sync::Cache<ShortEventId, OwnedEventId>,
	pub statekey_shortstatekey_cache:
		moka::sync::Cache<(StateEventType, StateKey), ShortStateKey>,
	pub shortstatekey_statekey_cache:
		moka::sync::Cache<ShortStateKey, (StateEventType, StateKey)>,
	pub roomid_roomversion_cache: moka::sync::Cache<OwnedRoomId, RoomVersionId>,
	pub leanevent_cache: moka::sync::Cache<OwnedEventId, Arc<rezzy::LeanEvent<String>>>,
}

struct Data {
	legacy_roomid_shortroomid: Arc<Map>,
	roomid_roomversion: Arc<Map>,
	mtxdb: Arc<conduwuit_mtxdb::store::MtxdbStore>,
}

/// Mappings committed per import transaction.
const IMPORT_BATCH: usize = 512;

/// Batches between journal-reclaim checks. At 512 mappings per batch this is
/// about 8K mappings, well inside the journal's reclaim trigger (a quarter of
/// the 256 MiB segment cap).
const RECLAIM_CHECK_BATCHES: usize = 16;

/// Extra journal growth required before retrying a reclaim that did not bring
/// the segment back under its trigger.
const RECLAIM_RETRY_GROWTH: u64 = 8 << 20;

/// Back off between reclaim checks while a sync is not shrinking the segment.
#[derive(Default)]
struct ImportReclaim {
	next_attempt_len: u64,
}

impl ImportReclaim {
	/// Sync `ServerInfo` when the journal reaches its trigger. If that does not
	/// get the segment back under the trigger, another pool is pinning it:
	/// checkpoint every pool once, then wait for the segment to grow before
	/// trying again instead of re-syncing every batch.
	fn check(&mut self, shortids: &ShortIdAdapter, force: bool) -> Result {
		let len = shortids.journal_segment_len();
		if !force && len < self.next_attempt_len {
			return Ok(());
		}
		let outcome = shortids.reclaim_if_needed().map_err(|error| {
			err!(Database("Failed to reclaim the legacy short-ID import journal: {error}"))
		})?;
		if !outcome.synced || outcome.reclaimed() {
			self.next_attempt_len = outcome.trigger_len.saturating_add(1);
			return Ok(());
		}

		shortids.checkpoint_all().map_err(|error| {
			err!(Database("Failed to reclaim the legacy short-ID import journal: {error}"))
		})?;
		let after = shortids.journal_segment_len();
		self.next_attempt_len = if after <= outcome.trigger_len {
			outcome.trigger_len.saturating_add(1)
		} else {
			after.saturating_add(RECLAIM_RETRY_GROWTH)
		};
		Ok(())
	}
}

/// Import the legacy event and state-key mappings before any HAMT leaf or
/// auth-chain entry can be resolved through the mtxdb-backed adapter.
///
/// Preserves assigned IDs. Read, decoding, and import errors propagate;
/// mappings committed before an error remain imported for a retry.
///
/// The import reclaims the journal before the first batch. The loop syncs the
/// `ServerInfo` shard (the only shard these mappings touch) whenever the
/// journal reaches its trigger; without that, a large import fills the shared
/// segment and later commits fail with `WouldBlock`.
fn import_legacy_short_ids(
	shortids: &ShortIdAdapter,
	mtxdb: &conduwuit_mtxdb::store::MtxdbStore,
	db: &Arc<database::Database>,
) -> Result {
	// The previous process may have stopped with the WAL near its hard cap.
	// Drain every pool before the first import commit, and wait for any
	// background checkpoint tails to report coverage.
	mtxdb.checkpoint_all().map_err(|error| {
		err!(Database("Failed to checkpoint mtxdb before legacy short-ID import: {error}"))
	})?;

	let mut reclaim = ImportReclaim::default();
	let event_map = db
		.deprecated("eventid_shorteventid")
		.expect("legacy event short-ID map is registered")
		.clone();
	for (batch, rows) in event_map.raw_entries()?.chunks(IMPORT_BATCH).enumerate() {
		let mut mappings = Vec::with_capacity(rows.len());
		for (event_id, short) in rows {
			let short = u64::from_be_bytes(
				short
					.as_slice()
					.try_into()
					.map_err(|_| err!(Database("Malformed legacy event short ID")))?,
			);
			mappings.push((event_id.as_slice(), short));
		}
		shortids.import_event_mappings(&mappings).map_err(|error| {
			err!(Database("Failed to import legacy event short IDs: {error}"))
		})?;
		if batch
			.saturating_add(1)
			.is_multiple_of(RECLAIM_CHECK_BATCHES)
		{
			reclaim.check(shortids, false)?;
		}
	}

	// Like for state keys below, an event may have further short IDs, which only
	// the reverse rows know.
	let mut aliases = 0_usize;
	let reverse_event_map = db
		.deprecated("shorteventid_eventid")
		.expect("legacy reverse event map is registered")
		.clone();
	for (batch, rows) in reverse_event_map
		.raw_entries()?
		.chunks(IMPORT_BATCH)
		.enumerate()
	{
		let mut mappings = Vec::with_capacity(rows.len());
		for (short, event_id) in rows {
			let short = u64::from_be_bytes(
				short
					.as_slice()
					.try_into()
					.map_err(|_| err!(Database("Malformed legacy event short ID")))?,
			);
			mappings.push((event_id.as_slice(), short));
		}
		let found = shortids
			.import_reverse_event_mappings(&mappings)
			.map_err(|error| {
				err!(Database("Failed to import legacy reverse event short IDs: {error}"))
			})?;
		aliases = aliases.saturating_add(found);
		if batch
			.saturating_add(1)
			.is_multiple_of(RECLAIM_CHECK_BATCHES)
		{
			reclaim.check(shortids, false)?;
		}
	}
	if aliases > 0 {
		info!(aliases, "Imported additional legacy short IDs of events");
	}

	// The legacy writer stored the forward row (`type 0xFF state_key -> short`)
	// before the reverse row, so a crash between them leaves a forward-only row.
	// Import the forward rows as well: the import writes whichever direction is
	// missing and ignores rows that already match, so nothing is lost when the
	// legacy maps are cleared.
	let forward_map = db
		.deprecated("statekey_shortstatekey")
		.expect("legacy forward state-key map is registered")
		.clone();
	for (batch, rows) in forward_map.raw_entries()?.chunks(IMPORT_BATCH).enumerate() {
		let mut mappings = Vec::with_capacity(rows.len());
		for (key, value) in rows {
			let short = u64::from_be_bytes(
				value
					.as_slice()
					.try_into()
					.map_err(|_| err!(Database("Malformed legacy state-key short ID")))?,
			);
			let separator = key
				.iter()
				.position(|byte| *byte == 0xFF)
				.ok_or_else(|| err!(Database("Malformed legacy forward state-key row")))?;
			let (event_type, state_key) = key.split_at(separator);
			let event_type = utils::string::str_from_bytes(event_type)?;
			let state_key = utils::string::str_from_bytes(&state_key[1..])?;
			mappings.push((event_type.to_owned(), state_key.to_owned(), short));
		}
		shortids
			.import_state_key_mappings(&mappings)
			.map_err(|error| {
				err!(Database("Failed to import legacy forward state-key short IDs: {error}"))
			})?;
		if batch
			.saturating_add(1)
			.is_multiple_of(RECLAIM_CHECK_BATCHES)
		{
			reclaim.check(shortids, false)?;
		}
	}

	// The forward rows come first, because they decide which short ID is in use
	// for a state key which has more than one.
	let mut aliases = 0_usize;
	let state_map = db
		.deprecated("shortstatekey_statekey")
		.expect("legacy reverse state-key map is registered")
		.clone();
	for (batch, rows) in state_map.raw_entries()?.chunks(IMPORT_BATCH).enumerate() {
		let mut mappings = Vec::with_capacity(rows.len());
		for (short_bytes, value_bytes) in rows {
			let short = u64::from_be_bytes(
				short_bytes
					.as_slice()
					.try_into()
					.map_err(|_| err!(Database("Malformed legacy state-key short ID")))?,
			);
			let (event_type, state_key): (StateEventType, StateKey) =
				database::keyval::deserialize_val(value_bytes)?;
			mappings.push((event_type.to_string(), state_key.to_string(), short));
		}
		let found = shortids
			.import_reverse_state_key_mappings(&mappings)
			.map_err(|error| {
				err!(Database("Failed to import legacy state-key short IDs: {error}"))
			})?;
		aliases = aliases.saturating_add(found);
		if batch
			.saturating_add(1)
			.is_multiple_of(RECLAIM_CHECK_BATCHES)
		{
			reclaim.check(shortids, false)?;
		}
	}
	if aliases > 0 {
		info!(aliases, "Imported additional legacy short IDs of state keys");
	}

	// Do not leave a nearly full segment behind when the last batch did not
	// land on a reclaim-check boundary.
	reclaim.check(shortids, true)
}

/// Remove the legacy lookup maps after their mappings are durably imported to
/// mtxdb. The v20 state migration continues to use those numeric IDs through
/// `ShortIdAdapter`; it does not need the RocksDB/redb source maps afterward.
fn clear_legacy_short_id_maps(db: &Arc<database::Database>) -> Result {
	let cork = db.cork_and_sync();
	for name in [
		"eventid_shorteventid",
		"shorteventid_eventid",
		"shortstatekey_statekey",
		"statekey_shortstatekey",
	] {
		let map = db
			.deprecated(name)
			.expect("legacy short-ID map is registered")
			.clone();
		let mut cleared = 0_usize;
		for rows in map.raw_entries()?.chunks(10_000) {
			let mut batch = database::Batch::new();
			for (key, _) in rows {
				map.batch_delete(&mut batch, key);
				cleared = cleared.saturating_add(1);
			}
			map.apply_batch(batch);
		}
		info!(%name, ?cleared, "Cleared imported legacy short-ID map");
	}
	drop(cork);
	Ok(())
}

impl crate::Service for Service {
	fn build(args: crate::Args<'_>) -> Result<Arc<Self>> {
		let eventidshort_cap = utils::math::usize_from_f64(
			f64::from(args.server.config.eventidshort_cache_capacity)
				* args.server.config.cache_capacity_modifier,
		)
		.expect("valid cache size")
		.try_into()
		.unwrap_or(args.server.config.eventidshort_cache_capacity);

		let shorteventid_cap = utils::math::usize_from_f64(
			f64::from(args.server.config.shorteventid_cache_capacity)
				* args.server.config.cache_capacity_modifier,
		)
		.expect("valid cache size")
		.try_into()
		.unwrap_or(args.server.config.shorteventid_cache_capacity);

		let statekeyshort_cap = utils::math::usize_from_f64(
			f64::from(args.server.config.statekeyshort_cache_capacity)
				* args.server.config.cache_capacity_modifier,
		)
		.expect("valid cache size")
		.try_into()
		.unwrap_or(args.server.config.statekeyshort_cache_capacity);

		let shortstatekey_cap = utils::math::usize_from_f64(
			f64::from(args.server.config.shortstatekey_cache_capacity)
				* args.server.config.cache_capacity_modifier,
		)
		.expect("valid cache size")
		.try_into()
		.unwrap_or(args.server.config.shortstatekey_cache_capacity);

		let shortids = ShortIdAdapter::new(args.mtxdb.clone())
			.map_err(|error| err!(Database("Failed to open mtxdb short ids: {error}")))?;
		if !shortids
			.legacy_import_complete()
			.map_err(|error| err!(Database("Failed to check legacy short-ID import: {error}")))?
		{
			import_legacy_short_ids(&shortids, args.mtxdb, args.db)?;
			shortids.mark_legacy_import_complete().map_err(|error| {
				err!(Database("Failed to mark legacy short-ID import: {error}"))
			})?;
			shortids.sync().map_err(|error| {
				err!(Database("Failed to sync the legacy short-ID import: {error}"))
			})?;
		}
		// Also run when the import marker already exists: this makes cleanup
		// recoverable if startup stopped after syncing the import but before
		// clearing the legacy maps.
		clear_legacy_short_id_maps(args.db)?;
		let globals = args.depend::<globals::Service>("globals");
		shortids
			.advance_counter(globals.current_count().unwrap_or(0))
			.map_err(|error| err!(Database("Failed to seed mtxdb short ID counter: {error}")))?;
		Ok(Arc::new(Self {
			db: Data {
				legacy_roomid_shortroomid: args
					.db
					.deprecated("roomid_shortroomid")
					.expect("room short-id migration map is registered")
					.clone(),
				roomid_roomversion: args.db["roomid_roomversion"].clone(),
				mtxdb: args.mtxdb.clone(),
			},
			shortids,
			eventid_shorteventid_cache: moka::sync::Cache::builder()
				.max_capacity(eventidshort_cap.into())
				.build(),
			shorteventid_eventid_cache: moka::sync::Cache::builder()
				.max_capacity(shorteventid_cap.into())
				.build(),
			statekey_shortstatekey_cache: moka::sync::Cache::builder()
				.max_capacity(statekeyshort_cap.into())
				.build(),
			shortstatekey_statekey_cache: moka::sync::Cache::builder()
				.max_capacity(shortstatekey_cap.into())
				.build(),
			roomid_roomversion_cache: moka::sync::Cache::builder()
				.max_capacity(shortstatekey_cap.into())
				.build(),
			leanevent_cache: moka::sync::Cache::builder()
				.max_capacity(args.server.config.leanevent_cache_capacity.into())
				.build(),
		}))
	}

	fn name(&self) -> &str { crate::service::make_name(module_path!()) }
}
fn short_error(what: &str, error: impl std::fmt::Display) -> conduwuit::Error {
	err!(Database("mtxdb short id {what} failed: {error}"))
}

fn not_found(what: &str) -> conduwuit::Error { err!(Request(NotFound("{what} not found"))) }

impl Service {
	/// Write the room mapping to the legacy compatibility map used by exports.
	fn mirror_room_shortid(&self, room_id: &RoomId, short: ShortRoomId) {
		const BUFSIZE: usize = size_of::<ShortRoomId>();
		self.db
			.legacy_roomid_shortroomid
			.raw_aput::<BUFSIZE, _, _>(room_id, short);
	}

	/// Only for the short ID in use for the event. A reverse lookup may be of
	/// another one, see `import_reverse_event_mappings`.
	fn cache_event(&self, event_id: &EventId, short: ShortEventId) {
		self.eventid_shorteventid_cache
			.insert(event_id.to_owned(), short);
		self.shorteventid_eventid_cache
			.insert(short, event_id.to_owned());
	}

	fn cache_event_reverse<Id>(&self, event_id: &Id, short: ShortEventId)
	where
		Id: ToOwned,
		<Id as ToOwned>::Owned: Borrow<EventId>,
	{
		let owned = event_id.to_owned();
		let event_id: &EventId = owned.borrow();
		self.shorteventid_eventid_cache
			.insert(short, event_id.to_owned());
	}

	/// Only for the short ID in use for the state key. A reverse lookup may be of
	/// another one, see `import_reverse_state_key_mappings`.
	fn cache_state_key(&self, key: (StateEventType, StateKey), short: ShortStateKey) {
		self.statekey_shortstatekey_cache.insert(key.clone(), short);
		self.shortstatekey_statekey_cache.insert(short, key);
	}

	/// Resolve a stored event id string into the caller's id type.
	fn parse_event_id<Id>(short: ShortEventId, bytes: &[u8]) -> Result<Id>
	where
		Id: Deserialize + Sized + ToOwned,
		<Id as ToOwned>::Owned: Borrow<EventId>,
	{
		let text = utils::string::str_from_bytes(bytes)?;
		Id::from_json(&slipstream::json::Value::String(text.to_owned()))
			.map_err(|e| err!(Database("Failed to parse EventId from short {short:?}: {e:?}")))
	}
}

#[implement(Service)]
pub fn get_or_create_shorteventid(
	&self,
	event_id: &EventId,
) -> impl Future<Output = ShortEventId> {
	std::future::ready(self.get_or_create_shorteventid_blocking(event_id))
}

#[implement(Service)]
#[must_use]
pub fn get_or_create_shorteventid_blocking(&self, event_id: &EventId) -> ShortEventId {
	if let Some(short) = self.eventid_shorteventid_cache.get(&event_id.to_owned()) {
		return short;
	}

	let short = self
		.shortids
		.allocate_events(&[event_id.as_bytes()])
		.expect("mtxdb short event id allocation")[0];
	self.cache_event(event_id, short);
	short
}

#[implement(Service)]
pub fn get_shorteventid_blocking(&self, event_id: &EventId) -> Result<ShortEventId> {
	if let Some(short) = self.eventid_shorteventid_cache.get(&event_id.to_owned()) {
		return Ok(short);
	}

	let short = self
		.shortids
		.get_event(event_id.as_bytes())
		.map_err(|e| short_error("event lookup", e))?
		.ok_or_else(|| not_found("short event id"))?;
	self.cache_event(event_id, short);
	Ok(short)
}

#[implement(Service)]
pub fn multi_get_or_create_shorteventid<'a, I>(
	&'a self,
	event_ids: I,
) -> impl Stream<Item = ShortEventId> + Send + 'a
where
	I: Iterator<Item = &'a EventId> + Clone + Send + 'a,
{
	event_ids
		.stream()
		.ready_chunks(256)
		.map(move |chunk| {
			let mut results: Vec<Option<ShortEventId>> = chunk
				.iter()
				.map(|&event_id| self.eventid_shorteventid_cache.get(&event_id.to_owned()))
				.collect();

			let misses: Vec<&EventId> = chunk
				.iter()
				.zip(&results)
				.filter(|(_, hit)| hit.is_none())
				.map(|(&event_id, _)| event_id)
				.collect();

			if !misses.is_empty() {
				let miss_bytes: Vec<&[u8]> = misses.iter().map(|id| id.as_bytes()).collect();
				let allocated = self
					.shortids
					.allocate_events(&miss_bytes)
					.expect("mtxdb short event id allocation");

				let mut allocated = allocated.into_iter();
				for (event_id, slot) in chunk
					.iter()
					.zip(results.iter_mut())
					.filter(|(_, slot)| slot.is_none())
				{
					let short = allocated.next().expect("one short id per miss");
					self.cache_event(event_id, short);
					*slot = Some(short);
				}
			}

			stream::iter(results.into_iter().map(Option::unwrap))
		})
		.flatten()
}

#[implement(Service)]
pub fn get_shorteventid(&self, event_id: &EventId) -> impl Future<Output = Result<ShortEventId>> {
	std::future::ready(self.get_shorteventid_blocking(event_id))
}

#[implement(Service)]
pub fn get_or_create_shortstatekey(
	&self,
	event_type: &StateEventType,
	state_key: &str,
) -> impl Future<Output = ShortStateKey> {
	std::future::ready(self.get_or_create_shortstatekey_blocking(event_type, state_key))
}

#[implement(Service)]
#[must_use]
pub fn get_or_create_shortstatekey_blocking(
	&self,
	event_type: &StateEventType,
	state_key: &str,
) -> ShortStateKey {
	let cached_key = (event_type.clone(), StateKey::from(state_key));
	if let Some(short) = self.statekey_shortstatekey_cache.get(&cached_key) {
		return short;
	}

	// The adapter serializes allocation, so two concurrent callers that both
	// miss resolve to the same short key.
	let short = self
		.shortids
		.allocate_state_key(event_type.to_string().as_str(), state_key)
		.expect("mtxdb short state key allocation");
	self.cache_state_key(cached_key, short);
	short
}

#[implement(Service)]
pub fn get_shortstatekey(
	&self,
	event_type: &StateEventType,
	state_key: &str,
) -> impl Future<Output = Result<ShortStateKey>> {
	std::future::ready(self.get_shortstatekey_blocking(event_type, state_key))
}

#[implement(Service)]
pub fn get_shortstatekey_blocking(
	&self,
	event_type: &StateEventType,
	state_key: &str,
) -> Result<ShortStateKey> {
	let cached_key = (event_type.clone(), StateKey::from(state_key));
	if let Some(short) = self.statekey_shortstatekey_cache.get(&cached_key) {
		return Ok(short);
	}

	let short = self
		.shortids
		.get_state_key(event_type.to_string().as_str(), state_key)
		.map_err(|e| short_error("state key lookup", e))?
		.ok_or_else(|| not_found("short state key"))?;
	self.cache_state_key(cached_key, short);
	Ok(short)
}

#[implement(Service)]
pub fn get_eventid_from_short<Id>(
	&self,
	shorteventid: ShortEventId,
) -> impl Future<Output = Result<Id>>
where
	Id: Deserialize + Sized + ToOwned,
	<Id as ToOwned>::Owned: Borrow<EventId>,
{
	std::future::ready(self.get_eventid_from_short_blocking(shorteventid))
}

#[implement(Service)]
pub fn get_eventid_from_short_blocking<Id>(&self, shorteventid: ShortEventId) -> Result<Id>
where
	Id: Deserialize + Sized + ToOwned,
	<Id as ToOwned>::Owned: Borrow<EventId>,
{
	if let Some(cached) = self.shorteventid_eventid_cache.get(&shorteventid) {
		let s = slipstream::codec::to_string(&cached);
		return slipstream::codec::from_str::<Id>(&s)
			.map_err(|e| err!(Database("Failed to deserialize EventId from cache: {e:?}")));
	}

	let bytes = self
		.shortids
		.get_event_id(shorteventid)
		.map_err(|e| short_error("event id lookup", e))?
		.ok_or_else(|| not_found("event id for short"))?;
	let res = Self::parse_event_id::<Id>(shorteventid, &bytes)?;

	self.cache_event_reverse(&res, shorteventid);
	Ok(res)
}

/// Resolve an event ID known only by its numeric legacy short ID, or `None`
/// when no mapping exists. Storage failures propagate.
#[implement(Service)]
pub(crate) fn get_eventid_from_short_if_present(
	&self,
	shorteventid: ShortEventId,
) -> Result<Option<OwnedEventId>> {
	if let Some(cached) = self.shorteventid_eventid_cache.get(&shorteventid) {
		return Ok(Some(cached));
	}

	let Some(bytes) = self
		.shortids
		.get_event_id(shorteventid)
		.map_err(|e| short_error("event id lookup", e))?
	else {
		return Ok(None);
	};
	let res = Self::parse_event_id::<OwnedEventId>(shorteventid, &bytes)?;
	self.cache_event_reverse(&res, shorteventid);
	Ok(Some(res))
}

#[implement(Service)]
pub fn multi_get_eventid_from_short<'a, Id, S>(
	&'a self,
	shorteventid: S,
) -> impl Stream<Item = Result<Id>> + Send + 'a
where
	S: Stream<Item = ShortEventId> + Send + 'a,
	Id: Deserialize + Sized + ToOwned + Send + 'a,
	<Id as ToOwned>::Owned: Borrow<EventId>,
{
	shorteventid
		.ready_chunks(256)
		.map(move |chunk| {
			let results: Vec<Result<Id>> = chunk
				.into_iter()
				.map(|short| {
					if let Some(cached) = self.shorteventid_eventid_cache.get(&short) {
						return slipstream::codec::from_str::<Id>(&slipstream::codec::to_string(
							&cached,
						))
						.map_err(|e| {
							err!(Database("Failed to deserialize EventId from cache: {e:?}"))
						});
					}

					let bytes = self
						.shortids
						.get_event_id(short)
						.map_err(|e| short_error("event id lookup", e))?
						.ok_or_else(|| not_found("event id for short"))?;
					let val = Self::parse_event_id::<Id>(short, &bytes)?;
					self.cache_event_reverse(&val, short);
					Ok(val)
				})
				.collect();

			stream::iter(results)
		})
		.flatten()
}

#[implement(Service)]
pub fn get_statekey_from_short(
	&self,
	shortstatekey: ShortStateKey,
) -> impl Future<Output = Result<(StateEventType, StateKey)>> {
	std::future::ready(self.get_statekey_from_short_blocking(shortstatekey))
}

#[implement(Service)]
pub fn get_statekey_from_short_blocking(
	&self,
	shortstatekey: ShortStateKey,
) -> Result<(StateEventType, StateKey)> {
	if let Some(cached) = self.shortstatekey_statekey_cache.get(&shortstatekey) {
		return Ok(cached);
	}

	let (event_type, state_key) = self
		.shortids
		.get_state_key_from_short(shortstatekey)
		.map_err(|e| short_error("state key lookup", e))?
		.ok_or_else(|| {
			err!(Database(
				"Failed to find (StateEventType, state_key) from short {shortstatekey:?}"
			))
		})?;
	let res = (StateEventType::from(event_type.as_str()), StateKey::from(state_key));
	self.shortstatekey_statekey_cache
		.insert(shortstatekey, res.clone());
	Ok(res)
}

/// Resolve a state key known only by its numeric legacy short ID, or `None`
/// when no mapping exists. Storage failures propagate.
#[implement(Service)]
pub(crate) fn get_statekey_from_short_if_present(
	&self,
	shortstatekey: ShortStateKey,
) -> Result<Option<(StateEventType, StateKey)>> {
	if let Some(cached) = self.shortstatekey_statekey_cache.get(&shortstatekey) {
		return Ok(Some(cached));
	}

	let Some((event_type, state_key)) = self
		.shortids
		.get_state_key_from_short(shortstatekey)
		.map_err(|e| short_error("state key lookup", e))?
	else {
		return Ok(None);
	};
	let res = (StateEventType::from(event_type.as_str()), StateKey::from(state_key));
	self.shortstatekey_statekey_cache
		.insert(shortstatekey, res.clone());
	Ok(Some(res))
}

#[implement(Service)]
pub fn multi_get_statekey_from_short<'a, S>(
	&'a self,
	shortstatekey: S,
) -> impl Stream<Item = Result<(StateEventType, StateKey)>> + Send + 'a
where
	S: Stream<Item = ShortStateKey> + Send + 'a,
{
	shortstatekey
		.ready_chunks(256)
		.map(move |chunk| {
			let results: Vec<Result<(StateEventType, StateKey)>> = chunk
				.into_iter()
				.map(|short| {
					if let Some(cached) = self.shortstatekey_statekey_cache.get(&short) {
						return Ok(cached);
					}

					let (event_type, state_key) = self
						.shortids
						.get_state_key_from_short(short)
						.map_err(|e| short_error("state key lookup", e))?
						.ok_or_else(|| {
							err!(Database(
								"Failed to find (StateEventType, state_key) from short {short:?}"
							))
						})?;
					let res =
						(StateEventType::from(event_type.as_str()), StateKey::from(state_key));
					self.shortstatekey_statekey_cache.insert(short, res.clone());
					Ok(res)
				})
				.collect();

			stream::iter(results)
		})
		.flatten()
}

/// Resolve a room short ID, importing a legacy mapping when needed and
/// restoring a missing compatibility mirror.
///
/// Legacy read or decoding failures count as a miss and yield `NotFound` when
/// mtxdb has no mapping. mtxdb lookup and migration errors return database errors.
#[implement(Service)]
pub async fn get_shortroomid(&self, room_id: &RoomId) -> Result<ShortRoomId> {
	if let Some(short) = self
		.shortids
		.get_room(room_id.as_bytes())
		.map_err(|e| short_error("room lookup", e))?
	{
		if self
			.db
			.legacy_roomid_shortroomid
			.get(room_id)
			.await
			.is_err()
		{
			self.mirror_room_shortid(room_id, short);
		}
		return Ok(short);
	}
	let legacy = self
		.db
		.legacy_roomid_shortroomid
		.get(room_id)
		.await
		.ok()
		.and_then(|v| v.deserialized().ok());
	let Some(legacy) = legacy else {
		return Err(not_found("short room id"));
	};
	let short = self
		.shortids
		.allocate_room(room_id.as_bytes(), Some(legacy))
		.map_err(|e| short_error("room migration", e))?;
	self.mirror_room_shortid(room_id, short);
	Ok(short)
}

/// Resolve a room short ID without allocating, migrating, or writing its
/// legacy compatibility mirror.
#[implement(Service)]
pub async fn get_shortroomid_read_only(&self, room_id: &RoomId) -> Result<ShortRoomId> {
	if let Some(short) = self
		.shortids
		.get_room(room_id.as_bytes())
		.map_err(|e| short_error("room lookup", e))?
	{
		return Ok(short);
	}
	let legacy = self
		.db
		.legacy_roomid_shortroomid
		.get(room_id)
		.await
		.ok()
		.and_then(|v| v.deserialized().ok());
	match legacy {
		| Some(short) if short != 0 => Ok(short),
		| _ => Err(not_found("short room id")),
	}
}

/// Resolve or allocate a room short ID and update its legacy mirror.
/// A readable legacy mapping is preserved when mtxdb has none. Legacy read or
/// decoding failures are ignored.
///
/// # Panics
///
/// Panics if mtxdb cannot resolve or allocate the mapping.
#[implement(Service)]
pub async fn get_or_create_shortroomid(&self, room_id: &RoomId) -> ShortRoomId {
	let legacy = self
		.db
		.legacy_roomid_shortroomid
		.get(room_id)
		.await
		.ok()
		.and_then(|v| v.deserialized().ok());
	let short = self
		.shortids
		.allocate_room(room_id.as_bytes(), legacy)
		.expect("mtxdb short room id allocation");
	self.mirror_room_shortid(room_id, short);
	short
}

/// Remove the mtxdb room mapping and then its legacy compatibility mirror.
/// Returns a database error if the mtxdb removal fails.
#[implement(Service)]
pub fn remove_shortroomid(&self, room_id: &RoomId) -> Result {
	self.shortids
		.remove_room(room_id.as_bytes())
		.map_err(|error| short_error("room removal", error))?;
	self.db.legacy_roomid_shortroomid.remove(room_id);
	Ok(())
}

/// Yield distinct room IDs from mtxdb and the legacy compatibility map.
/// Invalid mtxdb room IDs and legacy read errors are skipped. If the mtxdb
/// scan fails, only legacy rooms are yielded.
#[implement(Service)]
pub fn iter_room_ids(&self) -> impl Stream<Item = OwnedRoomId> + Send + '_ {
	let ids = self.shortids.room_ids().unwrap_or_else(|error| {
		conduwuit::warn!(?error, "Failed to scan mtxdb room short IDs");
		Vec::new()
	});
	let current = stream::iter(ids.into_iter().filter_map(|bytes| {
		let text = String::from_utf8(bytes).ok()?;
		OwnedRoomId::parse(text).ok()
	}));
	let legacy = self.db.legacy_roomid_shortroomid.keys().ignore_err();
	let mut seen = std::collections::HashSet::new();
	current
		.chain(legacy)
		.filter(move |room_id| std::future::ready(seen.insert((*room_id).clone())))
}

/// Synchronously resolve or allocate a room short ID and update its legacy
/// mirror. A readable legacy mapping is preserved when mtxdb has none; legacy
/// read or decoding failures are ignored.
///
/// # Panics
///
/// Panics if mtxdb cannot resolve or allocate the mapping.
#[implement(Service)]
#[must_use]
pub fn get_or_create_shortroomid_blocking(&self, room_id: &RoomId) -> ShortRoomId {
	let legacy = self
		.db
		.legacy_roomid_shortroomid
		.get_blocking(room_id.as_bytes())
		.ok()
		.and_then(|v| v.deserialized().ok());
	let short = self
		.shortids
		.allocate_room(room_id.as_bytes(), legacy)
		.expect("mtxdb short room id allocation");
	self.mirror_room_shortid(room_id, short);
	short
}

#[implement(Service)]
pub async fn multi_get_state_from_short<'a, S>(
	&'a self,
	short_state: S,
) -> impl Stream<Item = Result<((StateEventType, StateKey), OwnedEventId)>> + Send + 'a
where
	S: Stream<Item = (ShortStateKey, ShortEventId)> + Send + 'a,
{
	let (short_state_keys, short_event_ids): pair_of!(Vec<_>) = short_state.unzip().await;

	StreamExt::zip(
		self.multi_get_statekey_from_short(stream::iter(short_state_keys)),
		self.multi_get_eventid_from_short(stream::iter(short_event_ids)),
	)
	.ready_filter_map(|state_event| match state_event {
		| (Ok(state_key), Ok(event_id)) => Some(Ok((state_key, event_id))),
		| (Err(e), _) | (_, Err(e)) => Some(Err(e)),
	})
}

/// Resolve the room version from cache or mtxdb, falling back to imported
/// collection metadata and then the legacy map. Fallback values are persisted
/// in mtxdb and cached.
///
/// Unparsable version strings in mtxdb are skipped. Storage, legacy decoding,
/// and fallback persistence errors propagate.
#[implement(Service)]
pub async fn get_room_version(&self, room_id: &RoomId) -> Result<RoomVersionId> {
	if let Some(version) = self.roomid_roomversion_cache.get(&room_id.to_owned()) {
		return Ok(version);
	}

	if let Some(version) =
		conduwuit_mtxdb::room_metadata::get_room_version(&self.db.mtxdb, room_id.as_bytes())
			.map_err(|error| err!(Database("mtxdb room-version lookup failed: {error}")))?
			.and_then(|version| RoomVersionId::from_str(&version).ok())
	{
		self.roomid_roomversion_cache
			.insert(room_id.to_owned(), version.clone());
		return Ok(version);
	}

	if let Some(version) = conduwuit_mtxdb::room_metadata::room_version_from_collection(
		&self.db.mtxdb,
		room_id.as_bytes(),
	)
	.map_err(|error| err!(Database("mtxdb room-version metadata lookup failed: {error}")))?
	.and_then(|version| RoomVersionId::from_str(&version).ok())
	{
		self.set_room_version(room_id, &version)?;
		self.roomid_roomversion_cache
			.insert(room_id.to_owned(), version.clone());
		return Ok(version);
	}

	let version: RoomVersionId = self
		.db
		.roomid_roomversion
		.get(room_id)
		.await
		.deserialized()?;
	self.set_room_version(room_id, &version)?;
	self.roomid_roomversion_cache
		.insert(room_id.to_owned(), version.clone());
	Ok(version)
}

/// Resolve the room version without persisting fallback values into mtxdb or
/// the legacy map. Only the in-memory cache may be populated.
#[implement(Service)]
pub async fn get_room_version_read_only(&self, room_id: &RoomId) -> Result<RoomVersionId> {
	if let Some(version) = self.roomid_roomversion_cache.get(&room_id.to_owned()) {
		return Ok(version);
	}

	if let Some(version) =
		conduwuit_mtxdb::room_metadata::get_room_version(&self.db.mtxdb, room_id.as_bytes())
			.map_err(|error| err!(Database("mtxdb room-version lookup failed: {error}")))?
			.and_then(|version| RoomVersionId::from_str(&version).ok())
	{
		self.roomid_roomversion_cache
			.insert(room_id.to_owned(), version.clone());
		return Ok(version);
	}

	if let Some(version) = conduwuit_mtxdb::room_metadata::room_version_from_collection(
		&self.db.mtxdb,
		room_id.as_bytes(),
	)
	.map_err(|error| err!(Database("mtxdb room-version metadata lookup failed: {error}")))?
	.and_then(|version| RoomVersionId::from_str(&version).ok())
	{
		self.roomid_roomversion_cache
			.insert(room_id.to_owned(), version.clone());
		return Ok(version);
	}

	let version: RoomVersionId = self
		.db
		.roomid_roomversion
		.get(room_id)
		.await
		.deserialized()?;
	self.roomid_roomversion_cache
		.insert(room_id.to_owned(), version.clone());
	Ok(version)
}

/// Synchronously resolve the room version from cache or mtxdb, falling back to
/// imported collection metadata and then the legacy map. Fallback values are
/// not persisted into mtxdb or the legacy map; only the in-memory cache may be
/// populated.
#[implement(Service)]
pub fn get_room_version_blocking_read_only(&self, room_id: &RoomId) -> Result<RoomVersionId> {
	if let Some(version) = self.roomid_roomversion_cache.get(&room_id.to_owned()) {
		return Ok(version);
	}

	if let Some(version) =
		conduwuit_mtxdb::room_metadata::get_room_version(&self.db.mtxdb, room_id.as_bytes())
			.map_err(|error| err!(Database("mtxdb room-version lookup failed: {error}")))?
			.and_then(|version| RoomVersionId::from_str(&version).ok())
	{
		self.roomid_roomversion_cache
			.insert(room_id.to_owned(), version.clone());
		return Ok(version);
	}

	if let Some(version) = conduwuit_mtxdb::room_metadata::room_version_from_collection(
		&self.db.mtxdb,
		room_id.as_bytes(),
	)
	.map_err(|error| err!(Database("mtxdb room-version metadata lookup failed: {error}")))?
	.and_then(|version| RoomVersionId::from_str(&version).ok())
	{
		self.roomid_roomversion_cache
			.insert(room_id.to_owned(), version.clone());
		return Ok(version);
	}

	let version: RoomVersionId = self
		.db
		.roomid_roomversion
		.get_blocking(room_id)
		.deserialized()?;
	self.roomid_roomversion_cache
		.insert(room_id.to_owned(), version.clone());
	Ok(version)
}

/// Synchronously resolve the room version from cache or mtxdb, falling back to
/// imported collection metadata and then the legacy map. Fallback values are
/// persisted in mtxdb and cached.
///
/// Unparsable version strings in mtxdb are skipped. Storage and legacy decoding
/// errors propagate.
#[implement(Service)]
pub fn get_room_version_blocking(&self, room_id: &RoomId) -> Result<RoomVersionId> {
	if let Some(version) = self.roomid_roomversion_cache.get(&room_id.to_owned()) {
		return Ok(version);
	}

	if let Some(version) =
		conduwuit_mtxdb::room_metadata::get_room_version(&self.db.mtxdb, room_id.as_bytes())
			.map_err(|error| err!(Database("mtxdb room-version lookup failed: {error}")))?
			.and_then(|version| RoomVersionId::from_str(&version).ok())
	{
		self.roomid_roomversion_cache
			.insert(room_id.to_owned(), version.clone());
		return Ok(version);
	}

	if let Some(version) = conduwuit_mtxdb::room_metadata::room_version_from_collection(
		&self.db.mtxdb,
		room_id.as_bytes(),
	)
	.map_err(|error| err!(Database("mtxdb room-version metadata lookup failed: {error}")))?
	.and_then(|version| RoomVersionId::from_str(&version).ok())
	{
		self.set_room_version(room_id, &version)?;
		self.roomid_roomversion_cache
			.insert(room_id.to_owned(), version.clone());
		return Ok(version);
	}

	let version: RoomVersionId = self
		.db
		.roomid_roomversion
		.get_blocking(room_id)
		.deserialized()?;
	self.set_room_version(room_id, &version)?;
	self.roomid_roomversion_cache
		.insert(room_id.to_owned(), version.clone());
	Ok(version)
}

/// Persist the immutable room version in mtxdb, then update the legacy map
/// and cache. A conflicting version or mtxdb storage failure returns a database
/// error before the legacy map or cache is updated.
#[implement(Service)]

pub fn set_room_version(&self, room_id: &RoomId, version: &RoomVersionId) -> Result<()> {
	conduwuit_mtxdb::room_metadata::set_room_version(
		&self.db.mtxdb,
		room_id.as_bytes(),
		version.as_str(),
	)
	.map_err(|error| err!(Database("Failed to persist room version in mtxdb: {error}")))?;
	self.db.roomid_roomversion.insert(room_id, version);
	self.roomid_roomversion_cache
		.insert(room_id.to_owned(), version.clone());
	Ok(())
}

#[cfg(test)]
mod tests {
	use std::{collections::BTreeMap, path::PathBuf, sync::Arc};

	use conduwuit::{
		Server,
		config::Config,
		log::{Log, LogLevelReloadHandles, capture},
		matrix::StateKey,
	};
	use database::Database;
	use futures::stream::{self, StreamExt};
	use slipstream::{OwnedEventId, event_id, events::StateEventType};

	use super::*;
	use crate::Service as _;

	struct TempDbGuard {
		path: PathBuf,
	}

	impl Drop for TempDbGuard {
		fn drop(&mut self) { let _ = std::fs::remove_dir_all(&self.path); }
	}

	struct TestEnv {
		guard: TempDbGuard,
		server: Arc<Server>,
		db: Arc<Database>,
		mtxdb: Arc<conduwuit_mtxdb::store::MtxdbStore>,
		service_map: Arc<crate::service::Map>,
		globals: Arc<globals::Service>,
	}

	impl TestEnv {
		fn build_short(&self) -> Result<Arc<Service>> {
			Service::build(crate::Args {
				db: &self.db,
				mtxdb: &self.mtxdb,
				server: &self.server,
				service: &self.service_map,
			})
		}
	}

	async fn setup_test_env() -> TestEnv {
		static TEST_DB_COUNTER: std::sync::atomic::AtomicU64 =
			std::sync::atomic::AtomicU64::new(0);
		let count = TEST_DB_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
		let db_path = std::env::temp_dir().join(format!("conduwuit_test_db_{count}"));
		let _ = std::fs::remove_dir_all(&db_path); // ensure it's clean
		let guard = TempDbGuard { path: db_path.clone() };

		let config_raw = conduwuit::config::RawConfig::from_toml(&format!(
			r#"
				server_name = "test.conduwuit.local"
				database_path = "{}"
				"#,
			db_path.to_string_lossy().replace('\\', "/")
		))
		.expect("failed to parse test config");

		let config = Config::new(&config_raw).expect("failed to parse config");
		let runtime_handle = ();
		let server = Arc::new(Server::new(config, Some(&runtime_handle), Log {
			reload: LogLevelReloadHandles,
			capture: Arc::new(capture::State),
		}));

		let db = Database::open(&server).expect("failed to open database");
		let mtxdb_path = server.config.database_path.join("mtxdb-test");
		let mtxdb = Arc::new(
			conduwuit_mtxdb::store::MtxdbStore::open(mtxdb_path).expect("failed to open mtxdb"),
		);
		let service_map = Arc::new(conduwuit::SyncRwLock::new(BTreeMap::new()));

		let globals = globals::Service::build(crate::Args {
			db: &db,
			mtxdb: &mtxdb,
			server: &server,
			service: &service_map,
		})
		.expect("failed to build globals service");

		let globals_dyn: Arc<dyn crate::Service> = globals.clone();
		let globals_any: Arc<dyn std::any::Any + Send + Sync> = globals.clone();
		service_map.write().insert(
			"globals".to_owned(),
			(Arc::downgrade(&globals_dyn), Arc::downgrade(&globals_any)),
		);

		TestEnv {
			guard,
			server,
			db,
			mtxdb,
			service_map,
			globals,
		}
	}

	async fn setup_test_service()
	-> (TempDbGuard, Arc<globals::Service>, Arc<Service>, Arc<crate::service::Map>) {
		let env = setup_test_env().await;
		let short_service = env.build_short().expect("failed to build short service");
		(env.guard, env.globals, short_service, env.service_map)
	}

	#[conduwuit_macros::async_test]
	async fn test_shorteventid_caching() {
		let _serial = crate::DB_TEST_MUTEX.lock().await;
		let (_guard, _globals, service, _map) = setup_test_service().await;
		let event_id = event_id!("$abc:test.conduwuit.local");

		// Initial lookup should result in cache miss and query DB (or allocate new
		// since not in DB) Since it doesn't exist in DB, get_shorteventid returns
		// Err, but get_or_create resolves/creates it
		let short_id1 = service.get_or_create_shorteventid(&event_id).await;

		// Cache should now contain the mappings
		assert_eq!(service.eventid_shorteventid_cache.get(&event_id), Some(short_id1));
		assert_eq!(service.shorteventid_eventid_cache.get(&short_id1), Some(event_id.clone()));

		// Clear cache and retrieve via get_shorteventid to verify DB storage
		service.eventid_shorteventid_cache.invalidate_all();
		service.shorteventid_eventid_cache.invalidate_all();
		service.eventid_shorteventid_cache.run_pending_tasks();
		service.shorteventid_eventid_cache.run_pending_tasks();
		assert_eq!(service.eventid_shorteventid_cache.get(&event_id), None);

		let short_id2 = service.get_shorteventid(&event_id).await.unwrap();
		assert_eq!(short_id1, short_id2);

		// Cache should be repopulated after DB hit
		assert_eq!(service.eventid_shorteventid_cache.get(&event_id), Some(short_id1));

		// Test retrieve event_id from short_id
		let retrieved: OwnedEventId = service.get_eventid_from_short(short_id1).await.unwrap();
		assert_eq!(retrieved, event_id);
	}

	#[conduwuit_macros::async_test]
	async fn test_shortstatekey_caching() {
		let _serial = crate::DB_TEST_MUTEX.lock().await;
		let (_guard, _globals, service, _map) = setup_test_service().await;
		let event_type = StateEventType::RoomName;
		let state_key = "";

		// Initial get should fail
		service
			.get_shortstatekey(&event_type, state_key)
			.await
			.unwrap_err();

		// Create/get state key
		let short_key1 = service
			.get_or_create_shortstatekey(&event_type, state_key)
			.await;

		// Cache should contain mappings
		let cache_key = (event_type.clone(), StateKey::from(state_key));
		assert_eq!(service.statekey_shortstatekey_cache.get(&cache_key), Some(short_key1));
		assert_eq!(
			service.shortstatekey_statekey_cache.get(&short_key1),
			Some(cache_key.clone())
		);

		// Invalidate and check DB persistence
		service.statekey_shortstatekey_cache.invalidate_all();
		service.shortstatekey_statekey_cache.invalidate_all();
		service.statekey_shortstatekey_cache.run_pending_tasks();
		service.shortstatekey_statekey_cache.run_pending_tasks();

		let short_key2 = service
			.get_shortstatekey(&event_type, state_key)
			.await
			.unwrap();
		assert_eq!(short_key1, short_key2);

		// Cache should be repopulated
		assert_eq!(service.statekey_shortstatekey_cache.get(&cache_key), Some(short_key1));

		// Retrieve original key from short state key
		let (ret_type, ret_key) = service.get_statekey_from_short(short_key1).await.unwrap();
		assert_eq!(ret_type, event_type);
		assert_eq!(ret_key.as_str(), state_key);
	}

	fn put_legacy_state_key(
		forward: &Map,
		reverse: &Map,
		short: u64,
		event_type: &str,
		state_key: &str,
		write_reverse: bool,
	) {
		let encoded = database::serialize_val((
			StateEventType::from(event_type),
			StateKey::from(state_key),
		))
		.expect("serialize legacy state key");
		if write_reverse {
			reverse.insert(short.to_be_bytes().as_slice(), encoded.as_slice());
		}
		let mut key = event_type.as_bytes().to_vec();
		key.push(0xFF);
		key.extend_from_slice(state_key.as_bytes());
		forward.insert(&key, short.to_be_bytes());
	}

	#[conduwuit_macros::async_test]
	async fn startup_import_preserves_legacy_short_ids() {
		let _serial = crate::DB_TEST_MUTEX.lock().await;
		let env = setup_test_env().await;
		let legacy_a = event_id!("$legacy-a:test.conduwuit.local");
		let legacy_b = event_id!("$legacy-b:test.conduwuit.local");
		let events = env.db.deprecated("eventid_shorteventid").unwrap();
		events.insert(legacy_a.as_bytes(), 10_u64.to_be_bytes());
		events.insert(legacy_b.as_bytes(), 20_u64.to_be_bytes());
		let reverse_events = env.db.deprecated("shorteventid_eventid").unwrap();
		for (short, event) in [(9_u64, &legacy_a), (10, &legacy_a), (20, &legacy_b)] {
			reverse_events.insert(short.to_be_bytes().as_slice(), event.as_bytes());
		}

		let forward = env.db.deprecated("statekey_shortstatekey").unwrap();
		let reverse = env.db.deprecated("shortstatekey_statekey").unwrap();
		put_legacy_state_key(forward, reverse, 15, "m.room.name", "", true);
		put_legacy_state_key(
			forward,
			reverse,
			25,
			"m.room.member",
			"@alice:test.conduwuit.local",
			true,
		);
		// Only the forward row survives if the legacy writer stopped between
		// writing its two directions.
		put_legacy_state_key(forward, reverse, 30, "m.room.topic", "", false);
		// Two allocations at the same time gave one state key two short IDs.
		put_legacy_state_key(forward, reverse, 24, "m.room.name", "", true);
		put_legacy_state_key(forward, reverse, 15, "m.room.name", "", true);

		let service = env.build_short().expect("import legacy short ids");
		assert!(service.shortids.legacy_import_complete().unwrap());
		assert_eq!(service.shortids.last_allocated(), 30);
		for map in [
			"eventid_shorteventid",
			"shorteventid_eventid",
			"shortstatekey_statekey",
			"statekey_shortstatekey",
		] {
			assert!(
				env.db
					.deprecated(map)
					.unwrap()
					.raw_entries()
					.unwrap()
					.is_empty(),
				"{map} was not cleared"
			);
		}

		assert_eq!(service.get_shorteventid(&legacy_a).await.unwrap(), 10);
		assert_eq!(service.get_shorteventid(&legacy_b).await.unwrap(), 20);
		let got_a: OwnedEventId = service.get_eventid_from_short(10).await.unwrap();
		let got_b: OwnedEventId = service.get_eventid_from_short(20).await.unwrap();
		assert_eq!(got_a, legacy_a);
		// An additional ID resolves, and is not used for anything new.
		service.eventid_shorteventid_cache.invalidate_all();
		let resolved: OwnedEventId = service.get_eventid_from_short(9).await.unwrap();
		assert_eq!(resolved, legacy_a);
		assert_eq!(service.get_or_create_shorteventid(&legacy_a).await, 10);
		assert_eq!(got_b, legacy_b);

		assert_eq!(
			service
				.get_shortstatekey(&StateEventType::RoomName, "")
				.await
				.unwrap(),
			15
		);
		let (kind, key) = service.get_statekey_from_short(15).await.unwrap();
		assert_eq!(kind, StateEventType::RoomName);
		assert_eq!(key.as_str(), "");
		// The additional ID resolves, and is not used for anything new.
		service.statekey_shortstatekey_cache.invalidate_all();
		let resolved = service.get_statekey_from_short(24).await.unwrap();
		assert_eq!(resolved, (kind, key));
		let in_use = service
			.get_or_create_shortstatekey(&StateEventType::RoomName, "")
			.await;
		assert_eq!(in_use, 15);
		assert_eq!(
			service
				.get_shortstatekey(&StateEventType::RoomMember, "@alice:test.conduwuit.local",)
				.await
				.unwrap(),
			25
		);
		let (kind, key) = service.get_statekey_from_short(25).await.unwrap();
		assert_eq!(kind, StateEventType::RoomMember);
		assert_eq!(key.as_str(), "@alice:test.conduwuit.local");
		assert_eq!(
			service
				.get_shortstatekey(&StateEventType::RoomTopic, "")
				.await
				.unwrap(),
			30
		);
		let (kind, key) = service.get_statekey_from_short(30).await.unwrap();
		assert_eq!(kind, StateEventType::RoomTopic);
		assert_eq!(key.as_str(), "");

		let fresh_event = event_id!("$fresh:test.conduwuit.local");
		let fresh_short = service.get_or_create_shorteventid(&fresh_event).await;
		assert_eq!(fresh_short, 31);
		let fresh_key = service
			.get_or_create_shortstatekey(&StateEventType::RoomAvatar, "")
			.await;
		assert_eq!(fresh_key, 32);
		assert_eq!(service.shortids.last_allocated(), 32);
		assert_eq!(
			service
				.get_eventid_from_short::<OwnedEventId>(10)
				.await
				.unwrap(),
			legacy_a
		);
	}

	#[conduwuit_macros::async_test]
	async fn startup_import_rejects_legacy_short_id_conflicts() {
		let _serial = crate::DB_TEST_MUTEX.lock().await;
		for case in [
			"event reassigned",
			"event short reused",
			"duplicate legacy event short",
			"state key reassigned",
			"duplicate legacy state short",
		] {
			let env = setup_test_env().await;
			let legacy = event_id!("$legacy:test.conduwuit.local");
			match case {
				| "event reassigned" => {
					let adapter = ShortIdAdapter::new(env.mtxdb.clone()).unwrap();
					assert_eq!(adapter.allocate_events(&[legacy.as_bytes()]).unwrap(), vec![1]);
					env.db
						.deprecated("eventid_shorteventid")
						.unwrap()
						.insert(legacy.as_bytes(), 10_u64.to_be_bytes());
				},
				| "event short reused" => {
					let other = event_id!("$other:test.conduwuit.local");
					let adapter = ShortIdAdapter::new(env.mtxdb.clone()).unwrap();
					assert_eq!(adapter.allocate_events(&[other.as_bytes()]).unwrap(), vec![1]);
					env.db
						.deprecated("eventid_shorteventid")
						.unwrap()
						.insert(legacy.as_bytes(), 1_u64.to_be_bytes());
				},
				| "duplicate legacy event short" => {
					let other = event_id!("$other:test.conduwuit.local");
					let events = env.db.deprecated("eventid_shorteventid").unwrap();
					events.insert(legacy.as_bytes(), 10_u64.to_be_bytes());
					events.insert(other.as_bytes(), 10_u64.to_be_bytes());
				},
				| "state key reassigned" => {
					let adapter = ShortIdAdapter::new(env.mtxdb.clone()).unwrap();
					assert_eq!(adapter.allocate_state_key("m.room.name", "").unwrap(), 1);
					let forward = env.db.deprecated("statekey_shortstatekey").unwrap();
					let reverse = env.db.deprecated("shortstatekey_statekey").unwrap();
					put_legacy_state_key(forward, reverse, 10, "m.room.name", "", true);
				},
				| "duplicate legacy state short" => {
					let forward = env.db.deprecated("statekey_shortstatekey").unwrap();
					let reverse = env.db.deprecated("shortstatekey_statekey").unwrap();
					put_legacy_state_key(forward, reverse, 10, "m.room.name", "", false);
					put_legacy_state_key(forward, reverse, 10, "m.room.topic", "", false);
				},
				| _ => unreachable!(),
			}

			let error = env
				.build_short()
				.err()
				.unwrap_or_else(|| panic!("{case} was not rejected"))
				.to_string();
			assert!(error.contains("legacy"), "{case}: {error}");
			let adapter = ShortIdAdapter::new(env.mtxdb.clone()).unwrap();
			assert!(!adapter.legacy_import_complete().unwrap(), "{case}");
			match case {
				| "event reassigned" => {
					assert_eq!(adapter.get_event(legacy.as_bytes()).unwrap(), Some(1));
					assert_eq!(adapter.get_event_id(10).unwrap(), None);
				},
				| "event short reused" => {
					assert_eq!(
						adapter.get_event_id(1).unwrap().as_deref(),
						Some(b"$other:test.conduwuit.local".as_slice())
					);
					assert_eq!(adapter.get_event(legacy.as_bytes()).unwrap(), None);
				},
				| "duplicate legacy event short" => {
					assert_eq!(adapter.get_event(legacy.as_bytes()).unwrap(), None);
					assert_eq!(adapter.get_event(b"$other:test.conduwuit.local").unwrap(), None);
				},
				| "state key reassigned" => {
					assert_eq!(adapter.get_state_key("m.room.name", "").unwrap(), Some(1));
					assert_eq!(adapter.get_state_key_from_short(10).unwrap(), None);
				},
				| "duplicate legacy state short" => {
					assert_eq!(adapter.get_state_key("m.room.name", "").unwrap(), None);
					assert_eq!(adapter.get_state_key("m.room.topic", "").unwrap(), None);
				},
				| _ => unreachable!(),
			}
		}
	}

	#[conduwuit_macros::async_test]
	async fn test_multi_lookups() {
		let _serial = crate::DB_TEST_MUTEX.lock().await;
		let (_guard, _globals, service, _map) = setup_test_service().await;

		let event1 = event_id!("$event1:test.conduwuit.local");
		let event2 = event_id!("$event2:test.conduwuit.local");

		// Multi create/get
		let stream = service.multi_get_or_create_shorteventid(vec![&event1, &event2].into_iter());
		let mut stream = std::pin::pin!(stream);
		let short1 = stream.next().await.unwrap();
		let short2 = stream.next().await.unwrap();
		assert!(stream.next().await.is_none());

		// Check caches
		assert_eq!(service.eventid_shorteventid_cache.get(&event1.clone()), Some(short1));
		assert_eq!(service.eventid_shorteventid_cache.get(&event2.clone()), Some(short2));

		// Retrieve batch from short ids
		let short_stream = stream::iter(vec![short1, short2]);
		let event_stream = service.multi_get_eventid_from_short::<OwnedEventId, _>(short_stream);
		let mut event_stream = std::pin::pin!(event_stream);
		assert_eq!(event_stream.next().await.unwrap().unwrap(), event1.clone());
		assert_eq!(event_stream.next().await.unwrap().unwrap(), event2.clone());
		assert!(event_stream.next().await.is_none());

		// Test state keys batch lookup
		let type1 = StateEventType::RoomTopic;
		let type2 = StateEventType::RoomAvatar;
		let sk1 = service.get_or_create_shortstatekey(&type1, "key1").await;
		let sk2 = service.get_or_create_shortstatekey(&type2, "key2").await;

		let statekey_stream = stream::iter(vec![sk1, sk2]);
		let state_result_stream = service.multi_get_statekey_from_short(statekey_stream);
		let mut state_result_stream = std::pin::pin!(state_result_stream);
		let res1 = state_result_stream.next().await.unwrap().unwrap();
		let res2 = state_result_stream.next().await.unwrap().unwrap();

		assert_eq!(res1.0, type1);
		assert_eq!(res1.1.as_str(), "key1");
		assert_eq!(res2.0, type2);
		assert_eq!(res2.1.as_str(), "key2");
		assert!(state_result_stream.next().await.is_none());
	}
}
