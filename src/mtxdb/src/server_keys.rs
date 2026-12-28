//! Domain adapter for federation signing-key records.
//!
//! The authoritative layout is mtxdb's native one: one collection per origin,
//! one record per key id. Each record carries its tier, validity window,
//! digest binding and observation timestamps, and [`ServerKeysAdapter::update`]
//! applies mtxdb's MSC4499 binding rules. The origin's verbatim Notary payload
//! is stored beside the per-origin collections. The shared-collection methods
//! remain for reading databases written before the native layout.

use std::{collections::BTreeSet, sync::Arc};

use mtxdb::server_keys as native;
pub use mtxdb::server_keys::{
	KeyIssue, KeyIssueKind, KeyLimits, KeyMerge, KeySighting, KeyTier, KeyUpdate, ObservedKey,
	PinEvidence, PinnedKey, ServerKey, key_digest,
};

use crate::keys::{derive_id, legacy_server_key_record_id, server_key_record_id};

const ORIGIN_INDEX_DOMAIN: &[u8] = b"server-key-origins-v1";
const ORIGIN_INDEX_NODE_DOMAIN: &[u8] = b"server-key-origin-index-v1";

fn origin_index_collection() -> [u8; 16] { derive_id(ORIGIN_INDEX_DOMAIN, b"index") }

fn origin_index_node(origin: &[u8]) -> [u8; 16] { derive_id(ORIGIN_INDEX_NODE_DOMAIN, origin) }

/// Logical class of a server's signing-key payload.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyRecordKind {
	Historical,
	Provisional,
	Corroborated,
	Notary,
}

impl KeyRecordKind {
	const ALL: [Self; 4] =
		[Self::Historical, Self::Provisional, Self::Corroborated, Self::Notary];

	/// The kind tag written into export records.
	#[must_use]
	pub const fn as_str(self) -> &'static str {
		match self {
			| Self::Historical => "historical",
			| Self::Provisional => "provisional",
			| Self::Corroborated => "corroborated",
			| Self::Notary => "notary",
		}
	}
}
use mtxdb::{
	ShardType,
	interop::{decode_server_key, encode_server_key, server_keys_collection_id},
};

use crate::{StorageError, store::MtxdbStore};

/// A key record's kind, origin bytes, and serialized payload.
pub type KeyRecord = (KeyRecordKind, Vec<u8>, Vec<u8>);

#[derive(Clone)]
pub struct ServerKeysAdapter {
	store: Arc<MtxdbStore>,
}

impl ServerKeysAdapter {
	#[must_use]
	pub fn new(store: Arc<MtxdbStore>) -> Self { Self { store } }

	/// Whether any signing-key record exists, for startup's incomplete-import
	/// check.
	pub fn has_any_records(&self) -> Result<bool, StorageError> {
		self.store
			.has_records(ShardType::ServerInfo, &server_keys_collection_id())
	}

	/// The record's payload. The origin is stored beside it, because the record
	/// id is only 128 bits; a record for a different origin is a miss.
	pub fn get(
		&self,
		kind: KeyRecordKind,
		origin: &[u8],
	) -> Result<Option<Vec<u8>>, StorageError> {
		let node = server_key_record_id(kind, origin);
		let legacy_node = legacy_server_key_record_id(kind, origin);
		let collection = server_keys_collection_id();
		let bytes = match self.store.get(ShardType::ServerInfo, &collection, node)? {
			| Some(bytes) => Some(bytes),
			| None if legacy_node != node =>
				self.store
					.get(ShardType::ServerInfo, &collection, legacy_node)?,
			| None => None,
		};
		bytes.map_or(Ok(None), |bytes| {
			let (stored_origin, payload) = decode_server_key(&bytes)?;
			Ok((stored_origin == origin).then(|| payload.to_vec()))
		})
	}

	/// All live key records, with their original origins recovered from the
	/// collision-checking envelope. Used by the export path after cutover.
	pub fn scan(&self) -> Result<Vec<KeyRecord>, StorageError> {
		let collection = server_keys_collection_id();
		let records = self.store.scan(ShardType::ServerInfo, &collection)?;
		let mut out = Vec::with_capacity(records.len());
		for (node, bytes) in records {
			let (origin, payload) = decode_server_key(&bytes)?;
			let kind = KeyRecordKind::ALL.into_iter().find(|kind| {
				server_key_record_id(*kind, origin) == node
					|| legacy_server_key_record_id(*kind, origin) == node
			});
			let Some(kind) = kind else {
				return Err(StorageError::Corrupt(
					"signing-key record id does not match origin".to_owned(),
				));
			};
			out.push((kind, origin.to_vec(), payload.to_vec()));
		}
		Ok(out)
	}

	/// Stage the record in `tx`, so key updates commit atomically with each
	/// other. The payload must not be empty: mtxdb treats an empty value as a
	/// removal.
	pub fn put(
		&self,
		tx: &crate::store::MtxdbTransaction<'_>,
		kind: KeyRecordKind,
		origin: &[u8],
		payload: &[u8],
	) -> Result<(), StorageError> {
		if payload.is_empty() {
			return Err(StorageError::Corrupt("empty signing-key payload".to_owned()));
		}
		let node = server_key_record_id(kind, origin);
		let collection = server_keys_collection_id();
		if let Some(existing) = self.store.get(ShardType::ServerInfo, &collection, node)? {
			if decode_server_key(&existing)?.0 != origin {
				return Err(StorageError::Corrupt("signing-key record id collision".to_owned()));
			}
		}
		tx.put(ShardType::ServerInfo, collection, node, &encode_server_key(origin, payload)?)
	}

	/// Stage deletion of one optional record.
	pub fn remove(
		&self,
		tx: &crate::store::MtxdbTransaction<'_>,
		kind: KeyRecordKind,
		origin: &[u8],
	) -> Result<(), StorageError> {
		let node = server_key_record_id(kind, origin);
		let collection = server_keys_collection_id();
		if let Some(existing) = self.store.get(ShardType::ServerInfo, &collection, node)? {
			if decode_server_key(&existing)?.0 != origin {
				return Err(StorageError::Corrupt("signing-key record id collision".to_owned()));
			}
		}
		tx.remove(ShardType::ServerInfo, collection, node)?;

		// `get` falls back to the pre-native record id, so a removal has to
		// clear that one too or the record would reappear.
		let legacy_node = legacy_server_key_record_id(kind, origin);
		if legacy_node != node {
			if let Some(existing) = tx
				.get_many(ShardType::ServerInfo, collection, &[legacy_node])?
				.into_iter()
				.next()
				.flatten()
			{
				if decode_server_key(&existing)?.0 == origin {
					tx.remove(ShardType::ServerInfo, collection, legacy_node)?;
				}
			}
		}
		Ok(())
	}

	/// Pin the exact key bodies an event depends on, and sync them to disk, so
	/// the caller may then record the event as accepted in another store.
	///
	/// `NotFound` means a body is neither pinned nor in a retained signed
	/// payload; nothing was pinned.
	pub fn pin_event_keys(
		&self,
		event_id: &[u8],
		keys: &[PinnedKey],
	) -> Result<(), StorageError> {
		native::pin_event_keys(self.store.database(), event_id, keys)?;
		self.store.sync(ShardType::ServerInfo)
	}

	/// Pin the exact key bodies an event depends on, proving a body that has no
	/// retained signed payload from one of the freshly fetched `evidence`
	/// responses, then sync.
	///
	/// The evidence is stored in the same transaction as the pin and is not
	/// subject to the signed-payload limit. `NotFound` means a body is in
	/// neither the retained history, the pending copies nor `evidence`; nothing
	/// was pinned.
	pub fn pin_event_keys_with_evidence(
		&self,
		event_id: &[u8],
		keys: &[PinnedKey],
		evidence: &[PinEvidence<'_>],
	) -> Result<(), StorageError> {
		native::pin_event_keys_with_evidence(self.store.database(), event_id, keys, evidence)?;
		self.store.sync(ShardType::ServerInfo)
	}

	/// Pin several events' key bodies, then sync once. Each event is written
	/// with the native per-event pin, so the batch only saves the disk sync.
	/// `NotFound` aborts before the sync so the caller can defer.
	pub fn pin_events(&self, events: &[(Vec<u8>, Vec<PinnedKey>)]) -> Result<(), StorageError> {
		for (event_id, keys) in events {
			native::pin_event_keys(self.store.database(), event_id, keys)?;
		}
		self.store.sync(ShardType::ServerInfo)
	}

	/// The bodies an event still pins.
	pub fn read_event_pins(&self, event_id: &[u8]) -> Result<Vec<PinnedKey>, StorageError> {
		native::read_event_pins(self.store.database().server_info(), event_id)
			.map(|pins| pins.into_iter().collect())
	}

	/// Drop the pins of an event that will not be accepted, and sync. A body
	/// stays pinned while another event references it.
	pub fn release_event_keys(&self, event_id: &[u8]) -> Result<(), StorageError> {
		native::release_event_keys(self.store.database(), event_id)?;
		self.store.sync(ShardType::ServerInfo)
	}

	/// Delete pending evidence older than `max_age_ms` for every origin, and
	/// return how many copies were removed. Not synced: a copy that reappears
	/// after a crash is still ignored by its age.
	pub fn prune_expired_pending(
		&self,
		now_ms: u64,
		max_age_ms: u64,
	) -> Result<usize, StorageError> {
		native::prune_expired_pending(self.store.database(), now_ms, max_age_ms)
	}

	/// One key of `origin` from mtxdb's native per-key layout.
	pub fn read_key(
		&self,
		origin: &[u8],
		key_id: &[u8],
	) -> Result<Option<ServerKey>, StorageError> {
		native::read_server_key(self.store.database().pool(ShardType::ServerInfo), origin, key_id)
	}

	/// Every key of `origin`, ordered by key id.
	pub fn read_keys(&self, origin: &[u8]) -> Result<Vec<ServerKey>, StorageError> {
		native::read_server_keys(self.store.database().pool(ShardType::ServerInfo), origin)
	}

	/// The verbatim Notary payload for `origin`.
	pub fn read_notary(&self, origin: &[u8]) -> Result<Option<Vec<u8>>, StorageError> {
		native::read_notary_payload(self.store.database().pool(ShardType::ServerInfo), origin)
	}

	/// Every distinct retained origin-signed payload, in stable record order.
	pub fn read_signed_payloads(&self, origin: &[u8]) -> Result<Vec<Vec<u8>>, StorageError> {
		native::read_signed_payloads(
			self.store.database().pool(ShardType::ServerInfo).as_ref(),
			origin,
		)
	}

	/// Read signed payloads with their atomically stored source and body data.
	pub fn read_signed_payload_records(
		&self,
		origin: &[u8],
	) -> Result<Vec<native::SignedPayloadRecord>, StorageError> {
		native::read_signed_payload_records(
			self.store.database().pool(ShardType::ServerInfo).as_ref(),
			origin,
		)
	}

	/// Unexpired declined responses kept as pending evidence for `origin`,
	/// oldest first. A response is written when the retained history refuses
	/// it, and moved into the history when a pin needs it.
	pub fn read_pending_payloads(
		&self,
		origin: &[u8],
		now_ms: u64,
		max_age_ms: u64,
	) -> Result<Vec<native::PendingPayload>, StorageError> {
		native::read_pending_payloads(
			self.store.database().pool(ShardType::ServerInfo).as_ref(),
			origin,
			now_ms,
			max_age_ms,
		)
	}

	/// Merge one observation batch through mtxdb's MSC4499 binding rules.
	///
	/// Key metadata and signed payload history commit atomically in mtxdb. The
	/// export origin index is updated afterward.
	pub fn update(&self, update: &KeyUpdate<'_>) -> Result<KeyMerge, StorageError> {
		let merged = native::update_server_keys(self.store.database(), update)?;
		self.record_origin(update.origin)?;
		// Key records and their signed payload must be durable before an
		// acceptance relies on them: the pin that follows reads this history.
		self.store.sync(ShardType::ServerInfo)?;
		Ok(merged)
	}

	/// Persist an origin in the index used by the export path, which cannot
	/// enumerate per-origin collections otherwise.
	fn record_origin(&self, origin: &[u8]) -> Result<(), StorageError> {
		let tx = self.store.begin_transaction();
		tx.put(
			ShardType::ServerInfo,
			origin_index_collection(),
			origin_index_node(origin),
			origin,
		)?;
		tx.commit()
	}

	/// Indexed origins and origins discovered from native key records, sorted
	/// by origin bytes without duplicates. Indexed origins may have no keys.
	///
	/// The index covers writes made through this adapter. Origins written by
	/// the mtxdb CLI importer, which only knows the native layout, are found by
	/// scanning the server-info pool for collections whose first record decodes
	/// as a key belonging to that same collection. Undecodable first records
	/// are skipped; storage scan errors propagate.
	pub fn origins(&self) -> Result<Vec<Vec<u8>>, StorageError> {
		let mut origins: BTreeSet<Vec<u8>> = self
			.store
			.scan(ShardType::ServerInfo, &origin_index_collection())?
			.into_iter()
			.map(|(_, origin)| origin)
			.collect();

		let pool = self.store.database().pool(ShardType::ServerInfo);
		for collection in pool.collection_ids() {
			let Some((_, bytes)) = self
				.store
				.first_record(ShardType::ServerInfo, &collection)?
			else {
				continue;
			};
			let Ok((origin, _)) = native::decode_server_key_record(&bytes) else {
				continue;
			};
			if native::origin_keys_collection_id(&origin) == collection {
				origins.insert(origin);
			}
		}

		Ok(origins.into_iter().collect())
	}

	/// Whether any native key record exists, for startup's incomplete-import
	/// check.
	pub fn has_any_native_records(&self) -> Result<bool, StorageError> {
		for origin in self.origins()? {
			if !self.read_keys(&origin)?.is_empty() {
				return Ok(true);
			}
		}
		Ok(false)
	}
}

#[cfg(test)]
mod tests {
	use std::{fs, sync::Arc};

	use super::*;

	#[test]
	fn shared_layout_preserves_existing_key_record_bytes() {
		let bytes = encode_server_key(b"a.example", b"payload").unwrap();
		let old_bytes = [
			1, 9, 0, 0, 0, b'a', b'.', b'e', b'x', b'a', b'm', b'p', b'l', b'e', b'p', b'a',
			b'y', b'l', b'o', b'a', b'd',
		];
		assert_eq!(bytes.as_slice(), old_bytes.as_slice());
		assert_eq!(
			decode_server_key(&old_bytes).unwrap(),
			(b"a.example".as_slice(), b"payload".as_slice())
		);
	}

	#[test]
	fn has_any_records_observes_only_committed_keys() {
		let path = std::env::temp_dir()
			.join(format!("conduwuit-mtxdb-server-keys-has-any-{}", std::process::id()));
		let _ = fs::remove_dir_all(&path);
		let store = Arc::new(MtxdbStore::open(&path).unwrap());
		let adapter = ServerKeysAdapter::new(store.clone());

		assert!(!adapter.has_any_records().unwrap());
		let tx = store.begin_transaction();
		adapter
			.put(&tx, KeyRecordKind::Historical, b"example.org", b"payload")
			.unwrap();
		assert!(!adapter.has_any_records().unwrap());
		tx.commit().unwrap();
		assert!(adapter.has_any_records().unwrap());
		fs::remove_dir_all(&path).unwrap();
	}

	#[test]
	fn records_are_independent_per_kind_and_origin_and_survive_restart() {
		let path = std::env::temp_dir()
			.join(format!("conduwuit-mtxdb-server-keys-{}", std::process::id()));
		let _ = fs::remove_dir_all(&path);

		let () = {
			let store = Arc::new(MtxdbStore::open(&path).unwrap());
			let adapter = ServerKeysAdapter::new(store.clone());
			assert!(
				adapter
					.get(KeyRecordKind::Historical, b"a.example")
					.unwrap()
					.is_none()
			);

			let tx = store.begin_transaction();
			adapter
				.put(&tx, KeyRecordKind::Historical, b"a.example", b"{\"h\":1}")
				.unwrap();
			adapter
				.put(&tx, KeyRecordKind::Provisional, b"a.example", b"[\"ed25519:x\"]")
				.unwrap();
			adapter
				.put(&tx, KeyRecordKind::Historical, b"b.example", b"{\"h\":2}")
				.unwrap();
			assert!(
				adapter
					.put(&tx, KeyRecordKind::Notary, b"a.example", b"")
					.is_err()
			);
			tx.commit().unwrap();

			store.sync(ShardType::ServerInfo).unwrap();
		};

		let store = Arc::new(MtxdbStore::open(&path).unwrap());
		let adapter = ServerKeysAdapter::new(store.clone());
		let get = |kind, origin: &[u8]| adapter.get(kind, origin).unwrap();
		assert_eq!(get(KeyRecordKind::Historical, b"a.example").unwrap(), b"{\"h\":1}");
		assert_eq!(get(KeyRecordKind::Provisional, b"a.example").unwrap(), b"[\"ed25519:x\"]");
		assert_eq!(get(KeyRecordKind::Historical, b"b.example").unwrap(), b"{\"h\":2}");
		assert!(get(KeyRecordKind::Notary, b"a.example").is_none());
		assert!(get(KeyRecordKind::Provisional, b"b.example").is_none());

		// Overwrite replaces the payload.
		let tx = store.begin_transaction();
		adapter
			.put(&tx, KeyRecordKind::Historical, b"a.example", b"{\"h\":3}")
			.unwrap();
		tx.commit().unwrap();
		assert_eq!(get(KeyRecordKind::Historical, b"a.example").unwrap(), b"{\"h\":3}");
		fs::remove_dir_all(&path).unwrap();
	}

	#[test]
	fn legacy_server_key_ids_remain_readable_and_scannable() {
		let path = std::env::temp_dir()
			.join(format!("conduwuit-mtxdb-server-keys-legacy-{}", std::process::id()));
		let _ = fs::remove_dir_all(&path);
		let store = Arc::new(MtxdbStore::open(&path).unwrap());
		let adapter = ServerKeysAdapter::new(store.clone());
		let kind = KeyRecordKind::Historical;
		let origin = b"legacy.example";
		let payload = b"legacy-payload";
		let tx = store.begin_transaction();
		tx.put(
			ShardType::ServerInfo,
			server_keys_collection_id(),
			legacy_server_key_record_id(kind, origin),
			&encode_server_key(origin, payload).unwrap(),
		)
		.unwrap();
		tx.commit().unwrap();

		assert_eq!(adapter.get(kind, origin).unwrap().as_deref(), Some(payload.as_slice()));
		assert!(
			adapter
				.scan()
				.unwrap()
				.contains(&(kind, origin.to_vec(), payload.to_vec()))
		);
		fs::remove_dir_all(&path).unwrap();
	}
}
