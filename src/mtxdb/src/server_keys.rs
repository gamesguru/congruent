//! Domain adapter for federation signing-key records.
//!
//! The authoritative layout is mtxdb's native one: one collection per origin,
//! one record per key id. Each record carries its tier, validity window,
//! digest binding and observation timestamps, and [`ServerKeysAdapter::update`]
//! applies mtxdb's MSC4499 binding rules. The origin's verbatim Notary payload
//! is stored beside the per-origin collections. The shared-collection methods
//! remain for reading databases written before the native layout.

use std::{
	collections::{BTreeSet, HashSet},
	sync::Arc,
};

use mtxdb::server_keys as native;
pub use mtxdb::server_keys::{
	KeyIssue, KeyIssueKind, KeyLimits, KeyMerge, KeySighting, KeyTier, KeyUpdate, ObservedKey,
	ServerKey, key_digest,
};

use crate::keys::{derive_id, legacy_server_key_record_id, server_key_record_id};

const ORIGIN_INDEX_DOMAIN: &[u8] = b"server-key-origins-v1";
const ORIGIN_INDEX_NODE_DOMAIN: &[u8] = b"server-key-origin-index-v1";
const SIGNED_PAYLOAD_COLLECTION_DOMAIN: &[u8] = b"server-key-signed-payloads-v1";
const SIGNED_PAYLOAD_NODE_DOMAIN: &[u8] = b"server-key-signed-payload-v1";
const MAX_SIGNED_PAYLOADS_PER_ORIGIN: usize = 3_000;

fn origin_index_collection() -> [u8; 16] { derive_id(ORIGIN_INDEX_DOMAIN, b"index") }

fn origin_index_node(origin: &[u8]) -> [u8; 16] { derive_id(ORIGIN_INDEX_NODE_DOMAIN, origin) }

fn signed_payload_collection(origin: &[u8]) -> [u8; 16] {
	derive_id(SIGNED_PAYLOAD_COLLECTION_DOMAIN, origin)
}

fn signed_payload_node(origin: &[u8], payload: &[u8]) -> [u8; 16] {
	let mut identity = Vec::with_capacity(origin.len().saturating_add(32));
	identity.extend_from_slice(origin);
	identity.extend_from_slice(&key_digest(payload));
	derive_id(SIGNED_PAYLOAD_NODE_DOMAIN, &identity)
}

struct SignedPayloadCandidate {
	node: [u8; 16],
	payload: Vec<u8>,
	valid_until_ts: u64,
	digest: [u8; 32],
	bodies: Vec<(Vec<u8>, Vec<u8>)>,
}

type SignedKeyBody = (Vec<u8>, Vec<u8>);
type SignedPayloadRank = (u64, [u8; 32], [u8; 16]);

fn decode_signed_payload(
	origin: &[u8],
	node: [u8; 16],
	payload: Vec<u8>,
) -> Result<SignedPayloadCandidate, StorageError> {
	use slipstream::api::federation::discovery::ServerSigningKeys;

	let keys: ServerSigningKeys = slipstream::codec::from_slice(&payload).map_err(|error| {
		StorageError::Corrupt(format!("invalid retained signed-key payload: {error}"))
	})?;
	if keys.server_name.as_bytes() != origin {
		return Err(StorageError::Corrupt(
			"retained signed-key payload has the wrong origin".to_owned(),
		));
	}
	let mut value: slipstream::json::Value =
		slipstream::codec::from_slice(&payload).map_err(|error| {
			StorageError::Corrupt(format!("invalid retained signed-key JSON: {error}"))
		})?;
	if let slipstream::json::Value::Object(ref mut object) = value {
		object.remove("signatures");
		object.remove("unsigned");
	}
	let canonical = slipstream::canonical_json::to_canonical_value(&value).map_err(|error| {
		StorageError::Corrupt(format!("invalid retained signed-key JSON: {error}"))
	})?;
	let canonical = slipstream::codec::to_string(&canonical);
	let digest = key_digest(canonical.as_bytes());
	let mut bodies = Vec::with_capacity(
		keys.verify_keys
			.len()
			.saturating_add(keys.old_verify_keys.len()),
	);
	bodies.extend(
		keys.verify_keys.iter().map(|(key_id, key)| {
			(key_id.as_str().as_bytes().to_vec(), key.key.as_bytes().to_vec())
		}),
	);
	bodies.extend(
		keys.old_verify_keys.iter().map(|(key_id, key)| {
			(key_id.as_str().as_bytes().to_vec(), key.key.as_bytes().to_vec())
		}),
	);
	Ok(SignedPayloadCandidate {
		node,
		payload,
		valid_until_ts: keys.valid_until_ts.0,
		digest,
		bodies,
	})
}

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
		let mut payloads: BTreeSet<Vec<u8>> = BTreeSet::new();
		let collection = signed_payload_collection(origin);
		let retained = self.store.scan(ShardType::ServerInfo, &collection)?;
		if !retained.is_empty() {
			for (_, bytes) in retained {
				let (stored_origin, payload) = decode_server_key(&bytes)?;
				if stored_origin != origin {
					return Err(StorageError::Corrupt(
						"signed-key payload stored in wrong origin collection".to_owned(),
					));
				}
				payloads.insert(payload.to_vec());
			}
			return Ok(payloads.into_iter().collect());
		}
		payloads.extend(native::read_signed_payloads(
			self.store.database().pool(ShardType::ServerInfo).as_ref(),
			origin,
		)?);
		Ok(payloads.into_iter().collect())
	}

	/// Merge one observation batch through mtxdb's MSC4499 binding rules.
	///
	/// The write is native: one record per key id, plus the origin's Notary
	/// payload, committed in one transaction by mtxdb. The export origin index
	/// is updated afterward; an index error can be returned after the key merge
	/// has committed. Storage errors from either write propagate.
	pub fn update(&self, update: &KeyUpdate<'_>) -> Result<KeyMerge, StorageError> {
		let merged = native::update_server_keys(self.store.database(), update)?;
		if let Some(payload) = update.notary {
			self.retain_signed_payload(update.origin, payload)?;
		}
		self.record_origin(update.origin)?;
		Ok(merged)
	}

	/// Retain one selected signed snapshot for each still-retained key body.
	/// Repeated refreshes with the same body replace older snapshots according
	/// to the current-payload ordering rule. A current best snapshot is pinned
	/// even when it contains no key retained by the native index.
	fn retain_signed_payload(&self, origin: &[u8], payload: &[u8]) -> Result<(), StorageError> {
		let collection = signed_payload_collection(origin);
		let _write_lock = self.store.write_lock(ShardType::ServerInfo, collection);
		let native_keys = self.read_keys(origin)?;
		let retained_key_ids: HashSet<Vec<u8>> = native_keys
			.into_iter()
			.filter(|key| !key.is_evicted())
			.map(|key| key.key_id)
			.collect();

		let mut candidates = Vec::new();
		for payload in native::read_signed_payloads(
			self.store.database().pool(ShardType::ServerInfo).as_ref(),
			origin,
		)? {
			let node = signed_payload_node(origin, &payload);
			candidates.push(decode_signed_payload(origin, node, payload)?);
		}
		for (node, bytes) in self.store.scan(ShardType::ServerInfo, &collection)? {
			let (stored_origin, stored_payload) = decode_server_key(&bytes)?;
			if stored_origin != origin {
				return Err(StorageError::Corrupt(
					"signed-key payload stored in wrong origin collection".to_owned(),
				));
			}
			if !candidates.iter().any(|candidate| candidate.node == node) {
				candidates.push(decode_signed_payload(origin, node, stored_payload.to_vec())?);
			}
		}

		let node = signed_payload_node(origin, payload);
		if let Some(existing) = candidates.iter().find(|candidate| candidate.node == node) {
			if existing.payload != payload {
				return Err(StorageError::Collision(
					"signed-key payload digest collision".to_owned(),
				));
			}
		} else {
			candidates.push(decode_signed_payload(origin, node, payload.to_vec())?);
		}

		let current_best = candidates
			.iter()
			.max_by(|left, right| {
				left.valid_until_ts
					.cmp(&right.valid_until_ts)
					.then_with(|| right.digest.cmp(&left.digest))
			})
			.map(|candidate| candidate.node);
		let mut body_best: Vec<(SignedKeyBody, SignedPayloadRank)> = Vec::new();
		for candidate in &candidates {
			for (key_id, body) in &candidate.bodies {
				if !retained_key_ids.contains(key_id) {
					continue;
				}
				let identity = (key_id.clone(), body.clone());
				let rank = (candidate.valid_until_ts, candidate.digest, candidate.node);
				if let Some((_, selected)) =
					body_best.iter_mut().find(|(known, _)| *known == identity)
				{
					if rank.0 > selected.0 || (rank.0 == selected.0 && rank.1 < selected.1) {
						*selected = rank;
					}
				} else {
					body_best.push((identity, rank));
				}
			}
		}
		let mut keep: HashSet<[u8; 16]> = body_best
			.into_iter()
			.map(|(_, (_, _, node))| node)
			.collect();
		if let Some(current_best) = current_best {
			keep.insert(current_best);
		}
		if keep.len() > MAX_SIGNED_PAYLOADS_PER_ORIGIN {
			return Err(StorageError::Internal(format!(
				"retained signed-key evidence for {origin:?} exceeds the per-origin payload \
				 limit"
			)));
		}

		let tx = self.store.begin_transaction();
		let value = encode_server_key(origin, payload)?;
		tx.put(ShardType::ServerInfo, collection, node, &value)?;
		for candidate in candidates {
			if keep.contains(&candidate.node) {
				let value = encode_server_key(origin, &candidate.payload)?;
				tx.put(ShardType::ServerInfo, collection, candidate.node, &value)?;
			} else {
				tx.remove(ShardType::ServerInfo, collection, candidate.node)?;
			}
		}
		tx.commit()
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
