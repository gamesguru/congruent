use std::{
	cmp,
	collections::{BTreeMap, HashMap},
	future::ready,
	sync::Arc,
};

use conduwuit::{
	Err, Event, Pdu, Result, debug, debug_info, debug_warn, err, error, info,
	result::NotFound,
	trace,
	utils::{IterStream, ReadyExt, stream::TryExpect},
	warn,
};
use database::{Json, KeyVal};
use futures::{FutureExt, Stream, StreamExt, TryStreamExt, pin_mut};
use itertools::Itertools;
use sha2::{Digest, Sha256};
use slipstream::{
	OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, UserId,
	events::{
		AnyStrippedStateEvent, GlobalAccountDataEventType, StateEventType,
		push_rules::PushRulesEvent,
		room::member::{MembershipState, RoomMemberEventContent},
	},
	push::Ruleset,
	sswire::Raw,
};

use crate::{Services, media, rooms::timeline::StateRebuildStatus};

/// The current schema version.
/// - If database is opened at greater version we reject with error. The
///   software must be updated for backward-incompatible changes.
/// - If database is opened at lesser version we apply migrations up to this.
///   Note that named-feature migrations may also be performed when opening at
///   equal or lesser version. These are expected to be backward-compatible.
pub(crate) const DATABASE_VERSION: u64 = 31;

/// Column families explicitly dropped in migrations. These are included
/// in the fingerprint hash (prefixed with '-') so that a branch which
/// still has them as live CFs produces a different fingerprint.
const DROPPED_CFS: &[&str] = &[
	"eventid_receivecount",
	"eventid_rejections",
	"eventid_shorteventid",
	"eventid_softfailed",
	"eventid_status",
	"rejectedeventids",
	"room_pducount_eventid_backup",
	"roomid_outliereventid",
	"roomid_shortstatehash",
	"roomuserid_lastprivatereadupdate",
	"roomuserid_privateread",
	"roomuserid_privatereadevent",
	"shorteventid_eventid",
	"shorteventid_shortstatehash",
	"shortstatehash_lthash",
	"shortstatehash_statediff",
	"shortstatekey_statekey",
	"softfailedeventids",
	"state_hamt_node_mtimes",
	"state_hamt_nodes",
	"statekey_shortstatekey",
	"tokenids",
];

/// Column families physically dropped by the v25 migration, after their
/// contents have been consumed by earlier migrations.
const V25_RETIRED_CFS: &[&str] = &[
	"rejectedeventids",
	"roomid_shortstatehash",
	"roomuserid_lastprivatereadupdate",
	"roomuserid_privateread",
	"roomuserid_privatereadevent",
	"shorteventid_shortstatehash",
	"shortstatehash_lthash",
	"shortstatehash_statediff",
];

/// Column families physically dropped by v26, after the legacy short-ID import
/// has copied their contents into mtxdb's own index. `roomid_shortroomid` is
/// deliberately absent: it remains the compatibility mirror used by exports.
const V26_RETIRED_CFS: &[&str] = &[
	"eventid_shorteventid",
	"shorteventid_eventid",
	"shortstatekey_statekey",
	"statekey_shortstatekey",
];

/// Redb maps retired after migration inputs have been consumed.
const V27_RETIRED_CFS: &[&str] = &[
	"eventid_rejections",
	"eventid_softfailed",
	"eventid_status",
	"room_pducount_eventid_backup",
	"state_hamt_node_mtimes",
	"state_hamt_nodes",
];

/// Redb maps retired after the search index moved to direct event scans.
const V28_RETIRED_CFS: &[&str] = &["tokenids"];

/// Compute schema fingerprint from the static column family name list,
/// explicitly dropped CFs, and the schema version number.
fn compute_schema_fingerprint(version: u64) -> [u8; 32] {
	let mut hasher = Sha256::new();

	// Include version so (v19, CFs) != (v20, same CFs)
	hasher.update(version.to_be_bytes());

	// MAPS is already in alphabetical order (static slice)
	for name in database::maps::column_family_names() {
		hasher.update(b"+");
		hasher.update(name.as_bytes());
		hasher.update(b"\n");
	}

	// Dropped CFs marked with '-' prefix
	for name in DROPPED_CFS {
		hasher.update(b"-");
		hasher.update(name.as_bytes());
		hasher.update(b"\n");
	}

	hasher.finalize().into()
}

pub(crate) async fn migrations(services: &Services) -> Result<()> {
	let users_count = services.users.count().await;

	// Matrix resource ownership is based on the server name; changing it
	// requires recreating the database from scratch.
	if users_count > 0 {
		let server_user = &services.globals.server_user;
		if !services.users.exists(server_user).await {
			error!("The {server_user} server user does not exist, and the database is not new.");
			return Err!(Database(
				"Cannot reuse an existing database after changing the server name, please \
				 delete the old one first.",
			));
		}
	}

	if users_count > 0 {
		migrate(services).await
	} else {
		fresh(services).await
	}
}

async fn fresh(services: &Services) -> Result<()> {
	info!("Creating new fresh database");
	let db = &services.db;

	services.globals.db.bump_database_version(DATABASE_VERSION);
	services
		.globals
		.db
		.set_schema_fingerprint(&compute_schema_fingerprint(DATABASE_VERSION));

	db["global"].insert(b"feat_sha256_media", []);
	db["global"].insert(b"fix_bad_double_separator_in_state_cache", []);
	db["global"].insert(b"retroactively_fix_bad_data_from_roomuserid_joined", []);
	db["global"].insert(b"fix_referencedevents_missing_sep", []);
	db["global"].insert(b"fix_readreceiptid_readreceipt_duplicates", []);
	db["global"].insert(b"fix_corrupt_msc4133_fields", []);
	db["global"].insert(b"populate_userroomid_leftstate_table", []);
	db["global"].insert(b"fix_local_invite_state", []);
	// v20 - PDU/read-receipt refactor plus RawPduId format unification
	db["global"].insert(MIGRATE_EVENT_STORE_TO_SSOT_MARKER, []);
	db["global"].insert(MIGRATE_READ_RECEIPTS_TO_SSOT_MARKER, []);
	db["global"].insert(MIGRATE_PRIVATE_READ_RECEIPTS_TO_SSOT_MARKER, []);
	db["global"].insert(POPULATE_TOPOLOGICAL_INDEX_MARKER, []);
	db["global"].insert(POPULATE_SHORTPREVEVENTS_MARKER, []);
	db["global"].insert(UNIFY_RAW_PDU_ID_MARKER, []);
	db["global"].insert(UNIFY_THREAD_ROOT_ID_MARKER, []);
	db["global"].insert(RECOUNT_THREADS_MARKER, []);

	// Create the admin room and server user on first run
	info!("Creating admin room and server user");
	crate::admin::create_admin_room(services)
		.boxed()
		.await
		.inspect_err(|e| error!("Failed to create admin room during db init: {e}"))?;

	info!("Created new database with version {DATABASE_VERSION}");

	Ok(())
}

/// Apply any migrations
async fn migrate(services: &Services) -> Result<()> {
	let db = &services.db;
	let config = &services.server.config;

	// Guard against running software older than what created this database
	let db_version = services.globals.db.database_version().await;
	if db_version > DATABASE_VERSION {
		return Err!(Database(
			"Database schema version {db_version} is newer than this software supports \
			 ({DATABASE_VERSION}). Upgrade the software or use a compatible database.",
		));
	}

	if services.globals.db.database_version().await < 11 {
		return Err!(Database(
			"Database schema version {} is no longer supported",
			services.globals.db.database_version().await
		));
	}

	if services.globals.db.database_version().await < 12 {
		db_lt_12(services)
			.await
			.map_err(|e| err!("Failed to run v12 migrations: {e}"))?;
	}

	// This migration can be reused as-is anytime the server-default rules are
	// updated.
	if services.globals.db.database_version().await < 13 {
		db_lt_13(services)
			.await
			.map_err(|e| err!("Failed to run v13 migrations: {e}"))?;
	}

	if db["global"].get(b"feat_sha256_media").await.is_not_found() {
		media::migrations::migrate_sha256_media(services)
			.await
			.map_err(|e| err!("Failed to run SHA256 media migration: {e}"))?;
	} else if config.media_startup_check {
		info!("Starting media startup integrity check.");
		let now = std::time::Instant::now();
		media::migrations::checkup_sha256_media(services)
			.await
			.map_err(|e| err!("Failed to verify media integrity: {e}"))?;
		info!(
			"Finished media startup integrity check in {} seconds.",
			now.elapsed().as_secs_f32()
		);
	}

	// Checks its own marker so a marker read failure is not taken as done.
	fix_bad_double_separator_in_state_cache(services)
		.await
		.map_err(|e| {
			err!("Failed to run 'fix_bad_double_separator_in_state_cache' migration: {e}")
		})?;

	if db["global"]
		.get(b"retroactively_fix_bad_data_from_roomuserid_joined")
		.await
		.is_not_found()
	{
		info!("Running migration 'retroactively_fix_bad_data_from_roomuserid_joined'");
		retroactively_fix_bad_data_from_roomuserid_joined(services)
			.await
			.map_err(|e| {
				err!(
					"Failed to run 'retroactively_fix_bad_data_from_roomuserid_joined' \
					 migration: {e}"
				)
			})?;
	}

	if db["global"]
		.get(b"fix_referencedevents_missing_sep")
		.await
		.is_not_found()
		|| services.globals.db.database_version().await < 17
	{
		info!("Running migration 'fix_referencedevents_missing_sep'");
		fix_referencedevents_missing_sep(services)
			.await
			.map_err(|e| {
				err!("Failed to run 'fix_referencedevents_missing_sep' migration': {e}")
			})?;
	}

	if db["global"]
		.get(b"fix_readreceiptid_readreceipt_duplicates")
		.await
		.is_not_found()
		|| services.globals.db.database_version().await < 17
	{
		info!("Running migration 'fix_readreceiptid_readreceipt_duplicates'");
		fix_readreceiptid_readreceipt_duplicates(services)
			.await
			.map_err(|e| {
				err!("Failed to run 'fix_readreceiptid_readreceipt_duplicates' migration': {e}")
			})?;
	}

	if services.globals.db.database_version().await < 17 {
		services.globals.db.bump_database_version(17);
		info!("Migration: Bumped database version to 17");
	}

	if db["global"]
		.get(FIXED_CORRUPT_MSC4133_FIELDS_MARKER)
		.await
		.is_not_found()
	{
		info!("Running migration 'fix_corrupt_msc4133_fields'");
		fix_corrupt_msc4133_fields(services)
			.await
			.map_err(|e| err!("Failed to run 'fix_corrupt_msc4133_fields' migration': {e}"))?;
	}

	if services.globals.db.database_version().await < 18 {
		services.globals.db.bump_database_version(18);
		info!("Migration: Bumped database version to 18");
	}

	if db["global"]
		.get(POPULATED_USERROOMID_LEFTSTATE_TABLE_MARKER)
		.await
		.is_not_found()
	{
		info!("Running migration 'populate_userroomid_leftstate_table'");
		populate_userroomid_leftstate_table(services)
			.await
			.map_err(|e| {
				err!("Failed to run 'populate_userroomid_leftstate_table' migration': {e}")
			})?;
	}

	if db["global"]
		.get(FIXED_LOCAL_INVITE_STATE_MARKER)
		.await
		.is_not_found()
	{
		info!("Running migration 'fix_local_invite_state'");
		fix_local_invite_state(services)
			.await
			.map_err(|e| err!("Failed to run 'fix_local_invite_state' migration': {e}"))?;
	}

	// Checks its own marker so a marker read failure is not taken as done.
	migrate_event_store_to_ssot(services)
		.await
		.map_err(|e| err!("Failed to run 'migrate_event_store_to_ssot': {e}"))?;

	if db["global"]
		.get(MIGRATE_READ_RECEIPTS_TO_SSOT_MARKER)
		.await
		.is_not_found()
	{
		info!("Running migration 'migrate_read_receipts'");
		migrate_read_receipts(services)
			.await
			.map_err(|e| err!("Failed to run 'migrate_read_receipts': {e}"))?;
	}

	let private_receipts_needs_run = db["global"]
		.get(MIGRATE_PRIVATE_READ_RECEIPTS_TO_SSOT_MARKER)
		.await
		.is_not_found()
		|| db["roomuserid_privatereadreceipt"]
			.raw_keys()
			.next()
			.await
			.is_none();

	if private_receipts_needs_run {
		info!("Running migration 'migrate_private_read_receipts'");
		migrate_private_read_receipts(services)
			.await
			.map_err(|e| err!("Failed to run 'migrate_private_read_receipts': {e}"))?;
	}

	// Version 19 - keep events and outliers in a single table, add
	// eventid_metadata, drop softfailedeventids
	if services.globals.db.database_version().await < 19 {
		db_lt_19(services)
			.await
			.map_err(|e| err!("Failed to run v19 migrations: {e}"))?;
	}

	// Checks its own marker, so that failing to read it is not taken as done.
	unify_raw_pdu_id_16_byte(services)
		.await
		.map_err(|e| err!("Failed to run 'unify_raw_pdu_id_16_byte': {e}"))?;

	// Has its own marker because databases that already ran the migration above
	// still have `threadid_userids` keys in the old layout.
	if db["global"]
		.get(UNIFY_THREAD_ROOT_ID_MARKER)
		.await
		.is_not_found()
	{
		info!("Running migration 'unify_thread_root_id_16_byte'");
		unify_thread_root_id_16_byte(services)
			.map_err(|e| err!("Failed to run 'unify_thread_root_id_16_byte': {e}"))?;
	}

	if db["global"]
		.get(POPULATE_SHORTPREVEVENTS_MARKER)
		.await
		.is_not_found()
	{
		info!("Running migration 'populate_shortprevevents'");
		populate_shortprevevents(services)
			.await
			.map_err(|e| err!("Failed to run 'populate_shortprevevents': {e}"))?;
	}

	// v21 - delete the single-slot `EventStatus` model; verdicts live in the
	// independent `eventid_rejections`/`eventid_softfailed` stores. `db_lt_21`
	// folds the legacy `eventid_status` CF and any legacy `eventid_metadata.status`
	// field into those stores and rewrites `eventid_metadata` rows status-less.
	// (`eventid_status` remains in the deprecated registry for older upgrades.)
	if services.globals.db.database_version().await < 21 {
		db_lt_21(services)
			.await
			.map_err(|e| err!("Failed to run v21 migrations: {e}"))?;
	}

	// v21 above converted `eventid_metadata` to the current layout, so the
	// migrations below may safely deserialize it with `EventMetadata`. Do not
	// move `db_lt_21` back below them: it would then run after rows have been
	// read and rewritten using the wrong layout.
	// Checks its own marker so a marker read failure is not taken as done.
	populate_topological_index(services)
		.await
		.map_err(|e| err!("Failed to run 'populate_topological_index': {e}"))?;

	// Checks its own marker so a marker read failure is not taken as done.
	populate_pdu_count_in_metadata(services)
		.await
		.map_err(|e| err!("Failed to run 'populate_pdu_count_in_metadata': {e}"))?;

	// MSC4511 augmented-HAMT migrations, renumbered to follow the v19-v21
	// sequence above so the two branches' migration sets remain a single
	// monotonic, collision-free list. Order is preserved: LtHash accumulators,
	// then HAMT root construction (which reads the legacy state maps), then the
	// cleanup that clears them.
	//
	// Version 22 - populate MSC4500 LtHash state accumulators
	if services.globals.db.database_version().await < 22 {
		Box::pin(db_lt_22(services))
			.await
			.map_err(|e| err!("Failed to run v22 migrations: {e}"))?;
	}

	// Version 23 - build HAMT roots for existing rooms
	if services.globals.db.database_version().await < 23 {
		Box::pin(db_lt_23(services))
			.await
			.map_err(|e| err!("Failed to run v23 migrations: {e}"))?;
	}

	// Version 24 - drop legacy shortstatehash table data now that v23 has
	// finished building HAMT roots from it.
	if services.globals.db.database_version().await < 24 {
		Box::pin(db_lt_24(services))
			.await
			.map_err(|e| err!("Failed to run v24 migrations: {e}"))?;
	}

	// Version 25 - remove retired column families after all migrations that
	// consume their contents have completed.
	if services.globals.db.database_version().await < 25 {
		db_lt_25(services)
			.await
			.map_err(|e| err!("Failed to run v25 migrations: {e}"))?;
	}

	// Version 26 - drop the legacy short-ID maps now that startup has imported
	// their mappings into mtxdb's own index.
	if services.globals.db.database_version().await < 26 {
		db_lt_26(services)
			.await
			.map_err(|e| err!("Failed to run v26 migrations: {e}"))?;
	}

	// Version 27 - drop unused timeline and HAMT metadata maps.
	if services.globals.db.database_version().await < 27 {
		db_lt_27(services)
			.await
			.map_err(|e| err!("Failed to run v27 migrations: {e}"))?;
	}

	// Version 28 - drop the inverted search index; search scans event bodies.
	if services.globals.db.database_version().await < 28 {
		db_lt_28(services)
			.await
			.map_err(|e| err!("Failed to run v28 migrations: {e}"))?;
	}

	// Version 29 - state HAMT leaves changed from event-hash pairs to event ID
	// strings. Roots written by v23 use the old leaf encoding, so rebuild every
	// room's state HAMT with the current representation.
	if services.globals.db.database_version().await < 29 {
		Box::pin(db_lt_29(services))
			.await
			.map_err(|e| err!("Failed to run v29 migrations: {e}"))?;
	}

	// Version 30 - reconstruct the per-room timestamp index from the timeline.
	if services.globals.db.database_version().await < 30 {
		Box::pin(db_lt_30(services))
			.await
			.map_err(|e| err!("Failed to run v30 migrations: {e}"))?;
	}

	// Version 31 - repair stale timeline metadata (outlier flags and positions)
	// for events that are in the authoritative timeline index.
	if services.globals.db.database_version().await < 31 {
		Box::pin(db_lt_31(services))
			.await
			.map_err(|e| err!("Failed to run v31 migrations: {e}"))?;
	}

	if services.globals.db.database_version().await != DATABASE_VERSION {
		return Err!(Database(
			"Database version {} does not match expected version {DATABASE_VERSION} after \
			 running all migrations.",
			services.globals.db.database_version().await,
		));
	}

	// Validate schema fingerprint. A fingerprint from an older schema is expected
	// to differ because the schema version is part of the hash. Only retain the
	// hard-fail behavior for databases that were already current when opened;
	// successful versioned migrations are the compatibility boundary for upgrades.
	let expected = compute_schema_fingerprint(DATABASE_VERSION);
	if let Some(stored) = services.globals.db.schema_fingerprint().await {
		if stored != expected {
			if db_version >= DATABASE_VERSION {
				return Err!(Database(
					"Schema fingerprint mismatch! This database was created by a different \
					 build with incompatible column families. Expected {expected:x?}, found \
					 {stored:x?}. Do NOT continue — data corruption will occur.",
				));
			}
			warn!(
				"Replacing schema fingerprint from database version {db_version} after \
				 successful migration to {DATABASE_VERSION}"
			);
		}
	}
	services.globals.db.set_schema_fingerprint(&expected);

	if db["global"]
		.get(RECOUNT_THREADS_MARKER)
		.await
		.is_not_found()
	{
		info!("Recounting the replies in threads");
		match services.rooms.threads.recount_replies().await {
			| Ok(corrected) => {
				info!(corrected, "Recounted the replies in threads");
				db["global"].insert(RECOUNT_THREADS_MARKER, []);
			},
			| Err(e) =>
				warn!("Failed to recount reply summaries; leaving marker unset for retry: {e}"),
		}
	}

	{
		let patterns = services.globals.forbidden_usernames();
		if !patterns.is_empty() {
			services
				.users
				.stream()
				.ready_filter(|user_id| services.globals.user_is_local(user_id))
				.ready_for_each(|user_id| {
					let matches = patterns.matches(user_id.localpart());
					if matches.matched_any() {
						warn!(
							"User {} matches the following forbidden username patterns: {}",
							user_id.to_string(),
							matches
								.into_iter()
								.map(|x| &patterns.patterns()[x])
								.join(", ")
						);
					}
				})
				.await;
		}
	}

	{
		let patterns = services.globals.forbidden_alias_names();
		if !patterns.is_empty() {
			services
				.rooms
				.alias
				.all_local_aliases()
				.ready_for_each(|(room_id, alias)| {
					let matches = patterns.matches(alias.as_str());
					if matches.matched_any() {
						warn!(
							"Room with alias #{alias} ({room_id}) matches the following \
							 forbidden room name patterns: {}",
							matches
								.into_iter()
								.map(|x| &patterns.patterns()[x])
								.join(", ")
						);
					}
				})
				.await;
		}
	}

	info!("Loaded RocksDB database with schema version {DATABASE_VERSION}");

	Ok(())
}

const RECOUNT_THREADS_MARKER: &[u8] = b"recount_thread_replies";
const MIGRATE_READ_RECEIPTS_TO_SSOT_MARKER: &[u8] = b"migrate_read_receipts_to_ssot";
async fn migrate_read_receipts(services: &Services) -> Result<()> {
	use slipstream::events::receipt::ReceiptEvent;

	info!("Starting read receipt state map migration...");

	let db = &services.db;
	let stream_index = db["readreceiptid_readreceipt"].clone();
	let state_map = db["roomuserid_readreceipt"].clone();

	let stream = stream_index.raw_stream();
	pin_mut!(stream);

	let mut total_migrated: usize = 0;

	while let Some((key, value)) = stream.try_next().await? {
		let sep1 = key.iter().position(|&b| b == database::SEP);
		let Some(sep1) = sep1 else {
			continue;
		};

		let room_id_bytes = &key[..sep1];
		let count_start = sep1.saturating_add(1);
		let count_end = count_start.saturating_add(8);
		if key.len() <= count_end || key[count_end] != database::SEP {
			continue;
		}
		let count_bytes = &key[count_start..count_end];
		let count = conduwuit::utils::u64_from_bytes(count_bytes).unwrap_or(0);
		let user_id_bytes = &key[count_end.saturating_add(1)..];

		let Ok(event) = slipstream::codec::from_slice::<ReceiptEvent>(&value) else {
			continue;
		};

		let mut state_key = room_id_bytes.to_vec();
		state_key.push(database::SEP);
		state_key.extend_from_slice(user_id_bytes);

		state_map.put(state_key, Json((count, event)));
		total_migrated = total_migrated.saturating_add(1);

		if total_migrated.is_multiple_of(2000) {
			info!("Migrated {} read receipts to state map...", total_migrated);
		}
	}

	info!("Successfully migrated {total_migrated} read receipts into the new O(1) state map!");
	db["global"].insert(MIGRATE_READ_RECEIPTS_TO_SSOT_MARKER, []);
	db.db.sort()?;
	Ok(())
}

const MIGRATE_PRIVATE_READ_RECEIPTS_TO_SSOT_MARKER: &[u8] =
	b"migrate_private_read_receipts_to_ssot";
async fn migrate_private_read_receipts(services: &Services) -> Result<()> {
	info!("Starting private read receipt migration...");

	let db = &services.db;
	let new_receipt_map = db["roomuserid_privatereadreceipt"].clone();
	let Some(legacy_count_map) = db
		.db
		.cf_exists("roomuserid_privateread")
		.then(|| database::Map::open(&db.db, "roomuserid_privateread"))
		.transpose()?
	else {
		info!("Legacy private read receipt maps not present; marking migration complete.");
		db["global"].insert(MIGRATE_PRIVATE_READ_RECEIPTS_TO_SSOT_MARKER, []);
		db.db.sort()?;
		return Ok(());
	};
	let legacy_event_map = db
		.db
		.cf_exists("roomuserid_privatereadevent")
		.then(|| database::Map::open(&db.db, "roomuserid_privatereadevent"))
		.transpose()?;
	let legacy_update_map = db
		.db
		.cf_exists("roomuserid_lastprivatereadupdate")
		.then(|| database::Map::open(&db.db, "roomuserid_lastprivatereadupdate"))
		.transpose()?;
	let (total_migrated, with_event, count_only, skipped) = {
		let stream = legacy_count_map.raw_stream();
		pin_mut!(stream);
		let mut total_migrated: usize = 0;
		let mut with_event: usize = 0;
		let mut count_only: usize = 0;
		let mut skipped: usize = 0;

		while let Some((key, value)) = stream.try_next().await? {
			let Some(sep) = key.iter().position(|&b| b == database::SEP) else {
				continue;
			};

			let room_id_bytes = &key[..sep];
			let user_id_bytes = &key[sep.saturating_add(1)..];

			let Ok(room_id) = <RoomId>::parse(
				conduwuit::utils::string::str_from_bytes(room_id_bytes).unwrap_or_default(),
			) else {
				skipped = skipped.saturating_add(1);
				continue;
			};
			let Ok(user_id) = <UserId>::parse(
				conduwuit::utils::string::str_from_bytes(user_id_bytes).unwrap_or_default(),
			) else {
				skipped = skipped.saturating_add(1);
				continue;
			};

			let count =
				conduwuit::utils::u64_from_bytes(value.get(..8).unwrap_or_default()).unwrap_or(0);

			let mut legacy_key = room_id.as_bytes().to_vec();
			legacy_key.push(0xFF);
			legacy_key.extend_from_slice(user_id.as_bytes());

			let event: slipstream::events::receipt::ReceiptEvent = if let Some(legacy_event_map) =
				&legacy_event_map
			{
				if let Ok(event_bytes) = legacy_event_map.get(&legacy_key).await {
					with_event = with_event.saturating_add(1);
					slipstream::codec::from_slice(&event_bytes).unwrap_or_else(|_| {
						slipstream::events::receipt::ReceiptEvent {
							content: slipstream::events::receipt::ReceiptEventContent(
								BTreeMap::new(),
							),
							room_id: room_id.clone(),
						}
					})
				} else {
					count_only = count_only.saturating_add(1);
					slipstream::events::receipt::ReceiptEvent {
						content: slipstream::events::receipt::ReceiptEventContent(BTreeMap::new()),
						room_id: room_id.clone(),
					}
				}
			} else {
				count_only = count_only.saturating_add(1);
				slipstream::events::receipt::ReceiptEvent {
					content: slipstream::events::receipt::ReceiptEventContent(BTreeMap::new()),
					room_id: room_id.clone(),
				}
			};

			let update_count = if let Some(legacy_update_map) = &legacy_update_map {
				if let Ok(update_bytes) = legacy_update_map.get(&legacy_key).await {
					conduwuit::utils::u64_from_bytes(&update_bytes).unwrap_or(0)
				} else {
					0
				}
			} else {
				0
			};

			let mut new_key = room_id.as_bytes().to_vec();
			new_key.push(database::SEP);
			new_key.extend_from_slice(user_id.as_bytes());

			new_receipt_map.put(new_key, Json((count, event, update_count)));
			total_migrated = total_migrated.saturating_add(1);

			if total_migrated.is_multiple_of(5000) {
				info!("Migrated {} private read receipts...", total_migrated);
			}
		}

		(total_migrated, with_event, count_only, skipped)
	};

	info!(
		"Successfully migrated {total_migrated} private read receipts ({with_event} with event, \
		 {count_only} count-only, {skipped} skipped)."
	);

	// `Map::open` stashes a lifetime-erased `Arc<ColumnFamily>` (see the SAFETY
	// comment in `map/open.rs`) that becomes invalid the moment its column
	// family is dropped. These are the only owners of that handle, so drop
	// them explicitly before `drop_cf` below invalidates the handles --
	// otherwise we'd be holding dangling column family handles, risking a
	// crash (or worse) the next time they're touched, including on their own
	// eventual `Drop`.
	drop(legacy_count_map);
	drop(legacy_event_map);
	drop(legacy_update_map);

	if db.db.cf_exists("roomuserid_privateread") {
		db.db
			.drop_cf("roomuserid_privateread")
			.unwrap_or_else(|e| warn!("Failed to drop roomuserid_privateread: {e}"));
	}
	if db.db.cf_exists("roomuserid_privatereadevent") {
		db.db
			.drop_cf("roomuserid_privatereadevent")
			.unwrap_or_else(|e| warn!("Failed to drop roomuserid_privatereadevent: {e}"));
	}
	if db.db.cf_exists("roomuserid_lastprivatereadupdate") {
		db.db
			.drop_cf("roomuserid_lastprivatereadupdate")
			.unwrap_or_else(|e| warn!("Failed to drop roomuserid_lastprivatereadupdate: {e}"));
	}
	db["global"].insert(MIGRATE_PRIVATE_READ_RECEIPTS_TO_SSOT_MARKER, []);
	db.db.sort()?;
	Ok(())
}

const MIGRATE_EVENT_STORE_TO_SSOT_MARKER: &[u8] = b"migrate_event_store_to_ssot";

struct EventStoreMigration {
	eventid_pdu: Arc<database::Map>,
	room_pducount_eventid: Arc<database::Map>,
	eventid_metadata: Arc<database::Map>,
	eventid_rejections: Arc<database::Map>,
	eventid_softfailed: Arc<database::Map>,
	roomid_topologicalorder_pducount: Arc<database::Map>,
	timeline_event_ids: std::collections::HashSet<Vec<u8>>,
	depth_cache: HashMap<Vec<u8>, u64>,
	total: usize,
	timeline: usize,
	outliers: usize,
}

impl EventStoreMigration {
	fn new(services: &Services) -> Result<Self> {
		let db = &services.db;
		Ok(Self {
			eventid_pdu: db.deprecated("eventid_pdu")?.clone(),
			room_pducount_eventid: db["room_pducount_eventid"].clone(),
			eventid_metadata: db["eventid_metadata"].clone(),
			eventid_rejections: db.deprecated("eventid_rejections")?.clone(),
			eventid_softfailed: db.deprecated("eventid_softfailed")?.clone(),
			roomid_topologicalorder_pducount: db["roomid_topologicalorder_pducount"].clone(),
			timeline_event_ids: std::collections::HashSet::new(),
			depth_cache: HashMap::new(),
			total: 0,
			timeline: 0,
			outliers: 0,
		})
	}

	// When this migration rewrites an `eventid_metadata` row it may be
	// clobbering a pre-v21 row that still carries a legacy verdict layout
	// (v18/v19 boolean flags or the v20 `EventStatus` enum). `db_lt_21` later folds those verdicts
	// out of `EventMetadata`, but it runs *after* this SSOT migration on the
	// same startup, so once we strip the `status` field here there is nothing
	// left for `db_lt_21` to fold. Preserve any legacy verdict into the
	// authoritative independent stores *before* overwriting the row.
	// Read errors are fatal here: if we cannot verify whether this row still
	// carries a legacy verdict, aborting the migration (rather than silently
	// proceeding to overwrite it) is the only way to guarantee the verdict is
	// not lost. Only `NotFound` means there is genuinely no legacy row to
	// preserve.
	fn save_verdict(
		map: &database::Map,
		table: &str,
		event_id_bytes: &[u8],
		code: u8,
	) -> Result<()> {
		match map.get_blocking(event_id_bytes) {
			| Ok(_) => Ok(()),
			| Err(e) if e.is_not_found() => {
				map.insert(event_id_bytes, [code]);
				Ok(())
			},
			| Err(e) => Err(err!(Database(
				"Failed to read {table} while preserving verdict for event {:?}: {e}",
				String::from_utf8_lossy(event_id_bytes),
			))),
		}
	}

	fn fold_legacy_status(&self, event_id_bytes: &[u8]) -> Result<()> {
		let existing_bytes = match self.eventid_metadata.get_blocking(event_id_bytes) {
			| Ok(bytes) => bytes,
			| Err(e) if e.is_not_found() => return Ok(()),
			| Err(e) => {
				return Err(err!(
					"Failed reading eventid_metadata while preserving legacy verdict for event \
					 {:?}: {e}",
					String::from_utf8_lossy(event_id_bytes),
				));
			},
		};
		let legacy = decode_event_metadata_for_v21(&existing_bytes).map_err(|error| {
			err!(Database(
				"Failed decoding eventid_metadata while preserving legacy verdict for event \
				 {:?}: {error}",
				String::from_utf8_lossy(event_id_bytes),
			))
		})?;
		let (rejected, soft_failed) = match legacy {
			| LegacyEventMetadata::V18(legacy) => (
				legacy
					.rejected
					.then_some(crate::rooms::pdu_metadata::RejectionCode::Unknown.to_u8()),
				legacy
					.soft_failed
					.then_some(crate::rooms::pdu_metadata::SoftFailCode::Unknown.to_u8()),
			),
			| LegacyEventMetadata::V19Short(legacy) => (
				legacy
					.rejected
					.then_some(crate::rooms::pdu_metadata::RejectionCode::Unknown.to_u8()),
				legacy
					.soft_failed
					.then_some(crate::rooms::pdu_metadata::SoftFailCode::Unknown.to_u8()),
			),
			| LegacyEventMetadata::V19(legacy) => (
				legacy
					.rejected
					.then_some(crate::rooms::pdu_metadata::RejectionCode::Unknown.to_u8()),
				legacy
					.soft_failed
					.then_some(crate::rooms::pdu_metadata::SoftFailCode::Unknown.to_u8()),
			),
			| LegacyEventMetadata::V20(legacy) => match &legacy.status {
				| EventStatusV20::Rejected(code) => (Some(code.to_u8()), None),
				| EventStatusV20::SoftFailed(code) => (None, Some(code.to_u8())),
				| EventStatusV20::Pending | EventStatusV20::Accepted => (None, None),
			},
			| LegacyEventMetadata::Current => (None, None),
		};
		if let Some(code) = rejected {
			Self::save_verdict(
				&self.eventid_rejections,
				"eventid_rejections",
				event_id_bytes,
				code,
			)?;
		}
		if let Some(code) = soft_failed {
			Self::save_verdict(
				&self.eventid_softfailed,
				"eventid_softfailed",
				event_id_bytes,
				code,
			)?;
		}
		Ok(())
	}

	// Phase 1: Migrate timeline events from pduid_pdu (pdu_id -> PDU JSON)
	async fn migrate_timeline<S>(&mut self, stream: S) -> Result<()>
	where
		S: Stream<Item = Result<KeyVal<'static>>> + Send,
	{
		info!("Phase 1: Migrating timeline events from pduid_pdu...");
		pin_mut!(stream);

		while let Some(row) = stream.next().await {
			let (pdu_id_bytes, pdu_json_bytes) = row.map_err(|e| {
				err!(Database("Failed to scan pduid_pdu during event-store migration: {e}"))
			})?;
			let pdu = database::from_json_slice::<conduwuit::PduEvent>(&pdu_json_bytes).map_err(
				|e| {
					err!(Database("Failed to decode pduid_pdu during event-store migration: {e}"))
				},
			)?;

			let event_id_bytes = pdu.event_id.as_bytes();
			let mut shortroomid = [0_u8; 8];
			shortroomid.copy_from_slice(&pdu_id_bytes[0..8]);

			let mut count_bytes = [0_u8; 8];
			if pdu_id_bytes.len() == 24 {
				count_bytes.copy_from_slice(&pdu_id_bytes[16..24]);
			} else {
				count_bytes.copy_from_slice(&pdu_id_bytes[8..16]);
			}

			let unsigned_pdu_count = i64::from_be_bytes(count_bytes).unsigned_abs();

			// eventid_pdu: event_id -> PDU JSON
			self.eventid_pdu.insert(event_id_bytes, pdu_json_bytes);

			// room_pducount_eventid: pdu_id -> event_id
			self.room_pducount_eventid
				.insert(&pdu_id_bytes, event_id_bytes);

			// eventid_metadata with topological depth
			let mut max_depth: u64 = 0;
			for prev_id in pdu.prev_events() {
				if let Some(&d) = self.depth_cache.get(prev_id.as_bytes()) {
					max_depth = max_depth.max(d);
				}
			}
			let deprecated_local_topo_depth = max_depth.saturating_add(1);
			self.depth_cache
				.insert(event_id_bytes.to_vec(), deprecated_local_topo_depth);

			let metadata = crate::rooms::timeline::EventMetadata {
				short_room_id: u64::from_be_bytes(shortroomid),
				is_outlier: false,
				origin_server_ts: pdu.origin_server_ts().0,
				depth: pdu.depth(),
				redacted_by: pdu.redacts().map(ToOwned::to_owned),
				short_state_hash: None,
				deprecated_local_topo_depth,
				pdu_count: Some(unsigned_pdu_count),
			};
			if let Ok(metadata_bytes) = bincode::serialize(&metadata) {
				self.fold_legacy_status(event_id_bytes)?;
				self.eventid_metadata.insert(event_id_bytes, metadata_bytes);
			}
			if pdu.rejected() {
				Self::save_verdict(
					&self.eventid_rejections,
					"eventid_rejections",
					event_id_bytes,
					crate::rooms::pdu_metadata::RejectionCode::Unknown.to_u8(),
				)?;
			}

			// roomid_topologicalorder_pducount
			let mut topo_key = Vec::with_capacity(32);
			topo_key.extend_from_slice(&shortroomid);
			topo_key.extend_from_slice(&deprecated_local_topo_depth.to_be_bytes());
			topo_key.extend_from_slice(&count_bytes);
			self.roomid_topologicalorder_pducount
				.insert(&topo_key, event_id_bytes);

			self.timeline_event_ids.insert(event_id_bytes.to_vec());
			self.timeline = self.timeline.saturating_add(1);
			self.total = self.total.saturating_add(1);
			if self.total.is_multiple_of(10000) {
				info!("Phase 1: Migrated {} timeline PDUs...", self.timeline);
			}
		}
		info!("Phase 1 complete: {} timeline PDUs migrated.", self.timeline);
		Ok(())
	}

	// Phase 2: Migrate outliers from eventid_outlierpdu (event_id -> PDU JSON)
	async fn migrate_outliers<S>(&mut self, stream: S) -> Result<()>
	where
		S: Stream<Item = Result<KeyVal<'static>>> + Send,
	{
		info!("Phase 2: Migrating outlier events from eventid_outlierpdu...");
		pin_mut!(stream);

		while let Some(row) = stream.next().await {
			let (event_id_bytes, pdu_json_bytes) = row.map_err(|e| {
				err!(Database(
					"Failed to scan eventid_outlierpdu during event-store migration: {e}"
				))
			})?;
			let pdu = database::from_json_slice::<conduwuit::PduEvent>(&pdu_json_bytes).map_err(
				|e| {
					err!(Database(
						"Failed to decode eventid_outlierpdu during event-store migration: {e}"
					))
				},
			)?;

			// Only write if Phase 1 didn't already handle this event
			// (preserves authoritative timeline PDU data and is_outlier: false)
			if !self.timeline_event_ids.contains(&event_id_bytes) {
				self.eventid_pdu.insert(&event_id_bytes, pdu_json_bytes);

				let metadata = crate::rooms::timeline::EventMetadata {
					short_room_id: 0,
					is_outlier: true,
					origin_server_ts: pdu.origin_server_ts().0,
					depth: pdu.depth(),
					redacted_by: pdu.redacts().map(ToOwned::to_owned),
					short_state_hash: None,
					deprecated_local_topo_depth: 0,
					pdu_count: None,
				};
				if let Ok(metadata_bytes) = bincode::serialize(&metadata) {
					self.fold_legacy_status(&event_id_bytes)?;
					self.eventid_metadata
						.insert(&event_id_bytes, metadata_bytes);
				}
				if pdu.rejected() {
					Self::save_verdict(
						&self.eventid_rejections,
						"eventid_rejections",
						&event_id_bytes,
						crate::rooms::pdu_metadata::RejectionCode::Unknown.to_u8(),
					)?;
				}
			}

			self.outliers = self.outliers.saturating_add(1);
			self.total = self.total.saturating_add(1);
			if self.outliers.is_multiple_of(10000) {
				info!("Phase 2: Migrated {} outlier PDUs...", self.outliers);
			}
		}
		info!("Phase 2 complete: {} outlier PDUs migrated.", self.outliers);
		Ok(())
	}
}

async fn migrate_event_store_to_ssot(services: &Services) -> Result<()> {
	info!(
		"Starting event store SSOT migration (pduid_pdu + eventid_outlierpdu -> eventid_pdu + \
		 room_pducount_eventid)..."
	);

	let db = &services.db;
	match db["global"].exists_blocking(MIGRATE_EVENT_STORE_TO_SSOT_MARKER) {
		| Ok(()) => return Ok(()),
		| Err(e) if e.is_not_found() => {},
		| Err(e) => return Err(e),
	}

	let cork = db.cork_and_sync();
	let pduid_pdu = database::Map::open(&db.db, "pduid_pdu")?;
	let mut migration = EventStoreMigration::new(services)?;
	migration.migrate_timeline(pduid_pdu.raw_stream()).await?;

	let eventid_outlierpdu = database::Map::open(&db.db, "eventid_outlierpdu")?;
	migration
		.migrate_outliers(eventid_outlierpdu.raw_stream())
		.await?;

	let total = migration.total;
	let timeline = migration.timeline;
	let outliers = migration.outliers;
	if total == 0 {
		info!("No legacy PDU data found; skipping SSOT migration.");
	}

	drop(cork);
	info!(
		"Successfully migrated {total} PDUs to SSOT event store ({timeline} timeline, \
		 {outliers} outliers)."
	);

	// Keep the completion marker and the topological rebuild request atomic.
	let mut marker_batch = database::Batch::new();
	db["global"].batch_put(&mut marker_batch, MIGRATE_EVENT_STORE_TO_SSOT_MARKER, b"");
	if timeline > 0 {
		db["global"].batch_delete(&mut marker_batch, POPULATE_TOPOLOGICAL_INDEX_MARKER);
	}
	db["global"]
		.try_apply_batch(marker_batch)
		.map_err(|e| err!(Database("Failed to commit event-store migration markers: {e}")))?;

	// Phase 1 above writes `roomid_topologicalorder_pducount` entries using an
	// ad-hoc key layout (shortroomid ++ raw depth ++ raw count bytes), not the
	// canonical `TimelineKey`-based encoding `populate_topological_index` (and
	// every read-path helper, e.g. `Data::topo_pducount_key`) expects. On a
	// normal upgrade `populate_topological_index` runs right after this and
	// rebuilds the whole index, so only clear its marker when this invocation
	// actually wrote timeline entries that require that rebuild. If no legacy
	// timeline PDUs were migrated (`timeline == 0`), clearing the marker would
	// force a full rebuild on every boot whenever `eventid_pdu` stays empty.
	db.db.sort()?;
	Ok(())
}

const POPULATE_TOPOLOGICAL_INDEX_MARKER: &[u8] = b"populate_topological_index_v4";
const POPULATE_SHORTPREVEVENTS_MARKER: &[u8] = b"populate_shortprevevents";

/// Build the short-event-id -> short-prev-event-id index from the canonical
/// PDU store. This is deliberately a separate migration from the topological
/// index migration: the latter only needs metadata and cannot reconstruct
/// prev_events.
async fn populate_shortprevevents(services: &Services) -> Result<()> {
	const BATCH_SIZE: usize = 10_000;

	info!("Starting migration to populate shorteventid_shortprevevents...");

	let db = &services.db;
	let eventid_pdu = db.deprecated("eventid_pdu")?.clone();
	let shorteventid_shortprevevents = db["shorteventid_shortprevevents"].clone();
	let cork = db.cork_and_sync();
	let stream = eventid_pdu.raw_stream();
	pin_mut!(stream);

	let mut processed = 0_usize;

	loop {
		let mut entries = Vec::with_capacity(BATCH_SIZE);
		while entries.len() < BATCH_SIZE {
			let Some(entry) = stream.next().await else { break };
			let (event_id_bytes, pdu_json_bytes) = entry.map_err(|e| {
				err!(Database("Failed to read eventid_pdu during short-prev migration: {e}"))
			})?;
			let event_id_string = std::str::from_utf8(&event_id_bytes).map_err(|e| {
				err!(Database("Invalid event ID UTF-8 during short-prev migration: {e}"))
			})?;
			let event_id = OwnedEventId::parse(event_id_string).map_err(|e| {
				err!(Database(
					"Invalid event ID during short-prev migration: {event_id_string}: {e}"
				))
			})?;

			// Do not silently skip an unreadable PDU. Leaving the marker unset makes
			// the migration retryable after the underlying record is repaired.
			let pdu = database::from_json_slice::<conduwuit::PduEvent>(&pdu_json_bytes).map_err(
				|e| {
					err!(Database(
						"Cannot decode eventid_pdu during short-prev migration: {event_id}: {e}"
					))
				},
			)?;

			// Only the DAG edges are needed below; retaining the decoded PDU would
			// pin up to BATCH_SIZE full event bodies in memory at once.
			let prev_events = pdu.prev_events().map(ToOwned::to_owned).collect::<Vec<_>>();
			entries.push((event_id, prev_events));
		}

		if entries.is_empty() {
			break;
		}

		let short_event_ids = services
			.rooms
			.short
			.multi_get_or_create_shorteventid(entries.iter().map(|(event_id, _)| event_id))
			.collect::<Vec<_>>()
			.await;

		let mut prev_event_ids = Vec::new();
		let mut prev_ranges = Vec::with_capacity(entries.len());
		for (_, prev_events) in &entries {
			let start = prev_event_ids.len();
			prev_event_ids.extend(prev_events.iter());
			prev_ranges.push(start..prev_event_ids.len());
		}
		let prev_short_ids = services
			.rooms
			.short
			.multi_get_or_create_shorteventid(prev_event_ids.iter().copied())
			.collect::<Vec<_>>()
			.await;

		let mut batch = database::Batch::new();
		for (short_event_id, range) in short_event_ids.iter().zip(prev_ranges) {
			let key = short_event_id.to_be_bytes();
			let value = prev_short_ids[range]
				.iter()
				.flat_map(|short_id| short_id.to_be_bytes())
				.collect::<Vec<_>>();
			shorteventid_shortprevevents.batch_put(&mut batch, &key, &value);
		}

		shorteventid_shortprevevents.apply_batch(batch);
		processed = processed.saturating_add(entries.len());
		info!("Populated short-prev index for {processed} events...");
	}

	info!("Successfully populated short-prev index for {processed} events.");
	db["global"].insert(POPULATE_SHORTPREVEVENTS_MARKER, []);
	drop(cork);
	db.db.sort()?;
	Ok(())
}

async fn clear_topological_index_rows<S>(
	roomid_topologicalorder_pducount: &database::Map,
	stream: S,
) -> Result<usize>
where
	S: Stream<Item = Result<KeyVal<'static>>> + Send,
{
	const BATCH_SIZE: usize = 10_000;
	pin_mut!(stream);
	let mut cleared: usize = 0;
	let mut clear_batch = database::Batch::new();
	while let Some(row) = stream.next().await {
		let (key, _) = row.map_err(|e| {
			err!(Database(
				"Failed to scan roomid_topologicalorder_pducount while clearing topological \
				 index: {e}"
			))
		})?;
		roomid_topologicalorder_pducount.batch_delete(&mut clear_batch, &key);
		cleared = cleared.saturating_add(1);
		if cleared.is_multiple_of(BATCH_SIZE) {
			let batch = std::mem::take(&mut clear_batch);
			roomid_topologicalorder_pducount
				.try_apply_batch(batch)
				.map_err(|e| {
					err!(Database("Failed to commit a topological index clear batch: {e}"))
				})?;
		}
	}
	roomid_topologicalorder_pducount
		.try_apply_batch(clear_batch)
		.map_err(|e| err!(Database("Failed to commit topological index clear batch: {e}")))?;
	Ok(cleared)
}

async fn rebuild_topological_index_rows<S>(
	roomid_topologicalorder_pducount: &database::Map,
	eventid_metadata: &database::Map,
	stream: S,
) -> Result<(usize, usize)>
where
	S: Stream<Item = Result<KeyVal<'static>>> + Send,
{
	const BATCH_SIZE: usize = 10_000;

	pin_mut!(stream);
	let mut total_migrated: usize = 0;
	let mut missing_metadata: usize = 0;
	let mut batch_entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(BATCH_SIZE);
	let mut write_batch = database::Batch::new();

	loop {
		// Collect a batch of entries from the stream
		batch_entries.clear();
		while batch_entries.len() < BATCH_SIZE {
			match stream.next().await {
				| Some(Ok((pdu_id_bytes, event_id_bytes))) => {
					batch_entries.push((pdu_id_bytes.clone(), event_id_bytes.clone()));
				},
				| Some(Err(e)) => {
					return Err(err!(Database(
						"Failed to scan room_pducount_eventid while rebuilding topological \
						 index: {e}"
					)));
				},
				| None => break,
			}
		}

		if batch_entries.is_empty() {
			break;
		}

		// Batch-fetch all metadata for this batch
		let meta_keys: Vec<&[u8]> = batch_entries
			.iter()
			.map(|(_, eid)| eid.as_slice())
			.collect();

		for (i, meta_result) in eventid_metadata
			.get_batch_blocking(meta_keys.iter().copied())
			.enumerate()
		{
			let meta_handle = match meta_result {
				| Ok(handle) => handle,
				| Err(e) if e.is_not_found() => {
					missing_metadata = missing_metadata.saturating_add(1);
					continue;
				},
				| Err(e) => {
					return Err(err!(Database(
						"Failed to read eventid_metadata while rebuilding topological index: {e}"
					)));
				},
			};

			let mut meta = crate::rooms::timeline::EventMetadata::from_bincode(&meta_handle)
				.map_err(|e| {
					err!(
						Database(
							"Failed to decode eventid_metadata while rebuilding topological \
							 index 						 for {:?}: {e}",
							String::from_utf8_lossy(&batch_entries[i].1),
						)
					)
				})?;

			let pdu_id_bytes = &batch_entries[i].0;
			let mut shortroomid = [0_u8; 8];
			shortroomid.copy_from_slice(&pdu_id_bytes[0..8]);

			let mut count_bytes = [0_u8; 8];
			if pdu_id_bytes.len() == 24 {
				count_bytes.copy_from_slice(&pdu_id_bytes[16..24]);
			} else {
				count_bytes.copy_from_slice(&pdu_id_bytes[8..16]);
			}

			let global_depth: u64 = meta.depth;
			let stream_ordering =
				i64::from_be_bytes(conduwuit::PduCount::offset_binary_encoding(count_bytes));
			let timeline_key = conduwuit::pdu::TimelineKey::new(global_depth, stream_ordering);

			// `eventid_pduid` is only a partial locator map in some v19
			// databases, so the older PDU-count backfill cannot repair these
			// rows. The authoritative stream key already carries the count:
			// store it for normal events and leave backfilled events empty.
			let pdu_count = match conduwuit::PduCount::from_signed(stream_ordering) {
				| conduwuit::PduCount::Normal(count) => Some(count),
				| conduwuit::PduCount::Backfilled(_) => None,
			};

			let mut topo_key = Vec::with_capacity(24);
			topo_key.extend_from_slice(&shortroomid);
			topo_key.extend_from_slice(&timeline_key.to_be_bytes());

			roomid_topologicalorder_pducount.batch_put(
				&mut write_batch,
				&topo_key,
				batch_entries[i].1.as_slice(),
			);
			meta.deprecated_local_topo_depth = global_depth;
			meta.pdu_count = pdu_count;
			if let Ok(metadata_bytes) = bincode::serialize(&meta) {
				eventid_metadata.batch_put(
					&mut write_batch,
					batch_entries[i].1.as_slice(),
					metadata_bytes,
				);
			}

			total_migrated = total_migrated.saturating_add(1);
			if total_migrated.is_multiple_of(BATCH_SIZE) {
				let batch = std::mem::take(&mut write_batch);
				roomid_topologicalorder_pducount
					.try_apply_batch(batch)
					.map_err(|e| {
						err!(Database("Failed to commit topological index rebuild batch: {e}"))
					})?;
				info!("Migrated {} events to topological index...", total_migrated);
			}
		}
	}
	roomid_topologicalorder_pducount
		.try_apply_batch(write_batch)
		.map_err(|e| err!(Database("Failed to commit topological index rebuild: {e}")))?;
	Ok((total_migrated, missing_metadata))
}

async fn populate_topological_index(services: &Services) -> Result<()> {
	info!("Starting migration to populate roomid_topologicalorder_pducount...");
	let db = &services.db;
	match db["global"].exists_blocking(POPULATE_TOPOLOGICAL_INDEX_MARKER) {
		| Ok(()) => return Ok(()),
		| Err(e) if e.is_not_found() => {},
		| Err(e) => return Err(e),
	}
	let room_pducount_eventid = db["room_pducount_eventid"].clone();
	let eventid_metadata = db["eventid_metadata"].clone();
	let roomid_topologicalorder_pducount = db["roomid_topologicalorder_pducount"].clone();
	let cork = db.cork_and_sync();

	// First, completely clear the old broken index (the byte encoding has changed).
	let cleared = clear_topological_index_rows(
		&roomid_topologicalorder_pducount,
		roomid_topologicalorder_pducount.raw_stream(),
	)
	.await?;
	info!("Cleared {cleared} old entries from topological index to prepare for rebuild.");

	let (total_migrated, missing_metadata) = rebuild_topological_index_rows(
		&roomid_topologicalorder_pducount,
		&eventid_metadata,
		room_pducount_eventid.raw_stream(),
	)
	.await?;

	info!(
		"Successfully populated topological index for {total_migrated} events \
		 ({missing_metadata} missing metadata)."
	);
	db["global"].insert(POPULATE_TOPOLOGICAL_INDEX_MARKER, []);
	drop(cork);
	db.db.sort()?;
	Ok(())
}

const POPULATE_PDU_COUNT_IN_METADATA_MARKER: &[u8] = b"populate_pdu_count_in_metadata";

async fn populate_pdu_count_in_metadata(services: &Services) -> Result<()> {
	const BATCH_SIZE: usize = 1000;

	let db = &services.db;
	match db["global"].exists_blocking(POPULATE_PDU_COUNT_IN_METADATA_MARKER) {
		| Ok(()) => return Ok(()),
		| Err(e) if e.is_not_found() => {},
		| Err(e) => return Err(e),
	}

	info!("Starting migration to populate pdu_count in EventMetadata from eventid_pduid...");

	let eventid_pduid = db["eventid_pduid"].clone();
	let eventid_metadata = db["eventid_metadata"].clone();

	let _cork = db.cork_and_sync();

	let stream = eventid_pduid.raw_stream();
	pin_mut!(stream);

	let mut migrated: usize = 0;
	let mut skipped: usize = 0;
	let mut missing_meta: usize = 0;
	let mut batch_entries: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(BATCH_SIZE);

	loop {
		batch_entries.clear();
		while batch_entries.len() < BATCH_SIZE {
			match stream.next().await {
				| Some(Ok((event_id_bytes, pdu_id_bytes))) => {
					batch_entries.push((event_id_bytes.clone(), pdu_id_bytes.clone()));
				},
				| Some(Err(e)) => {
					return Err(err!(Database(
						"Failed to scan eventid_pduid while populating pdu_count in metadata: \
						 {e}"
					)));
				},
				| None => break,
			}
		}

		if batch_entries.is_empty() {
			break;
		}

		// Batch-fetch all metadata
		let meta_keys: Vec<&[u8]> = batch_entries
			.iter()
			.map(|(eid, _)| eid.as_slice())
			.collect();

		for (i, meta_result) in eventid_metadata
			.get_batch_blocking(meta_keys.iter().copied())
			.enumerate()
		{
			let meta_handle = match meta_result {
				| Ok(handle) => handle,
				| Err(e) if e.is_not_found() => {
					missing_meta = missing_meta.saturating_add(1);
					continue;
				},
				| Err(e) => {
					return Err(err!(Database(
						"Failed to read eventid_metadata while populating pdu_count: {e}"
					)));
				},
			};

			let mut meta = crate::rooms::timeline::EventMetadata::from_bincode(&meta_handle)
				.map_err(|e| {
					err!(Database(
						"Failed to decode eventid_metadata while populating pdu_count for 						 {:?}: {e}",
						String::from_utf8_lossy(&batch_entries[i].0),
					))
				})?;

			if meta.pdu_count.is_some() {
				skipped = skipped.saturating_add(1);
				continue;
			}

			let pdu_id_bytes = &batch_entries[i].1;
			if pdu_id_bytes.len() != 16 && pdu_id_bytes.len() != 24 {
				skipped = skipped.saturating_add(1);
				continue;
			}
			let mut count_bytes = [0_u8; 8];
			let signed_count = if pdu_id_bytes.len() == 24 {
				// Pre-unification 24-byte backfill key: two's-complement count.
				count_bytes.copy_from_slice(&pdu_id_bytes[16..24]);
				i64::from_be_bytes(count_bytes)
			} else {
				// `unify_raw_pdu_id_16_byte` has already rewritten the locator
				// to the canonical offset-binary encoding.
				count_bytes.copy_from_slice(&pdu_id_bytes[8..16]);
				i64::from_be_bytes(conduwuit::PduCount::offset_binary_encoding(count_bytes))
			};
			// `unsigned_abs()` here would fold Backfilled(-n) and Normal(n) onto
			// the same Some(n), which then fails `matches_timeline_position`'s
			// `Backfilled(_) => self.pdu_count.is_none()` arm for every
			// backfilled event this migration touches (dropping them from
			// topological pagination). Only Normal counts get a stored value;
			// Backfilled counts stay None, matching every other write site
			// (insert_pdu, replace_pdu, reindex.rs, reorder.rs).
			meta.pdu_count = match conduwuit::PduCount::from_signed(signed_count) {
				| conduwuit::PduCount::Normal(x) => Some(x),
				| conduwuit::PduCount::Backfilled(_) => None,
			};

			if let Ok(new_bytes) = bincode::serialize(&meta) {
				eventid_metadata.insert(&batch_entries[i].0, new_bytes);
			}

			migrated = migrated.saturating_add(1);
			if migrated.is_multiple_of(10000) {
				info!("Migrated {migrated} events pdu_count into metadata...");
			}
		}
	}

	info!(
		"Successfully populated pdu_count for {migrated} events ({skipped} already set, \
		 {missing_meta} missing metadata)."
	);
	db["global"].insert(POPULATE_PDU_COUNT_IN_METADATA_MARKER, []);
	db.db.sort()?;
	Ok(())
}

async fn db_lt_12(services: &Services) -> Result<()> {
	for username in &services
		.users
		.list_local_users()
		.collect::<Vec<OwnedUserId>>()
		.await
	{
		let user = match UserId::parse_with_server_name(username.as_str(), &services.server.name)
		{
			| Ok(u) => u,
			| Err(e) => {
				warn!("Invalid username {username}: {e}");
				continue;
			},
		};

		let mut account_data: PushRulesEvent = services
			.account_data
			.get_global(&user, GlobalAccountDataEventType::PushRules)
			.await
			.expect("Username is invalid");

		let rules_list = &mut account_data.content.global;

		//content rule
		{
			let content_rule_transformation =
				[".m.rules.contains_user_name", ".m.rule.contains_user_name"];

			let rule = rules_list.content.get(content_rule_transformation[0]);

			if let Some(rule) = rule {
				let mut rule = rule.clone();
				content_rule_transformation[1].clone_into(&mut rule.rule_id);
				rules_list
					.content
					.shift_remove(content_rule_transformation[0]);

				rules_list.content.insert(rule);
			}
		}

		//underride rules
		{
			let underride_rule_transformation = [
				[".m.rules.call", ".m.rule.call"],
				[".m.rules.room_one_to_one", ".m.rule.room_one_to_one"],
				[".m.rules.encrypted_room_one_to_one", ".m.rule.encrypted_room_one_to_one"],
				[".m.rules.message", ".m.rule.message"],
				[".m.rules.encrypted", ".m.rule.encrypted"],
			];

			for transformation in underride_rule_transformation {
				let rule = rules_list.underride.get(transformation[0]);
				if let Some(rule) = rule {
					let mut rule = rule.clone();
					transformation[1].clone_into(&mut rule.rule_id);
					rules_list.underride.shift_remove(transformation[0]);
					rules_list.underride.insert(rule);
				}
			}
		}

		services
			.account_data
			.update(
				None,
				&user,
				GlobalAccountDataEventType::PushRules.to_string().into(),
				&slipstream::codec::to_value(&account_data),
			)
			.await?;
	}

	services.globals.db.bump_database_version(12);
	info!("Migration: 11 -> 12 finished");
	Ok(())
}

async fn db_lt_13(services: &Services) -> Result<()> {
	for username in &services
		.users
		.list_local_users()
		.collect::<Vec<OwnedUserId>>()
		.await
	{
		let user = match UserId::parse_with_server_name(username.as_str(), &services.server.name)
		{
			| Ok(u) => u,
			| Err(e) => {
				warn!("Invalid username {username}: {e}");
				continue;
			},
		};

		let mut account_data: PushRulesEvent = services
			.account_data
			.get_global(&user, GlobalAccountDataEventType::PushRules)
			.await
			.expect("Username is invalid");

		let user_default_rules = Ruleset::server_default(user.as_str());
		account_data
			.content
			.global
			.update_with_server_default(user_default_rules);

		services
			.account_data
			.update(
				None,
				&user,
				GlobalAccountDataEventType::PushRules.to_string().into(),
				&slipstream::codec::to_value(&account_data),
			)
			.await?;
	}

	services.globals.db.bump_database_version(13);
	info!("Migration: 12 -> 13 finished");
	Ok(())
}

async fn fix_bad_double_separator_rows<'a, S>(
	roomuserid_joined: &'a database::Map,
	stream: S,
	batch: &mut database::Batch<'a>,
) -> Result<usize>
where
	S: Stream<Item = Result<KeyVal<'static>>> + Send,
{
	pin_mut!(stream);
	let mut iter_count: usize = 0;
	while let Some(row) = stream.next().await {
		let (key, value) = row.map_err(|e| {
			err!(Database("Failed to scan roomuserid_joined while fixing double separators: {e}"))
		})?;
		let mut key = key.clone();
		iter_count = iter_count.saturating_add(1);
		debug_info!(%iter_count);
		let first_sep_index = key
			.iter()
			.position(|&i| i == 0xFF)
			.expect("found 0xFF delim");

		if key
			.iter()
			.get(first_sep_index..=first_sep_index.saturating_add(1))
			.copied()
			.collect_vec()
			== vec![0xFF, 0xFF]
		{
			debug_warn!("Found bad key: {key:?}");
			roomuserid_joined.batch_delete(batch, &key);

			key.remove(first_sep_index);
			debug_warn!("Fixed key: {key:?}");
			roomuserid_joined.batch_put(batch, &key, value);
		}
	}
	Ok(iter_count)
}

async fn fix_bad_double_separator_in_state_cache(services: &Services) -> Result<()> {
	let db = &services.db;
	match db["global"].exists_blocking(b"fix_bad_double_separator_in_state_cache") {
		| Ok(()) => return Ok(()),
		| Err(e) if e.is_not_found() => {},
		| Err(e) => return Err(e),
	}

	info!("Fixing bad double separator in state_cache roomuserid_joined");

	let roomuserid_joined = db["roomuserid_joined"].clone();
	let _cork = db.cork_and_sync();

	let mut batch = database::Batch::new();
	fix_bad_double_separator_rows(&roomuserid_joined, roomuserid_joined.raw_stream(), &mut batch)
		.await?;
	db["global"].batch_put(&mut batch, b"fix_bad_double_separator_in_state_cache", b"");
	roomuserid_joined.try_apply_batch(batch).map_err(|e| {
		err!(Database("Failed to commit roomuserid_joined double-separator repair: {e}"))
	})?;

	db.db.sort()?;

	info!("Finished fixing");
	Ok(())
}

async fn retroactively_fix_bad_data_from_roomuserid_joined(services: &Services) -> Result<()> {
	info!("Retroactively fixing bad data from broken roomuserid_joined");

	let db = &services.db;
	let _cork = db.cork_and_sync();

	let room_ids = services.rooms.metadata.iter_ids().collect::<Vec<_>>().await;

	for room_id in &room_ids {
		debug_info!("Fixing room {room_id}");

		let users_in_room: Vec<OwnedUserId> = services
			.rooms
			.state_cache
			.room_members(room_id)
			.collect()
			.await;

		let joined_members = users_in_room
			.iter()
			.stream()
			.filter(|user_id| {
				services
					.rooms
					.state_accessor
					.get_member(room_id, user_id)
					.map(|member| {
						member.is_ok_and(|member| member.membership == MembershipState::Join)
					})
			})
			.collect::<Vec<_>>()
			.await;

		let non_joined_members = users_in_room
			.iter()
			.stream()
			.filter(|user_id| {
				services
					.rooms
					.state_accessor
					.get_member(room_id, user_id)
					.map(|member| {
						member.is_ok_and(|member| member.membership == MembershipState::Join)
					})
			})
			.collect::<Vec<_>>()
			.await;

		for user_id in &joined_members {
			debug_info!("User is joined, marking as joined");
			services
				.rooms
				.state_cache
				.mark_as_joined(user_id, room_id)
				.await;
		}

		for user_id in &non_joined_members {
			debug_info!("User is left or banned, marking as left");
			services
				.rooms
				.state_cache
				.mark_as_left(user_id, room_id, None)
				.await;
		}
	}

	for room_id in &room_ids {
		debug_info!(
			"Updating joined count for room {room_id} to fix servers in room after correcting \
			 membership states"
		);

		services
			.rooms
			.state_cache
			.update_joined_count(room_id)
			.await;
	}

	db.db.sort()?;
	db["global"].insert(b"retroactively_fix_bad_data_from_roomuserid_joined", []);

	info!("Finished fixing");
	Ok(())
}

async fn fix_referencedevents_missing_sep(services: &Services) -> Result {
	info!("Fixing missing record separator between room_id and event_id in referencedevents");

	let db = &services.db;
	let cork = db.cork_and_sync();

	let referencedevents = db["referencedevents"].clone();

	let totals: (usize, usize) = (0, 0);
	let (total, fixed) = referencedevents
		.raw_stream()
		.expect_ok()
		.enumerate()
		.ready_fold(totals, |mut a, (i, (key, val))| {
			debug_assert!(val.is_empty(), "expected no value");

			let has_sep = key.contains(&database::SEP);

			if !has_sep {
				let key_str = std::str::from_utf8(&key).expect("key not utf-8");
				let room_id_len = key_str.find('$').expect("missing '$' in key");
				let (room_id, event_id) = key_str.split_at(room_id_len);
				debug!(?a, "fixing {room_id}, {event_id}");

				let new_key = (room_id, event_id);
				referencedevents.put_raw(new_key, val);
				referencedevents.remove(&key);
			}

			a.0 = cmp::max(i, a.0);
			a.1 = a.1.saturating_add((!has_sep).into());
			a
		})
		.await;

	drop(cork);
	info!(?total, ?fixed, "Fixed missing record separators in 'referencedevents'.");

	db["global"].insert(b"fix_referencedevents_missing_sep", []);
	db.db.sort()
}

async fn fix_readreceiptid_readreceipt_duplicates(services: &Services) -> Result {
	info!("Fixing undeleted entries in readreceiptid_readreceipt...");

	let db = &services.db;
	let cork = db.cork_and_sync();
	let readreceiptid_readreceipt = db["readreceiptid_readreceipt"].clone();
	let iter = readreceiptid_readreceipt.rev_raw_stream();
	let (mut total, mut fixed): (usize, usize) = (0, 0);
	pin_mut!(iter);

	let mut seen = std::collections::HashSet::new();
	let mut current_room: Option<Vec<u8>> = None;

	while let Some((key, _)) = iter.try_next().await? {
		let sep1 = key.iter().position(|&b| b == database::SEP);
		let Some(sep1) = sep1 else {
			continue;
		};

		let room_id_bytes = &key[..sep1];

		if Some(room_id_bytes) != current_room.as_deref() {
			seen.clear();
			current_room = Some(room_id_bytes.to_vec());
		}

		let count_start = sep1.saturating_add(1);
		let count_end = count_start.saturating_add(8);
		if key.len() <= count_end || key[count_end] != database::SEP {
			continue;
		}
		let user_id_bytes = &key[count_end.saturating_add(1)..];

		if !seen.insert(user_id_bytes.to_vec()) {
			readreceiptid_readreceipt.del(key);
			fixed = fixed.saturating_add(1);
		}
		total = total.saturating_add(1);
	}

	drop(cork);
	info!(?total, ?fixed, "Fixed undeleted entries in readreceiptid_readreceipt.");

	db["global"].insert(b"fix_readreceiptid_readreceipt_duplicates", []);
	db.db.sort()
}

const FIXED_CORRUPT_MSC4133_FIELDS_MARKER: &[u8] = b"fix_corrupt_msc4133_fields";
async fn fix_corrupt_msc4133_fields(services: &Services) -> Result {
	// Due to an old bug, some conduwuit databases have `us.cloke.msc4175.tz` user
	// profile fields with raw strings instead of quoted JSON ones.
	// This migration fixes that.

	use slipstream::{codec::from_slice, json::Value};
	type KeyVal<'a> = ((OwnedUserId, String), Vec<u8>);

	info!("Fixing corrupted `us.cloke.msc4175.tz` fields...");

	let db = &services.db;
	let cork = db.cork_and_sync();
	let useridprofilekey_value = db["useridprofilekey_value"].clone();

	let (total, fixed) = useridprofilekey_value
		.stream()
		.try_fold(
			(0_usize, 0_usize),
			async |(mut total, mut fixed),
			       ((user, key), value): KeyVal<'_>|
			       -> Result<(usize, usize)> {
				match from_slice::<Value>(&value) {
					// corrupted timezone field
					| Err(_) if key == "us.cloke.msc4175.tz" => {
						let new_value = Value::String(String::from_utf8(value)?);
						useridprofilekey_value.put((user, key), Json(new_value));
						fixed = fixed.saturating_add(1);
					},
					// corrupted value for some other key
					| Err(error) => {
						warn!(
							"deleting MSC4133 key {} for user {} due to deserialization \
							 failure: {}",
							key, user, error
						);
						useridprofilekey_value.del((user, key));
					},
					// other key with no issues
					| Ok(_) => {
						// do nothing
					},
				}

				total = total.saturating_add(1);

				Ok((total, fixed))
			},
		)
		.await?;

	drop(cork);
	info!(?total, ?fixed, "Fixed corrupted `us.cloke.msc4175.tz` fields.");

	db["global"].insert(FIXED_CORRUPT_MSC4133_FIELDS_MARKER, []);
	db.db.sort()?;
	Ok(())
}

const POPULATED_USERROOMID_LEFTSTATE_TABLE_MARKER: &str = "populate_userroomid_leftstate_table";
async fn populate_userroomid_leftstate_table(services: &Services) -> Result {
	type KeyVal<'a> = (Key<'a>, Raw<Option<Pdu>>);
	type Key<'a> = (OwnedUserId, OwnedRoomId);

	let db = &services.db;
	let cork = db.cork_and_sync();
	let userroomid_leftstate = db["userroomid_leftstate"].clone();

	let total = userroomid_leftstate
		.stream()
		.try_fold(
			0_usize,
			async |mut total: usize, ((user_id, room_id), state): KeyVal<'_>| -> Result<usize> {
				if state.deserialize_as::<Option<Pdu>>().is_err() {
					// The cached leave event is corrupted. Try to reconstruct it from
					// the room's current membership state when a HAMT root is already
					// available (fresh/migrated rooms with a `roomid_roothandle`
					// entry). Otherwise the legacy read chain that used to repair this
					// was removed by the HAMT cutover, so we drop the bad entry — the
					// leave event remains in the timeline and is recovered at runtime
					// once the HAMT migration has run.
					let repaired = match services.rooms.state.get_room_state_hamt(&room_id).await
					{
						| Ok(root_handle) => services
							.rooms
							.state_accessor
							.state_get_in_room_hamt(
								&room_id,
								&root_handle,
								&StateEventType::RoomMember,
								user_id.as_str(),
							)
							.await
							.ok(),
						| Err(_) => None,
					};

					match repaired {
						| Some(leave)
							if leave.get_content::<RoomMemberEventContent>().is_ok_and(
								|content| content.membership == MembershipState::Leave,
							) =>
						{
							userroomid_leftstate.put((&user_id, &room_id), Json(leave));
							warn!(
								%room_id,
								%user_id,
								"repaired corrupted cached leave event from room state"
							);
						},
						| _ => {
							warn!(
								%room_id,
								%user_id,
								"room cached as left has a corrupted leave event, removing \
								 cache entry"
							);
							userroomid_leftstate.del((&user_id, &room_id));
						},
					}
				}

				total = total.saturating_add(1);
				Ok(total)
			},
		)
		.await?;

	drop(cork);
	info!(?total, "Verified entries in `userroomid_leftstate`.");

	db["global"].insert(POPULATED_USERROOMID_LEFTSTATE_TABLE_MARKER, []);
	db.db.sort()?;
	Ok(())
}

const FIXED_LOCAL_INVITE_STATE_MARKER: &str = "fix_local_invite_state";
async fn fix_local_invite_state(services: &Services) -> Result {
	type InviteKeyVal = ((OwnedUserId, OwnedRoomId), Raw<Vec<Raw<AnyStrippedStateEvent>>>);

	// Clean up the effects of !1249 by caching stripped state for invites

	let db = &services.db;
	let cork = db.cork_and_sync();
	let userroomid_invitestate = services.db["userroomid_invitestate"].clone();

	// for each user invited to a room
	let fixed =  userroomid_invitestate.stream()
		// if they're a local user on this homeserver
		.try_filter(|((user_id, _), _): &InviteKeyVal| ready(services.globals.user_is_local(user_id)))
		.and_then(async |((user_id, room_id), stripped_state): InviteKeyVal| Ok::<_,
			conduwuit::Error>((user_id.clone(), room_id.clone(), stripped_state.deserialize_as::<Vec<Raw<AnyStrippedStateEvent>>>
		().unwrap_or_else(|e| {
			trace!("Failed to deserialize: {:?}", stripped_state.get());
			warn!(
				%user_id,
				%room_id,
				"Failed to deserialize stripped state for invite, removing from db: {e}"
			);
			userroomid_invitestate.del((user_id, room_id));
			vec![]
		}))))
		.try_fold(0_usize, async |mut fixed, (user_id, room_id, stripped_state)| {
			// and their invite state is None
			if stripped_state.is_empty()
				// and they are actually invited to the room
				&& let Ok(membership_event) = services.rooms.state_accessor.room_state_get(&room_id, &StateEventType::RoomMember, user_id.as_str()).await
				&& membership_event.get_content::<RoomMemberEventContent>().is_ok_and(|content| content.membership == MembershipState::Invite)
				// and the invite was sent by a local user
				&& services.globals.user_is_local(&membership_event.sender) {

				// build and save stripped state for their invite in the database
				let stripped_state = services.rooms.state.summary_stripped(&membership_event, &room_id).await;
				userroomid_invitestate.put((&user_id, &room_id), Json(stripped_state));
				fixed = fixed.saturating_add(1);
			}

			Ok(fixed)
		})
		.await?;

	drop(cork);
	info!(?fixed, "Fixed local invite state cache entries.");

	db["global"].insert(FIXED_LOCAL_INVITE_STATE_MARKER, []);
	db.db.sort()?;
	Ok(())
}

async fn db_lt_19(services: &Services) -> Result<()> {
	info!("Running v19 cleanup migration...");
	let db = &services.db;
	let eventid_status = db.deprecated("eventid_status")?.clone();
	let cork = db.cork_and_sync();

	if db.db.cf_exists("softfailedeventids") {
		if let Ok(softfailedeventids) = database::Map::open(&db.db, "softfailedeventids") {
			let softfailed_stream = softfailedeventids.raw_stream();
			pin_mut!(softfailed_stream);

			let mut batch = database::Batch::new();
			let mut batch_count = 0_usize;

			while let Some(item) = softfailed_stream.next().await {
				let (event_id_bytes, _) = item?;

				// `eventid_status` already carries a verdict for this event:
				// leave it alone so the existing (possibly more specific)
				// verdict is preserved. Only `NotFound` / an empty record is
				// treated as "absent"; any other read error is a real failure
				// we must not paper over by synthesizing `Unknown`.
				let already_has_status = match eventid_status.get_blocking(&event_id_bytes) {
					| Ok(bytes) => !bytes.is_empty(),
					| Err(e) if e.is_not_found() => false,
					| Err(e) => {
						return Err(err!(
							"Failed reading eventid_status while folding softfailedeventids: {e}"
						));
					},
				};
				if already_has_status {
					continue;
				}

				// An event can be listed in `softfailedeventids` while a more
				// specific verdict (Rejected or a typed SoftFailed code) already
				// lives in its `eventid_metadata.status`. Writing a blanket
				// SoftFail(Unknown) here would clobber that and, because the v21
				// fold reads `eventid_status` before `eventid_metadata`, end up
				// hiding the real verdict. Only synthesize `Unknown` when no
				// stronger verdict is present; otherwise leave the row alone so
				// the v21 migration can fold the stored verdict verbatim.
				let metadata_has_verdict = db["eventid_metadata"]
					.get_blocking(&event_id_bytes)
					.ok()
					.and_then(|bytes| bincode::deserialize::<EventMetadataV20>(&bytes).ok())
					.is_some_and(|legacy| {
						!matches!(
							legacy.status,
							EventStatusV20::Pending | EventStatusV20::Accepted
						)
					});
				if metadata_has_verdict {
					continue;
				}

				eventid_status.batch_put(&mut batch, &event_id_bytes, [
					1_u8,
					crate::rooms::pdu_metadata::SoftFailCode::Unknown.to_u8(),
				]);
				batch_count = batch_count.saturating_add(1);

				if batch_count >= 1000 {
					eventid_status.apply_batch(batch);
					batch = database::Batch::new();
					batch_count = 0;
				}
			}
			eventid_status.apply_batch(batch);
		}

		db.db
			.drop_cf("softfailedeventids")
			.unwrap_or_else(|e| warn!("Failed to drop softfailedeventids: {e}"));
	}

	// Drop eventid_receivecount if it exists
	if db.db.cf_exists("eventid_receivecount") {
		db.db
			.drop_cf("eventid_receivecount")
			.unwrap_or_else(|e| warn!("Failed to drop eventid_receivecount: {e}"));
	}

	// Drop roomid_outliereventid — outlier tracking now uses
	// eventid_metadata.is_outlier
	if db.db.cf_exists("roomid_outliereventid") {
		db.db
			.drop_cf("roomid_outliereventid")
			.unwrap_or_else(|e| warn!("Failed to drop roomid_outliereventid: {e}"));
	}

	drop(cork);
	info!("v19 cleanup migration completed.");

	services.globals.db.bump_database_version(19);
	Ok(())
}

/// Legacy `EventMetadata` layout (v20) that still carried the single-slot
/// `status: EventStatus` field, used only to read pre-v21 rows during
/// `db_lt_21`. Field order replicates the exact on-disk layout of the old
/// struct so legacy rows deserialize correctly.
mod owned_event_id_option {
	use serde::{Deserialize, Deserializer, Serialize, Serializer};
	use slipstream::OwnedEventId;

	#[allow(clippy::ref_option)]
	pub(super) fn serialize<S>(
		value: &Option<OwnedEventId>,
		serializer: S,
	) -> Result<S::Ok, S::Error>
	where
		S: Serializer,
	{
		value
			.as_ref()
			.map(ToString::to_string)
			.serialize(serializer)
	}

	pub(super) fn deserialize<'de, D>(deserializer: D) -> Result<Option<OwnedEventId>, D::Error>
	where
		D: Deserializer<'de>,
	{
		Option::<String>::deserialize(deserializer)?
			.map(|value| OwnedEventId::parse(&value).map_err(serde::de::Error::custom))
			.transpose()
	}
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
struct EventMetadataV20 {
	short_room_id: u64,
	is_outlier: bool,
	origin_server_ts: slipstream::UInt,
	depth: slipstream::UInt,
	status: EventStatusV20,
	#[serde(with = "owned_event_id_option")]
	redacted_by: Option<OwnedEventId>,
	short_state_hash: Option<u64>,
	#[serde(default)]
	deprecated_local_topo_depth: u64,
	#[serde(default)]
	pdu_count: Option<u64>,
}

/// Older v19 layout. v19 databases can still contain rows written before the
/// EventStatus transition: the verdict was represented by independent boolean
/// fields plus human-readable reason strings. Those rows must be accepted by
/// v21 and their verdicts folded into the independent verdict maps.
#[derive(Debug, Clone, serde::Deserialize)]
struct EventMetadataV19 {
	short_room_id: u64,
	is_outlier: bool,
	origin_server_ts: slipstream::UInt,
	depth: slipstream::UInt,
	soft_failed: bool,
	rejected: bool,
	#[serde(with = "owned_event_id_option")]
	redacted_by: Option<OwnedEventId>,
	short_state_hash: Option<u64>,
	#[serde(default)]
	deprecated_local_topo_depth: u64,
	#[serde(default)]
	pdu_count: Option<u64>,
	#[serde(default)]
	_soft_fail_reason: String,
	#[serde(default)]
	_rejection_reason: String,
}

/// Pre-v19 layout. Some v19 databases retain rows written before the
/// topological-depth, PDU-count, and reason-string fields were added.
#[derive(Debug, Clone, serde::Deserialize)]
struct EventMetadataV18 {
	short_room_id: u64,
	is_outlier: bool,
	origin_server_ts: slipstream::UInt,
	depth: slipstream::UInt,
	soft_failed: bool,
	rejected: bool,
	#[serde(with = "owned_event_id_option")]
	redacted_by: Option<OwnedEventId>,
	short_state_hash: Option<u64>,
}

/// v19-era row without the PDU count and reason strings: the v18 fields followed
/// by the topological depth.
#[derive(Debug, Clone, serde::Deserialize)]
struct EventMetadataV19Short {
	short_room_id: u64,
	is_outlier: bool,
	origin_server_ts: slipstream::UInt,
	depth: slipstream::UInt,
	soft_failed: bool,
	rejected: bool,
	#[serde(with = "owned_event_id_option")]
	redacted_by: Option<OwnedEventId>,
	short_state_hash: Option<u64>,
	deprecated_local_topo_depth: u64,
}

#[derive(Debug)]
enum LegacyEventMetadata {
	V18(EventMetadataV18),
	V19Short(EventMetadataV19Short),
	V19(EventMetadataV19),
	V20(EventMetadataV20),
	Current,
}

/// Decode `value` as `T` only if `T` consumes every byte. `bincode::deserialize`
/// ignores trailing bytes, which lets a row of one layout pass as another.
fn decode_exact<'a, T: serde::Deserialize<'a>>(value: &'a [u8]) -> Option<T> {
	use bincode::Options as _;

	bincode::DefaultOptions::new()
		.with_fixint_encoding()
		.reject_trailing_bytes()
		.deserialize(value)
		.ok()
}

/// Identify an `eventid_metadata` row from its bytes alone. The database version
/// does not determine the layout: version 20 databases hold v19 rows, and an
/// interrupted upgrade can leave current rows under an old version. A row that
/// fits no layout, or more than one, is an error.
///
/// `tools/conduwuit-db-migrate` applies the same rules when it exports verdicts.
fn decode_event_metadata_for_v21(
	value: &[u8],
) -> std::result::Result<LegacyEventMetadata, String> {
	let mut matches: Vec<LegacyEventMetadata> = [
		decode_exact::<crate::rooms::timeline::EventMetadata>(value)
			.map(|_| LegacyEventMetadata::Current),
		decode_exact(value).map(LegacyEventMetadata::V20),
		decode_exact(value).map(LegacyEventMetadata::V19),
		decode_exact(value).map(LegacyEventMetadata::V19Short),
		decode_exact(value).map(LegacyEventMetadata::V18),
	]
	.into_iter()
	.flatten()
	.collect();

	match (matches.pop(), matches.is_empty()) {
		| (Some(metadata), true) => Ok(metadata),
		| (Some(_), false) => Err("the row fits more than one metadata layout".to_owned()),
		| (None, _) => Err("the row fits no supported metadata layout".to_owned()),
	}
}

/// Legacy single-slot event verdict (v20), mirroring the deleted `EventStatus`
/// enum's serde layout. Reuses the still-live `RejectionCode`/`SoftFailCode`
/// types because their serialized form is unchanged.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, Default)]
enum EventStatusV20 {
	#[default]
	Pending,
	Accepted,
	Rejected(crate::rooms::pdu_metadata::RejectionCode),
	SoftFailed(crate::rooms::pdu_metadata::SoftFailCode),
}

/// Set in the same transaction as the v21 `eventid_metadata` rewrite. Without
/// it a crash part-way through the rewrite leaves a mix of legacy and current
/// rows, and a rerun decodes those converted rows as legacy again.
const DB_LT_21_METADATA_MARKER: &[u8] = b"db_lt_21_metadata_layout";

/// v21: delete the single-slot `EventStatus` model. The verdict now lives
/// entirely in the independent `eventid_rejections` / `eventid_softfailed`
/// stores, and `EventMetadata` no longer carries a `status` field. This folds
/// the legacy `eventid_status` CF (2-byte records) and any legacy
/// `eventid_metadata.status` field into those stores, and rewrites every
/// `eventid_metadata` row into the status-less layout. The `eventid_status` CF
/// stays as a live-but-unused map to keep upgrade paths and restarts safe.
async fn db_lt_21(services: &Services) -> Result<()> {
	info!("Starting v21 migration (fold event status into independent stores)...");
	let db = &services.db;
	let eventid_status = db.deprecated("eventid_status")?.clone();
	// Hold the cork for the whole migration so the per-record inserts and
	// batched flushes below land in a single WAL flush instead of one per
	// record (prohibitively slow on databases with many legacy verdicts).
	let cork = db.cork_and_sync();

	let eventid_rejections = db.deprecated("eventid_rejections")?.clone();
	let eventid_softfailed = db.deprecated("eventid_softfailed")?.clone();
	let eventid_metadata = db["eventid_metadata"].clone();

	// Fold legacy `eventid_status` 2-byte records ([1, code] = soft-fail,
	// [2, code] = rejected) into the independent stores, skipping any entry the
	// independent store already records (fresh writes win).
	if db.db.cf_exists("eventid_status") {
		let stream = eventid_status.raw_stream();
		pin_mut!(stream);
		while let Some(item) = stream.next().await {
			let (event_id_bytes, value) = item.map_err(|e| {
				err!("Failed while reading legacy eventid_status during v21 migration: {e}")
			})?;
			if value.len() < 2 {
				continue;
			}
			match value[0] {
				| 1 if eventid_softfailed
					.get_blocking(&event_id_bytes)
					.is_not_found() =>
				{
					eventid_softfailed.insert(&event_id_bytes, [value[1]]);
				},
				| 2 if eventid_rejections
					.get_blocking(&event_id_bytes)
					.is_not_found() =>
				{
					eventid_rejections.insert(&event_id_bytes, [value[1]]);
				},
				| _ => {},
			}
		}
		info!("Folded legacy eventid_status records into independent stores.");
	}

	// Rewrite every `eventid_metadata` row into the status-less layout, folding
	// legacy verdicts into the independent stores as we go. Each row's layout is
	// read from its bytes; see `decode_event_metadata_for_v21`.
	//
	// The rewrite and its marker are one transaction. The batches below used to
	// commit every 1000 rows; after a crash the next start would decode the
	// already-converted rows as legacy and corrupt them.
	let metadata_done = db["global"].get(DB_LT_21_METADATA_MARKER).await.is_ok();
	if !metadata_done {
		let mut batch = database::Batch::new();
		let metadata_stream = eventid_metadata.raw_stream();
		pin_mut!(metadata_stream);
		while let Some(item) = metadata_stream.next().await {
			let (event_id_bytes, value) = item.map_err(|e| {
				err!("Failed while scanning eventid_metadata during v21 migration: {e}")
			})?;
			let legacy = match decode_event_metadata_for_v21(&value) {
				| Ok(LegacyEventMetadata::Current) => continue,
				| Ok(legacy) => legacy,
				| Err(error) => {
					return Err(err!(
						"Cannot convert an eventid_metadata row ({} bytes) during v21 \
						 migration: {error}",
						value.len(),
					));
				},
			};

			let (metadata, rejection, soft_failed) = match legacy {
				| LegacyEventMetadata::V18(legacy) => (
					crate::rooms::timeline::EventMetadata {
						short_room_id: legacy.short_room_id,
						is_outlier: legacy.is_outlier,
						origin_server_ts: legacy.origin_server_ts,
						depth: legacy.depth,
						redacted_by: legacy.redacted_by,
						short_state_hash: legacy.short_state_hash,
						deprecated_local_topo_depth: 0,
						pdu_count: None,
					},
					legacy
						.rejected
						.then_some(crate::rooms::pdu_metadata::RejectionCode::Unknown.to_u8()),
					legacy
						.soft_failed
						.then_some(crate::rooms::pdu_metadata::SoftFailCode::Unknown.to_u8()),
				),
				| LegacyEventMetadata::V19Short(legacy) => (
					crate::rooms::timeline::EventMetadata {
						short_room_id: legacy.short_room_id,
						is_outlier: legacy.is_outlier,
						origin_server_ts: legacy.origin_server_ts,
						depth: legacy.depth,
						redacted_by: legacy.redacted_by,
						short_state_hash: legacy.short_state_hash,
						deprecated_local_topo_depth: legacy.deprecated_local_topo_depth,
						pdu_count: None,
					},
					legacy
						.rejected
						.then_some(crate::rooms::pdu_metadata::RejectionCode::Unknown.to_u8()),
					legacy
						.soft_failed
						.then_some(crate::rooms::pdu_metadata::SoftFailCode::Unknown.to_u8()),
				),
				| LegacyEventMetadata::V20(legacy) => {
					let verdict = match legacy.status {
						| EventStatusV20::Rejected(code) => (Some(code.to_u8()), None),
						| EventStatusV20::SoftFailed(code) => (None, Some(code.to_u8())),
						| EventStatusV20::Pending | EventStatusV20::Accepted => (None, None),
					};
					(
						crate::rooms::timeline::EventMetadata {
							short_room_id: legacy.short_room_id,
							is_outlier: legacy.is_outlier,
							origin_server_ts: legacy.origin_server_ts,
							depth: legacy.depth,
							redacted_by: legacy.redacted_by,
							short_state_hash: legacy.short_state_hash,
							deprecated_local_topo_depth: legacy.deprecated_local_topo_depth,
							pdu_count: legacy.pdu_count,
						},
						verdict.0,
						verdict.1,
					)
				},
				| LegacyEventMetadata::V19(legacy) => (
					crate::rooms::timeline::EventMetadata {
						short_room_id: legacy.short_room_id,
						is_outlier: legacy.is_outlier,
						origin_server_ts: legacy.origin_server_ts,
						depth: legacy.depth,
						redacted_by: legacy.redacted_by,
						short_state_hash: legacy.short_state_hash,
						deprecated_local_topo_depth: legacy.deprecated_local_topo_depth,
						pdu_count: legacy.pdu_count,
					},
					legacy
						.rejected
						.then_some(crate::rooms::pdu_metadata::RejectionCode::Unknown.to_u8()),
					legacy
						.soft_failed
						.then_some(crate::rooms::pdu_metadata::SoftFailCode::Unknown.to_u8()),
				),
				| LegacyEventMetadata::Current =>
					unreachable!("current metadata was skipped above"),
			};

			if let Some(code) = rejection
				&& eventid_rejections
					.get_blocking(&event_id_bytes)
					.is_not_found()
			{
				eventid_rejections.batch_put(&mut batch, &event_id_bytes, [code]);
			}
			if let Some(code) = soft_failed
				&& eventid_softfailed
					.get_blocking(&event_id_bytes)
					.is_not_found()
			{
				eventid_softfailed.batch_put(&mut batch, &event_id_bytes, [code]);
			}

			if let Ok(new_bytes) = bincode::serialize(&metadata) {
				eventid_metadata.batch_put(&mut batch, &event_id_bytes, new_bytes);
			}
		}

		db["global"].batch_put(&mut batch, DB_LT_21_METADATA_MARKER, b"");
		eventid_metadata.apply_batch(batch);
		info!("Rewrote eventid_metadata rows in status-less layout.");
	}

	// `eventid_status` remains available through the deprecated-map registry so
	// old upgrade paths can read it; its contents were folded out above.

	drop(cork);

	services.globals.db.bump_database_version(21);
	info!("v21 migration completed.");
	Ok(())
}

const UNIFY_RAW_PDU_ID_MARKER: &[u8] = b"unify_raw_pdu_id_16_byte";

/// Convert a pre-v20 raw PDU id into the canonical 16-byte offset-binary key.
///
/// The old normal layout was `[room(8) | two's-complement count(8)]`; the old
/// backfilled layout was `[room(8) | 0(8) | two's-complement count(8)]`. New
/// normal keys have a high count byte of at least `0x80`, so a 16-byte key with
/// a lower high byte is an old normal key. Returns `None` for already-canonical
/// or malformed keys.
fn migrate_raw_pdu_key(old_raw_id_bytes: &[u8]) -> Option<[u8; 16]> {
	if old_raw_id_bytes.len() != 16 && old_raw_id_bytes.len() != 24 {
		return None;
	}
	if old_raw_id_bytes.len() == 16 && old_raw_id_bytes[8] >= 0x80 {
		return None;
	}

	let mut shortroomid = [0_u8; 8];
	shortroomid.copy_from_slice(&old_raw_id_bytes[0..8]);

	let mut count_bytes = [0_u8; 8];
	if old_raw_id_bytes.len() == 24 {
		count_bytes.copy_from_slice(&old_raw_id_bytes[16..24]);
	} else {
		count_bytes.copy_from_slice(&old_raw_id_bytes[8..16]);
	}

	let encoded_count = conduwuit::matrix::pdu::Count::offset_binary_encoding(count_bytes);
	let mut new_raw_id_bytes = [0_u8; 16];
	new_raw_id_bytes[0..8].copy_from_slice(&shortroomid);
	new_raw_id_bytes[8..16].copy_from_slice(&encoded_count);
	Some(new_raw_id_bytes)
}

/// Rewrites the timeline keys and locators into the canonical 16-byte layout.
///
/// Must not run twice: a canonical backfilled key looks like an old normal one.
async fn unify_raw_pdu_id_16_byte(services: &Services) -> Result<()> {
	let db = &services.db;
	match db["global"].exists_blocking(UNIFY_RAW_PDU_ID_MARKER) {
		| Ok(()) => return Ok(()),
		| Err(e) if e.is_not_found() => {},
		| Err(e) => return Err(e),
	}

	info!("Running migration 'unify_raw_pdu_id_16_byte'");
	unify_raw_pdu_id_rows(
		db,
		db["eventid_pduid"].raw_stream(),
		db["room_pducount_eventid"].raw_stream(),
	)
	.await
}

/// Applies the rewrite for the given rows of `eventid_pduid` and
/// `room_pducount_eventid`. Nothing is written unless both scans complete.
async fn unify_raw_pdu_id_rows<L, T>(
	db: &database::Database,
	locators: L,
	timeline: T,
) -> Result<()>
where
	L: Stream<Item = Result<KeyVal<'static>>> + Send,
	T: Stream<Item = Result<KeyVal<'static>>> + Send,
{
	let eventid_pduid = &db["eventid_pduid"];
	let room_pducount_eventid = &db["room_pducount_eventid"];

	let _cork = db.cork_and_sync();

	// Keep all key rewrites and the completion marker atomic. If startup is
	// interrupted, a rerun must see the original keys rather than treating an
	// already converted backfilled key as an old normal key.
	let mut batch = database::Batch::new();
	pin_mut!(locators);
	let mut repaired = 0_usize;

	while let Some(row) = locators.next().await {
		let (event_id_bytes, old_raw_id_bytes) =
			row.map_err(|e| err!(Database("Failed to scan eventid_pduid: {e}")))?;
		let Some(new_raw_id_bytes) = migrate_raw_pdu_key(&old_raw_id_bytes) else {
			continue;
		};

		eventid_pduid.batch_put(&mut batch, &event_id_bytes, new_raw_id_bytes);
		repaired = repaired.saturating_add(1);
	}

	// `room_pducount_eventid` is the authoritative timeline set. `eventid_pduid`
	// was already partially retired in some v19 databases, so walking it alone
	// leaves most stream keys in the pre-v20 layout and makes normal timeline
	// ranges unreadable.
	let mut total = 0_usize;
	let mut migrated = 0_usize;
	let mut skipped = 0_usize;
	pin_mut!(timeline);

	while let Some(row) = timeline.next().await {
		let (old_raw_id_bytes, event_id_bytes) =
			row.map_err(|e| err!(Database("Failed to scan room_pducount_eventid: {e}")))?;
		total = total.saturating_add(1);

		// A `None` for a 16-byte key means it is already canonical (a new
		// backfilled key also has a high byte below `0x80`), so keep it and
		// still refresh the locator row.
		let canonical = match migrate_raw_pdu_key(&old_raw_id_bytes) {
			| Some(key) => key,
			| None if old_raw_id_bytes.len() == 16 => {
				let mut key = [0_u8; 16];
				key.copy_from_slice(&old_raw_id_bytes);
				key
			},
			| None => {
				skipped = skipped.saturating_add(1);
				continue;
			},
		};

		if old_raw_id_bytes.as_slice() == canonical.as_slice() {
			skipped = skipped.saturating_add(1);
		} else {
			room_pducount_eventid.batch_delete(&mut batch, &old_raw_id_bytes);
			room_pducount_eventid.batch_put(&mut batch, &canonical, &event_id_bytes);
			migrated = migrated.saturating_add(1);
		}

		eventid_pduid.batch_put(&mut batch, &event_id_bytes, canonical);
	}

	db["global"].batch_put(&mut batch, UNIFY_RAW_PDU_ID_MARKER, b"");
	room_pducount_eventid
		.try_apply_batch(batch)
		.map_err(|e| err!(Database("Failed to commit the RawPduId unification: {e}")))?;

	info!(
		"RawPduId unification complete. Migrated {migrated} stream rows, repaired {repaired} \
		 locators ({skipped} skipped, {total} total)."
	);
	Ok(())
}

const UNIFY_THREAD_ROOT_ID_MARKER: &[u8] = b"unify_thread_root_id_16_byte";

/// Thread participants by canonical root key, and the old keys they replace.
struct ThreadRootRewrite {
	rows: BTreeMap<[u8; 16], Vec<u8>>,
	replaced: Vec<Vec<u8>>,
	merged: usize,
	malformed: usize,
}

/// Plans the rewrite of `threadid_userids` keys into the canonical layout.
///
/// Unlike the timeline rows, this map may hold canonical keys already, written
/// since the timeline was migrated. The length of a key does not tell them
/// apart, but its count does: an old normal count is small and positive, so its
/// first byte is zero, which as a canonical key would be a backfilled count near
/// `i64::MIN`. Canonical backfilled counts start with `0x7F`.
fn plan_thread_root_rewrite(entries: &[(Vec<u8>, Vec<u8>)]) -> ThreadRootRewrite {
	let mut plan = ThreadRootRewrite {
		rows: BTreeMap::new(),
		replaced: Vec::new(),
		merged: 0,
		malformed: 0,
	};
	let canonical: HashMap<&[u8], &[u8]> = entries
		.iter()
		.map(|(key, users)| (key.as_slice(), users.as_slice()))
		.collect();

	for (key, users) in entries {
		let is_old = key.len() == 24 || (key.len() == 16 && key[8] == 0);
		if !is_old {
			if key.len() != 16 {
				plan.malformed = plan.malformed.saturating_add(1);
			}
			continue;
		}
		let Some(new_key) = migrate_raw_pdu_key(key) else {
			plan.malformed = plan.malformed.saturating_add(1);
			continue;
		};

		plan.replaced.push(key.clone());
		let existing = plan.rows.get(&new_key).cloned().or_else(|| {
			canonical
				.get(new_key.as_slice())
				.map(|users| users.to_vec())
		});
		let row = match existing {
			| Some(existing) => {
				plan.merged = plan.merged.saturating_add(1);
				merge_participants(&existing, users)
			},
			| None => users.clone(),
		};
		plan.rows.insert(new_key, row);
	}

	plan
}

/// Appends the participants in `old` that `current` lacks.
fn merge_participants(current: &[u8], old: &[u8]) -> Vec<u8> {
	let mut users: Vec<&[u8]> = current.split(|byte| *byte == 0xFF).collect();
	for user in old.split(|byte| *byte == 0xFF) {
		if !users.contains(&user) {
			users.push(user);
		}
	}
	users.join(&[0xFF][..])
}

/// Rewrites the thread root ids that `unify_raw_pdu_id_16_byte` left behind.
fn unify_thread_root_id_16_byte(services: &Services) -> Result<()> {
	let db = &services.db;
	let threadid_userids = db["threadid_userids"].clone();
	let room_pducount_eventid = db["room_pducount_eventid"].clone();

	let plan = plan_thread_root_rewrite(&threadid_userids.raw_entries()?);

	let mut unmatched = 0_usize;
	for key in plan.rows.keys() {
		match room_pducount_eventid.exists_blocking(key) {
			| Ok(()) => {},
			| Err(e) if e.is_not_found() => unmatched = unmatched.saturating_add(1),
			| Err(e) => return Err(e),
		}
	}

	// The rewrites and the marker commit together, so an interrupted start sees
	// either the old keys or the finished result.
	let _cork = db.cork_and_sync();
	let mut batch = database::Batch::new();
	for key in &plan.replaced {
		threadid_userids.batch_delete(&mut batch, key);
	}
	for (key, users) in &plan.rows {
		threadid_userids.batch_put(&mut batch, key, users);
	}
	if !plan.replaced.is_empty() {
		// An earlier recount could not find the threads under the old keys.
		db["global"].batch_delete(&mut batch, RECOUNT_THREADS_MARKER);
	}
	db["global"].batch_put(&mut batch, UNIFY_THREAD_ROOT_ID_MARKER, b"");
	threadid_userids.try_apply_batch(batch)?;

	info!(
		"Thread root id unification complete. Rewrote {} keys, merged {}.",
		plan.replaced.len(),
		plan.merged
	);
	if unmatched > 0 || plan.malformed > 0 {
		warn!(
			"{unmatched} rewritten threads have a root that is not in the timeline and stay \
			 hidden; {} malformed thread keys were left alone.",
			plan.malformed
		);
	}
	Ok(())
}

// MSC4500 LtHash accumulator migration, renumbered from the augmented-HAMT
// branch's v19 to v22 so it can coexist with the v19-v21 set above.
async fn db_lt_22(services: &Services) -> Result<()> {
	services.globals.db.bump_database_version(22);
	Ok(())
}

/// Rebuild every room's state HAMTs from its timeline.
///
/// The timeline, auth DAG, and per-event state roots are all derived data that
/// `rebuild_state` recomputes from the events themselves. The legacy
/// `shortstatehash_statediff` history is therefore not needed to seed the HAMT
/// cutover, which lets the export omit it and keeps the migrated redb small.
///
/// A room that fails to rebuild fails the migration: the database version is not
/// advanced, so the next start retries it. Missing history is not a failure,
/// because starting again cannot supply it: see [`RebuildTotals`].
pub(crate) async fn db_lt_23(services: &Services) -> Result<()> {
	rebuild_all_room_states(services, 23).await?;
	services.globals.db.bump_database_version(23);
	Ok(())
}

/// Rebuild every room's state HAMT from its timeline for a schema migration.
async fn db_lt_29(services: &Services) -> Result<()> {
	rebuild_all_room_states(services, 29).await?;
	services.globals.db.bump_database_version(29);
	Ok(())
}

const TIMESTAMP_INDEX_BATCH_SIZE: usize = 10_000;

/// Clears every row of the timestamp index in bounded write batches.
async fn clear_timestamp_index_rows<S>(
	timestamp_index: &database::Map,
	stream: S,
) -> Result<usize>
where
	S: Stream<Item = Result<KeyVal<'static>>> + Send,
{
	pin_mut!(stream);
	let mut cleared = 0_usize;
	let mut clear_batch = database::Batch::new();
	while let Some(row) = stream.next().await {
		let (key, _) = row.map_err(|e| {
			err!(Database(
				"Failed to scan roomid_timestamp_pducount while clearing timestamp index: {e}"
			))
		})?;
		timestamp_index.batch_delete(&mut clear_batch, &key);
		cleared = cleared.saturating_add(1);
		if cleared.is_multiple_of(TIMESTAMP_INDEX_BATCH_SIZE) {
			let batch = std::mem::take(&mut clear_batch);
			timestamp_index.try_apply_batch(batch).map_err(|e| {
				err!(Database("Failed to commit a timestamp index clear batch: {e}"))
			})?;
		}
	}
	timestamp_index
		.try_apply_batch(clear_batch)
		.map_err(|e| err!(Database("Failed to commit timestamp index clear batch: {e}")))?;
	Ok(cleared)
}

/// Rebuilds the timestamp index entries for the timeline rows in `stream`.
///
/// The timeline map (`room_pducount_eventid`) is authoritative for which events
/// belong to a room and which PduCount they have; timestamps come from
/// `eventid_metadata`. Returns `(indexed, missing_metadata, malformed_pdu_id)`.
async fn rebuild_timestamp_index_rows<S>(
	timestamp_index: &database::Map,
	eventid_metadata: &database::Map,
	stream: S,
) -> Result<(usize, usize, usize)>
where
	S: Stream<Item = Result<KeyVal<'static>>> + Send,
{
	pin_mut!(stream);
	let mut indexed = 0_usize;
	let mut missing_metadata = 0_usize;
	let mut malformed = 0_usize;
	let mut batch_entries: Vec<(Vec<u8>, Vec<u8>)> =
		Vec::with_capacity(TIMESTAMP_INDEX_BATCH_SIZE);
	let mut write_batch = database::Batch::new();

	loop {
		batch_entries.clear();
		while batch_entries.len() < TIMESTAMP_INDEX_BATCH_SIZE {
			match stream.next().await {
				| Some(Ok(entry)) => batch_entries.push(entry),
				| Some(Err(e)) => {
					return Err(err!(Database(
						"Failed to scan room_pducount_eventid while rebuilding timestamp index: \
						 {e}"
					)));
				},
				| None => break,
			}
		}
		if batch_entries.is_empty() {
			break;
		}

		let meta_keys: Vec<&[u8]> = batch_entries
			.iter()
			.map(|(_, event_id)| event_id.as_slice())
			.collect();
		for (i, meta_result) in eventid_metadata
			.get_batch_blocking(meta_keys.iter().copied())
			.enumerate()
		{
			let meta_handle = match meta_result {
				| Ok(handle) => handle,
				| Err(e) if e.is_not_found() => {
					missing_metadata = missing_metadata.saturating_add(1);
					continue;
				},
				| Err(e) => {
					return Err(err!(Database(
						"Failed to read eventid_metadata while rebuilding timestamp index: {e}"
					)));
				},
			};
			let meta = crate::rooms::timeline::EventMetadata::from_bincode(&meta_handle)
				.map_err(|e| {
					err!(Database(
						"Failed to decode eventid_metadata while rebuilding timestamp index for \
						 {:?}: {e}",
						String::from_utf8_lossy(&batch_entries[i].1),
					))
				})?;

			let pdu_id_bytes = &batch_entries[i].0;
			if pdu_id_bytes.len() != 16 {
				malformed = malformed.saturating_add(1);
				continue;
			}
			let pdu_id = crate::rooms::timeline::RawPduId::from(pdu_id_bytes.as_slice());
			let key = crate::rooms::timeline::pack_timestamp_key(
				pdu_id.shortroomid(),
				meta.origin_server_ts,
				pdu_id.pdu_count(),
			);
			timestamp_index.batch_put(&mut write_batch, &key, []);
			indexed = indexed.saturating_add(1);
			if indexed.is_multiple_of(TIMESTAMP_INDEX_BATCH_SIZE) {
				let batch = std::mem::take(&mut write_batch);
				timestamp_index.try_apply_batch(batch).map_err(|e| {
					err!(Database("Failed to commit a timestamp index rebuild batch: {e}"))
				})?;
				info!("Rebuilt {indexed} timestamp index entries...");
			}
		}
	}
	timestamp_index
		.try_apply_batch(write_batch)
		.map_err(|e| err!(Database("Failed to commit timestamp index rebuild: {e}")))?;
	Ok((indexed, missing_metadata, malformed))
}

async fn rebuild_timestamp_index(services: &Services) -> Result<(usize, usize, usize)> {
	let db = &services.db;
	let timestamp_index = db["roomid_timestamp_pducount"].clone();
	let eventid_metadata = db["eventid_metadata"].clone();
	let room_pducount_eventid = db["room_pducount_eventid"].clone();
	let _cork = db.cork_and_sync();

	let cleared =
		clear_timestamp_index_rows(&timestamp_index, timestamp_index.raw_stream()).await?;
	let totals = rebuild_timestamp_index_rows(
		&timestamp_index,
		&eventid_metadata,
		room_pducount_eventid.raw_stream(),
	)
	.await?;
	info!(
		cleared,
		indexed = totals.0,
		missing_metadata = totals.1,
		malformed_pdu_id = totals.2,
		"Rebuilt room timestamp index from timeline"
	);
	Ok(totals)
}

async fn db_lt_30(services: &Services) -> Result<()> {
	info!("Running v30 migration (rebuilding room timestamp index from timeline)...");
	rebuild_timestamp_index(services).await?;
	services.globals.db.bump_database_version(30);
	info!("v30 migration completed.");
	Ok(())
}

const REPAIR_TIMELINE_METADATA_BATCH_SIZE: usize = 10_000;

/// What [`repair_timeline_metadata`] made of the events in the timeline.
#[derive(Debug, Default, PartialEq, Eq)]
struct TimelineMetadataTotals {
	/// Events which were said to be outliers.
	cleared: usize,
	/// Other events which lacked their room or position.
	completed: usize,
	/// Events left alone because they were rejected or soft-failed.
	refused: usize,
	/// Events left alone because they are quarantined, or in a room which is blocked
	/// or still without a rebuilt state.
	withheld: usize,
	/// Events left alone because the records of their position disagree.
	contradictory: usize,
	/// Events without metadata. Their place in the timeline is all there is to go
	/// by, which does not tell how they came to be there, so none is made up.
	missing_metadata: usize,
}

/// Whether the metadata can belong to an event at this position. It may lack the
/// room or the position, but may not name another one.
fn metadata_allows_position(
	metadata: &crate::rooms::timeline::EventMetadata,
	short_room_id: u64,
	pdu_count: conduwuit::PduCount,
) -> bool {
	use conduwuit::PduCount;

	let allows_count = match (metadata.pdu_count, pdu_count) {
		| (None | Some(0), _) => true,
		| (Some(recorded), PduCount::Normal(count)) => recorded == count,
		// Older versions recorded the magnitude.
		| (Some(recorded), PduCount::Backfilled(count)) => recorded == count.unsigned_abs(),
	};

	allows_count && (metadata.short_room_id == 0 || metadata.short_room_id == short_room_id)
}

/// Corrects the metadata of events in the timeline that are said to be outliers, or
/// lack their room or position. Going through the history of a room skips these.
///
/// An event can have several rows in the timeline. `eventid_pduid` tells which one is
/// current, and only that one is used. Being in the timeline does not mean that an
/// event was accepted, so this leaves every event with a verdict against it alone.
async fn repair_timeline_metadata<S>(
	services: &Services,
	timeline: S,
) -> Result<TimelineMetadataTotals>
where
	S: Stream<Item = Result<KeyVal<'static>>> + Send,
{
	use conduwuit::PduCount;

	use crate::rooms::timeline::{EventMetadata, RawPduId};

	let eventid_metadata = &services.db["eventid_metadata"];
	let eventid_pduid = &services.db["eventid_pduid"];
	let room_pducount_eventid = &services.db["room_pducount_eventid"];
	let event_id_of = |bytes: &[u8]| -> Result<OwnedEventId> {
		std::str::from_utf8(bytes)
			.map_err(|e| err!(Database("Invalid event ID in the timeline: {e}")))
			.and_then(|event_id| {
				OwnedEventId::parse(event_id)
					.map_err(|e| err!(Database("Invalid event ID in the timeline: {e}")))
			})
	};

	let mut room_ids = HashMap::new();
	let rooms = services.rooms.metadata.iter_ids();
	pin_mut!(rooms);
	while let Some(room_id) = rooms.next().await {
		let short = services
			.rooms
			.short
			.get_shortroomid_read_only(&room_id)
			.await?;
		room_ids.insert(short, room_id);
	}

	let mut totals = TimelineMetadataTotals::default();
	let mut contradictory = std::collections::BTreeSet::new();
	let mut rows = Vec::with_capacity(REPAIR_TIMELINE_METADATA_BATCH_SIZE);
	pin_mut!(timeline);
	loop {
		rows.clear();
		while rows.len() < REPAIR_TIMELINE_METADATA_BATCH_SIZE {
			let Some(row) = timeline.next().await else { break };
			rows.push(row.map_err(|e| {
				err!(Database(
					"Failed to scan room_pducount_eventid while repairing timeline metadata: {e}"
				))
			})?);
		}
		if rows.is_empty() {
			break;
		}

		let mut batch = database::Batch::new();
		let positions =
			eventid_pduid.get_batch_blocking(rows.iter().map(|(_, event_id)| event_id));
		let metadata =
			eventid_metadata.get_batch_blocking(rows.iter().map(|(_, event_id)| event_id));
		for (((row, event_id_bytes), position), metadata) in
			rows.iter().zip(positions).zip(metadata)
		{
			let position = match position {
				| Ok(position) => Some(position),
				| Err(e) if e.is_not_found() => None,
				| Err(e) => return Err(err!(Database("Failed to read eventid_pduid: {e}"))),
			};
			match position {
				| Some(position) if *position == **row => {},
				| Some(position) => {
					// The current row is handled when its turn comes, if there is one.
					match room_pducount_eventid.get_blocking(&*position) {
						| Ok(event_id) if *event_id == **event_id_bytes => {},
						| Err(e) if !e.is_not_found() =>
							return Err(err!(Database(
								"Failed to read room_pducount_eventid: {e}"
							))),
						| _ => {
							contradictory.insert(event_id_bytes.clone());
						},
					}
					continue;
				},
				| None => {
					contradictory.insert(event_id_bytes.clone());
					continue;
				},
			}

			let mut metadata = match metadata {
				| Ok(bytes) => EventMetadata::from_bincode(&bytes).map_err(|e| {
					err!(Database(
						"Failed to decode eventid_metadata for {:?}: {e}",
						String::from_utf8_lossy(event_id_bytes),
					))
				})?,
				| Err(e) if e.is_not_found() => {
					totals.missing_metadata = totals.missing_metadata.saturating_add(1);
					continue;
				},
				| Err(e) => return Err(err!(Database("Failed to read eventid_metadata: {e}"))),
			};
			if row.len() != 16 {
				contradictory.insert(event_id_bytes.clone());
				continue;
			}
			let pdu_id = RawPduId::from(row.as_slice());
			let short_room_id = u64::from_be_bytes(pdu_id.shortroomid());
			if !metadata_allows_position(&metadata, short_room_id, pdu_id.pdu_count()) {
				contradictory.insert(event_id_bytes.clone());
				continue;
			}

			let pdu_count = match pdu_id.pdu_count() {
				| PduCount::Normal(count) => Some(count),
				| PduCount::Backfilled(_) => None,
			};
			let lacks_count = match pdu_count {
				| Some(_) => metadata.pdu_count != pdu_count,
				| None => metadata.pdu_count == Some(0),
			};
			if !metadata.is_outlier && !lacks_count && metadata.short_room_id != 0 {
				continue;
			}

			let event_id = event_id_of(event_id_bytes)?;
			let verdicts = &services.rooms.pdu_metadata;
			if verdicts.is_event_rejected(&event_id)?
				|| verdicts.is_event_soft_failed(&event_id)?
			{
				totals.refused = totals.refused.saturating_add(1);
				continue;
			}
			let room_id = room_ids.get(&short_room_id).ok_or_else(|| {
				err!(Database("No room has the short ID {short_room_id} of {event_id}"))
			})?;
			if services
				.rooms
				.state
				.is_repair_withheld(room_id, &event_id)?
			{
				totals.withheld = totals.withheld.saturating_add(1);
				continue;
			}

			if metadata.is_outlier {
				totals.cleared = totals.cleared.saturating_add(1);
			} else {
				totals.completed = totals.completed.saturating_add(1);
			}
			metadata.is_outlier = false;
			metadata.short_room_id = short_room_id;
			metadata.pdu_count = pdu_count;
			let bytes = bincode::serialize(&metadata)
				.map_err(|e| err!(Database("Failed to encode metadata of {event_id}: {e}")))?;
			eventid_metadata.batch_put(&mut batch, event_id_bytes, bytes);
		}
		eventid_metadata
			.try_apply_batch(batch)
			.map_err(|e| err!(Database("Failed to commit timeline metadata repair: {e}")))?;
	}

	for event_id in &contradictory {
		warn!(
			event_id = %String::from_utf8_lossy(event_id),
			"Records of the position of this event disagree; leaving its metadata alone"
		);
	}
	totals.contradictory = contradictory.len();

	Ok(totals)
}

async fn db_lt_31(services: &Services) -> Result<()> {
	info!("Running v31 migration (repairing timeline metadata)...");
	let _cork = services.db.cork_and_sync();
	let timeline = services.db["room_pducount_eventid"].raw_stream();
	let totals = repair_timeline_metadata(services, timeline).await?;
	services.globals.db.bump_database_version(31);
	info!(?totals, "v31 migration completed.");
	Ok(())
}

/// What a migration made of the rooms it rebuilt. A room counts as completed
/// only if its current state was replayed from verified history.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct RebuildTotals {
	pub(crate) completed: usize,
	/// Rooms which keep their earlier current state, marked as provisional.
	pub(crate) provisional: usize,
	/// Rooms without a usable current state.
	pub(crate) incomplete: usize,
	/// Rooms without timeline events.
	pub(crate) skipped: usize,
	pub(crate) verified_events: usize,
	pub(crate) unverified_events: usize,
	pub(crate) unreadable_events: usize,
}

pub(crate) async fn rebuild_all_room_states(
	services: &Services,
	version: u64,
) -> Result<RebuildTotals> {
	info!("Running v{version} migration (rebuilding room state HAMTs from the timeline)...");

	let mut totals = RebuildTotals::default();
	let mut failed = Vec::new();
	let mut room_stream = services.rooms.metadata.iter_ids();
	while let Some(room_id) = room_stream.next().await {
		// Only a room with no timeline rows is skipped. A `NotFound` from reading
		// one that has rows means an event body is missing, which is a failure.
		if !services.rooms.metadata.exists(&room_id).await {
			totals.skipped = totals.skipped.saturating_add(1);
			// It is not blocked: a pending invite looks like this too, and the
			// block would refuse the join which brings the room's state.
			debug_warn!(
				"Skipping room {room_id} in v{version} migration: no timeline events (room may \
				 be incomplete)"
			);
		} else if let Err(e) = services.rooms.timeline.latest_pdu_in_room(&room_id).await {
			error!("Failed to read the timeline for room {room_id} in v{version} migration: {e}");
			services.rooms.state.mark_state_rebuild_pending(&room_id);
			failed.push(room_id.clone());
		} else {
			match services.rooms.timeline.rebuild_state_report(&room_id).await {
				| Ok(report) => {
					let count = match report.status {
						| StateRebuildStatus::Completed => &mut totals.completed,
						| StateRebuildStatus::ProvisionallyRecovered => &mut totals.provisional,
						| StateRebuildStatus::Incomplete => &mut totals.incomplete,
					};
					*count = count.saturating_add(1);
					totals.verified_events =
						totals.verified_events.saturating_add(report.verified);
					totals.unverified_events =
						totals.unverified_events.saturating_add(report.unverified);
					totals.unreadable_events =
						totals.unreadable_events.saturating_add(report.unreadable);
					if report.status != StateRebuildStatus::Completed {
						warn!(
							"Room {room_id} was not rebuilt in v{version}, because its latest \
							 events depend on missing history: {:?}",
							report.status
						);
					}
				},
				| Err(e) => {
					error!(
						"Failed to rebuild state HAMTs for room {room_id} in v{version} \
						 migration: {e}"
					);
					services.rooms.state.mark_state_rebuild_pending(&room_id);
					failed.push(room_id.clone());
				},
			}
		}

		// Reconcile against whatever state root is current, including rooms
		// whose rebuild failed. `reconcile_membership` fails closed when the
		// state snapshot is incomplete, so a failed room keeps a consistent
		// cache instead of being silently left with no members; the retry
		// path (`yolo rebuild-state`) reconciles again after it succeeds.
		// Skip when there is no root at all: an imported room that failed to
		// rebuild has nothing to reconcile against, and running anyway would
		// evict the imported per-user invite state.
		if services
			.rooms
			.state
			.get_room_state_hamt(&room_id)
			.await
			.is_ok()
		{
			let _state_lock = services.rooms.state.mutex.lock(&room_id).await;
			services
				.rooms
				.state_cache
				.reconcile_membership(&room_id)
				.await;
		}
	}

	info!(
		completed = totals.completed,
		provisional = totals.provisional,
		incomplete = totals.incomplete,
		skipped = totals.skipped,
		failed = failed.len(),
		verified_events = totals.verified_events,
		unverified_events = totals.unverified_events,
		unreadable_events = totals.unreadable_events,
		"v{version} migration: room state rebuild finished"
	);

	if !failed.is_empty() {
		return Err!(Database(
			"The v{version} migration could not rebuild {} room(s), listed in the errors above. \
			 The database version was not advanced; fix the cause and start again.",
			failed.len(),
		));
	}

	Ok(totals)
}

/// Drop the legacy `shortstatehash` state table data once the HAMT cutover
/// (v23) has rebuilt it into HAMT roots.
///
/// The legacy state maps are no longer read after v23, which rebuilds the HAMTs
/// from the timeline. Their contents are no longer consulted. The retired
/// column families themselves are dropped by v25; v24 only clears
/// `roomsynctoken_shortstatehash`, which stays live.
///
/// This runs only after v23 has bumped the schema version to 23, so the data we
/// clear here is guaranteed to have already been consumed.
async fn db_lt_24(services: &Services) -> Result<()> {
	info!("Running v24 migration (clearing legacy shortstatehash table data)...");

	let db = &services.db;
	let cork = db.cork_and_sync();
	let mut total = 0_usize;

	for map_name in ["roomsynctoken_shortstatehash"] {
		let map = db[map_name].clone();
		let cleared = map
			.raw_stream()
			.try_fold(0_usize, async |mut count: usize, (key, _): KeyVal<'_>| -> Result<usize> {
				map.remove_raw(&key);
				count = count.saturating_add(1);
				Ok(count)
			})
			.await?;

		info!(%map_name, ?cleared, "Cleared legacy shortstatehash column");
		total = total.saturating_add(cleared);
	}

	drop(cork);
	info!(?total, "Cleared legacy shortstatehash table data.");

	services.globals.db.bump_database_version(24);
	Ok(())
}

/// Drop retired column families after their contents have been consumed by
/// earlier migrations. Keep these names in `DROPPED_CFS` for schema
/// fingerprinting, but remove them from the live database only once.
async fn db_lt_25(services: &Services) -> Result<()> {
	info!("Running v25 migration (dropping retired column families)...");

	for name in V25_RETIRED_CFS {
		if services.db.db.cf_exists(name) {
			services.db.db.drop_cf(name).map_err(|e| {
				err!(Database("Failed to drop retired column family {name}: {e}"))
			})?;
		}
	}

	services.globals.db.bump_database_version(25);
	Ok(())
}

/// Drop the legacy short-ID maps after startup imported their mappings into
/// mtxdb. `roomid_shortroomid` is kept as the compatibility mirror.
async fn db_lt_26(services: &Services) -> Result<()> {
	info!("Running v26 migration (dropping legacy short-ID maps)...");

	for name in V26_RETIRED_CFS {
		if services.db.db.cf_exists(name) {
			services.db.db.drop_cf(name).map_err(|e| {
				err!(Database("Failed to drop retired column family {name}: {e}"))
			})?;
		}
	}

	services.globals.db.bump_database_version(26);
	Ok(())
}

/// Drop migration-only and unused metadata map prefixes after their inputs have
/// been consumed.
async fn db_lt_27(services: &Services) -> Result<()> {
	info!("Running v27 migration (dropping retired metadata maps)...");

	for name in V27_RETIRED_CFS {
		if services.db.db.cf_exists(name) {
			services
				.db
				.db
				.drop_cf(name)
				.map_err(|e| err!(Database("Failed to drop retired metadata map {name}: {e}")))?;
		}
	}

	services.globals.db.bump_database_version(27);
	Ok(())
}

/// Drop the inverted search index now that search reads event bodies directly.
async fn db_lt_28(services: &Services) -> Result<()> {
	info!("Running v28 migration (dropping the search token index)...");

	for name in V28_RETIRED_CFS {
		if services.db.db.cf_exists(name) {
			services
				.db
				.db
				.drop_cf(name)
				.map_err(|e| err!(Database("Failed to drop retired search map {name}: {e}")))?;
		}
	}

	services.globals.db.bump_database_version(28);
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn test_schema_fingerprint_deterministic() {
		let a = compute_schema_fingerprint(DATABASE_VERSION);
		let b = compute_schema_fingerprint(DATABASE_VERSION);
		assert_eq!(a, b, "fingerprint must be deterministic");
	}

	#[test]
	fn test_schema_fingerprint_not_empty() {
		let fp = compute_schema_fingerprint(DATABASE_VERSION);
		assert_ne!(fp, [0_u8; 32], "fingerprint must not be all zeros");
	}

	#[test]
	fn test_schema_fingerprint_sensitive_to_dropped_cfs() {
		// The fingerprint includes DROPPED_CFS; verify our list is non-empty
		// and thus contributes to the hash
		assert!(
			!DROPPED_CFS.is_empty(),
			"DROPPED_CFS must list explicitly dropped column families"
		);

		// Verify the CF names we expect are present
		assert!(DROPPED_CFS.contains(&"softfailedeventids"));
		assert!(DROPPED_CFS.contains(&"rejectedeventids"));
		assert!(DROPPED_CFS.contains(&"eventid_receivecount"));
		assert!(DROPPED_CFS.contains(&"roomid_outliereventid"));
	}

	#[test]
	fn test_schema_fingerprint_includes_version() {
		assert_eq!(DATABASE_VERSION, 31);
		assert_ne!(
			compute_schema_fingerprint(DATABASE_VERSION - 1),
			compute_schema_fingerprint(DATABASE_VERSION),
			"fingerprint must change when the schema version changes"
		);
	}

	#[test]
	fn raw_pdu_key_migration_converts_old_normal_and_backfilled() {
		let room = 42_u64.to_be_bytes();
		let normal = 12_345_i64;
		let mut old_normal = [0_u8; 16];
		old_normal[..8].copy_from_slice(&room);
		old_normal[8..].copy_from_slice(&normal.to_be_bytes());

		let mut expected = [0_u8; 16];
		expected[..8].copy_from_slice(&room);
		expected[8..].copy_from_slice(&conduwuit::matrix::pdu::Count::offset_binary_encoding(
			normal.to_be_bytes(),
		));

		let migrated = migrate_raw_pdu_key(&old_normal).expect("old normal key converts");
		assert_eq!(migrated, expected);
		assert_eq!(
			migrate_raw_pdu_key(&expected),
			None,
			"an already-canonical normal key is left alone"
		);

		let backfilled = -99_i64;
		let mut old_backfilled = [0_u8; 24];
		old_backfilled[..8].copy_from_slice(&room);
		old_backfilled[16..].copy_from_slice(&backfilled.to_be_bytes());

		let mut expected = [0_u8; 16];
		expected[..8].copy_from_slice(&room);
		expected[8..].copy_from_slice(&conduwuit::matrix::pdu::Count::offset_binary_encoding(
			backfilled.to_be_bytes(),
		));

		assert_eq!(
			migrate_raw_pdu_key(&old_backfilled),
			Some(expected),
			"an old 24-byte backfilled key converts to the canonical 16-byte key"
		);
		assert_eq!(migrate_raw_pdu_key(&[0_u8; 17]), None);
	}

	fn thread_key(room: u64, count: i64) -> [u8; 16] {
		let mut key = [0_u8; 16];
		key[..8].copy_from_slice(&room.to_be_bytes());
		key[8..].copy_from_slice(&conduwuit::matrix::pdu::Count::offset_binary_encoding(
			count.to_be_bytes(),
		));
		key
	}

	fn old_thread_key(room: u64, count: i64) -> Vec<u8> {
		let mut key = room.to_be_bytes().to_vec();
		if count < 0 {
			key.extend_from_slice(&[0_u8; 8]);
		}
		key.extend_from_slice(&count.to_be_bytes());
		key
	}

	type Rows = Vec<(Vec<u8>, Vec<u8>)>;

	/// Stores two events, one of them backfilled, under their old keys.
	fn store_old_timeline(db: &database::Database) {
		for (event_id, count) in [(b"$normal", 42), (b"$filled", -42)] {
			let old = old_thread_key(7, count);
			db["eventid_pduid"].insert(event_id, &old);
			db["room_pducount_eventid"].insert(&old, event_id);
		}
	}

	fn timeline_rows(db: &database::Database) -> (Rows, Rows) {
		(
			db["eventid_pduid"].raw_entries().unwrap(),
			db["room_pducount_eventid"].raw_entries().unwrap(),
		)
	}

	fn canonical_timeline() -> (Rows, Rows) {
		let normal = (thread_key(7, 42).to_vec(), b"$normal".to_vec());
		let filled = (thread_key(7, -42).to_vec(), b"$filled".to_vec());
		let locators = [&filled, &normal]
			.map(|(key, event_id)| (event_id.clone(), key.clone()))
			.to_vec();
		(locators, vec![filled, normal])
	}

	fn is_marked(db: &database::Database) -> bool {
		match db["global"].exists_blocking(UNIFY_RAW_PDU_ID_MARKER) {
			| Ok(()) => true,
			| Err(e) if e.is_not_found() => false,
			| Err(e) => panic!("failed to read the marker: {e}"),
		}
	}

	/// The rows of a map, with the scan failing after the first of them.
	fn failing_scan(map: &database::Map) -> impl Stream<Item = Result<KeyVal<'static>>> + Send {
		map.raw_stream()
			.take(1)
			.chain(futures::stream::iter([Err(err!(Database("injected read failure")))]))
	}

	#[conduwuit_macros::async_test]
	async fn failed_scans_leave_raw_pdu_ids_for_a_retry() {
		let (_guard, _server, services) =
			crate::rooms::state::tests::setup_test_services_with("").await;
		let db = &services.db;
		store_old_timeline(db);
		let before = timeline_rows(db);
		assert_eq!((before.0.len(), before.1.len()), (2, 2));
		assert!(!is_marked(db));

		let locators = &db["eventid_pduid"];
		let timeline = &db["room_pducount_eventid"];
		let first =
			unify_raw_pdu_id_rows(db, failing_scan(locators), timeline.raw_stream()).await;
		assert!(!is_marked(db));
		assert_eq!(timeline_rows(db), before);

		let second =
			unify_raw_pdu_id_rows(db, locators.raw_stream(), failing_scan(timeline)).await;
		assert!(!is_marked(db));
		assert_eq!(timeline_rows(db), before);

		for (result, table) in [(first, "eventid_pduid"), (second, "room_pducount_eventid")] {
			let error = result.unwrap_err().to_string();
			assert!(error.contains(&format!("scan {table}:")), "{error}");
			assert!(error.contains("injected read failure"), "{error}");
		}

		unify_raw_pdu_id_16_byte(&services).await.unwrap();
		assert!(is_marked(db));
		assert_eq!(timeline_rows(db), canonical_timeline());
	}

	#[conduwuit_macros::async_test]
	async fn raw_pdu_ids_are_unified_only_once() {
		let (_guard, _server, services) =
			crate::rooms::state::tests::setup_test_services_with("").await;
		let db = &services.db;
		store_old_timeline(db);

		// Converting the backfilled key a second time would corrupt it.
		for _ in 0..2 {
			unify_raw_pdu_id_16_byte(&services).await.unwrap();
			assert!(is_marked(db));
			assert_eq!(timeline_rows(db), canonical_timeline());
		}
	}

	fn timestamp_test_pdu(
		room_id: &RoomId,
		event_id: &slipstream::EventId,
		origin_server_ts: u64,
	) -> conduwuit::PduEvent {
		let mut json = slipstream::CanonicalJsonObject::new();
		json.insert(
			"room_id".to_owned(),
			slipstream::CanonicalJsonValue::String(room_id.as_str().to_owned()),
		);
		json.insert(
			"sender".to_owned(),
			slipstream::CanonicalJsonValue::String("@alice:test.conduwuit.local".to_owned()),
		);
		json.insert(
			"type".to_owned(),
			slipstream::CanonicalJsonValue::String("m.room.message".to_owned()),
		);
		json.insert(
			"content".to_owned(),
			slipstream::CanonicalJsonValue::Object(BTreeMap::new()),
		);
		json.insert(
			"origin_server_ts".to_owned(),
			slipstream::CanonicalJsonValue::Number(origin_server_ts.into()),
		);
		json.insert("depth".to_owned(), slipstream::CanonicalJsonValue::Number(1_u64.into()));
		json.insert("prev_events".to_owned(), slipstream::CanonicalJsonValue::Array(Vec::new()));
		json.insert("auth_events".to_owned(), slipstream::CanonicalJsonValue::Array(Vec::new()));
		let mut hashes = slipstream::CanonicalJsonObject::new();
		hashes.insert(
			"sha256".to_owned(),
			slipstream::CanonicalJsonValue::String("dummy".to_owned()),
		);
		json.insert("hashes".to_owned(), slipstream::CanonicalJsonValue::Object(hashes));

		conduwuit::PduEvent::from_id_val(event_id, json, Some(room_id))
			.expect("failed to create timestamp test pdu")
	}

	async fn timestamp_lookup(
		services: &Services,
		room_id: &RoomId,
		ts: u64,
		dir: slipstream::api::Direction,
	) -> Vec<String> {
		services
			.rooms
			.timeline
			.pdus_by_timestamp(room_id, ts, dir)
			.map_ok(|pdu| pdu.event_id().to_string())
			.try_collect()
			.await
			.expect("timestamp lookup failed")
	}

	#[conduwuit_macros::async_test]
	async fn timestamp_index_migration_rebuilds_forward_and_backward_lookups() {
		let (_guard, _server, services) =
			crate::rooms::state::tests::setup_test_services_with("").await;
		let db = &services.db;
		let room_id = OwnedRoomId::parse("!timestamp:test.conduwuit.local").unwrap();
		services
			.rooms
			.short
			.set_room_version(&room_id, &slipstream::RoomVersionId::V1)
			.expect("set room version");

		let specs = [
			("$ts1:test.conduwuit.local", 1_000_u64, false),
			("$ts2:test.conduwuit.local", 2_000_u64, false),
			("$ts3:test.conduwuit.local", 2_000_u64, false),
			("$ts4:test.conduwuit.local", 1_500_u64, false),
			("$ts5:test.conduwuit.local", 3_000_u64, false),
			("$tsback:test.conduwuit.local", 2_500_u64, true),
		];
		for (event_id, ts, backfill) in specs {
			let event_id = slipstream::EventId::parse(event_id).unwrap();
			let pdu = timestamp_test_pdu(&room_id, &event_id, ts);
			let value = pdu.to_canonical_object();
			services
				.rooms
				.timeline
				.force_insert_pdu(&room_id, &event_id, &pdu, &value, backfill)
				.await
				.expect("force insert timestamp event");
		}

		// Simulate the pre-v30 state: timeline routes exist but the historical
		// timestamp index is absent.
		let index = &db["roomid_timestamp_pducount"];
		index.clear().await;
		let short = services
			.rooms
			.short
			.get_shortroomid(&room_id)
			.await
			.unwrap();
		let prefix = short.to_be_bytes();
		assert!(index.raw_keys_prefix(&prefix).next().await.is_none());

		services.globals.db.bump_database_version(29);
		db_lt_30(&services).await.unwrap();
		assert_eq!(services.globals.db.database_version().await, 30);

		let forward =
			timestamp_lookup(&services, &room_id, 1_700, slipstream::api::Direction::Forward)
				.await;
		assert_eq!(forward, [
			"$ts2:test.conduwuit.local",
			"$ts3:test.conduwuit.local",
			"$tsback:test.conduwuit.local",
			"$ts5:test.conduwuit.local",
		]);
		let backward =
			timestamp_lookup(&services, &room_id, 1_700, slipstream::api::Direction::Backward)
				.await;
		assert_eq!(backward, ["$ts4:test.conduwuit.local", "$ts1:test.conduwuit.local"]);

		let at_boundary =
			timestamp_lookup(&services, &room_id, 2_000, slipstream::api::Direction::Backward)
				.await;
		assert_eq!(at_boundary, [
			"$ts3:test.conduwuit.local",
			"$ts2:test.conduwuit.local",
			"$ts4:test.conduwuit.local",
			"$ts1:test.conduwuit.local",
		]);

		let first: Vec<_> = index
			.raw_entries()
			.unwrap()
			.into_iter()
			.filter(|(key, _)| key.starts_with(&prefix))
			.collect();
		assert_eq!(first.len(), specs.len());

		// Rerunning the migration is idempotent and removes stale rows.
		index.insert(b"stale-timestamp-row", []);
		db_lt_30(&services).await.unwrap();
		let second: Vec<_> = index
			.raw_entries()
			.unwrap()
			.into_iter()
			.filter(|(key, _)| key.starts_with(&prefix))
			.collect();
		assert_eq!(second, first);
		assert!(index.exists_blocking(b"stale-timestamp-row").is_err());
		assert_eq!(
			timestamp_lookup(&services, &room_id, 1_700, slipstream::api::Direction::Forward,)
				.await,
			forward
		);
	}

	fn marker_present(db: &database::Database, marker: &[u8]) -> bool {
		match db["global"].exists_blocking(marker) {
			| Ok(()) => true,
			| Err(e) if e.is_not_found() => false,
			| Err(e) => panic!("failed to read marker: {e}"),
		}
	}

	fn test_pdu_json(event_id: &str, room_id: &str) -> Vec<u8> {
		let room_id = RoomId::parse(room_id).unwrap();
		let event_id = slipstream::EventId::parse(event_id).unwrap();
		let mut json = slipstream::CanonicalJsonObject::new();
		json.insert(
			"room_id".to_owned(),
			slipstream::CanonicalJsonValue::String(room_id.as_str().to_owned()),
		);
		json.insert(
			"sender".to_owned(),
			slipstream::CanonicalJsonValue::String("@alice:test.conduwuit.local".to_owned()),
		);
		json.insert(
			"type".to_owned(),
			slipstream::CanonicalJsonValue::String("m.room.message".to_owned()),
		);
		json.insert(
			"content".to_owned(),
			slipstream::CanonicalJsonValue::Object(BTreeMap::new()),
		);
		json.insert(
			"origin_server_ts".to_owned(),
			slipstream::CanonicalJsonValue::Number(1_u64.into()),
		);
		json.insert("depth".to_owned(), slipstream::CanonicalJsonValue::Number(1_u64.into()));
		json.insert("prev_events".to_owned(), slipstream::CanonicalJsonValue::Array(Vec::new()));
		json.insert("auth_events".to_owned(), slipstream::CanonicalJsonValue::Array(Vec::new()));
		let mut hashes = slipstream::CanonicalJsonObject::new();
		hashes.insert("sha256".to_owned(), slipstream::CanonicalJsonValue::String(String::new()));
		json.insert("hashes".to_owned(), slipstream::CanonicalJsonValue::Object(hashes));
		let pdu = conduwuit::PduEvent::from_id_val(&event_id, json, Some(&room_id)).unwrap();
		slipstream::codec::to_string(&pdu.to_canonical_object()).into_bytes()
	}

	#[derive(serde::Serialize)]
	struct LegacyV18MetadataForTest {
		short_room_id: u64,
		is_outlier: bool,
		origin_server_ts: u64,
		depth: u64,
		soft_failed: bool,
		rejected: bool,
		redacted_by: Option<String>,
		short_state_hash: Option<u64>,
	}

	fn legacy_v18_metadata(soft_failed: bool, rejected: bool) -> Vec<u8> {
		bincode::serialize(&LegacyV18MetadataForTest {
			short_room_id: 7,
			is_outlier: false,
			origin_server_ts: 1,
			depth: 1,
			soft_failed,
			rejected,
			redacted_by: None,
			short_state_hash: None,
		})
		.unwrap()
	}

	#[conduwuit_macros::async_test]
	async fn event_store_timeline_scan_failure_is_retryable() {
		let (_guard, _server, services) =
			crate::rooms::state::tests::setup_test_services_with("").await;
		let db = &services.db;
		let room = "!room:test.conduwuit.local";
		let event1 = "$timeline1:test.conduwuit.local";
		let event2 = "$timeline2:test.conduwuit.local";
		let outlier = "$outlier1:test.conduwuit.local";
		let body1 = test_pdu_json(event1, room);
		let body2 = test_pdu_json(event2, room);
		let outlier_body = test_pdu_json(outlier, room);
		let pduid_pdu = database::Map::open(&db.db, "pduid_pdu").unwrap();
		let eventid_outlierpdu = database::Map::open(&db.db, "eventid_outlierpdu").unwrap();
		pduid_pdu.insert(&old_thread_key(7, 42), &body1);
		pduid_pdu.insert(&old_thread_key(7, 43), &body2);
		eventid_outlierpdu.insert(outlier.as_bytes(), &outlier_body);

		let legacy = EventMetadataV20 {
			short_room_id: 7,
			is_outlier: false,
			origin_server_ts: 1,
			depth: 1,
			status: EventStatusV20::Rejected(crate::rooms::pdu_metadata::RejectionCode::Unknown),
			redacted_by: None,
			short_state_hash: None,
			deprecated_local_topo_depth: 0,
			pdu_count: None,
		};
		db["eventid_metadata"].insert(event1.as_bytes(), bincode::serialize(&legacy).unwrap());
		db["eventid_metadata"].insert(event2.as_bytes(), legacy_v18_metadata(true, true));

		let mut migration = EventStoreMigration::new(&services).unwrap();
		let error = migration
			.migrate_timeline(failing_scan(&pduid_pdu))
			.await
			.unwrap_err()
			.to_string();
		assert!(error.contains("pduid_pdu"), "{error}");
		assert!(error.contains("injected read failure"), "{error}");
		assert!(!marker_present(db, MIGRATE_EVENT_STORE_TO_SSOT_MARKER));
		assert!(
			db.deprecated("eventid_pdu")
				.unwrap()
				.exists_blocking(event1.as_bytes())
				.is_ok(),
			"the row read before the scan failure should have been copied"
		);

		migrate_event_store_to_ssot(&services).await.unwrap();
		assert!(marker_present(db, MIGRATE_EVENT_STORE_TO_SSOT_MARKER));
		let eventid_pdu = db.deprecated("eventid_pdu").unwrap();
		for event_id in [event1, event2, outlier] {
			assert!(
				eventid_pdu.exists_blocking(event_id.as_bytes()).is_ok(),
				"missing migrated event {event_id}"
			);
		}
		let meta = crate::rooms::timeline::EventMetadata::from_bincode(
			&db["eventid_metadata"]
				.get_blocking(outlier.as_bytes())
				.unwrap(),
		)
		.unwrap();
		assert!(meta.is_outlier);
		let rejections = db.deprecated("eventid_rejections").unwrap();
		let softfailed = db.deprecated("eventid_softfailed").unwrap();
		for event_id in [event1, event2] {
			let verdict = rejections.get_blocking(event_id.as_bytes()).unwrap();
			assert_eq!(&*verdict, &[crate::rooms::pdu_metadata::RejectionCode::Unknown.to_u8()]);
		}
		let verdict = softfailed.get_blocking(event2.as_bytes()).unwrap();
		assert_eq!(&*verdict, &[crate::rooms::pdu_metadata::SoftFailCode::Unknown.to_u8()]);
		assert!(
			softfailed
				.get_blocking(event1.as_bytes())
				.unwrap_err()
				.is_not_found()
		);
	}

	#[conduwuit_macros::async_test]
	async fn event_store_outlier_scan_failure_is_retryable() {
		let (_guard, _server, services) =
			crate::rooms::state::tests::setup_test_services_with("").await;
		let db = &services.db;
		let room = "!room:test.conduwuit.local";
		let timeline = "$timeline:test.conduwuit.local";
		let outlier1 = "$outlier1:test.conduwuit.local";
		let outlier2 = "$outlier2:test.conduwuit.local";
		let timeline_body = test_pdu_json(timeline, room);
		let outlier1_body = test_pdu_json(outlier1, room);
		let outlier2_body = test_pdu_json(outlier2, room);
		let pduid_pdu = database::Map::open(&db.db, "pduid_pdu").unwrap();
		let eventid_outlierpdu = database::Map::open(&db.db, "eventid_outlierpdu").unwrap();
		pduid_pdu.insert(&old_thread_key(7, 42), &timeline_body);
		eventid_outlierpdu.insert(outlier1.as_bytes(), &outlier1_body);
		eventid_outlierpdu.insert(outlier2.as_bytes(), &outlier2_body);

		let mut migration = EventStoreMigration::new(&services).unwrap();
		migration
			.migrate_timeline(pduid_pdu.raw_stream())
			.await
			.unwrap();
		let error = migration
			.migrate_outliers(failing_scan(&eventid_outlierpdu))
			.await
			.unwrap_err()
			.to_string();
		assert!(error.contains("eventid_outlierpdu"), "{error}");
		assert!(error.contains("injected read failure"), "{error}");
		assert!(!marker_present(db, MIGRATE_EVENT_STORE_TO_SSOT_MARKER));

		migrate_event_store_to_ssot(&services).await.unwrap();
		assert!(marker_present(db, MIGRATE_EVENT_STORE_TO_SSOT_MARKER));
		let eventid_pdu = db.deprecated("eventid_pdu").unwrap();
		for event_id in [timeline, outlier1, outlier2] {
			assert!(
				eventid_pdu.exists_blocking(event_id.as_bytes()).is_ok(),
				"missing migrated event {event_id}"
			);
		}
	}

	#[conduwuit_macros::async_test]
	async fn event_store_refuses_undecodable_pdus_without_marker() {
		let (guard, server, services) =
			crate::rooms::state::tests::setup_test_services_with("").await;
		let db = &services.db;
		let pduid_pdu = database::Map::open(&db.db, "pduid_pdu").unwrap();
		pduid_pdu.insert(&old_thread_key(7, 42), b"not pdu json");
		let error = migrate_event_store_to_ssot(&services)
			.await
			.unwrap_err()
			.to_string();
		assert!(error.contains("pduid_pdu"), "{error}");
		assert!(error.contains("Failed to decode"), "{error}");
		assert!(!marker_present(db, MIGRATE_EVENT_STORE_TO_SSOT_MARKER));

		// The guard holds the lock which the next setup waits for.
		drop(services);
		drop(server);
		drop(guard);
		let (_guard2, _server2, services2) =
			crate::rooms::state::tests::setup_test_services_with("").await;
		let db2 = &services2.db;
		let eventid_outlierpdu = database::Map::open(&db2.db, "eventid_outlierpdu").unwrap();
		eventid_outlierpdu.insert(b"$outlier:test.conduwuit.local", b"not pdu json");
		let error = migrate_event_store_to_ssot(&services2)
			.await
			.unwrap_err()
			.to_string();
		assert!(error.contains("eventid_outlierpdu"), "{error}");
		assert!(error.contains("Failed to decode"), "{error}");
		assert!(!marker_present(db2, MIGRATE_EVENT_STORE_TO_SSOT_MARKER));
	}

	#[conduwuit_macros::async_test]
	async fn topological_index_scan_failures_are_retryable() {
		let (_guard, _server, services) =
			crate::rooms::state::tests::setup_test_services_with("").await;
		let db = &services.db;
		let topo = &db["roomid_topologicalorder_pducount"];
		let pducount = &db["room_pducount_eventid"];
		let metadata = &db["eventid_metadata"];
		let event1 = b"$topo1:test.conduwuit.local";
		let event2 = b"$topo2:test.conduwuit.local";
		topo.insert(b"old-a", b"old");
		topo.insert(b"old-b", b"old");
		pducount.insert(&old_thread_key(7, 42), event1);
		pducount.insert(&old_thread_key(7, 43), event2);
		for (event_id, depth) in [(event1, 3), (event2, 4)] {
			let meta = crate::rooms::timeline::EventMetadata {
				short_room_id: 7,
				is_outlier: false,
				origin_server_ts: 1,
				depth,
				redacted_by: None,
				short_state_hash: None,
				deprecated_local_topo_depth: 0,
				pdu_count: None,
			};
			metadata.insert(event_id, bincode::serialize(&meta).unwrap());
		}

		let error = clear_topological_index_rows(topo, failing_scan(topo))
			.await
			.unwrap_err()
			.to_string();
		assert!(error.contains("roomid_topologicalorder_pducount"), "{error}");
		assert!(error.contains("injected read failure"), "{error}");
		assert!(!marker_present(db, POPULATE_TOPOLOGICAL_INDEX_MARKER));
		assert_eq!(topo.raw_entries().unwrap().len(), 2);

		let error = rebuild_topological_index_rows(topo, metadata, failing_scan(pducount))
			.await
			.unwrap_err()
			.to_string();
		assert!(error.contains("room_pducount_eventid"), "{error}");
		assert!(error.contains("injected read failure"), "{error}");
		assert!(!marker_present(db, POPULATE_TOPOLOGICAL_INDEX_MARKER));
		assert_eq!(topo.raw_entries().unwrap().len(), 2);

		populate_topological_index(&services).await.unwrap();
		assert!(marker_present(db, POPULATE_TOPOLOGICAL_INDEX_MARKER));
		assert_eq!(topo.raw_entries().unwrap().len(), 2);
		assert!(topo.exists_blocking(b"old-a").unwrap_err().is_not_found());
		assert!(topo.exists_blocking(b"old-b").unwrap_err().is_not_found());
	}

	/// An event that the timeline has is not an outlier, but only its current
	/// position counts, and only if nothing speaks against the event.
	#[conduwuit_macros::async_test]
	async fn timeline_metadata_repair_needs_one_position_and_no_verdict() {
		use std::collections::BTreeSet;

		use conduwuit::PduCount;

		use crate::rooms::timeline::{EventMetadata, TopoToken};

		let (_guard, _server, services) =
			crate::rooms::state::tests::setup_test_services_with("").await;
		let db = &services.db;
		let (timeline, positions, metadata) =
			(&db["room_pducount_eventid"], &db["eventid_pduid"], &db["eventid_metadata"]);
		let room_id = OwnedRoomId::parse("!repair:test.conduwuit.local").unwrap();
		let blocked_room = OwnedRoomId::parse("!blocked:test.conduwuit.local").unwrap();
		let pending_room = OwnedRoomId::parse("!pending:test.conduwuit.local").unwrap();
		for room_id in [&room_id, &blocked_room, &pending_room] {
			services
				.rooms
				.short
				.set_room_version(room_id, &slipstream::RoomVersionId::V1)
				.unwrap();
		}
		let id =
			|name: &str| OwnedEventId::parse(format!("${name}:test.conduwuit.local")).unwrap();
		let read = |name: &str| {
			EventMetadata::from_bincode(&metadata.get_blocking(&id(name)).unwrap()).unwrap()
		};
		let write = |name: &str, row: &EventMetadata| {
			metadata.insert(&id(name), bincode::serialize(row).unwrap());
		};

		let names = [
			"fine",
			"live",
			"old",
			"moved",
			"no_room",
			"no_count",
			"rejected",
			"failed",
			"quarantined",
			"blocked",
			"pending",
			"no_position",
			"foreign",
			"elsewhere",
			"bare",
		];
		let mut rows = HashMap::new();
		for (i, name) in names.iter().enumerate() {
			let room_id = match *name {
				| "blocked" => &blocked_room,
				| "pending" => &pending_room,
				| _ => &room_id,
			};
			let timestamp = u64::try_from(i).unwrap().saturating_add(1000);
			let pdu = timestamp_test_pdu(room_id, &id(name), timestamp);
			let row = services
				.rooms
				.timeline
				.force_insert_pdu(
					room_id,
					&id(name),
					&pdu,
					&pdu.to_canonical_object(),
					*name == "old",
				)
				.await
				.unwrap();
			rows.insert(*name, row);
			if *name != "fine" {
				let mut row = read(name);
				row.is_outlier = !["no_room", "no_count"].contains(name);
				write(name, &row);
			}
		}
		let change = |name: &str, change: &dyn Fn(&mut EventMetadata)| {
			let mut row = read(name);
			change(&mut row);
			write(name, &row);
		};
		// As left by the importer.
		change("live", &|row| row.short_room_id = 0);
		change("no_room", &|row| row.short_room_id = 0);
		change("no_count", &|row| row.pdu_count = None);
		// Earlier and later rows than the current one, in the same timeline.
		let short = services
			.rooms
			.short
			.get_shortroomid(&room_id)
			.await
			.unwrap();
		for count in [PduCount::Backfilled(-987_654), PduCount::Normal(987_654)] {
			let row: crate::rooms::timeline::RawPduId =
				crate::rooms::timeline::PduId { shortroomid: short, shorteventid: count }.into();
			timeline.insert(&row, id("moved").as_bytes());
		}
		positions.remove(&id("no_position"));
		positions.insert(&id("foreign"), rows["fine"]);
		change("elsewhere", &|row| row.pdu_count = Some(123_456));
		// The rebuild of the paging index leaves out events without metadata.
		metadata.remove(&id("bare"));
		let paging = &db["roomid_topologicalorder_pducount"];
		for (key, event_id) in paging.raw_entries().unwrap() {
			if event_id == id("bare").as_bytes() {
				paging.remove(&key);
			}
		}
		let verdicts = &services.rooms.pdu_metadata;
		verdicts
			.mark_event_rejected(&id("rejected"), "test")
			.unwrap();
		verdicts
			.mark_event_soft_failed(
				&id("failed"),
				crate::rooms::pdu_metadata::SoftFailCode::Manual,
			)
			.unwrap();
		let state = &services.rooms.state;
		state
			.quarantine_state_association(&room_id, &id("quarantined"), "test")
			.unwrap();
		state.mark_state_repair_blocked(&blocked_room);
		state.mark_state_rebuild_pending(&pending_room);

		let before = metadata.raw_entries().unwrap();
		services.globals.db.bump_database_version(30);
		let failing = timeline
			.raw_stream()
			.chain(futures::stream::iter([Err(err!(Database("unreadable")))]));
		let error = repair_timeline_metadata(&services, failing)
			.await
			.unwrap_err();
		assert!(error.to_string().contains("unreadable"), "{error}");
		assert_eq!(metadata.raw_entries().unwrap(), before, "nothing is half done");

		let totals = repair_timeline_metadata(&services, timeline.raw_stream())
			.await
			.unwrap();
		assert_eq!(totals, TimelineMetadataTotals {
			cleared: 3,
			completed: 2,
			refused: 2,
			withheld: 3,
			contradictory: 3,
			missing_metadata: 1,
		});

		let repaired = ["live", "old", "moved", "no_room", "no_count"];
		for name in repaired {
			let row = read(name);
			assert!(!row.is_outlier, "{name}");
			assert_eq!(row.short_room_id, short, "{name}");
			let expected = match rows[name].pdu_count() {
				| PduCount::Normal(count) => Some(count),
				| PduCount::Backfilled(_) => None,
			};
			assert_eq!(row.pdu_count, expected, "{name}");
		}
		let after = metadata.raw_entries().unwrap();
		let changed: BTreeSet<Vec<u8>> = before
			.iter()
			.zip(&after)
			.filter(|(before, after)| before != after)
			.map(|(before, _)| before.0.clone())
			.collect();
		assert_eq!(before.len(), after.len(), "no metadata is made up");
		assert_eq!(
			changed,
			repaired
				.iter()
				.map(|name| id(name).as_bytes().to_vec())
				.collect::<BTreeSet<_>>()
		);
		assert!(verdicts.is_event_rejected(&id("rejected")).unwrap());
		assert!(verdicts.is_event_soft_failed(&id("failed")).unwrap());
		assert!(state.is_state_association_quarantined(&id("quarantined")));
		assert!(state.is_state_repair_blocked(&blocked_room));

		let paged: Vec<String> = services
			.rooms
			.timeline
			.topo_pdus_rev(&room_id, Some(TopoToken::max()))
			.map_ok(|(_, pdu)| pdu.event_id().to_string())
			.try_collect()
			.await
			.unwrap();
		for name in repaired {
			let times = paged.iter().filter(|paged| **paged == *id(name)).count();
			assert_eq!(times, 1, "{name}");
		}
		for name in ["rejected", "failed", "quarantined", "bare"] {
			assert!(!paged.contains(&id(name).to_string()), "{name}");
		}

		db_lt_31(&services).await.unwrap();
		assert_eq!(services.globals.db.database_version().await, 31);
		assert_eq!(metadata.raw_entries().unwrap(), after, "running it again changes nothing");
	}

	#[conduwuit_macros::async_test]
	async fn topological_rebuild_refuses_unreadable_metadata_and_counts_missing() {
		let (_guard, _server, services) =
			crate::rooms::state::tests::setup_test_services_with("").await;
		let db = &services.db;
		let topo = &db["roomid_topologicalorder_pducount"];
		let pducount = &db["room_pducount_eventid"];
		let metadata = &db["eventid_metadata"];
		let event = b"$badmeta:test.conduwuit.local";
		pducount.insert(&old_thread_key(7, 42), event);
		metadata.insert(event, b"not metadata");

		let error = rebuild_topological_index_rows(topo, metadata, pducount.raw_stream())
			.await
			.unwrap_err()
			.to_string();
		assert!(error.contains("eventid_metadata"), "{error}");
		assert!(error.contains("$badmeta:test.conduwuit.local"), "{error}");
		assert!(topo.raw_entries().unwrap().is_empty());

		metadata.remove(event);
		let (migrated, missing) =
			rebuild_topological_index_rows(topo, metadata, pducount.raw_stream())
				.await
				.unwrap();
		assert_eq!((migrated, missing), (0, 1));
		assert!(topo.raw_entries().unwrap().is_empty());
	}

	#[conduwuit_macros::async_test]
	async fn state_cache_separator_scan_failure_is_retryable() {
		let (_guard, _server, services) =
			crate::rooms::state::tests::setup_test_services_with("").await;
		let db = &services.db;
		let map = &db["roomuserid_joined"];
		let bad1 = b"!room-a:test.conduwuit.local\xff\xff@alice:test.conduwuit.local".to_vec();
		let bad2 = b"!room-b:test.conduwuit.local\xff\xff@bob:test.conduwuit.local".to_vec();
		let good1 = b"!room-a:test.conduwuit.local\xff@alice:test.conduwuit.local".to_vec();
		let good2 = b"!room-b:test.conduwuit.local\xff@bob:test.conduwuit.local".to_vec();
		map.insert(&bad1, b"one");
		map.insert(&bad2, b"two");

		let mut batch = database::Batch::new();
		let error = fix_bad_double_separator_rows(map, failing_scan(map), &mut batch)
			.await
			.unwrap_err()
			.to_string();
		assert!(error.contains("roomuserid_joined"), "{error}");
		assert!(error.contains("injected read failure"), "{error}");
		assert!(!marker_present(db, b"fix_bad_double_separator_in_state_cache"));
		drop(batch);
		map.exists_blocking(&bad1).unwrap();
		map.exists_blocking(&bad2).unwrap();

		fix_bad_double_separator_in_state_cache(&services)
			.await
			.unwrap();
		assert!(marker_present(db, b"fix_bad_double_separator_in_state_cache"));
		assert_eq!(&*map.get_blocking(&good1).unwrap(), b"one");
		assert_eq!(&*map.get_blocking(&good2).unwrap(), b"two");
		assert!(map.exists_blocking(&bad1).unwrap_err().is_not_found());
		assert!(map.exists_blocking(&bad2).unwrap_err().is_not_found());
	}

	#[test]
	fn thread_roots_in_both_old_layouts_are_rewritten() {
		let entries = [
			(old_thread_key(7, 1_635_228), b"@a:x".to_vec()),
			(old_thread_key(7, -574_162), b"@b:x".to_vec()),
		];

		let plan = plan_thread_root_rewrite(&entries);
		assert_eq!(plan.replaced.len(), 2);
		assert_eq!(plan.rows[&thread_key(7, 1_635_228)], b"@a:x");
		assert_eq!(plan.rows[&thread_key(7, -574_162)], b"@b:x");
		assert_eq!((plan.merged, plan.malformed), (0, 0));
	}

	#[test]
	fn canonical_thread_roots_are_left_alone() {
		let entries = [
			(thread_key(7, 42).to_vec(), b"@a:x".to_vec()),
			(thread_key(7, -42).to_vec(), b"@b:x".to_vec()),
		];

		let plan = plan_thread_root_rewrite(&entries);
		assert!(plan.replaced.is_empty());
		assert!(plan.rows.is_empty());
	}

	#[test]
	fn colliding_thread_roots_keep_every_participant() {
		let entries = [
			(old_thread_key(7, 42), b"@a:x\xFF@b:x".to_vec()),
			(thread_key(7, 42).to_vec(), b"@b:x\xFF@c:x".to_vec()),
		];

		let plan = plan_thread_root_rewrite(&entries);
		assert_eq!(plan.merged, 1);
		assert_eq!(plan.rows[&thread_key(7, 42)], b"@b:x\xFF@c:x\xFF@a:x");
	}

	#[test]
	fn malformed_thread_roots_are_reported() {
		let plan = plan_thread_root_rewrite(&[(vec![0_u8; 17], b"@a:x".to_vec())]);
		assert_eq!(plan.malformed, 1);
		assert!(plan.replaced.is_empty());
	}

	#[test]
	fn legacy_event_metadata_v20_bincode_round_trips() {
		let original = EventMetadataV20 {
			short_room_id: 7,
			is_outlier: false,
			origin_server_ts: 42,
			depth: 11,
			status: EventStatusV20::Pending,
			redacted_by: Some(OwnedEventId::parse("$legacy:event").unwrap()),
			short_state_hash: Some(9),
			deprecated_local_topo_depth: 3,
			pdu_count: Some(2),
		};
		let bytes = bincode::serialize(&original).unwrap();
		let decoded: EventMetadataV20 = bincode::deserialize(&bytes).unwrap();
		assert_eq!(decoded.redacted_by, original.redacted_by);
		assert_eq!(decoded.short_room_id, original.short_room_id);
		assert_eq!(decoded.pdu_count, original.pdu_count);
	}

	#[test]
	fn legacy_event_metadata_v18_v19_decode_string_event_ids() {
		#[derive(serde::Serialize)]
		struct V18 {
			short_room_id: u64,
			is_outlier: bool,
			origin_server_ts: u64,
			depth: u64,
			soft_failed: bool,
			rejected: bool,
			redacted_by: Option<String>,
			short_state_hash: Option<u64>,
		}
		#[derive(serde::Serialize)]
		struct V19 {
			short_room_id: u64,
			is_outlier: bool,
			origin_server_ts: u64,
			depth: u64,
			soft_failed: bool,
			rejected: bool,
			redacted_by: Option<String>,
			short_state_hash: Option<u64>,
			deprecated_local_topo_depth: u64,
			pdu_count: Option<u64>,
			_soft_fail_reason: String,
			_rejection_reason: String,
		}

		let id = Some("$legacy:event".to_owned());
		let v18 = bincode::serialize(&V18 {
			short_room_id: 1,
			is_outlier: false,
			origin_server_ts: 2,
			depth: 3,
			soft_failed: false,
			rejected: false,
			redacted_by: id.clone(),
			short_state_hash: None,
		})
		.unwrap();
		let v19 = bincode::serialize(&V19 {
			short_room_id: 1,
			is_outlier: false,
			origin_server_ts: 2,
			depth: 3,
			soft_failed: false,
			rejected: false,
			redacted_by: id,
			short_state_hash: None,
			deprecated_local_topo_depth: 0,
			pdu_count: None,
			_soft_fail_reason: String::new(),
			_rejection_reason: String::new(),
		})
		.unwrap();

		assert_eq!(
			bincode::deserialize::<EventMetadataV18>(&v18)
				.unwrap()
				.redacted_by
				.unwrap()
				.as_str(),
			"$legacy:event"
		);
		assert_eq!(
			bincode::deserialize::<EventMetadataV19>(&v19)
				.unwrap()
				.redacted_by
				.unwrap()
				.as_str(),
			"$legacy:event"
		);
		match decode_event_metadata_for_v21(&v19).unwrap() {
			| LegacyEventMetadata::V19(metadata) => {
				assert_eq!(metadata.redacted_by.unwrap().as_str(), "$legacy:event");
				assert_eq!(metadata.pdu_count, None);
			},
			| _ => panic!("full v19 rows must use the v19 decoder"),
		}
		match decode_event_metadata_for_v21(&v18).unwrap() {
			| LegacyEventMetadata::V18(metadata) => {
				assert_eq!(metadata.redacted_by.unwrap().as_str(), "$legacy:event");
			},
			| _ => panic!("v18 rows must use the v18 decoder"),
		}
	}

	#[test]
	fn real_37_byte_v18_metadata_row_decodes_with_verdict_flags() {
		// A 10-14 `eventid_metadata` row (37 bytes) with both flags set below:
		// the v18 fields followed by the topological depth. Most rows in that
		// source have this shape.
		let mut row: [u8; 37] = [
			0xF1, 0xCA, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00, // short_room_id
			0x00, // is_outlier
			0x5F, 0x63, 0xC9, 0x26, 0x96, 0x01, 0x00, 0x00, // origin_server_ts
			0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x1F, 0x00, // depth
			0x00, // soft_failed
			0x00, // rejected
			0x00, // redacted_by: None
			0x00, // short_state_hash: None
			0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, // legacy topo depth
		];
		row[25] = 1;
		row[26] = 1;

		match decode_event_metadata_for_v21(&row).unwrap() {
			| LegacyEventMetadata::V19Short(metadata) => {
				assert!(metadata.soft_failed);
				assert!(metadata.rejected);
				assert!(metadata.redacted_by.is_none());
				assert!(metadata.short_state_hash.is_none());
			},
			| _ => panic!("37-byte rows must use the short v19 decoder"),
		}
	}

	#[test]
	fn v20_rows_use_the_status_decoder() {
		let original = EventMetadataV20 {
			short_room_id: 7,
			is_outlier: false,
			origin_server_ts: 42,
			depth: 11,
			status: EventStatusV20::Rejected(crate::rooms::pdu_metadata::RejectionCode::Unknown),
			redacted_by: Some(OwnedEventId::parse("$legacy:event").unwrap()),
			short_state_hash: Some(9),
			deprecated_local_topo_depth: 3,
			pdu_count: Some(2),
		};
		let bytes = bincode::serialize(&original).unwrap();
		match decode_event_metadata_for_v21(&bytes).unwrap() {
			| LegacyEventMetadata::V20(metadata) => {
				assert!(matches!(
					metadata.status,
					EventStatusV20::Rejected(crate::rooms::pdu_metadata::RejectionCode::Unknown)
				));
				assert_eq!(metadata.deprecated_local_topo_depth, 3);
				assert_eq!(metadata.pdu_count, Some(2));
			},
			| _ => panic!("v20 rows must use the v20 decoder"),
		}
	}

	#[test]
	fn current_rows_are_recognized_from_their_bytes() {
		let metadata = crate::rooms::timeline::EventMetadata {
			short_room_id: 7,
			is_outlier: false,
			origin_server_ts: 42,
			depth: 11,
			redacted_by: Some(OwnedEventId::parse("$redaction:event").unwrap()),
			short_state_hash: Some(9),
			deprecated_local_topo_depth: 3,
			pdu_count: Some(2),
		};
		let bytes = bincode::serialize(&metadata).unwrap();
		assert!(matches!(
			decode_event_metadata_for_v21(&bytes),
			Ok(LegacyEventMetadata::Current)
		));
	}

	#[test]
	fn rows_with_unexplained_bytes_are_refused() {
		let mut bytes =
			bincode::serialize(&crate::rooms::timeline::EventMetadata::default()).unwrap();
		bytes.extend_from_slice(&[0xAA; 3]);
		let error = decode_event_metadata_for_v21(&bytes).unwrap_err();
		assert!(error.contains("layout"), "{error}");
		let error = decode_event_metadata_for_v21(&bytes[..20]).unwrap_err();
		assert!(error.contains("layout"), "{error}");
	}
}
