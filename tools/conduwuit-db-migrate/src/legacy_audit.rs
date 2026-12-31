//! Read-only audit of legacy RocksDB per-event state associations.
//!
//! The old server stored each event's association in
//! `shorteventid_shortstatehash` as the state **before** the event, encoded as
//! a `shortstatehash_statediff` chain. This reader resolves those chains and
//! compares them with state replayed from the event DAG, rechecking
//! authorization against the dispatched predecessor state. It only ever opens
//! the source RocksDB as a secondary instance.

use std::{
	collections::{BTreeSet, HashMap, HashSet},
	fs::File,
	io::{BufWriter, Write},
	path::Path,
	sync::Arc,
	time::Instant,
};

use rezzy::{LeanEvent, SharedState, StateResVersion};
use rust_rocksdb::{DB, IteratorMode, Options};

use crate::{
	SecondaryDb,
	mtxdb_export::verdict_events,
};

type AuditResult<T> = Result<T, Box<dyn std::error::Error>>;

const DEFAULT_SAMPLES: usize = 20;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
enum Category {
	Verified,
	Mismatched,
	MissingAssociation,
	UnresolvedAssociation,
	Unauthorized,
	Unverifiable,
}

impl Category {
	fn label(self) -> &'static str {
		match self {
			| Self::Verified => "verified",
			| Self::Mismatched => "mismatched",
			| Self::MissingAssociation => "missing_association",
			| Self::UnresolvedAssociation => "unresolved_association",
			| Self::Unauthorized => "unauthorized",
			| Self::Unverifiable => "unverifiable",
		}
	}

	fn is_suspect(self) -> bool { self != Self::Verified }
}

#[derive(Clone, Debug)]
struct Sample {
	room_id: String,
	event_id: String,
	detail: String,
}

struct Report {
	samples_limit: usize,
	rooms: u64,
	timeline_events: u64,
	inventory_errors: u64,
	verified: u64,
	mismatched: u64,
	missing_association: u64,
	unresolved_association: u64,
	unauthorized: u64,
	unverifiable: u64,
	cycle_rooms: u64,
	room_rows: Vec<RoomStats>,
	samples: HashMap<Category, Vec<Sample>>,
	suspects: Option<BufWriter<File>>,
	suspects_error: Option<String>,
}

impl Report {
	fn new(samples_limit: usize, suspects: Option<BufWriter<File>>) -> Self {
		Self {
			samples_limit,
			rooms: 0,
			timeline_events: 0,
			inventory_errors: 0,
			verified: 0,
			mismatched: 0,
			missing_association: 0,
			unresolved_association: 0,
			unauthorized: 0,
			unverifiable: 0,
			cycle_rooms: 0,
			room_rows: Vec::new(),
			samples: HashMap::new(),
			suspects,
			suspects_error: None,
		}
	}

	fn record(
		&mut self,
		room: &mut RoomStats,
		category: Category,
		event_id: &str,
		detail: String,
	) {
		self.timeline_events = self.timeline_events.saturating_add(1);
		room.total = room.total.saturating_add(1);

		match category {
			| Category::Verified => {
				self.verified = self.verified.saturating_add(1);
				room.verified = room.verified.saturating_add(1);
			},
			| Category::Mismatched => {
				self.mismatched = self.mismatched.saturating_add(1);
				room.mismatched = room.mismatched.saturating_add(1);
			},
			| Category::MissingAssociation => {
				self.missing_association = self.missing_association.saturating_add(1);
				room.missing_association = room.missing_association.saturating_add(1);
			},
			| Category::UnresolvedAssociation => {
				self.unresolved_association = self.unresolved_association.saturating_add(1);
				room.unresolved_association = room.unresolved_association.saturating_add(1);
			},
			| Category::Unauthorized => {
				self.unauthorized = self.unauthorized.saturating_add(1);
				room.unauthorized = room.unauthorized.saturating_add(1);
			},
			| Category::Unverifiable => {
				self.unverifiable = self.unverifiable.saturating_add(1);
				room.unverifiable = room.unverifiable.saturating_add(1);
			},
		}

		let samples = self.samples.entry(category).or_default();
		if samples.len() < self.samples_limit {
			samples.push(Sample {
				room_id: room.room_id.clone(),
				event_id: event_id.to_owned(),
				detail: detail.clone(),
			});
		}
		if category.is_suspect() {
			if let Some(out) = &mut self.suspects {
				if let Err(error) = writeln!(
					out,
					"{{\"category\":\"{}\",\"room_id\":\"{}\",\"event_id\":\"{}\",\"detail\":\"{}\"}}",
					category.label(),
					json_escape(&room.room_id),
					json_escape(event_id),
					json_escape(&detail),
				) {
					self.suspects_error = Some(format!("cannot write suspect output: {error}"));
				}
			}
		}
	}

	fn print(&self, elapsed: std::time::Duration) {
		println!("Legacy state audit complete in {elapsed:?} (read-only)");
		println!("  rooms: {}", self.rooms);
		println!("  timeline events: {}", self.timeline_events);
		println!("  verified associations: {}", self.verified);
		println!("  mismatched associations: {}", self.mismatched);
		println!("  missing associations: {}", self.missing_association);
		println!("  unresolved associations: {}", self.unresolved_association);
		println!("  unauthorized events: {}", self.unauthorized);
		println!("  unverifiable events: {}", self.unverifiable);
		println!("  inventory errors: {}", self.inventory_errors);
		println!("  rooms with predecessor cycles: {}", self.cycle_rooms);

		let mut suspect_rooms: Vec<&RoomStats> = self
			.room_rows
			.iter()
			.filter(|room| room.is_suspect())
			.collect();
		suspect_rooms.sort_by(|a, b| {
			b.suspect_total()
				.cmp(&a.suspect_total())
				.then_with(|| b.total.cmp(&a.total))
				.then_with(|| a.room_id.cmp(&b.room_id))
		});
		if !suspect_rooms.is_empty() {
			println!("\nsuspect rooms (top 20):");
			for room in suspect_rooms.into_iter().take(20) {
				println!("  {}", room.summary());
			}
		}

		for category in [
			Category::Mismatched,
			Category::MissingAssociation,
			Category::UnresolvedAssociation,
			Category::Unauthorized,
			Category::Unverifiable,
		] {
			if let Some(samples) = self.samples.get(&category)
				&& !samples.is_empty()
			{
				println!("\n{} samples:", category.label());
				for sample in samples {
					if sample.detail.is_empty() {
						println!("  room={} event={}", sample.room_id, sample.event_id);
					} else {
						println!(
							"  room={} event={} ({})",
							sample.room_id, sample.event_id, sample.detail
						);
					}
				}
			}
		}
	}
}

#[derive(Default)]
struct RoomStats {
	room_id: String,
	total: u64,
	verified: u64,
	mismatched: u64,
	missing_association: u64,
	unresolved_association: u64,
	unauthorized: u64,
	unverifiable: u64,
	cycle: bool,
}

impl RoomStats {
	fn suspect_total(&self) -> u64 {
		self.mismatched
			.saturating_add(self.missing_association)
			.saturating_add(self.unresolved_association)
			.saturating_add(self.unauthorized)
			.saturating_add(self.unverifiable)
	}

	fn is_suspect(&self) -> bool { self.suspect_total() > 0 || self.cycle }

	fn summary(&self) -> String {
		format!(
			"{} total={} verified={} mismatched={} missing={} unresolved={} unauthorized={} \
			 unverifiable={}{}",
			self.room_id,
			self.total,
			self.verified,
			self.mismatched,
			self.missing_association,
			self.unresolved_association,
			self.unauthorized,
			self.unverifiable,
			if self.cycle { " cycle=true" } else { "" },
		)
	}
}

fn json_escape(input: &str) -> String {
	let mut out = String::with_capacity(input.len());
	for ch in input.chars() {
		match ch {
			| '"' => out.push_str("\\\""),
			| '\\' => out.push_str("\\\\"),
			| '\n' => out.push_str("\\n"),
			| '\r' => out.push_str("\\r"),
			| '\t' => out.push_str("\\t"),
			| c if c.is_control() => out.push_str(&format!("\\u{:04x}", u32::from(c))),
			| c => out.push(c),
		}
	}
	out
}

fn hex(bytes: &[u8]) -> String {
	const DIGITS: &[u8; 16] = b"0123456789abcdef";
	let mut out = String::with_capacity(bytes.len().saturating_mul(2));
	for byte in bytes {
		out.push(char::from(DIGITS[usize::from(byte >> 4)]));
		out.push(char::from(DIGITS[usize::from(byte & 0x0F)]));
	}
	out
}

fn scan_cf(
	db: &DB,
	name: &str,
	mut each: impl FnMut(&[u8], &[u8]),
) -> AuditResult<()> {
	let Some(cf) = db.cf_handle(name) else { return Ok(()) };
	for row in db.iterator_cf(cf, IteratorMode::Start) {
		let (key, value) = row?;
		each(&key, &value);
	}
	Ok(())
}

fn u64_be(bytes: &[u8]) -> Option<u64> {
	let bytes: [u8; 8] = bytes.try_into().ok()?;
	Some(u64::from_be_bytes(bytes))
}

struct SnapshotMaps {
	event_to_short: HashMap<String, u64>,
	short_to_event: HashMap<u64, String>,
	short_state_key: HashMap<u64, (String, String)>,
	short_event_statehash: HashMap<u64, u64>,
	short_room_to_room: HashMap<u64, String>,
	room_version: HashMap<String, String>,
	timeline: HashMap<u64, HashSet<String>>,
	rejected: HashSet<String>,
	soft_failed: HashSet<String>,
	inventory_errors: u64,
}

fn load_snapshot_maps(db: &DB) -> AuditResult<SnapshotMaps> {
	let mut event_to_short = HashMap::new();
	let mut short_to_event = HashMap::new();
	let mut short_state_key = HashMap::new();
	let mut short_event_statehash = HashMap::new();
	let mut short_room_to_room = HashMap::new();
	let mut room_version = HashMap::new();
	let mut timeline: HashMap<u64, HashSet<String>> = HashMap::new();
	let mut inventory_errors = 0_u64;

	scan_cf(db, "roomid_shortroomid", |key, value| {
		let Ok(room) = std::str::from_utf8(key) else {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		};
		let Some(short) = u64_be(value) else {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		};
		short_room_to_room.insert(short, room.to_owned());
	})?;

	scan_cf(db, "roomid_roomversion", |key, value| {
		let Ok(room) = std::str::from_utf8(key) else {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		};
		let Ok(version) = std::str::from_utf8(value) else {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		};
		room_version.insert(room.to_owned(), version.trim().to_owned());
	})?;

	scan_cf(db, "eventid_shorteventid", |key, value| {
		let Ok(event_id) = std::str::from_utf8(key) else {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		};
		let Some(short) = u64_be(value) else {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		};
		event_to_short.insert(event_id.to_owned(), short);
	})?;

	scan_cf(db, "shorteventid_eventid", |key, value| {
		let Some(short) = u64_be(key) else {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		};
		let Ok(event_id) = std::str::from_utf8(value) else {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		};
		let event_id = event_id.to_owned();
		short_to_event.insert(short, event_id.clone());
		event_to_short.entry(event_id).or_insert(short);
	})?;

	scan_cf(db, "shortstatekey_statekey", |key, value| {
		let Some(short) = u64_be(key) else {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		};
		let Some(sep) = value.iter().position(|&byte| byte == 0xFF) else {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		};
		let (event_type, state_key) = value.split_at(sep);
		let state_key = &state_key[1..];
		let (Ok(event_type), Ok(state_key)) =
			(std::str::from_utf8(event_type), std::str::from_utf8(state_key))
		else {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		};
		short_state_key.insert(short, (event_type.to_owned(), state_key.to_owned()));
	})?;

	// Fill missing reverse state-key mappings from the forward map too.
	scan_cf(db, "statekey_shortstatekey", |key, value| {
		let Some(short) = u64_be(value) else {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		};
		let Some(sep) = key.iter().position(|&byte| byte == 0xFF) else {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		};
		let (event_type, state_key) = key.split_at(sep);
		let state_key = &state_key[1..];
		let (Ok(event_type), Ok(state_key)) =
			(std::str::from_utf8(event_type), std::str::from_utf8(state_key))
		else {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		};
		short_state_key
			.entry(short)
			.or_insert_with(|| (event_type.to_owned(), state_key.to_owned()));
	})?;

	scan_cf(db, "shorteventid_shortstatehash", |key, value| {
		let Some(event_short) = u64_be(key) else {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		};
		let Some(state_hash) = u64_be(value) else {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		};
		short_event_statehash.insert(event_short, state_hash);
	})?;

	scan_cf(db, "room_pducount_eventid", |key, value| {
		if key.len() < 8 {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		}
		let Some(short_room) = u64_be(&key[..8]) else {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		};
		let Ok(event_id) = std::str::from_utf8(value) else {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		};
		timeline
			.entry(short_room)
			.or_default()
			.insert(event_id.to_owned());
	})?;

	// Some imported/backfilled timeline rows are indexed only by event id in
	// the legacy pdu mapping. Include both timeline views.
	scan_cf(db, "eventid_pduid", |key, value| {
		if value.len() < 8 {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		}
		let Some(short_room) = u64_be(&value[..8]) else {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		};
		let Ok(event_id) = std::str::from_utf8(key) else {
			inventory_errors = inventory_errors.saturating_add(1);
			return;
		};
		timeline
			.entry(short_room)
			.or_default()
			.insert(event_id.to_owned());
	})?;

	let (rejected, soft_failed) = verdict_events(db)?;

	Ok(SnapshotMaps {
		event_to_short,
		short_to_event,
		short_state_key,
		short_event_statehash,
		short_room_to_room,
		room_version,
		timeline,
		rejected,
		soft_failed,
		inventory_errors,
	})
}

fn get_cf(db: &DB, name: &str, key: &[u8]) -> AuditResult<Option<Vec<u8>>> {
	let Some(cf) = db.cf_handle(name) else { return Ok(None) };
	Ok(db.get_cf(cf, key)?)
}

fn load_raw_pdu(db: &DB, event_id: &str) -> AuditResult<Option<Vec<u8>>> {
	if let Some(raw) = get_cf(db, "eventid_pdu", event_id.as_bytes())? {
		return Ok(Some(raw));
	}
	if let Some(pdu_id) = get_cf(db, "eventid_pduid", event_id.as_bytes())? {
		if let Some(raw) = get_cf(db, "pduid_pdu", &pdu_id)? {
			return Ok(Some(raw));
		}
	}
	if let Some(raw) = get_cf(db, "eventid_outlierpdu", event_id.as_bytes())? {
		return Ok(Some(raw));
	}
	Ok(None)
}

fn string_array(value: Option<&rezzy::JsonValue>) -> Vec<String> {
	value
		.and_then(|value| value.as_array())
		.map(|values| {
			values
				.iter()
				.filter_map(|value| {
					value
						.as_str()
						.or_else(|| value.get("event_id").and_then(|id| id.as_str()))
						.map(str::to_owned)
				})
				.collect()
		})
		.unwrap_or_default()
}

fn parse_lean_event(raw: &[u8], event_id: &str, room_id: &str) -> Result<LeanEvent<String>, String> {
	let value = rezzy::JsonValue::parse_bytes(raw).map_err(|error| error.to_string())?;
	if let Some(stored) = value.get("event_id").and_then(|id| id.as_str()) {
		if stored != event_id {
			return Err(format!("stored event id {stored} differs from timeline key {event_id}"));
		}
	}
	let event_type = value
		.get("type")
		.and_then(|value| value.as_str())
		.ok_or("missing event type")?
		.to_owned();
	let sender = value
		.get("sender")
		.and_then(|value| value.as_str())
		.ok_or("missing sender")?
		.to_owned();
	let content = value
		.get("content")
		.cloned()
		.ok_or("missing content")?;
	let state_key = value
		.get("state_key")
		.and_then(|value| value.as_str())
		.map(str::to_owned);
	let power_level = content
		.get("power_level")
		.and_then(|pl| {
			pl.as_i64()
				.or_else(|| pl.as_str().and_then(|text| text.parse().ok()))
		})
		.unwrap_or(0);
	let depth = value
		.get("depth")
		.and_then(|value| value.as_u64().or_else(|| value.as_i64().and_then(|n| u64::try_from(n).ok())))
		.unwrap_or(0);
	let origin_server_ts = value
		.get("origin_server_ts")
		.and_then(|value| value.as_u64().or_else(|| value.as_i64().and_then(|n| u64::try_from(n).ok())))
		.unwrap_or(0);
	let prev_events = string_array(value.get("prev_events"));
	let auth_events = string_array(value.get("auth_events"));

	Ok(LeanEvent {
		event_id: event_id.to_owned(),
		event_type,
		state_key,
		power_level,
		origin_server_ts,
		sender,
		content,
		prev_events,
		auth_events,
		depth,
		rejected: false,
		soft_fail: false,
		room_id: Some(rezzy::RoomId::new(room_id)),
	})
}

fn placeholder_event(event_id: &str, room_id: &str) -> LeanEvent<String> {
	LeanEvent {
		event_id: event_id.to_owned(),
		event_type: String::new(),
		sender: String::new(),
		content: rezzy::JsonValue::parse("{}").expect("static empty JSON"),
		room_id: Some(rezzy::RoomId::new(room_id)),
		..Default::default()
	}
}

fn state_res_version(version: &str, is_msc3389: bool) -> Option<StateResVersion> {
	if is_msc3389 {
		return Some(StateResVersion::V2);
	}
	StateResVersion::from_room_version(version)
}

struct LegacyDiff {
	parent: Option<u64>,
	added: Vec<[u8; 16]>,
	removed: Vec<[u8; 16]>,
}

fn parse_legacy_diff(value: &[u8]) -> Result<LegacyDiff, String> {
	if value.len() < 8 {
		return Err(format!("truncated statediff ({} bytes)", value.len()));
	}
	let parent = u64_be(&value[..8]).filter(|parent| *parent != 0);
	let mut added = BTreeSet::new();
	let mut removed = BTreeSet::new();
	let mut add_mode = true;
	let mut index = 8_usize;
	while index < value.len() {
		if add_mode
			&& value
				.get(index..index.saturating_add(8))
				.is_some_and(|marker| marker == [0_u8; 8])
		{
			add_mode = false;
			index = index.saturating_add(8);
			continue;
		}
		let Some(entry) = value.get(index..index.saturating_add(16)) else {
			return Err(format!("truncated statediff entry at byte {index}"));
		};
		let entry: [u8; 16] = entry.try_into().expect("16-byte statediff entry");
		if add_mode {
			added.insert(entry);
		} else {
			removed.insert(entry);
		}
		index = index.saturating_add(16);
	}
	Ok(LegacyDiff {
		parent,
		added: added.into_iter().collect(),
		removed: removed.into_iter().collect(),
	})
}

struct LegacyDigest {
	lattice: rezzy::incremental::LtHash,
	digest: [u8; 32],
}

impl Default for LegacyDigest {
	fn default() -> Self {
		let lattice = rezzy::incremental::LtHash::default();
		let digest = lattice.digest();
		Self { lattice, digest }
	}
}

struct LegacyStateResolver<'a> {
	db: &'a DB,
	short_to_event: &'a HashMap<u64, String>,
	short_state_key: &'a HashMap<u64, (String, String)>,
	diff_cache: HashMap<u64, Arc<LegacyDiff>>,
	digest_cache: HashMap<u64, Arc<LegacyDigest>>,
}

impl<'a> LegacyStateResolver<'a> {
	fn new(db: &'a DB, maps: &'a SnapshotMaps) -> Self {
		Self {
			db,
			short_to_event: &maps.short_to_event,
			short_state_key: &maps.short_state_key,
			diff_cache: HashMap::new(),
			digest_cache: HashMap::new(),
		}
	}

	fn load_diff(&mut self, hash: u64) -> Result<Arc<LegacyDiff>, String> {
		if let Some(diff) = self.diff_cache.get(&hash) {
			return Ok(Arc::clone(diff));
		}
		let key = hash.to_be_bytes();
		let raw = get_cf(self.db, "shortstatehash_statediff", &key)
			.map_err(|error| format!("statediff lookup for {hash} failed: {error}"))?
			.ok_or_else(|| format!("missing statediff for shortstatehash {hash}"))?;
		let diff = Arc::new(parse_legacy_diff(&raw)?);
		self.diff_cache.insert(hash, Arc::clone(&diff));
		Ok(diff)
	}

	fn decode_entry(&self, entry: &[u8; 16]) -> Result<(String, String, String), String> {
		let state_key = u64_be(&entry[..8]).ok_or("malformed shortstatekey")?;
		let event_id = u64_be(&entry[8..]).ok_or("malformed shorteventid")?;
		let (event_type, key) = self
			.short_state_key
			.get(&state_key)
			.ok_or_else(|| format!("missing shortstatekey mapping {state_key}"))?;
		let event = self
			.short_to_event
			.get(&event_id)
			.ok_or_else(|| format!("missing shorteventid mapping {event_id}"))?;
		Ok((event_type.clone(), key.clone(), event.clone()))
	}

	fn resolve_digest(&mut self, start: u64) -> Result<[u8; 32], String> {
		if let Some(cached) = self.digest_cache.get(&start) {
			return Ok(cached.digest);
		}
		let mut stack: Vec<(u64, Arc<LegacyDiff>)> = Vec::new();
		let mut visiting = HashSet::new();
		let mut current = Some(start);
		let mut base: Option<Arc<LegacyDigest>> = None;
		while let Some(hash) = current {
			if let Some(cached) = self.digest_cache.get(&hash) {
				base = Some(Arc::clone(cached));
				break;
			}
			if !visiting.insert(hash) {
				return Err(format!("state-diff cycle at shortstatehash {hash}"));
			}
			let diff = self.load_diff(hash)?;
			current = diff.parent;
			stack.push((hash, diff));
		}

		let mut current_digest = base.unwrap_or_else(|| Arc::new(LegacyDigest::default()));
		while let Some((hash, diff)) = stack.pop() {
			let mut lattice = current_digest.lattice.clone();
			for entry in &diff.removed {
				let (event_type, state_key, event_id) = self.decode_entry(entry)?;
				lattice.remove(&event_type, &state_key, &event_id);
			}
			for entry in &diff.added {
				let (event_type, state_key, event_id) = self.decode_entry(entry)?;
				lattice.insert(&event_type, &state_key, &event_id);
			}
			let digest = lattice.digest();
			let next = Arc::new(LegacyDigest { lattice, digest });
			self.digest_cache.insert(hash, Arc::clone(&next));
			current_digest = next;
		}
		Ok(current_digest.digest)
	}
}

#[derive(Clone)]
struct ReplayNode {
	state: SharedState<String>,
	lattice: Arc<rezzy::incremental::LtHash>,
	digest: [u8; 32],
}

impl ReplayNode {
	fn empty() -> Self {
		let lattice = rezzy::incremental::LtHash::default();
		let digest = lattice.digest();
		Self {
			state: SharedState::new(),
			lattice: Arc::new(lattice),
			digest,
		}
	}

	fn from_state(state: SharedState<String>) -> Self {
		let mut lattice = rezzy::incremental::LtHash::default();
		for ((event_type, state_key), event_id) in &state {
			lattice.insert(event_type.as_str(), state_key.as_str(), event_id.as_str());
		}
		let digest = lattice.digest();
		Self {
			state,
			lattice: Arc::new(lattice),
			digest,
		}
	}

	fn apply(&self, event_id: &str, event_type: &str, state_key: &str) -> Self {
		let mut state = self.state.clone();
		let old = state.insert(
			(
				rezzy::EventType::from(event_type.to_owned()),
				state_key.to_owned(),
			),
			event_id.to_owned(),
		);
		let mut lattice = (*self.lattice).clone();
		if let Some(old_event_id) = old {
			lattice.remove(event_type, state_key, old_event_id.as_str());
		}
		lattice.insert(event_type, state_key, event_id);
		let digest = lattice.digest();
		Self {
			state,
			lattice: Arc::new(lattice),
			digest,
		}
	}
}

struct StateProviderImpl<'a> {
	state: &'a SharedState<String>,
	events: &'a HashMap<String, LeanEvent<String>>,
}

impl rezzy::auth::StateProvider<String> for StateProviderImpl<'_> {
	fn get_event(&self, event_type: &str, state_key: &str) -> Option<&LeanEvent<String>> {
		let key = (rezzy::EventType::from(event_type.to_owned()), state_key.to_owned());
		let event_id = self.state.get(&key)?;
		self.events.get(event_id)
	}
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AuthOutcome {
	Allowed,
	Denied,
	Unverifiable,
}

fn auth_check(
	event: &LeanEvent<String>,
	state: &SharedState<String>,
	events: &HashMap<String, LeanEvent<String>>,
	version: StateResVersion,
	is_msc3389: bool,
) -> AuthOutcome {
	if event.event_type != "m.room.create" {
		let create_key = (rezzy::EventType::from("m.room.create".to_owned()), String::new());
		if state.get(&create_key).is_none() {
			return AuthOutcome::Unverifiable;
		}
	}
	let provider = StateProviderImpl { state, events };
	let result = if is_msc3389 {
		rezzy::auth::check_auth_with_rules::<rezzy::unstable::msc3389::Msc3389, _>(
			event, &provider, version, None,
		)
	} else {
		rezzy::auth::check_auth(event, &provider, version, None)
	};
	match result {
		| Ok(()) => AuthOutcome::Allowed,
		| Err(rezzy::auth::AuthError::MissingAuthEvent(_))
		| Err(rezzy::auth::AuthError::MissingCreate)
		| Err(rezzy::auth::AuthError::UnsupportedOverlays { .. }) => AuthOutcome::Unverifiable,
		| Err(rezzy::auth::AuthError::InvalidSyntax(message))
			if message.contains("resolver version is not admitted")
				|| message.contains("missing m.room.create in room state") =>
		{
			AuthOutcome::Unverifiable
		},
		| Err(_) => AuthOutcome::Denied,
	}
}

fn event_context_complete(
	state: &SharedState<String>,
	events: &HashMap<String, LeanEvent<String>>,
) -> bool {
	let mut stack: Vec<String> = state.values().cloned().collect();
	let mut seen = HashSet::new();
	while let Some(event_id) = stack.pop() {
		if !seen.insert(event_id.clone()) {
			continue;
		}
		let Some(event) = events.get(&event_id) else { return false };
		if event.rejected {
			return false;
		}
		for auth in &event.auth_events {
			stack.push(auth.clone());
		}
	}
	true
}

fn resolve_fork(
	states: &[SharedState<String>],
	events: &HashMap<String, LeanEvent<String>>,
	version: StateResVersion,
	is_msc3389: bool,
) -> Result<SharedState<String>, String> {
	if states.iter().all(|state| state == &states[0]) {
		return Ok(states[0].clone());
	}
	if states.len() == 1 {
		return Ok(states[0].clone());
	}
	if !states
		.iter()
		.all(|state| event_context_complete(state, events))
	{
		return Err("missing auth event context for fork resolution".to_owned());
	}
	let resolved = if is_msc3389 {
		rezzy::resolve_state_maps_with(
			rezzy::unstable::msc3389::Msc3389,
			states,
			events,
			version,
		)
	} else {
		rezzy::resolve_state_maps(states, events, version)
	};
	Ok(resolved)
}

/// Topological order with parents before children. Cycles are appended in
/// deterministic order and reported.
fn topological_order(
	events: &HashMap<String, LeanEvent<String>>,
	timeline: &HashSet<String>,
) -> (Vec<String>, bool) {
	let mut ids: Vec<String> = timeline.iter().cloned().collect();
	ids.sort();
	let id_to_idx: HashMap<&str, usize> = ids
		.iter()
		.enumerate()
		.map(|(index, id)| (id.as_str(), index))
		.collect();
	let mut indegree = vec![0_usize; ids.len()];
	let mut children = vec![Vec::new(); ids.len()];
	for (idx, id) in ids.iter().enumerate() {
		let Some(event) = events.get(id) else { continue };
		for parent in &event.prev_events {
			if let Some(&parent_idx) = id_to_idx.get(parent.as_str()) {
				indegree[idx] = indegree[idx].saturating_add(1);
				children[parent_idx].push(idx);
			}
		}
	}
	let key = |idx: usize| -> (u64, u64, String) {
		let event = ids
			.get(idx)
			.and_then(|id| events.get(id));
		(
			event.map_or(0, |event| event.origin_server_ts),
			event.map_or(0, |event| event.depth),
			ids[idx].clone(),
		)
	};
	let mut ready: BTreeSet<(u64, u64, String, usize)> = BTreeSet::new();
	for (idx, &degree) in indegree.iter().enumerate() {
		if degree == 0 {
			let (ts, depth, id) = key(idx);
			ready.insert((ts, depth, id, idx));
		}
	}
	let mut ordered = Vec::with_capacity(ids.len());
	let mut visited = vec![false; ids.len()];
	while let Some((_, _, _, idx)) = ready.pop_first() {
		if visited[idx] {
			continue;
		}
		visited[idx] = true;
		ordered.push(ids[idx].clone());
		for &child in &children[idx] {
			indegree[child] = indegree[child].saturating_sub(1);
			if indegree[child] == 0 {
				let (ts, depth, id) = key(child);
				ready.insert((ts, depth, id, child));
			}
		}
	}
	let cycle = ordered.len() < ids.len();
	if cycle {
		let mut remaining: Vec<usize> = visited
			.iter()
			.enumerate()
			.filter_map(|(idx, seen)| (!*seen).then_some(idx))
			.collect();
		remaining.sort_by_key(|&idx| key(idx));
		for idx in remaining {
			ordered.push(ids[idx].clone());
		}
	}
	(ordered, cycle)
}

fn audit_room(
	db: &DB,
	maps: &SnapshotMaps,
	short_room: u64,
	report: &mut Report,
) -> AuditResult<()> {
	let room_id = maps
		.short_room_to_room
		.get(&short_room)
		.cloned()
		.unwrap_or_else(|| format!("!unknown-{short_room:016x}"));
	let timeline_ids = maps
		.timeline
		.get(&short_room)
		.cloned()
		.unwrap_or_default();
	if timeline_ids.is_empty() {
		return Ok(());
	}

	let mut events: HashMap<String, LeanEvent<String>> =
		HashMap::with_capacity(timeline_ids.len());
	let mut timeline_set: HashSet<String> = HashSet::with_capacity(timeline_ids.len());
	let mut unreadable: HashMap<String, String> = HashMap::new();
	for event_id in &timeline_ids {
		timeline_set.insert(event_id.clone());
		match load_raw_pdu(db, event_id)? {
			| Some(raw) => match parse_lean_event(&raw, event_id, &room_id) {
				| Ok(mut event) => {
					event.rejected = maps.rejected.contains(event_id);
					events.insert(event_id.clone(), event);
				},
				| Err(error) => {
					report.inventory_errors = report.inventory_errors.saturating_add(1);
					unreadable.insert(event_id.clone(), error);
					events.insert(event_id.clone(), placeholder_event(event_id, &room_id));
				},
			},
			| None => {
				report.inventory_errors = report.inventory_errors.saturating_add(1);
				unreadable.insert(event_id.clone(), "missing PDU body".to_owned());
				events.insert(event_id.clone(), placeholder_event(event_id, &room_id));
			},
		}
	}

	// Expand the auth-event closure so state resolution has the context it
	// requires. Failures stay absent and make affected merges unverifiable.
	let mut checked_extra = HashSet::new();
	let mut queue: Vec<String> = events
		.values()
		.flat_map(|event| event.auth_events.iter().cloned())
		.collect();
	while let Some(event_id) = queue.pop() {
		if events.contains_key(&event_id) || !checked_extra.insert(event_id.clone()) {
			continue;
		}
		if let Some(raw) = load_raw_pdu(db, &event_id)? {
			if let Ok(mut event) = parse_lean_event(&raw, &event_id, &room_id) {
				event.rejected = maps.rejected.contains(&event_id);
				for auth in &event.auth_events {
					queue.push(auth.clone());
				}
				events.insert(event_id, event);
			}
		}
	}

	let version_string = maps
		.room_version
		.get(&room_id)
		.cloned()
		.or_else(|| {
			events
				.values()
				.find(|event| event.event_type == "m.room.create")
				.and_then(|event| event.content.get("room_version"))
				.and_then(|value| value.as_str())
				.map(str::to_owned)
		})
		.unwrap_or_else(|| "1".to_owned());
	let is_msc3389 = version_string == "org.matrix.msc3389.10";
	let state_res_version = state_res_version(&version_string, is_msc3389);

	let mut room = RoomStats {
		room_id: room_id.clone(),
		..Default::default()
	};
	report.rooms = report.rooms.saturating_add(1);

	let Some(state_res_version) = state_res_version else {
		report.inventory_errors = report.inventory_errors.saturating_add(1);
		for event_id in &timeline_ids {
			report.record(
				&mut room,
				Category::Unverifiable,
				event_id,
				format!("unsupported room version {version_string}"),
			);
		}
		report.room_rows.push(room);
		return Ok(());
	};

	let (order, cycle) = topological_order(&events, &timeline_set);
	if cycle {
		report.cycle_rooms = report.cycle_rooms.saturating_add(1);
		room.cycle = true;
	}

	let mut resolver = LegacyStateResolver::new(db, maps);
	let mut state_after: HashMap<String, ReplayNode> = HashMap::with_capacity(timeline_ids.len());
	let mut tainted: HashMap<String, bool> = HashMap::with_capacity(timeline_ids.len());

	for event_id in order {
		let Some(event) = events.get(&event_id) else {
			continue;
		};
		if let Some(reason) = unreadable.get(&event_id) {
			let node = ReplayNode::empty();
			state_after.insert(event_id.clone(), node);
			tainted.insert(event_id.clone(), true);
			report.record(
				&mut room,
				Category::Unverifiable,
				&event_id,
				format!("unreadable event: {reason}"),
			);
			continue;
		}

		let missing_parent = event
			.prev_events
			.iter()
			.any(|parent| !state_after.contains_key(parent));
		let prev_tainted = event
			.prev_events
			.iter()
			.any(|parent| tainted.get(parent).copied().unwrap_or(true));

		let node_before = if missing_parent || event.prev_events.is_empty() {
			ReplayNode::empty()
		} else if event.prev_events.len() == 1 {
			state_after
				.get(&event.prev_events[0])
				.cloned()
				.unwrap_or_else(ReplayNode::empty)
		} else {
			let states: Vec<SharedState<String>> = event
				.prev_events
				.iter()
				.filter_map(|parent| state_after.get(parent))
				.map(|node| node.state.clone())
				.collect();
			match resolve_fork(&states, &events, state_res_version, is_msc3389) {
				| Ok(resolved) => ReplayNode::from_state(resolved),
				| Err(error) => {
					state_after.insert(event_id.clone(), ReplayNode::empty());
					tainted.insert(event_id.clone(), true);
					report.record(
						&mut room,
						Category::Unverifiable,
						&event_id,
						format!("fork replay failed: {error}"),
					);
					continue;
				},
			}
		};

		let soft_failed = maps.soft_failed.contains(&event_id);
		let auth_result = if missing_parent {
			None
		} else if maps.rejected.contains(&event_id) {
			Some(AuthOutcome::Denied)
		} else {
			let outcome = auth_check(
				event,
				&node_before.state,
				&events,
				state_res_version,
				is_msc3389,
			);
			if soft_failed && !matches!(outcome, AuthOutcome::Denied) {
				Some(AuthOutcome::Unverifiable)
			} else {
				Some(outcome)
			}
		};
		let allowed = matches!(auth_result, Some(AuthOutcome::Allowed));
		let node_after = if allowed {
			if let Some(state_key) = &event.state_key {
				node_before.apply(&event_id, &event.event_type, state_key)
			} else {
				node_before.clone()
			}
		} else {
			node_before.clone()
		};
		let state_before_digest = node_before.digest;
		state_after.insert(event_id.clone(), node_after);

		let event_tainted = missing_parent || prev_tainted || !allowed;
		tainted.insert(event_id.clone(), event_tainted);

		if missing_parent {
			report.record(
				&mut room,
				Category::Unverifiable,
				&event_id,
				"missing predecessor".to_owned(),
			);
			continue;
		}
		if prev_tainted {
			report.record(
				&mut room,
				Category::Unverifiable,
				&event_id,
				"unverifiable predecessor".to_owned(),
			);
			continue;
		}
		match auth_result {
			| Some(AuthOutcome::Denied) => {
				report.record(
					&mut room,
					Category::Unauthorized,
					&event_id,
					"event authorization failed".to_owned(),
				);
				continue;
			},
			| Some(AuthOutcome::Unverifiable) | None => {
				let detail = if soft_failed {
					"soft-failed event excluded from authorized history".to_owned()
				} else {
					"event authorization could not be verified".to_owned()
				};
				report.record(
					&mut room,
					Category::Unverifiable,
					&event_id,
					detail,
				);
				continue;
			},
			| Some(AuthOutcome::Allowed) => {},
		}

		let Some(&short_event) = maps.event_to_short.get(&event_id) else {
			report.record(
				&mut room,
				Category::MissingAssociation,
				&event_id,
				"no short event id".to_owned(),
			);
			continue;
		};
		let Some(&state_hash) = maps.short_event_statehash.get(&short_event) else {
			report.record(
				&mut room,
				Category::MissingAssociation,
				&event_id,
				"no stored legacy association".to_owned(),
			);
			continue;
		};
		match resolver.resolve_digest(state_hash) {
			| Ok(legacy_digest) if legacy_digest == state_before_digest => {
				report.record(&mut room, Category::Verified, &event_id, String::new());
			},
			| Ok(legacy_digest) => {
				report.record(
					&mut room,
					Category::Mismatched,
					&event_id,
					format!(
						"legacy_before={} replay_before={}",
						hex(&legacy_digest),
						hex(&state_before_digest)
					),
				);
			},
			| Err(error) => {
				report.record(
					&mut room,
					Category::UnresolvedAssociation,
					&event_id,
					error,
				);
			},
		}
	}

	report.room_rows.push(room);
	Ok(())
}

fn usage() -> ! {
	eprintln!(
		"usage: conduwuit-db-migrate audit-state <rocksdb> [--room <room_id>] [--samples <n>] \
		 [--suspects <jsonl>]"
	);
	std::process::exit(2);
}

pub fn audit_cli(args: &[String]) -> AuditResult<()> {
	let rocks = args.first().ok_or_else(|| "missing rocksdb path").map_err(|e| {
		eprintln!("{e}");
		usage();
	})?;
	let mut room_filter: Option<String> = None;
	let mut samples_limit = DEFAULT_SAMPLES;
	let mut suspects_path: Option<String> = None;
	let mut index = 1_usize;
	while let Some(arg) = args.get(index) {
		index += 1;
		match arg.as_str() {
			| "--room" => {
				room_filter = Some(
					args.get(index)
						.cloned()
						.ok_or("--room needs a value")?,
				);
				index += 1;
			},
			| "--samples" => {
				samples_limit = args
					.get(index)
					.ok_or("--samples needs a value")?
					.parse()
					.map_err(|_| "--samples must be a positive integer")?;
				index += 1;
			},
			| "--suspects" => {
				suspects_path = Some(
					args.get(index)
						.cloned()
						.ok_or("--suspects needs a value")?,
				);
				index += 1;
			},
			| _ => {
				eprintln!("unknown argument: {arg}");
				usage();
			},
		}
	}
	audit(
		Path::new(rocks),
		room_filter.as_deref(),
		samples_limit,
		suspects_path.as_deref(),
	)
}

pub fn audit(
	rocks_path: &Path,
	room_filter: Option<&str>,
	samples_limit: usize,
	suspects_path: Option<&str>,
) -> AuditResult<()> {
	let started = Instant::now();
	let mut options = Options::default();
	options.create_if_missing(false);
	options.set_track_and_verify_wals_in_manifest(true);
	let names = DB::list_cf(&options, rocks_path)?;
	let db = SecondaryDb::open(&options, rocks_path, &names)?;
	let report = audit_database(&db, room_filter, samples_limit, suspects_path)?;
	report.print(started.elapsed());
	Ok(())
}

fn audit_database(
	db: &DB,
	room_filter: Option<&str>,
	samples_limit: usize,
	suspects_path: Option<&str>,
) -> AuditResult<Report> {
	let maps = load_snapshot_maps(db)?;
	let suspects = match suspects_path {
		| Some(path) =>
			Some(BufWriter::new(File::create(path).map_err(|error| {
				format!("cannot create suspect output {path}: {error}")
			})?)),
		| None => None,
	};
	let mut report = Report::new(samples_limit, suspects);
	report.inventory_errors = maps.inventory_errors;

	let mut short_rooms: Vec<u64> = maps.timeline.keys().copied().collect();
	short_rooms.sort_unstable();
	for short_room in short_rooms {
		let room_id = maps
			.short_room_to_room
			.get(&short_room)
			.cloned()
			.unwrap_or_else(|| format!("!unknown-{short_room:016x}"));
		if room_filter.is_some_and(|wanted| wanted != room_id) {
			continue;
		}
		audit_room(db, &maps, short_room, &mut report)?;
	}
	if let Some(error) = report.suspects_error.take() {
		return Err(error.into());
	}
	if let Some(out) = &mut report.suspects {
		out.flush()?;
	}
	Ok(report)
}

#[cfg(test)]
mod tests {
	use rust_rocksdb::{DB, Options};

	use super::{Category, audit_database};

	fn state_diff(parent: u64, added: &[(u64, u64)], removed: &[(u64, u64)]) -> Vec<u8> {
		let mut out = parent.to_be_bytes().to_vec();
		for (short_state_key, short_event) in added {
			out.extend_from_slice(&short_state_key.to_be_bytes());
			out.extend_from_slice(&short_event.to_be_bytes());
		}
		if !removed.is_empty() {
			out.extend_from_slice(&0_u64.to_be_bytes());
			for (short_state_key, short_event) in removed {
				out.extend_from_slice(&short_state_key.to_be_bytes());
				out.extend_from_slice(&short_event.to_be_bytes());
			}
		}
		out
	}

	fn pdu(
		id: &str,
		kind: &str,
		state_key: Option<&str>,
		content: &str,
		prev: &[&str],
		auth: &[&str],
		depth: u64,
	) -> String {
		let state_key = state_key
			.map(|key| format!(r#","state_key":"{key}""#))
			.unwrap_or_default();
		let prev = prev
			.iter()
			.map(|id| format!("\"{id}\""))
			.collect::<Vec<_>>()
			.join(",");
		let auth = auth
			.iter()
			.map(|id| format!("\"{id}\""))
			.collect::<Vec<_>>()
			.join(",");
		format!(
			r#"{{"room_id":"!room:test","event_id":"{id}","sender":"@alice:test","type":"{kind}"{state_key},"content":{content},"prev_events":[{prev}],"auth_events":[{auth}],"depth":{depth},"origin_server_ts":100}}"#
		)
	}

	#[test]
	fn compares_legacy_state_before_event_and_classifies_associations() {
		let dir = std::env::temp_dir()
			.join(format!("conduwuit-legacy-audit-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(&dir).unwrap();
		let cfs = [
			"roomid_shortroomid",
			"roomid_roomversion",
			"room_pducount_eventid",
			"eventid_pdu",
			"eventid_shorteventid",
			"shorteventid_eventid",
			"shortstatekey_statekey",
			"shorteventid_shortstatehash",
			"shortstatehash_statediff",
			"eventid_rejections",
		];
		let mut options = Options::default();
		options.create_if_missing(true);
		options.create_missing_column_families(true);
		let db = DB::open_cf(&options, &dir, cfs).unwrap();
		let cf = |name: &str| db.cf_handle(name).unwrap();

		let room = "!room:test";
		let short_room = 1_u64.to_be_bytes();
		db.put_cf(cf("roomid_shortroomid"), room, short_room).unwrap();
		db.put_cf(cf("roomid_roomversion"), room, b"11").unwrap();

		let events = [
			("$create:test", "m.room.create", Some(""), r#"{"creator":"@alice:test","room_version":"11"}"#, vec![], vec![], 1_u64, 1_u64),
			("$join:test", "m.room.member", Some("@alice:test"), r#"{"membership":"join"}"#, vec!["$create:test"], vec!["$create:test"], 2, 2),
			("$pl:test", "m.room.power_levels", Some(""), r#"{"users":{"@alice:test":100}}"#, vec!["$join:test"], vec!["$create:test","$join:test"], 3, 3),
			("$msg:test", "m.room.message", None, r#"{"body":"hi"}"#, vec!["$pl:test"], vec!["$create:test","$pl:test"], 4, 4),
			("$topic:test", "m.room.topic", Some(""), r#"{"topic":"x"}"#, vec!["$msg:test"], vec!["$create:test","$pl:test"], 5, 5),
			("$after:test", "m.room.message", None, r#"{"body":"bye"}"#, vec!["$topic:test"], vec!["$create:test","$pl:test"], 6, 6),
			("$topic2:test", "m.room.topic", Some(""), r#"{"topic":"y"}"#, vec!["$after:test"], vec!["$create:test","$pl:test"], 7, 7),
			("$after2:test", "m.room.message", None, r#"{"body":"last"}"#, vec!["$topic2:test"], vec!["$create:test","$pl:test"], 8, 8),
		];
		for (index, (id, kind, state_key, content, prev, auth, depth, short_event)) in
			events.iter().enumerate()
		{
			let json = pdu(id, kind, *state_key, content, prev, auth, *depth);
			db.put_cf(cf("eventid_pdu"), id.as_bytes(), json.as_bytes()).unwrap();
			db.put_cf(
				cf("shorteventid_eventid"),
				short_event.to_be_bytes(),
				id.as_bytes(),
			)
			.unwrap();
			db.put_cf(
				cf("eventid_shorteventid"),
				id.as_bytes(),
				short_event.to_be_bytes(),
			)
			.unwrap();
			let mut key = [0_u8; 16];
			key[..8].copy_from_slice(&short_room);
			key[8..].copy_from_slice(&(u64::try_from(index + 1).unwrap()).to_be_bytes());
			db.put_cf(cf("room_pducount_eventid"), key, id.as_bytes()).unwrap();
		}

		// Short state-key mappings: create=10, join=20, power_levels=30, topic=40.
		for (short, value) in [
			(10_u64, b"m.room.create\xff".as_slice()),
			(20, b"m.room.member\xff@alice:test".as_slice()),
			(30, b"m.room.power_levels\xff".as_slice()),
			(40, b"m.room.topic\xff".as_slice()),
		] {
			db.put_cf(cf("shortstatekey_statekey"), short.to_be_bytes(), value)
				.unwrap();
		}

		// Legacy snapshots:
		// 10 = after create, 20 = after join, 30 = after power levels,
		// 40 = after topic, 50 = after topic2 (replaces the topic entry).
		let diffs = [
			(10_u64, state_diff(0, &[(10, 1)], &[])),
			(20, state_diff(10, &[(20, 2)], &[])),
			(30, state_diff(20, &[(30, 3)], &[])),
			(40, state_diff(30, &[(40, 5)], &[])),
			(50, state_diff(40, &[(40, 7)], &[(40, 5)])),
		];
		for (hash, value) in diffs {
			db.put_cf(
				cf("shortstatehash_statediff"),
				hash.to_be_bytes(),
				value,
			)
			.unwrap();
		}

		// Associations store the state *before* each event. create has none;
		// power_levels deliberately points at the wrong pre-state; msg points
		// at a missing diff; topic and after point at their true pre-states.
		for (short_event, state_hash) in [
			(2_u64, 10_u64),
			(3, 10),
			(4, 999),
			(5, 30),
			(6, 40),
			(7, 40),
			(8, 50),
		] {
			db.put_cf(
				cf("shorteventid_shortstatehash"),
				short_event.to_be_bytes(),
				state_hash.to_be_bytes(),
			)
			.unwrap();
		}

		let report = audit_database(&db, None, 10, None).unwrap();
		assert_eq!(report.rooms, 1);
		assert_eq!(report.timeline_events, 8);
		assert_eq!(report.verified, 5, "join, topic, after, topic2, after2 use the true pre-state");
		assert_eq!(report.mismatched, 1);
		assert_eq!(report.missing_association, 1);
		assert_eq!(report.unresolved_association, 1);
		assert_eq!(report.unauthorized, 0);
		assert_eq!(report.unverifiable, 0);
		let mismatched = &report.samples[&Category::Mismatched];
		assert_eq!(mismatched[0].event_id, "$pl:test");
		let unresolved = &report.samples[&Category::UnresolvedAssociation];
		assert_eq!(unresolved[0].event_id, "$msg:test");
		let missing = &report.samples[&Category::MissingAssociation];
		assert_eq!(missing[0].event_id, "$create:test");

		// A rejected auth-only record is outside the timeline. The two
		// topic branches conflict, so resolution must inspect its verdict.
		let rejected = "$rejected:test";
		let fork = "$fork:test";
		let merge = "$merge:test";
		for (id, kind, key, prev, auth, depth) in [
			(rejected, "m.room.power_levels", Some(""), vec![], vec!["$create:test"], 4),
			(fork, "m.room.topic", Some(""), vec!["$msg:test"], vec!["$create:test", rejected], 5),
			(merge, "m.room.message", None, vec!["$topic:test", fork], vec!["$create:test", "$pl:test"], 6),
		] {
			let json = pdu(id, kind, key, "{}", &prev, &auth, depth);
			db.put_cf(cf("eventid_pdu"), id, json).unwrap();
		}
		for (count, id) in [(9_u64, fork), (10, merge)] {
			let key = [short_room, count.to_be_bytes()].concat();
			db.put_cf(cf("room_pducount_eventid"), key, id).unwrap();
		}
		db.put_cf(cf("eventid_rejections"), rejected, b"auth_check_failed").unwrap();
		let report = audit_database(&db, None, 10, None).unwrap();
		assert!(report.samples[&Category::Unverifiable].iter().any(|sample| {
			sample.event_id == merge && sample.detail.contains("fork replay failed")
		}));

		drop(db);
		let _ = std::fs::remove_dir_all(&dir);
	}


	#[test]
	fn rejected_auth_chain_event_prevents_verifying_fork_merge() {
		let dir = std::env::temp_dir()
			.join(format!("conduwuit-legacy-audit-fork-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(&dir).unwrap();
		let cfs = [
			"roomid_shortroomid",
			"roomid_roomversion",
			"room_pducount_eventid",
			"eventid_pdu",
			"eventid_shorteventid",
			"shorteventid_eventid",
			"shortstatekey_statekey",
			"shortstatehash_statediff",
			"shorteventid_shortstatehash",
			"eventid_rejections",
		];
		let mut options = Options::default();
		options.create_if_missing(true);
		options.create_missing_column_families(true);
		let db = DB::open_cf(&options, &dir, cfs).unwrap();
		let cf = |name: &str| db.cf_handle(name).unwrap();

		let room = "!room:test";
		let short_room = 1_u64.to_be_bytes();
		db.put_cf(cf("roomid_shortroomid"), room, short_room).unwrap();
		db.put_cf(cf("roomid_roomversion"), room, b"11").unwrap();
		for (short, value) in [
			(10_u64, b"m.room.create\xff".as_slice()),
			(20, b"m.room.member\xff@alice:test".as_slice()),
			(30, b"m.room.power_levels\xff".as_slice()),
			(40, b"m.room.topic\xff".as_slice()),
		] {
			db.put_cf(cf("shortstatekey_statekey"), short.to_be_bytes(), value)
				.unwrap();
		}

		let events = [
			("$create:test", "m.room.create", Some(""), r#"{"creator":"@alice:test","room_version":"11"}"#, vec![], vec![], 1_u64, 1_u64),
			("$join:test", "m.room.member", Some("@alice:test"), r#"{"membership":"join"}"#, vec!["$create:test"], vec!["$create:test"], 2, 2),
			("$pl:test", "m.room.power_levels", Some(""), r#"{"users":{"@alice:test":100}}"#, vec!["$join:test"], vec!["$create:test","$join:test"], 3, 3),
			("$rejected:test", "m.room.message", None, r#"{"body":"bad"}"#, vec!["$pl:test"], vec!["$create:test","$pl:test"], 4, 4),
			("$branch1:test", "m.room.topic", Some(""), r#"{"topic":"one"}"#, vec!["$pl:test"], vec!["$create:test","$pl:test","$rejected:test"], 5, 5),
			("$branch2:test", "m.room.topic", Some(""), r#"{"topic":"two"}"#, vec!["$pl:test"], vec!["$create:test","$pl:test"], 5, 6),
			("$merge:test", "m.room.message", None, r#"{"body":"merge"}"#, vec!["$branch1:test","$branch2:test"], vec!["$create:test","$pl:test"], 6, 7),
		];
		for (index, (id, kind, state_key, content, prev, auth, depth, short_event)) in
			events.iter().enumerate()
		{
			let json = pdu(id, kind, *state_key, content, prev, auth, *depth);
			db.put_cf(cf("eventid_pdu"), id.as_bytes(), json.as_bytes()).unwrap();
			db.put_cf(cf("shorteventid_eventid"), short_event.to_be_bytes(), id.as_bytes())
				.unwrap();
			db.put_cf(cf("eventid_shorteventid"), id.as_bytes(), short_event.to_be_bytes())
				.unwrap();
			let mut key = [0_u8; 16];
			key[..8].copy_from_slice(&short_room);
			key[8..].copy_from_slice(&(u64::try_from(index + 1).unwrap()).to_be_bytes());
			db.put_cf(cf("room_pducount_eventid"), key, id.as_bytes()).unwrap();
		}
		db.put_cf(cf("eventid_rejections"), b"$rejected:test", b"auth").unwrap();
		db.put_cf(
			cf("shortstatehash_statediff"),
			10_u64.to_be_bytes(),
			state_diff(0, &[(10, 1)], &[]),
		)
		.unwrap();

		let report = audit_database(&db, None, 10, None).unwrap();
		assert_eq!(report.unauthorized, 1);
		let unverifiable = &report.samples[&Category::Unverifiable];
		assert!(
			unverifiable.iter().any(|sample| sample.event_id == "$merge:test"),
			"merge depending on rejected auth-chain event must be unverifiable"
		);

		drop(db);
		let _ = std::fs::remove_dir_all(&dir);
	}
}
