//! Read-only conversion of the legacy RocksDB event and signing-key maps to
//! the `mtxdb-export/v1` files accepted by `mtxdb import`.

use std::{
	collections::{BTreeMap, BTreeSet, HashMap, HashSet},
	fs::{self, OpenOptions},
	io::{BufWriter, Write},
	path::{Path, PathBuf},
};

use rust_rocksdb::{DB, IteratorMode, Options};
use slipstream::{
	OwnedEventId, OwnedUserId, codec,
	json::{Object, Value},
};

const FORMAT: &str = "mtxdb-export/v1";
type ExportResult<T> = Result<T, Box<dyn std::error::Error>>;
type DbRow = (Vec<u8>, Vec<u8>);

#[derive(Clone)]
struct Event {
	id: String,
	room: String,
	pdu: Value,
	prev: Value,
	auth: Value,
	stream_ordering: Option<i64>,
	depth: Option<i64>,
	/// Read from `eventid_outlierpdu`: never part of the timeline.
	outlier: bool,
	/// Verdicts from `eventid_metadata` or the code maps. v18/v19 rows carry
	/// flags without a reason code.
	rejected: bool,
	soft_failed: bool,
	/// Legacy verdict codes are migration metadata, not facts inferred from the PDU.
	rejection_code: Option<u8>,
	soft_fail_code: Option<u8>,
}

fn rows(db: &DB, name: &str) -> ExportResult<Vec<DbRow>> {
	let Some(cf) = db.cf_handle(name) else {
		return Ok(Vec::new());
	};
	db.iterator_cf(cf, IteratorMode::Start)
		.map(|row| {
			let (key, value) = row?;
			Ok((key.to_vec(), value.to_vec()))
		})
		.collect()
}

fn event_codes(db: &DB, name: &str) -> ExportResult<HashMap<Vec<u8>, u8>> {
	rows(db, name)?
		.into_iter()
		.map(|(event_id, value)| {
			let [code] = value.as_slice() else {
				return Err(format!(
					"{name} record for {} has invalid length {} (expected one byte)",
					String::from_utf8_lossy(&event_id),
					value.len()
				)
				.into());
			};
			Ok((event_id, *code))
		})
		.collect()
}

/// Local account map keys are full Matrix user IDs, whose server part is the
/// homeserver name used when the database was created.
fn infer_server_name(db: &DB) -> Result<String, Box<dyn std::error::Error>> {
	let Some(cf) = db.cf_handle("userid_password") else {
		return Err(
			"cannot infer server name: userid_password map is missing; pass an override".into()
		);
	};
	let mut names = std::collections::BTreeSet::new();
	for row in db.iterator_cf(cf, IteratorMode::Start) {
		let (key, _) = row?;
		if let Ok(raw_id) = std::str::from_utf8(&key)
			&& let Ok(user_id) = OwnedUserId::parse(raw_id)
		{
			names.insert(user_id.server_name().to_string());
		}
	}
	match names.len() {
		| 1 => Ok(names.into_iter().next().expect("one inferred name")),
		| 0 =>
			Err("cannot infer server name: database has no local user IDs; pass an override"
				.into()),
		| _ => Err(format!(
			"cannot infer one server name: local user IDs use {}; pass an override",
			names.into_iter().collect::<Vec<_>>().join(", ")
		)
		.into()),
	}
}

/// Room v12 creates derive their room ID from the event and must omit the
/// stored `room_id`; earlier versions keep it in the hashed event.
fn create_strips_room_id(object: &Object) -> bool {
	object.get("type").and_then(Value::as_str) == Some("m.room.create")
		&& object
			.get("content")
			.and_then(Value::as_object)
			.and_then(|content| content.get("room_version"))
			.and_then(Value::as_str)
			.and_then(|version| version.split(['.', '-']).next())
			.and_then(|major| major.parse::<u32>().ok())
			.is_some_and(|major| major >= 12)
}

fn parse_pdu(
	raw: &[u8],
	fallback_id: Option<&str>,
	event_to_room: &mut HashMap<String, String>,
) -> Result<(Event, bool), String> {
	let mut pdu = Value::parse_bytes(raw).map_err(|error| error.to_string())?;
	let object = pdu.as_object_mut().ok_or("PDU JSON is not an object")?;
	let stored_id = object.get("event_id").and_then(Value::as_str);
	// Legacy indexes can outlive the PDU they pointed at. The stored PDU's
	// own event_id is authoritative; a differing map key is reported.
	let id_mismatch = matches!(
		(stored_id, fallback_id),
		(Some(stored), Some(fallback)) if stored != fallback
	);
	let event_id = stored_id
		.or(fallback_id)
		.ok_or("event ID missing from PDU and map key")?
		.to_owned();
	let is_create = object.get("type").and_then(Value::as_str) == Some("m.room.create");
	let room = match object.get("room_id").and_then(Value::as_str) {
		| Some(r) => {
			let room = r.to_owned();
			event_to_room.insert(event_id.clone(), room.clone());
			room
		},
		| None => {
			let inferred = event_to_room
				.get(&event_id)
				.cloned()
				.or_else(|| {
					if is_create && event_id.starts_with('$') {
						let derived = format!("!{}", &event_id[1..]);
						Some(derived)
					} else {
						None
					}
				})
				.or_else(|| {
					if let Some(auths) = object.get("auth_events").and_then(Value::as_array) {
						for auth in auths {
							if let Some(id) = auth.as_str()
								&& let Some(r) = event_to_room.get(id)
							{
								return Some(r.clone());
							}
						}
					}
					if let Some(prevs) = object.get("prev_events").and_then(Value::as_array) {
						for prev in prevs {
							if let Some(id) = prev.as_str()
								&& let Some(r) = event_to_room.get(id)
							{
								return Some(r.clone());
							}
						}
					}
					None
				});
			match inferred {
				| Some(r) => {
					event_to_room.insert(event_id.clone(), r.clone());
					r
				},
				| None => {
					eprintln!("Unresolvable PDU {event_id}: {}", String::from_utf8_lossy(raw));
					return Err("PDU has no string room_id and room could not be inferred".into());
				},
			}
		},
	};
	// The legacy store serializes the in-memory Pdu with its local event ID,
	// a local `age_ts` timestamp, and (for v12 creates) a room ID the event
	// format omits. Export the wire form: v3+ event IDs and `age_ts` are not
	// part of the hashed event, v12 creates omit their room ID, and every
	// other event keeps (or gets back) its room ID. A v1/v2 event ID is
	// server-assigned (`$opaque:server`) and is part of the event; a v3+ ID is
	// derived and has no `:`, so the shape decides without the room version.
	if !event_id.contains(':') {
		object.remove("event_id");
	}
	object.remove("age_ts");
	if create_strips_room_id(object) {
		object.remove("room_id");
	} else if !object.contains_key("room_id") {
		object.insert("room_id".into(), Value::String(room.clone()));
	}
	let depth = object
		.get("depth")
		.and_then(|v| v.as_i64().or_else(|| v.as_u64().map(|d| d as i64)));
	Ok((
		Event {
			id: event_id,
			room,
			prev: object
				.get("prev_events")
				.filter(|v| v.is_array())
				.cloned()
				.unwrap_or_else(|| Value::Array(Vec::new())),
			auth: object
				.get("auth_events")
				.filter(|v| v.is_array())
				.cloned()
				.unwrap_or_else(|| Value::Array(Vec::new())),
			pdu,
			stream_ordering: None,
			depth,
			outlier: false,
			rejected: false,
			soft_failed: false,
			rejection_code: None,
			soft_fail_code: None,
		},
		id_mismatch,
	))
}

fn safe_name(room_id: &str) -> String {
	room_id
		.as_bytes()
		.iter()
		.map(|byte| format!("{byte:02x}"))
		.collect()
}

fn hex(bytes: &[u8]) -> String {
	const DIGITS: &[u8; 16] = b"0123456789abcdef";
	let mut output = String::with_capacity(bytes.len().saturating_mul(2));
	for &byte in bytes {
		output.push(char::from(DIGITS[usize::from(byte >> 4)]));
		output.push(char::from(DIGITS[usize::from(byte & 0x0F)]));
	}
	output
}

/// Set by `unify_raw_pdu_id_16_byte` once the server rewrote its PDU id indexes
/// to offset-binary counts. The schema version cannot decide this because the
/// encoding changed without a version bump. `pduid_pdu` is never rewritten.
///
/// The marker does not prove that every row was converted. Early versions of the
/// migration committed in chunks and missed index rows that had no matching
/// `eventid_pduid` row, so either marker state can hold keys in both encodings.
/// `decode_stream_ordering` rejects a 16-byte key read with the wrong encoding.
const UNIFIED_PDU_ID_MARKER: &[u8] = b"unify_raw_pdu_id_16_byte";

/// Counts come from one global counter, so a magnitude this large means the key
/// was read with the wrong encoding.
const COUNT_LIMIT: i64 = 1 << 62;

/// How a 16-byte PDU id stores its count.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CountEncoding {
	/// Two's complement. Only normal (positive) counts use the 16-byte form;
	/// backfilled ids are 24 bytes with a zero tag.
	Plain,
	/// Two's complement with the sign bit flipped, for every count.
	OffsetBinary,
}

/// Encoding of `eventid_pduid` and `room_pducount_eventid`, selected by the
/// migration marker rather than by the database schema version.
fn index_count_encoding(db: &DB) -> ExportResult<CountEncoding> {
	let Some(global) = db.cf_handle("global") else {
		return Ok(CountEncoding::Plain);
	};
	Ok(if db.get_cf(global, UNIFIED_PDU_ID_MARKER)?.is_some() {
		CountEncoding::OffsetBinary
	} else {
		CountEncoding::Plain
	})
}

/// Decode the signed timeline position from a raw PDU id:
/// `room(8) | count(8)`, or the older backfilled form
/// `room(8) | zero(8) | count(8)`, whose count is always plain.
fn decode_stream_ordering(
	table: &str,
	pdu_id: &[u8],
	encoding: CountEncoding,
) -> Result<i64, String> {
	let malformed =
		|reason: &str| format!("malformed PDU id {} in {table}: {reason}", hex(pdu_id));
	let count_at = |start: usize| {
		let mut bytes = [0_u8; 8];
		bytes.copy_from_slice(&pdu_id[start..start + 8]);
		i64::from_be_bytes(bytes)
	};
	let (count, valid) = match (pdu_id.len(), encoding) {
		| (16, CountEncoding::Plain) => (count_at(8), 0..COUNT_LIMIT),
		| (16, CountEncoding::OffsetBinary) =>
			(count_at(8) ^ i64::MIN, 1 - COUNT_LIMIT..COUNT_LIMIT),
		| (24, _) if count_at(8) != 0 => {
			return Err(malformed("the backfill tag is not zero"));
		},
		| (24, _) => (count_at(16), 1 - COUNT_LIMIT..1),
		| _ => return Err(malformed("expected 16 or 24 bytes")),
	};
	if !valid.contains(&count) {
		return Err(malformed(&format!("count {count} is impossible for {encoding:?} keys")));
	}
	Ok(count)
}

/// Where a legacy index places an event: its short room id and signed count.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct IndexPosition {
	short_room: [u8; 8],
	count: i64,
}

impl IndexPosition {
	fn decode(table: &str, pdu_id: &[u8], encoding: CountEncoding) -> Result<Self, String> {
		let count = decode_stream_ordering(table, pdu_id, encoding)?;
		let mut short_room = [0_u8; 8];
		short_room.copy_from_slice(&pdu_id[..8]);
		Ok(Self { short_room, count })
	}
}

impl std::fmt::Display for IndexPosition {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		write!(f, "{} in short room {}", self.count, hex(&self.short_room))
	}
}

/// Picks one position per event from `eventid_pduid` (`locators`) and
/// `room_pducount_eventid` (`stream_rows`).
///
/// An event can have several stream rows; its locator says which one is
/// current. An event in only one index uses that index. Anything else is
/// contradictory and returned as an error, never guessed at.
fn resolve_index_positions(
	locators: &HashMap<String, IndexPosition>,
	stream_rows: &HashMap<String, Vec<IndexPosition>>,
) -> Result<HashMap<String, IndexPosition>, String> {
	let mut owners: HashMap<IndexPosition, &str> = HashMap::new();
	let mut contradictions = Vec::new();
	// Sorted, so the reported contradictions do not depend on hash order.
	let event_ids: BTreeSet<&str> = locators
		.keys()
		.chain(stream_rows.keys())
		.map(String::as_str)
		.collect();
	for &id in &event_ids {
		for &position in stream_rows.get(id).into_iter().flatten() {
			if let Some(other) = owners.insert(position, id)
				&& other != id
			{
				contradictions.push(format!(
					"room_pducount_eventid gives position {position} to both {other} and {id}"
				));
			}
		}
	}

	let mut resolved = HashMap::new();
	for &id in &event_ids {
		let locator = locators.get(id).copied();
		let rows = stream_rows.get(id).map_or(&[][..], Vec::as_slice);
		let position = match (locator, rows) {
			| (Some(locator), []) => match owners.insert(locator, id) {
				| Some(other) if other != id => {
					contradictions.push(format!(
						"eventid_pduid places {id} at {locator}, which belongs to {other}"
					));
					continue;
				},
				| _ => locator,
			},
			| (Some(locator), rows) if rows.contains(&locator) => locator,
			| (None, [first, rest @ ..]) if rest.iter().all(|row| row == first) => *first,
			| (locator, rows) => {
				let rows: Vec<String> = rows.iter().map(ToString::to_string).collect();
				contradictions.push(format!(
					"eventid_pduid places {id} at {}, but room_pducount_eventid has it at {}",
					locator.map_or_else(|| "no position".to_owned(), |l| l.to_string()),
					rows.join(" and "),
				));
				continue;
			},
		};
		resolved.insert(id.to_owned(), position);
	}
	refuse_contradictions(&contradictions)?;
	Ok(resolved)
}

/// Checks that each indexed event's body belongs to the room its index entry
/// names.
fn check_indexed_rooms(
	events: &BTreeMap<String, BTreeMap<String, Event>>,
	positions: &HashMap<String, IndexPosition>,
	short_to_room: &HashMap<[u8; 8], String>,
) -> Result<(), String> {
	let mut contradictions = Vec::new();
	for event in events.values().flat_map(BTreeMap::values) {
		if let Some(position) = positions.get(&event.id)
			&& let Some(room) = short_to_room.get(&position.short_room)
			&& *room != event.room
		{
			contradictions.push(format!(
				"the timeline index places {} in {room}, but its body is in {}",
				event.id, event.room
			));
		}
	}
	refuse_contradictions(&contradictions)
}

/// A `pduid_pdu` body that neither timeline index mentions.
///
/// Only its key suggests where it once was, and reordering a room left such
/// keys behind, so this is kept as evidence and never used as a position.
struct UnindexedBody {
	event_id: String,
	room_id: String,
	source_key: Vec<u8>,
	legacy_position: IndexPosition,
}

/// Reported next to the room files. The name must not end in `.jsonl`, because
/// the whole directory is imported as `*.jsonl`.
const UNINDEXED_REPORT: &str = "unindexed-events.ndjson";

/// Writes where each unindexed body came from, and which event the index has at
/// its old position, if any.
fn write_unindexed_report(
	path: &Path,
	bodies: &[UnindexedBody],
	index_positions: &HashMap<String, IndexPosition>,
) -> ExportResult<()> {
	let holders: HashMap<IndexPosition, &str> = index_positions
		.iter()
		.map(|(id, position)| (*position, id.as_str()))
		.collect();
	let mut writer = BufWriter::new(OpenOptions::new().write(true).create_new(true).open(path)?);
	for body in bodies {
		let mut record = Object::new();
		record.insert("event_id".into(), Value::String(body.event_id.clone()));
		record.insert("room_id".into(), Value::String(body.room_id.clone()));
		record.insert("source_table".into(), Value::String("pduid_pdu".into()));
		record.insert("source_key".into(), Value::String(hex(&body.source_key)));
		record.insert(
			"legacy_stream_ordering".into(),
			codec::to_value(&body.legacy_position.count),
		);
		if let Some(holder) = holders.get(&body.legacy_position) {
			record.insert("position_held_by".into(), Value::String((*holder).to_owned()));
		}
		writer.write_all(codec::to_string(&Value::Object(record)).as_bytes())?;
		writer.write_all(b"\n")?;
	}
	writer.flush()?;
	Ok(())
}

fn refuse_contradictions(contradictions: &[String]) -> Result<(), String> {
	const SHOWN: usize = 10;
	if contradictions.is_empty() {
		return Ok(());
	}
	let more = match contradictions.len().saturating_sub(SHOWN) {
		| 0 => String::new(),
		| hidden => format!("\n  ... and {hidden} more"),
	};
	let shown = contradictions.len().min(SHOWN);
	Err(format!(
		"{} contradictory timeline index entries; repair the source indexes before \
		 exporting:\n  {}{more}",
		contradictions.len(),
		contradictions[..shown].join("\n  "),
	))
}

fn event_line(out: &mut impl Write, event: &Event) -> Result<(), Box<dyn std::error::Error>> {
	let mut record = Object::new();
	record.insert("t".into(), Value::String("event".into()));
	record.insert("event_id".into(), Value::String(event.id.clone()));
	record.insert("prev_events".into(), event.prev.clone());
	record.insert("auth_events".into(), event.auth.clone());
	if event.outlier {
		record.insert("outlier".into(), Value::Bool(true));
	}
	if event.rejected || event.rejection_code.is_some() {
		record.insert("rejected".into(), Value::Bool(true));
	}
	if let Some(code) = event.rejection_code {
		record.insert("rejection_code".into(), codec::to_value(&code));
	}
	if event.soft_failed || event.soft_fail_code.is_some() {
		record.insert("soft_failed".into(), Value::Bool(true));
	}
	if let Some(code) = event.soft_fail_code {
		record.insert("soft_fail_code".into(), codec::to_value(&code));
	}
	if let Some(stream_ordering) = event.stream_ordering {
		record.insert("stream_ordering".into(), codec::to_value(&stream_ordering));
	}
	if let Some(depth) = event.depth {
		record.insert("depth".into(), codec::to_value(&depth));
	}
	record.insert("pdu".into(), event.pdu.clone());
	out.write_all(codec::to_string(&Value::Object(record)).as_bytes())?;
	out.write_all(b"\n")?;
	Ok(())
}

fn write_room(
	out_dir: &Path,
	server: &str,
	room: &str,
	mut events: Vec<Event>,
) -> Result<PathBuf, Box<dyn std::error::Error>> {
	events.sort_by(|a, b| a.id.cmp(&b.id));
	events = dependency_order(events);
	let path = out_dir.join(format!("room-{}.jsonl", safe_name(room)));
	let mut writer = BufWriter::new(
		OpenOptions::new()
			.write(true)
			.create_new(true)
			.open(&path)?,
	);
	let mut header = Object::new();
	header.insert("t".into(), Value::String("header".into()));
	header.insert("format".into(), Value::String(FORMAT.into()));
	header.insert("server".into(), Value::String(server.into()));
	header.insert("room_id".into(), Value::String(room.into()));
	header.insert("timeline".into(), Value::Bool(true));
	writer.write_all(codec::to_string(&Value::Object(header)).as_bytes())?;
	writer.write_all(b"\n")?;
	for event in &events {
		event_line(&mut writer, event)?;
	}
	let mut end = Object::new();
	end.insert("t".into(), Value::String("end".into()));
	end.insert("events".into(), codec::to_value(&events.len()));
	writer.write_all(codec::to_string(&Value::Object(end)).as_bytes())?;
	writer.write_all(b"\n")?;
	writer.flush()?;
	Ok(path)
}

/// Event IDs whose `eventid_metadata` record says `is_outlier`.
///
/// The record is bincode (fixed-width, little-endian) of `EventMetadata`, whose
/// first two fields are `short_room_id: u64` and `is_outlier: bool`, so the flag
/// is byte 8. Rows too short to hold it (or with a non-boolean byte) are skipped.
fn metadata_outlier_ids(db: &DB) -> ExportResult<HashSet<String>> {
	Ok(rows(db, "eventid_metadata")?
		.into_iter()
		.filter(|(_, value)| value.get(8) == Some(&1))
		.filter_map(|(event_id, _)| String::from_utf8(event_id).ok())
		.collect())
}

/// The verdict an `eventid_metadata` row carries.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct RowVerdict {
	rejected: bool,
	soft_failed: bool,
	/// Only v20 rows record a reason code.
	rejection_code: Option<u8>,
	soft_fail_code: Option<u8>,
}

/// The `eventid_metadata` layouts the server's v21 migration accepts.
#[derive(Clone, Copy, Debug)]
enum RowLayout {
	Current,
	V20,
	V19,
	V19Short,
	V18,
}

/// Highest `RejectionCode` and `SoftFailCode` discriminants.
const MAX_REJECTION_CODE: u32 = 11;
const MAX_SOFT_FAIL_CODE: u32 = 3;

/// Strict reader for the fixed-width, little-endian bincode rows.
struct RowReader<'a>(&'a [u8]);

impl<'a> RowReader<'a> {
	fn take(&mut self, len: usize) -> Option<&'a [u8]> {
		let (head, tail) = self.0.split_at_checked(len)?;
		self.0 = tail;
		Some(head)
	}

	fn boolean(&mut self) -> Option<bool> {
		match self.take(1)?[0] {
			| 0 => Some(false),
			| 1 => Some(true),
			| _ => None,
		}
	}

	fn u32(&mut self) -> Option<u32> { Some(u32::from_le_bytes(self.take(4)?.try_into().ok()?)) }

	fn u64(&mut self) -> Option<u64> { Some(u64::from_le_bytes(self.take(8)?.try_into().ok()?)) }

	fn string(&mut self) -> Option<&'a str> {
		let len = usize::try_from(self.u64()?).ok()?;
		std::str::from_utf8(self.take(len)?).ok()
	}

	/// `redacted_by: Option<EventId>` and `short_state_hash: Option<u64>`.
	fn links(&mut self) -> Option<()> {
		if self.boolean()? && OwnedEventId::parse(self.string()?).is_err() {
			return None;
		}
		if self.boolean()? {
			self.u64()?;
		}
		Some(())
	}

	/// The links, `deprecated_local_topo_depth` and `pdu_count`.
	fn tail(&mut self) -> Option<()> {
		self.links()?;
		self.u64()?;
		if self.boolean()? {
			self.u64()?;
		}
		Some(())
	}

	fn flags(&mut self) -> Option<RowVerdict> {
		let soft_failed = self.boolean()?;
		let rejected = self.boolean()?;
		Some(RowVerdict {
			rejected,
			soft_failed,
			..RowVerdict::default()
		})
	}

	/// The v20 `EventStatus` enum: Pending, Accepted, Rejected, SoftFailed.
	fn status(&mut self) -> Option<RowVerdict> {
		let mut verdict = RowVerdict::default();
		match self.u32()? {
			| 0 | 1 => {},
			| 2 => {
				let code = self.u32().filter(|code| *code <= MAX_REJECTION_CODE)?;
				verdict.rejected = true;
				verdict.rejection_code = u8::try_from(code).ok();
			},
			| 3 => {
				let code = self.u32().filter(|code| *code <= MAX_SOFT_FAIL_CODE)?;
				verdict.soft_failed = true;
				verdict.soft_fail_code = u8::try_from(code).ok();
			},
			| _ => return None,
		}
		Some(verdict)
	}
}

/// Parse `value` as `layout`, requiring every byte to be consumed.
fn parse_row(value: &[u8], layout: RowLayout) -> Option<RowVerdict> {
	let mut row = RowReader(value);
	// short_room_id, is_outlier, origin_server_ts, depth
	row.take(8)?;
	row.boolean()?;
	row.take(16)?;
	let verdict = match layout {
		| RowLayout::Current => {
			row.tail()?;
			RowVerdict::default()
		},
		| RowLayout::V20 => {
			let verdict = row.status()?;
			row.tail()?;
			verdict
		},
		| RowLayout::V19 => {
			let verdict = row.flags()?;
			row.tail()?;
			row.string()?;
			row.string()?;
			verdict
		},
		| RowLayout::V19Short => {
			let verdict = row.flags()?;
			row.links()?;
			row.u64()?;
			verdict
		},
		| RowLayout::V18 => {
			let verdict = row.flags()?;
			row.links()?;
			verdict
		},
	};
	row.0.is_empty().then_some(verdict)
}

/// Read a row's verdict, identifying its layout from the bytes alone. The
/// schema version does not determine it: version 20 databases hold v19 rows.
/// A row that fits no layout, or more than one, is an error, because guessing
/// can silently drop a verdict.
fn row_verdict(value: &[u8]) -> Result<RowVerdict, &'static str> {
	let mut matches = [
		RowLayout::Current,
		RowLayout::V20,
		RowLayout::V19,
		RowLayout::V19Short,
		RowLayout::V18,
	]
	.into_iter()
	.filter_map(|layout| parse_row(value, layout));

	let verdict = matches
		.next()
		.ok_or("the row fits no supported metadata layout")?;
	if matches.next().is_some() {
		return Err("the row fits more than one metadata layout");
	}
	Ok(verdict)
}

/// Events whose `eventid_metadata` row marks them rejected or soft-failed.
pub(crate) fn metadata_verdicts(db: &DB) -> ExportResult<HashMap<String, RowVerdict>> {
	let mut verdicts = HashMap::new();
	for (event_id, value) in rows(db, "eventid_metadata")? {
		let verdict = row_verdict(&value).map_err(|error| {
			format!(
				"cannot read eventid_metadata row {} ({} bytes): {error}",
				String::from_utf8_lossy(&event_id),
				value.len(),
			)
		})?;
		if (verdict.rejected || verdict.soft_failed)
			&& let Ok(event_id) = String::from_utf8(event_id)
		{
			verdicts.insert(event_id, verdict);
		}
	}
	Ok(verdicts)
}

/// Events carrying a legacy rejection or soft-fail marker, separated by kind,
/// from either the per-event metadata row or the older code maps.
pub(crate) fn verdict_events(db: &DB) -> ExportResult<(HashSet<String>, HashSet<String>)> {
	let mut rejected = HashSet::new();
	let mut soft_failed = HashSet::new();
	for (event_id, verdict) in metadata_verdicts(db)? {
		if verdict.rejected {
			rejected.insert(event_id.clone());
		}
		if verdict.soft_failed {
			soft_failed.insert(event_id);
		}
	}
	for (event_id, _) in rows(db, "eventid_rejections")? {
		if let Ok(event_id) = String::from_utf8(event_id) {
			rejected.insert(event_id);
		}
	}
	for (event_id, _) in rows(db, "eventid_softfailed")? {
		if let Ok(event_id) = String::from_utf8(event_id) {
			soft_failed.insert(event_id);
		}
	}
	Ok((rejected, soft_failed))
}

/// Events carrying a legacy rejection or soft-fail marker, from either the
/// per-event metadata row or the older code maps.
#[allow(dead_code)]
pub(crate) fn flagged_events(db: &DB) -> ExportResult<HashSet<String>> {
	let (rejected, soft_failed) = verdict_events(db)?;
	Ok(rejected.into_iter().chain(soft_failed).collect())
}

/// `eventid_pdu` carries every body, including events the source kept only as
/// outliers. The first record for an ID wins when the maps are merged, so apply
/// the outlier claim from `eventid_outlierpdu` afterwards — but never to an
/// event the source gave a timeline position. A stale outlier row beside a real
/// timeline entry must not remove that event from the timeline.
fn apply_outlier_claims(
	events: &mut BTreeMap<String, BTreeMap<String, Event>>,
	outlier_ids: &HashSet<String>,
) {
	for event in events.values_mut().flat_map(|by_id| by_id.values_mut()) {
		if event.stream_ordering.is_none() && outlier_ids.contains(&event.id) {
			event.outlier = true;
		}
	}
}

/// A stale secondary index can disagree with the event body's authoritative
/// ID. When the row's old key is still indexed as a timeline event, transfer
/// that membership and any real stream ordering to the parsed ID.
fn adopt_stale_index_entry(
	event: &mut Event,
	indexed_id: Option<&str>,
	timeline_ids: &mut HashSet<String>,
	event_to_stream_order: &HashMap<String, i64>,
) {
	let Some(indexed_id) = indexed_id else {
		return;
	};
	if indexed_id == event.id || !timeline_ids.contains(indexed_id) {
		return;
	}
	timeline_ids.insert(event.id.clone());
	if event.stream_ordering.is_none() {
		event.stream_ordering = event_to_stream_order.get(indexed_id).copied();
	}
}

/// Events proven to be timeline events by a legacy timeline index have no
/// stream ordering to carry over, so give them one after the room's existing
/// orderings: the importer only needs the value to place the event in the
/// timeline index, and the state rebuild orders by DAG position.
///
/// An `eventid_pdu` body with no timeline-index entry and no outlier claim is
/// not proven to be a timeline event (it may be an auth/state-fetch body), so
/// leave it unpositioned rather than promoting it into the timeline.
fn synthesize_stream_orderings(
	events: &mut BTreeMap<String, BTreeMap<String, Event>>,
	timeline_ids: &HashSet<String>,
	outlier_ids: &HashSet<String>,
) -> usize {
	let mut synthesized = 0_usize;
	for by_id in events.values_mut() {
		let mut next = by_id
			.values()
			.filter_map(|event| event.stream_ordering)
			.max()
			.map_or(1, |max| max.saturating_add(1));
		let mut missing: Vec<(Option<i64>, String)> = by_id
			.iter()
			.filter(|(id, event)| {
				event.stream_ordering.is_none()
					&& timeline_ids.contains(*id)
					&& !outlier_ids.contains(*id)
			})
			.map(|(id, event)| (event.depth, id.to_string()))
			.collect();
		missing.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
		for (_, id) in missing {
			if let Some(event) = by_id.get_mut(&id) {
				event.stream_ordering = Some(next);
				next = next.saturating_add(1);
				synthesized = synthesized.saturating_add(1);
			}
		}
	}
	synthesized
}

fn dependency_order(events: Vec<Event>) -> Vec<Event> {
	let ids: HashMap<String, usize> = events
		.iter()
		.enumerate()
		.map(|(index, event)| (event.id.clone(), index))
		.collect();
	let mut children = vec![Vec::new(); events.len()];
	let mut indegree = vec![0_usize; events.len()];
	for (index, event) in events.iter().enumerate() {
		let mut dependencies = HashSet::new();
		for value in event
			.prev
			.as_array()
			.into_iter()
			.flatten()
			.chain(event.auth.as_array().into_iter().flatten())
		{
			let id = value
				.as_str()
				.or_else(|| value.get("event_id").and_then(Value::as_str));
			if let Some(dependency) = id.and_then(|id| ids.get(id)).copied()
				&& dependency != index
				&& dependencies.insert(dependency)
			{
				children[dependency].push(index);
				indegree[index] += 1;
			}
		}
	}
	let mut ready: std::collections::BTreeSet<usize> = indegree
		.iter()
		.enumerate()
		.filter_map(|(index, &degree)| (degree == 0).then_some(index))
		.collect();
	let mut ordered = Vec::with_capacity(events.len());
	while let Some(index) = ready.pop_first() {
		for &child in &children[index] {
			indegree[child] -= 1;
			if indegree[child] == 0 {
				ready.insert(child);
			}
		}
		ordered.push(index);
	}
	// Keep cyclic or malformed leftovers so the importer can report its own
	// missing/auth findings rather than silently dropping source events.
	for (index, degree) in indegree.into_iter().enumerate() {
		if degree != 0 {
			ordered.push(index);
		}
	}
	let mut slots: Vec<Option<Event>> = events.into_iter().map(Some).collect();
	ordered
		.into_iter()
		.filter_map(|index| slots[index].take())
		.collect()
}

/// `mtxdb-export/v1` carries signing keys as standard, padded base64. Matrix
/// stores key bytes as unpadded standard base64, which the importer rejects, so
/// restore the padding. Already-padded input is returned unchanged.
fn pad_base64(encoded: &str) -> Result<String, String> {
	if encoded.is_empty() {
		return Err("signing key is empty".into());
	}
	if !encoded
		.bytes()
		.all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'+' | b'/' | b'='))
	{
		return Err(format!("signing key {encoded:?} is not standard base64"));
	}
	let body = encoded.trim_end_matches('=');
	let padding = match body.len() % 4 {
		| 0 => 0,
		| 2 => 2,
		| 3 => 1,
		| _ => return Err(format!("signing key {encoded:?} has an impossible base64 length")),
	};
	if encoded.len() != body.len() && encoded.len() != body.len().saturating_add(padding) {
		return Err(format!("signing key {encoded:?} has malformed base64 padding"));
	}
	Ok(format!("{body}{}", "=".repeat(padding)))
}

/// (origin, key_id) -> (first, last) `origin_server_ts` of the stored events
/// that carry a signature by that key.
type KeyObservations = BTreeMap<(String, String), (u64, u64)>;

fn observe_signatures<'a>(events: impl IntoIterator<Item = &'a Event>) -> KeyObservations {
	let mut observed = KeyObservations::new();
	for event in events {
		let Some(ts) = event.pdu.get("origin_server_ts").and_then(Value::as_u64) else {
			continue;
		};
		let Some(signatures) = event.pdu.get("signatures").and_then(Value::as_object) else {
			continue;
		};
		for (origin, by_key) in signatures {
			let Some(by_key) = by_key.as_object() else { continue };
			for key_id in by_key.keys() {
				let entry = observed
					.entry((origin.to_string(), key_id.to_string()))
					.or_insert((ts, ts));
				entry.0 = entry.0.min(ts);
				entry.1 = entry.1.max(ts);
			}
		}
	}
	observed
}

fn write_keys(
	db: &DB,
	out_path: &Path,
	observed: &KeyObservations,
	exported_at_ms: u64,
) -> Result<usize, Box<dyn std::error::Error>> {
	let mut writer = BufWriter::new(
		OpenOptions::new()
			.write(true)
			.create_new(true)
			.open(out_path)?,
	);
	let mut count = 0;
	let mut metadata_rows = 0_usize;
	let mut records: BTreeMap<(String, String), Object> = BTreeMap::new();
	for (key, raw) in rows(db, "server_signingkeys")? {
		let key = std::str::from_utf8(&key)?;
		// `<origin>\0provisional` and `<origin>\0corroborated` rows are the local
		// sets of key IDs the server saw active (MSC4499), not key records: no
		// `valid_until_ts`, no key bytes. That evidence is re-derived from signed
		// events below, so these rows are skipped rather than exported.
		if key
			.split_once('\0')
			.is_some_and(|(_, kind)| kind != "historical")
		{
			metadata_rows = metadata_rows.saturating_add(1);
			continue;
		}
		let Some((origin, historical)) = key
			.strip_suffix("\0historical")
			.map(|origin| (origin, true))
			.or(Some((key, false)))
		else {
			continue;
		};
		let stored: Value = Value::parse_bytes(&raw)
			.map_err(|error| format!("invalid server_signingkeys JSON for {origin}: {error}"))?;
		let valid_until = stored
			.get("valid_until_ts")
			.and_then(Value::as_u64)
			.ok_or_else(|| {
				format!(
					"server_signingkeys entry for {origin} has a missing or invalid \
					 valid_until_ts"
				)
			})?;
		for field in ["verify_keys", "old_verify_keys"] {
			let Some(keys) = stored.get(field).and_then(Value::as_object) else { continue };
			for (key_id, key_value) in keys {
				let Some(encoded_key) = key_value.get("key").and_then(Value::as_str) else {
					return Err(format!(
						"server_signingkeys entry for {origin}/{key_id} has no string key"
					)
					.into());
				};
				let retired = key_value.get("expired_ts").and_then(Value::as_u64);
				// A key present in several maps or rows keeps its retired entry so
				// the recorded retirement time is never lost; otherwise first wins.
				let id = (origin.to_owned(), key_id.to_owned());
				if records.get(&id).is_some_and(|existing| {
					existing.contains_key("expired_ts") || retired.is_none()
				}) {
					continue;
				}
				let mut record = Object::new();
				record.insert("t".into(), Value::String("server_keys".into()));
				record.insert("origin".into(), Value::String(origin.into()));
				record.insert("kind".into(), Value::String("permanent".into()));
				record.insert("key_id".into(), Value::String(key_id.clone()));
				let padded_key = pad_base64(encoded_key).map_err(|error| {
					format!("server_signingkeys entry for {origin}/{key_id}: {error}")
				})?;
				record.insert("key".into(), Value::String(padded_key));
				record.insert("valid_until_ts".into(), codec::to_value(&valid_until));
				record.insert(
					"source".into(),
					Value::String(
						if historical { "legacy-history" } else { "legacy-rocksdb" }.into(),
					),
				);
				// The legacy store has no observed-at; the only evidence is the
				// events a key signed. Keys that signed nothing stay uncorroborated.
				record.insert("ts_added_ms".into(), codec::to_value(&exported_at_ms));
				if let Some((first, last)) = observed.get(&id) {
					record.insert("first_seen_ms".into(), codec::to_value(first));
					record.insert("last_active_ms".into(), codec::to_value(last));
				}
				if let Some(expired) = key_value.get("expired_ts").and_then(Value::as_u64) {
					record.insert("expired_ts".into(), codec::to_value(&expired));
				}
				records.insert(id, record);
			}
		}
	}
	if metadata_rows > 0 {
		eprintln!(
			"warning: skipped {metadata_rows} legacy provisional/corroborated key-metadata \
			 rows; that evidence is re-derived from signed events"
		);
	}
	for record in records.into_values() {
		writer.write_all(codec::to_string(&Value::Object(record)).as_bytes())?;
		writer.write_all(b"\n")?;
		count += 1;
	}
	writer.flush()?;
	if count == 0 {
		drop(writer);
		fs::remove_file(out_path)?;
	}
	Ok(count)
}

/// Exports legacy room events and cached remote signing keys as importer-ready
/// files. The RocksDB is opened as a secondary instance and never written; the
/// output directory must not exist.
pub fn export(
	rocks_path: &Path,
	out_dir: &Path,
	server_override: Option<&str>,
) -> Result<(), Box<dyn std::error::Error>> {
	if out_dir.exists() {
		return Err(
			format!("refusing to overwrite output directory: {}", out_dir.display()).into()
		);
	}
	let mut options = Options::default();
	options.create_if_missing(false);
	options.set_track_and_verify_wals_in_manifest(true);
	let names = DB::list_cf(&options, rocks_path)?;
	let db = crate::SecondaryDb::open(&options, rocks_path, &names)?;
	let index_encoding = index_count_encoding(&db)?;
	let inferred_server = if server_override.is_none() {
		Some(infer_server_name(&db)?)
	} else {
		None
	};
	let server = server_override
		.or(inferred_server.as_deref())
		.expect("server name available");
	let mut short_to_room: HashMap<[u8; 8], String> = HashMap::new();
	if let Some(cf) = db.cf_handle("roomid_shortroomid") {
		for row in db.iterator_cf(cf, IteratorMode::Start) {
			let (room_id, short_bytes) = row?;
			if short_bytes.len() == 8 {
				let mut short = [0u8; 8];
				short.copy_from_slice(&short_bytes);
				if let Ok(room_str) = std::str::from_utf8(&room_id) {
					short_to_room.insert(short, room_str.to_owned());
				}
			}
		}
	}

	let mut event_to_room: HashMap<String, String> = HashMap::new();
	let mut locators: HashMap<String, IndexPosition> = HashMap::new();
	let mut stream_rows: HashMap<String, Vec<IndexPosition>> = HashMap::new();
	let rejection_codes = event_codes(&db, "eventid_rejections")?;
	let soft_fail_codes = event_codes(&db, "eventid_softfailed")?;
	let metadata_verdicts = metadata_verdicts(&db)?;
	let mut timeline_ids: HashSet<String> = HashSet::new();
	for (event_id, pdu_id) in rows(&db, "eventid_pduid")? {
		if let Ok(event_id_str) = std::str::from_utf8(&event_id) {
			timeline_ids.insert(event_id_str.to_owned());
			if pdu_id.len() >= 8 {
				let mut short = [0u8; 8];
				short.copy_from_slice(&pdu_id[0..8]);
				if let Some(room) = short_to_room.get(&short) {
					event_to_room.insert(event_id_str.to_owned(), room.clone());
				}
			}
			let position = IndexPosition::decode("eventid_pduid", &pdu_id, index_encoding)?;
			locators.insert(event_id_str.to_owned(), position);
		}
	}
	for (pdu_id, event_id) in rows(&db, "room_pducount_eventid")? {
		if let Ok(event_id_str) = std::str::from_utf8(&event_id) {
			timeline_ids.insert(event_id_str.to_owned());
			if pdu_id.len() >= 8 {
				let mut short = [0u8; 8];
				short.copy_from_slice(&pdu_id[0..8]);
				if let Some(room) = short_to_room.get(&short) {
					event_to_room.insert(event_id_str.to_owned(), room.clone());
				}
			}
			let position =
				IndexPosition::decode("room_pducount_eventid", &pdu_id, index_encoding)?;
			stream_rows
				.entry(event_id_str.to_owned())
				.or_default()
				.push(position);
		}
	}
	let index_positions = resolve_index_positions(&locators, &stream_rows)?;
	let event_to_stream_order: HashMap<String, i64> = index_positions
		.iter()
		.map(|(id, position)| (id.clone(), position.count))
		.collect();
	let mut events: BTreeMap<String, BTreeMap<String, Event>> = BTreeMap::new();
	let mut outlier_ids: HashSet<String> = HashSet::new();
	let mut id_mismatches = 0usize;
	let mut add = |mut event: Event| {
		let stored = metadata_verdicts
			.get(&event.id)
			.copied()
			.unwrap_or_default();
		event.rejection_code = rejection_codes
			.get(event.id.as_bytes())
			.copied()
			.or(stored.rejection_code);
		event.soft_fail_code = soft_fail_codes
			.get(event.id.as_bytes())
			.copied()
			.or(stored.soft_fail_code);
		event.rejected = stored.rejected || event.rejection_code.is_some();
		event.soft_failed = stored.soft_failed || event.soft_fail_code.is_some();
		if event.stream_ordering.is_none()
			&& let Some(&stream_ord) = event_to_stream_order.get(&event.id)
		{
			event.stream_ordering = Some(stream_ord);
		}
		events
			.entry(event.room.clone())
			.or_default()
			.entry(event.id.clone())
			.or_insert(event);
	};
	// Current layout: eventid_pdu is the source of truth.
	for (event_id, raw) in rows(&db, "eventid_pdu")? {
		let fallback = std::str::from_utf8(&event_id).ok();
		let (mut event, mismatch) =
			parse_pdu(&raw, fallback, &mut event_to_room).map_err(|error| {
				format!("bad eventid_pdu row {}: {error}", String::from_utf8_lossy(&event_id))
			})?;
		// A stale secondary index can disagree with the body's authoritative
		// event ID. If the row's key is still indexed as a timeline event, carry
		// its membership and stream ordering over to the parsed ID.
		adopt_stale_index_entry(&mut event, fallback, &mut timeline_ids, &event_to_stream_order);
		id_mismatches += usize::from(mismatch);
		add(event);
	}
	// Legacy layout: timeline PDUs were keyed by their packed PDU id.
	let mut unindexed_bodies: Vec<UnindexedBody> = Vec::new();
	for (pdu_id, raw) in rows(&db, "pduid_pdu")? {
		// The PDU body is authoritative for its event ID. The eventid_pduid /
		// room_pducount_eventid indexes can be stale in old databases, so never
		// use a secondary index as the fallback identity. These rows are
		// timeline PDUs, so pass the fallback as None.
		let (event, mismatch) = parse_pdu(&raw, None, &mut event_to_room)
			.map_err(|error| format!("bad pduid_pdu row {}: {error}", hex(&pdu_id)))?;
		// The server never rewrote this legacy table, even in databases whose
		// index tables use the newer encoding.
		let legacy_position = IndexPosition::decode("pduid_pdu", &pdu_id, CountEncoding::Plain)?;
		// Reordering a room moved its index rows but not these keys, so a key
		// here can name a position that now belongs to another event. Only the
		// indexes, which `add` applies, place an event in the timeline.
		if !index_positions.contains_key(&event.id) {
			unindexed_bodies.push(UnindexedBody {
				event_id: event.id.clone(),
				room_id: event.room.clone(),
				source_key: pdu_id,
				legacy_position,
			});
		}
		id_mismatches += usize::from(mismatch);
		add(event);
	}
	for (event_id, raw) in rows(&db, "eventid_outlierpdu")? {
		let fallback = std::str::from_utf8(&event_id).ok();
		let (mut event, mismatch) =
			parse_pdu(&raw, fallback, &mut event_to_room).map_err(|error| {
				format!(
					"bad eventid_outlierpdu row {}: {error}",
					String::from_utf8_lossy(&event_id)
				)
			})?;
		event.outlier = true;
		outlier_ids.insert(event.id.clone());
		id_mismatches += usize::from(mismatch);
		add(event);
	}
	if index_positions.is_empty() && !unindexed_bodies.is_empty() {
		return Err(format!(
			"pduid_pdu has {} events, but eventid_pduid and room_pducount_eventid are empty; \
			 rebuild the timeline indexes before exporting",
			unindexed_bodies.len()
		)
		.into());
	}
	if id_mismatches > 0 {
		eprintln!(
			"warning: {id_mismatches} PDU event IDs disagreed with their map keys; used the PDU \
			 event ID"
		);
	}
	check_indexed_rooms(&events, &index_positions, &short_to_room)?;
	// The unified layout keeps outlier bodies in `eventid_pdu` and records their
	// status only in `eventid_metadata.is_outlier`.
	outlier_ids.extend(metadata_outlier_ids(&db)?);
	apply_outlier_claims(&mut events, &outlier_ids);
	let synthesized = synthesize_stream_orderings(&mut events, &timeline_ids, &outlier_ids);
	if synthesized > 0 {
		eprintln!(
			"warning: {synthesized} events proven to be timeline events by a legacy index had \
			 no usable stream ordering; assigned synthetic orderings so the state rebuild \
			 includes them"
		);
	}
	// Another copy of the event may have been placed through a stale index key.
	unindexed_bodies.retain(|body| {
		events
			.get(&body.room_id)
			.and_then(|by_id| by_id.get(&body.event_id))
			.is_some_and(|event| event.stream_ordering.is_none())
	});
	if !unindexed_bodies.is_empty() {
		eprintln!(
			"warning: {} pduid_pdu bodies are in no timeline index; exported without a timeline \
			 position and listed in {UNINDEXED_REPORT}",
			unindexed_bodies.len()
		);
	}
	let unpositioned = events
		.values()
		.flat_map(BTreeMap::values)
		.filter(|event| event.stream_ordering.is_none())
		.count();
	if unpositioned > 0 {
		eprintln!(
			"note: {unpositioned} events, including outliers, have no timeline position and \
			 stay out of the timeline index"
		);
	}
	if events.is_empty() {
		return Err("found no readable room PDUs in eventid_pdu, pduid_pdu, or \
		            eventid_outlierpdu"
			.into());
	}
	let stage = out_dir.with_extension(format!("exporting-{}", std::process::id()));
	fs::create_dir(&stage)?;
	let result = (|| -> Result<(), Box<dyn std::error::Error>> {
		let observed = observe_signatures(events.values().flat_map(BTreeMap::values));
		let mut total = 0usize;
		for (room, by_id) in events {
			let count = by_id.len();
			write_room(&stage, server, &room, by_id.into_values().collect())?;
			total += count;
		}
		let exported_at_ms = std::time::SystemTime::now()
			.duration_since(std::time::UNIX_EPOCH)?
			.as_millis()
			.try_into()?;
		let keys = write_keys(&db, &stage.join("server-keys.jsonl"), &observed, exported_at_ms)?;
		if !unindexed_bodies.is_empty() {
			let report = stage.join(UNINDEXED_REPORT);
			write_unindexed_report(&report, &unindexed_bodies, &index_positions)?;
		}
		fs::rename(&stage, out_dir)?;
		eprintln!(
			"Exported {total} room events and {keys} signing-key records to {}",
			out_dir.display()
		);
		Ok(())
	})();
	if result.is_err() {
		let _ = fs::remove_dir_all(&stage);
	}
	result
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn retired_key_keeps_expired_ts_over_stale_active_entry() {
		let dir = std::env::temp_dir().join(format!("mtxdb-export-keys-{}", std::process::id()));
		let _ = fs::remove_dir_all(&dir);
		let mut options = Options::default();
		options.create_if_missing(true);
		options.create_missing_column_families(true);
		let db = DB::open_cf(&options, &dir, ["server_signingkeys"]).unwrap();
		let cf = db.cf_handle("server_signingkeys").unwrap();
		// Legacy cumulative writer: same ID left in both maps after retirement.
		let stale = br#"{"valid_until_ts":10,"verify_keys":{"ed25519:a":{"key":"AAAA"}},"old_verify_keys":{"ed25519:a":{"key":"AAAA","expired_ts":5}}}"#;
		// Latest raw response no longer includes the key.
		let latest = br#"{"valid_until_ts":20,"verify_keys":{"ed25519:b":{"key":"BBBB"}}}"#;
		db.put_cf(cf, "example.org\0historical", stale).unwrap();
		db.put_cf(cf, "example.org", latest).unwrap();

		let out = dir.join("keys.jsonl");
		let count = write_keys(&db, &out, &KeyObservations::new(), 1_000).unwrap();
		let written = fs::read_to_string(&out).unwrap();
		drop(db);
		let _ = fs::remove_dir_all(&dir);

		assert_eq!(count, 2);
		let retired = written
			.lines()
			.find(|line| line.contains("ed25519:a"))
			.unwrap();
		assert!(retired.contains("\"expired_ts\":5"), "{retired}");
	}

	#[test]
	fn outlier_claim_survives_a_duplicate_timeline_body() {
		let event = |id: &str, stream: Option<i64>| Event {
			id: id.to_owned(),
			room: "!room:example.org".to_owned(),
			pdu: Value::Object(Object::new()),
			prev: Value::Array(Vec::new()),
			auth: Value::Array(Vec::new()),
			stream_ordering: stream,
			depth: None,
			outlier: false,
			rejected: false,
			soft_failed: false,
			rejection_code: None,
			soft_fail_code: None,
		};
		let mut by_id = BTreeMap::new();
		by_id.insert("$outlier".to_owned(), event("$outlier", None));
		by_id.insert("$timeline".to_owned(), event("$timeline", Some(5)));
		let mut events = BTreeMap::new();
		events.insert("!room:example.org".to_owned(), by_id);
		let mut outlier_ids = HashSet::new();
		outlier_ids.insert("$outlier".to_owned());
		outlier_ids.insert("$timeline".to_owned());

		apply_outlier_claims(&mut events, &outlier_ids);

		let claimed = &events["!room:example.org"];
		assert!(claimed["$outlier"].outlier, "an unpositioned event keeps its outlier claim");
		assert!(
			!claimed["$timeline"].outlier,
			"a timeline position wins over a stale outlier row"
		);
	}

	#[test]
	fn synthesis_requires_a_timeline_index_entry() {
		let event = |id: &str| Event {
			id: id.to_owned(),
			room: "!room:example.org".to_owned(),
			pdu: Value::Object(Object::new()),
			prev: Value::Array(Vec::new()),
			auth: Value::Array(Vec::new()),
			stream_ordering: None,
			depth: None,
			outlier: false,
			rejected: false,
			soft_failed: false,
			rejection_code: None,
			soft_fail_code: None,
		};
		let mut by_id = BTreeMap::new();
		by_id.insert("$indexed".to_owned(), event("$indexed"));
		by_id.insert("$unindexed".to_owned(), event("$unindexed"));
		let mut events = BTreeMap::new();
		events.insert("!room:example.org".to_owned(), by_id);
		let mut timeline_ids = HashSet::new();
		timeline_ids.insert("$indexed".to_owned());

		let synthesized =
			synthesize_stream_orderings(&mut events, &timeline_ids, &HashSet::new());

		let exported = &events["!room:example.org"];
		assert_eq!(synthesized, 1);
		assert!(exported["$indexed"].stream_ordering.is_some());
		assert!(
			exported["$unindexed"].stream_ordering.is_none(),
			"an event with no timeline-index entry must not be promoted into the timeline"
		);
	}

	#[test]
	fn stale_timeline_index_key_moves_to_the_authoritative_event_id() {
		let mut event = Event {
			id: "$stored".to_owned(),
			room: "!room:example.org".to_owned(),
			pdu: Value::Object(Object::new()),
			prev: Value::Array(Vec::new()),
			auth: Value::Array(Vec::new()),
			stream_ordering: None,
			depth: None,
			outlier: false,
			rejected: false,
			soft_failed: false,
			rejection_code: None,
			soft_fail_code: None,
		};
		let mut timeline_ids = HashSet::from(["$stale".to_owned()]);
		let event_to_stream_order = HashMap::from([("$stale".to_owned(), 42_i64)]);

		adopt_stale_index_entry(
			&mut event,
			Some("$stale"),
			&mut timeline_ids,
			&event_to_stream_order,
		);

		assert_eq!(event.stream_ordering, Some(42));
		assert!(timeline_ids.contains("$stored"));
	}

	#[test]
	fn metadata_outlier_flag_is_read_from_byte_eight() {
		let dir =
			std::env::temp_dir().join(format!("mtxdb-export-outliers-{}", std::process::id()));
		let _ = fs::remove_dir_all(&dir);
		let mut options = Options::default();
		options.create_if_missing(true);
		options.create_missing_column_families(true);
		let db = DB::open_cf(&options, &dir, ["eventid_metadata"]).unwrap();
		let cf = db.cf_handle("eventid_metadata").unwrap();
		let mut outlier = vec![0_u8; 9];
		outlier[8] = 1;
		let mut timeline = vec![0_u8; 9];
		timeline[8] = 0;
		db.put_cf(cf, "$outlier", outlier).unwrap();
		db.put_cf(cf, "$timeline", timeline).unwrap();

		let ids = metadata_outlier_ids(&db).unwrap();
		drop(db);
		let _ = fs::remove_dir_all(&dir);

		assert_eq!(ids, HashSet::from(["$outlier".to_owned()]));
	}

	/// A metadata row: the shared 25-byte prefix followed by `rest`.
	fn metadata_row(rest: &[u8]) -> Vec<u8> {
		let mut row = vec![0_u8; 25];
		row.extend_from_slice(rest);
		row
	}

	#[test]
	fn old_row_flags_are_read_whatever_the_schema_version() {
		let dir = std::env::temp_dir()
			.join(format!("mtxdb-export-metadata-verdicts-{}", std::process::id()));
		let _ = fs::remove_dir_all(&dir);
		let mut options = Options::default();
		options.create_if_missing(true);
		options.create_missing_column_families(true);
		let db = DB::open_cf(&options, &dir, ["eventid_metadata", "global"]).unwrap();
		let cf = db.cf_handle("eventid_metadata").unwrap();
		let global = db.cf_handle("global").unwrap();
		db.put_cf(global, b"version", 20_u64.to_be_bytes()).unwrap();

		// 37-byte rows: flags, two empty options, topological depth.
		let mut short = [0_u8; 12];
		short[0] = 1;
		db.put_cf(cf, "$soft", metadata_row(&short)).unwrap();
		short = [0_u8; 12];
		short[1] = 1;
		db.put_cf(cf, "$rejected", metadata_row(&short)).unwrap();
		db.put_cf(cf, "$accepted", metadata_row(&[0_u8; 12]))
			.unwrap();

		let verdicts = metadata_verdicts(&db).unwrap();
		drop(db);
		let _ = fs::remove_dir_all(&dir);

		assert_eq!(verdicts.len(), 2);
		assert!(verdicts["$soft"].soft_failed && !verdicts["$soft"].rejected);
		assert!(verdicts["$rejected"].rejected && !verdicts["$rejected"].soft_failed);
	}

	#[test]
	fn every_row_layout_is_identified() {
		// Full v19: flags, links, depth, pdu_count, two empty reasons.
		let mut v19 = vec![1, 0, 0, 0];
		v19.extend_from_slice(&[0; 8 + 1 + 16]);
		assert!(row_verdict(&metadata_row(&v19)).unwrap().soft_failed);

		// v18: flags and two empty options.
		assert!(row_verdict(&metadata_row(&[0, 1, 0, 0])).unwrap().rejected);

		// v20 `Rejected(AuthCheckFailed)`.
		let mut v20 = vec![2, 0, 0, 0, 7, 0, 0, 0];
		v20.extend_from_slice(&[0; 1 + 1 + 8 + 1]);
		let verdict = row_verdict(&metadata_row(&v20)).unwrap();
		assert!(verdict.rejected);
		assert_eq!(verdict.rejection_code, Some(7));

		// Current: two empty options, depth, empty pdu_count.
		assert_eq!(row_verdict(&metadata_row(&[0; 11])).unwrap(), RowVerdict::default());
	}

	#[test]
	fn unrecognized_rows_are_refused() {
		assert!(row_verdict(&metadata_row(&[0; 13])).is_err());
		assert!(row_verdict(&[0; 10]).is_err());
	}

	#[test]
	fn boolean_metadata_verdicts_are_exported_without_codes() {
		let event = Event {
			id: "$event".to_owned(),
			room: "!room:example.org".to_owned(),
			pdu: Value::Object(Object::new()),
			prev: Value::Array(Vec::new()),
			auth: Value::Array(Vec::new()),
			stream_ordering: None,
			depth: None,
			outlier: false,
			rejected: true,
			soft_failed: true,
			rejection_code: None,
			soft_fail_code: None,
		};
		let mut line = Vec::new();
		event_line(&mut line, &event).unwrap();
		let mut parsed = Value::parse_bytes(&line).unwrap();
		let Value::Object(record) = &mut parsed else {
			panic!("event record is not an object");
		};
		assert_eq!(record.get("rejected").and_then(Value::as_bool), Some(true));
		assert_eq!(record.get("soft_failed").and_then(Value::as_bool), Some(true));
		assert!(!record.contains_key("rejection_code"));
		assert!(!record.contains_key("soft_fail_code"));
	}

	#[test]
	fn event_verdict_codes_are_exported() {
		let dir =
			std::env::temp_dir().join(format!("mtxdb-export-verdicts-{}", std::process::id()));
		let _ = fs::remove_dir_all(&dir);
		let mut options = Options::default();
		options.create_if_missing(true);
		options.create_missing_column_families(true);
		let db =
			DB::open_cf(&options, &dir, ["eventid_rejections", "eventid_softfailed"]).unwrap();
		db.put_cf(db.cf_handle("eventid_rejections").unwrap(), "$event", [7])
			.unwrap();
		db.put_cf(db.cf_handle("eventid_softfailed").unwrap(), "$event", [2])
			.unwrap();
		let rejections = event_codes(&db, "eventid_rejections").unwrap();
		let soft_fails = event_codes(&db, "eventid_softfailed").unwrap();
		drop(db);
		let _ = fs::remove_dir_all(&dir);

		assert_eq!(rejections.get(b"$event".as_slice()), Some(&7));
		assert_eq!(soft_fails.get(b"$event".as_slice()), Some(&2));

		let event = Event {
			id: "$event".to_owned(),
			room: "!room:example.org".to_owned(),
			pdu: Value::Object(Object::new()),
			prev: Value::Array(Vec::new()),
			auth: Value::Array(Vec::new()),
			stream_ordering: None,
			depth: None,
			outlier: false,
			rejected: false,
			soft_failed: false,
			rejection_code: rejections.get(b"$event".as_slice()).copied(),
			soft_fail_code: soft_fails.get(b"$event".as_slice()).copied(),
		};
		let mut line = Vec::new();
		event_line(&mut line, &event).unwrap();
		let mut parsed = Value::parse_bytes(&line).unwrap();
		let Value::Object(record) = &mut parsed else {
			panic!("event record is not an object");
		};
		assert_eq!(record.get("rejected").and_then(Value::as_bool), Some(true));
		assert_eq!(record.get("rejection_code").and_then(Value::as_u64), Some(7));
		assert_eq!(record.get("soft_failed").and_then(Value::as_bool), Some(true));
		assert_eq!(record.get("soft_fail_code").and_then(Value::as_u64), Some(2));
	}

	#[test]
	fn a_v1_event_id_stays_in_the_exported_pdu() {
		let raw = br#"{"event_id":"$opaque:example.org","room_id":"!room:example.org","type":"m.room.message","content":{},"prev_events":[],"auth_events":[]}"#;
		let mut rooms = HashMap::new();
		let (event, _) = parse_pdu(raw, None, &mut rooms).unwrap();
		assert!(event.pdu.as_object().unwrap().contains_key("event_id"));
	}

	#[test]
	fn stored_pdu_id_wins_over_stale_index() {
		let raw = br#"{"event_id":"$stored","room_id":"!room:example.org","prev_events":[],"auth_events":[]}"#;
		let mut rooms = HashMap::new();
		let (event, mismatch) = parse_pdu(raw, Some("$stale"), &mut rooms).unwrap();
		assert!(mismatch);
		assert_eq!(event.id, "$stored");
		assert!(!event.pdu.as_object().unwrap().contains_key("event_id"));
		assert!(event.pdu.as_object().unwrap().contains_key("room_id"));
	}

	#[test]
	fn local_age_ts_is_not_exported() {
		// `age_ts` is a local timestamp the legacy store adds to the PDU; it
		// is not covered by the content hash.
		let raw = br#"{"event_id":"$event","room_id":"!room:example.org","age_ts":123,"type":"m.room.message","content":{},"prev_events":[],"auth_events":[]}"#;
		let mut rooms = HashMap::new();
		let (event, _) = parse_pdu(raw, Some("$event"), &mut rooms).unwrap();
		let pdu = event.pdu.as_object().unwrap();
		assert!(!pdu.contains_key("event_id"));
		assert!(!pdu.contains_key("age_ts"));
		assert_eq!(pdu.get("room_id").and_then(Value::as_str), Some("!room:example.org"));
	}

	#[test]
	fn v12_create_room_id_is_not_exported() {
		let raw = r##"{"event_id":"$create","room_id":"!create:example.org","type":"m.room.create","content":{"room_version":"12"},"prev_events":[],"auth_events":[]}"##;
		let mut rooms = HashMap::new();
		let (event, _) = parse_pdu(raw.as_bytes(), None, &mut rooms).unwrap();
		let pdu = event.pdu.as_object().unwrap();
		assert!(!pdu.contains_key("event_id"));
		assert!(!pdu.contains_key("room_id"));
	}

	#[test]
	fn inferred_event_id_is_not_exported_but_room_id_is_restored() {
		// A v3+ event ID is not part of the hashed event, while every event
		// except a v12+ create keeps its room ID. The legacy store may drop
		// either; export the wire form so the content hash still verifies.
		let raw = r##"{"type":"m.room.create","content":{"room_version":"11"},"prev_events":[],"auth_events":[]}"##;
		let mut rooms = HashMap::new();
		let (event, mismatch) = parse_pdu(raw.as_bytes(), Some("$create"), &mut rooms).unwrap();
		assert!(!mismatch);
		assert_eq!(event.id, "$create");
		assert_eq!(event.room, "!create");
		let pdu = event.pdu.as_object().unwrap();
		assert!(!pdu.contains_key("event_id"));
		assert_eq!(pdu.get("room_id").and_then(Value::as_str), Some("!create"));
	}

	#[test]
	fn inferred_room_id_is_restored_for_non_create_events() {
		// Conduwuit omitted `room_id` from some v12 non-create PDUs even
		// though the hashed event includes it. Without restoring it the
		// importer redacts every such event.
		let raw = r##"{"type":"m.room.message","content":{"body":"hi"},"prev_events":[],"auth_events":["$create"]}"##;
		let mut rooms = HashMap::new();
		rooms.insert("$create".to_owned(), "!room:example.org".to_owned());
		let (event, _) = parse_pdu(raw.as_bytes(), Some("$msg"), &mut rooms).unwrap();
		assert_eq!(event.room, "!room:example.org");
		let pdu = event.pdu.as_object().unwrap();
		assert!(!pdu.contains_key("event_id"));
		assert_eq!(pdu.get("room_id").and_then(Value::as_str), Some("!room:example.org"));
	}

	#[test]
	fn unpadded_matrix_keys_are_padded_for_the_importer() {
		// 32-byte ed25519 keys are 43 characters unpadded.
		assert_eq!(
			pad_base64("iFaAxYzZKymlSEzVmtMeHbHJDWqFvC8g1yFQGbsLO5g").unwrap(),
			"iFaAxYzZKymlSEzVmtMeHbHJDWqFvC8g1yFQGbsLO5g="
		);
		// The standard alphabet's `/` and `+` are kept.
		assert_eq!(
			pad_base64("CRmyAAbmuKI6tAj6/uq/DBFMGtBbmPFg4BsOSFyEMfE")
				.unwrap()
				.len(),
			44
		);
		assert_eq!(pad_base64("QUI").unwrap(), "QUI=");
		assert_eq!(pad_base64("QQ").unwrap(), "QQ==");
		assert_eq!(pad_base64("QUJD").unwrap(), "QUJD");
	}

	#[test]
	fn already_padded_keys_are_unchanged() {
		assert_eq!(pad_base64("QUI=").unwrap(), "QUI=");
		assert_eq!(pad_base64("QQ==").unwrap(), "QQ==");
	}

	#[test]
	fn malformed_keys_are_refused() {
		assert!(pad_base64("").is_err());
		assert!(pad_base64("A").is_err(), "one leftover character is impossible");
		assert!(pad_base64("QQ=").is_err(), "wrong amount of padding");
		assert!(pad_base64("ab-_").is_err(), "URL-safe alphabet is not standard base64");
		assert!(pad_base64("QU I").is_err());
	}

	#[test]
	fn padded_keys_decode_as_standard_base64_of_the_key_length() {
		// What `mtxdb import` does with the field: 43 unpadded characters must
		// pad to a 44-character string that decodes to 32 bytes.
		let padded = pad_base64("P7eGkxDwvBZMKdfPFGFmuHGIneIzcrEsavAhIKeLbeA").unwrap();
		assert_eq!(padded.len(), 44);
		assert!(padded.ends_with('='));
		assert_eq!(padded.trim_end_matches('=').len() * 3 / 4, 32);
	}

	fn old_normal_count_key(room: u64, count: i64) -> Vec<u8> {
		let mut key = Vec::with_capacity(16);
		key.extend_from_slice(&room.to_be_bytes());
		key.extend_from_slice(&count.to_be_bytes());
		key
	}

	fn old_backfilled_count_key(room: u64, count: i64) -> Vec<u8> {
		let mut key = Vec::with_capacity(24);
		key.extend_from_slice(&room.to_be_bytes());
		key.extend_from_slice(&[0_u8; 8]);
		key.extend_from_slice(&count.to_be_bytes());
		key
	}

	fn canonical_count_key(room: u64, count: i64) -> Vec<u8> {
		let mut key = Vec::with_capacity(16);
		key.extend_from_slice(&room.to_be_bytes());
		let mut count_bytes = count.to_be_bytes();
		count_bytes[0] ^= 0x80;
		key.extend_from_slice(&count_bytes);
		key
	}

	#[test]
	fn plain_keys_preserve_normal_and_backfilled_counts() {
		let decode = |key: &[u8]| decode_stream_ordering("test", key, CountEncoding::Plain);
		assert_eq!(decode(&old_normal_count_key(7, 42)).unwrap(), 42);
		assert_eq!(decode(&old_backfilled_count_key(7, -7)).unwrap(), -7);
	}

	#[test]
	fn unified_index_keys_use_offset_binary_decoding() {
		let decode =
			|key: &[u8]| decode_stream_ordering("test", key, CountEncoding::OffsetBinary);
		assert_eq!(decode(&canonical_count_key(7, 42)).unwrap(), 42);
		assert_eq!(decode(&canonical_count_key(7, -7)).unwrap(), -7);
		// A backfilled row the migration left behind is still plain.
		assert_eq!(decode(&old_backfilled_count_key(7, -42)).unwrap(), -42);
	}

	#[test]
	fn backfilled_history_sorts_before_normal_history() {
		for encoding in [CountEncoding::Plain, CountEncoding::OffsetBinary] {
			let (normal, backfilled) = match encoding {
				| CountEncoding::Plain =>
					(old_normal_count_key(7, 42), old_backfilled_count_key(7, -7)),
				| CountEncoding::OffsetBinary =>
					(canonical_count_key(7, 42), canonical_count_key(7, -7)),
			};
			let normal_order = decode_stream_ordering("test", &normal, encoding).unwrap();
			let backfilled_order = decode_stream_ordering("test", &backfilled, encoding).unwrap();
			assert!(backfilled_order < normal_order, "{encoding:?}");
		}
	}

	#[test]
	fn malformed_pdu_ids_are_reported() {
		let cases = [
			(vec![0_u8; 15], CountEncoding::Plain),
			(old_normal_count_key(7, -42), CountEncoding::Plain),
			(canonical_count_key(7, 42), CountEncoding::Plain),
			(canonical_count_key(7, -42), CountEncoding::Plain),
			(old_normal_count_key(7, 42), CountEncoding::OffsetBinary),
			(old_normal_count_key(7, -42), CountEncoding::OffsetBinary),
			(
				{
					let mut key = old_backfilled_count_key(7, -42);
					key[8] = 1;
					key
				},
				CountEncoding::Plain,
			),
			(
				{
					let mut key = old_backfilled_count_key(7, -42);
					key[8] = 1;
					key
				},
				CountEncoding::OffsetBinary,
			),
			(old_backfilled_count_key(7, 42), CountEncoding::Plain),
			(old_backfilled_count_key(7, 42), CountEncoding::OffsetBinary),
		];
		for (key, encoding) in cases {
			let error = decode_stream_ordering("some_table", &key, encoding).unwrap_err();
			assert!(error.contains("malformed"), "{error}");
			assert!(error.contains("some_table"), "{error}");
			assert!(error.contains(&hex(&key)), "{error}");
		}
	}

	fn at(room: u8, count: i64) -> IndexPosition {
		IndexPosition {
			short_room: [0, 0, 0, 0, 0, 0, 0, room],
			count,
		}
	}

	fn resolve(
		locators: &[(&str, IndexPosition)],
		rows: &[(&str, &[IndexPosition])],
	) -> Result<HashMap<String, IndexPosition>, String> {
		resolve_index_positions(
			&locators
				.iter()
				.map(|(id, position)| ((*id).to_owned(), *position))
				.collect(),
			&rows
				.iter()
				.map(|(id, positions)| ((*id).to_owned(), positions.to_vec()))
				.collect(),
		)
	}

	#[test]
	fn index_positions_are_resolved_from_either_index() {
		let resolved =
			resolve(&[("$both", at(7, 1)), ("$locator", at(7, 2)), ("$many", at(7, -4))], &[
				("$both", &[at(7, 1)]),
				("$row", &[at(7, 3)]),
				// The locator names the current row, wherever it sorts.
				("$many", &[at(7, -5), at(7, -4), at(7, 9)]),
				// One position can appear in both key layouts.
				("$twice", &[at(7, -6), at(7, -6)]),
			])
			.unwrap();
		assert_eq!(
			resolved,
			HashMap::from([
				("$both".to_owned(), at(7, 1)),
				("$locator".to_owned(), at(7, 2)),
				("$row".to_owned(), at(7, 3)),
				("$many".to_owned(), at(7, -4)),
				("$twice".to_owned(), at(7, -6)),
			])
		);
	}

	#[test]
	fn contradictory_index_positions_are_refused() {
		// The indexes disagree on the count, then on the room.
		for row in [at(7, 2), at(8, 1)] {
			let error = resolve(&[("$a", at(7, 1))], &[("$a", &[row])]).unwrap_err();
			assert!(error.contains("$a") && error.contains(&row.to_string()), "{error}");
		}
		// Nothing says which of two rows is current.
		let error = resolve(&[], &[("$a", &[at(7, 1), at(7, 2)])]).unwrap_err();
		assert!(error.contains("no position"), "{error}");
		// The locator names a position the stream index gives to another event.
		let error = resolve(&[("$a", at(7, 1))], &[("$b", &[at(7, 1)])]).unwrap_err();
		assert!(error.contains("$a") && error.contains("$b"), "{error}");
		// Two events share a position.
		assert!(resolve(&[("$a", at(7, 1)), ("$b", at(7, 1))], &[]).is_err());
		assert!(resolve(&[], &[("$a", &[at(7, 1)]), ("$b", &[at(7, 1)])]).is_err());
	}

	#[test]
	fn long_contradiction_reports_are_shortened() {
		let contradictions: Vec<String> = (0..12).map(|n| format!("problem {n};")).collect();
		let error = refuse_contradictions(&contradictions).unwrap_err();
		assert!(error.starts_with("12 contradictory"), "{error}");
		assert!(error.contains("problem 9;") && !error.contains("problem 10;"), "{error}");
		assert!(error.ends_with("and 2 more"), "{error}");
	}

	#[test]
	fn an_index_entry_for_another_room_is_refused() {
		let event = Event {
			id: "$a".to_owned(),
			room: "!body:example.org".to_owned(),
			pdu: Value::Object(Object::new()),
			prev: Value::Array(Vec::new()),
			auth: Value::Array(Vec::new()),
			stream_ordering: None,
			depth: None,
			outlier: false,
			rejected: false,
			soft_failed: false,
			rejection_code: None,
			soft_fail_code: None,
		};
		let events =
			BTreeMap::from([(event.room.clone(), BTreeMap::from([(event.id.clone(), event)]))]);
		let positions = HashMap::from([("$a".to_owned(), at(7, 1))]);
		let check = |room: &str| {
			let rooms = HashMap::from([(at(7, 1).short_room, room.to_owned())]);
			check_indexed_rooms(&events, &positions, &rooms)
		};
		assert_eq!(check("!body:example.org"), Ok(()));
		let error = check("!index:example.org").unwrap_err();
		assert!(error.contains("!index:example.org") && error.contains("$a"), "{error}");
	}

	fn write_position_fixture(rocks: &Path, schema_version: u64, unified: bool) {
		let mut options = Options::default();
		options.create_if_missing(true);
		options.create_missing_column_families(true);
		let names = [
			"global",
			"eventid_pdu",
			"eventid_pduid",
			"pduid_pdu",
			"room_pducount_eventid",
			"roomid_shortroomid",
		];
		let db = DB::open_cf(&options, rocks, names).unwrap();
		let cf = |name| db.cf_handle(name).unwrap();
		db.put_cf(cf("global"), b"version", schema_version.to_be_bytes())
			.unwrap();
		if unified {
			db.put_cf(cf("global"), UNIFIED_PDU_ID_MARKER, b"").unwrap();
		}
		let room = "!room:example.org";
		let body = |id: &str| {
			format!(
				r#"{{"event_id":"{id}","room_id":"{room}","type":"m.room.message","content":{{"body":"{id}"}},"prev_events":[],"auth_events":[]}}"#
			)
			.into_bytes()
		};
		db.put_cf(cf("eventid_pdu"), b"$normal", body("$normal"))
			.unwrap();
		db.put_cf(cf("eventid_pdu"), b"$backfilled", body("$backfilled"))
			.unwrap();
		let (normal, backfilled) = if unified {
			(canonical_count_key(7, 42), canonical_count_key(7, -7))
		} else {
			(old_normal_count_key(7, 42), old_backfilled_count_key(7, -7))
		};
		db.put_cf(cf("eventid_pduid"), b"$backfilled", &backfilled)
			.unwrap();
		db.put_cf(cf("room_pducount_eventid"), &normal, b"$normal")
			.unwrap();
		// `pduid_pdu` is never rewritten by the server migration, even in a
		// database whose index tables use the unified encoding.
		db.put_cf(cf("pduid_pdu"), old_normal_count_key(7, 17), body("$pduid_normal"))
			.unwrap();
		db.put_cf(cf("pduid_pdu"), old_backfilled_count_key(7, -5), body("$pduid_backfilled"))
			.unwrap();
		// No index mentions this one or the two above, and the index gives its
		// old position to `$normal`.
		db.put_cf(cf("pduid_pdu"), old_normal_count_key(7, 42), body("$displaced"))
			.unwrap();

		db.put_cf(cf("roomid_shortroomid"), room, 7_u64.to_be_bytes())
			.unwrap();
		let index_key = |count: i64| match (unified, count < 0) {
			| (true, _) => canonical_count_key(7, count),
			| (false, true) => old_backfilled_count_key(7, count),
			| (false, false) => old_normal_count_key(7, count),
		};
		// Reordering moved `$moved` and gave its old position to `$occupant`,
		// but left its only body under the old key.
		db.put_cf(cf("pduid_pdu"), old_normal_count_key(7, 30), body("$moved"))
			.unwrap();
		// `$renumbered` still has a stale row that sorts after the current one.
		for id in ["$occupant", "$renumbered"] {
			db.put_cf(cf("eventid_pdu"), id, body(id)).unwrap();
		}
		for (id, count) in
			[("$moved", -20), ("$occupant", 30), ("$renumbered", 50), ("$renumbered", 60)]
		{
			db.put_cf(cf("room_pducount_eventid"), index_key(count), id)
				.unwrap();
		}
		for (id, count) in [("$moved", -20), ("$occupant", 30), ("$renumbered", 50)] {
			db.put_cf(cf("eventid_pduid"), id, index_key(count))
				.unwrap();
		}
	}

	#[test]
	fn repeated_export_is_deterministic_and_preserves_positions() {
		for (label, schema_version, unified) in [
			("v19-legacy", 19, false),
			("v19-converted", 19, true),
			("v21-unified", 21, true),
		] {
			let root = std::env::temp_dir()
				.join(format!("mtxdb-export-positions-{label}-{}", std::process::id()));
			let _ = fs::remove_dir_all(&root);
			fs::create_dir_all(&root).unwrap();
			let rocks = root.join("rocks");
			write_position_fixture(&rocks, schema_version, unified);
			let out1 = root.join("out1");
			let out2 = root.join("out2");
			export(&rocks, &out1, Some("example.org")).unwrap();
			export(&rocks, &out2, Some("example.org")).unwrap();

			let mut first: Vec<_> = fs::read_dir(&out1)
				.unwrap()
				.map(|entry| entry.unwrap().file_name())
				.collect();
			let mut second: Vec<_> = fs::read_dir(&out2)
				.unwrap()
				.map(|entry| entry.unwrap().file_name())
				.collect();
			first.sort();
			second.sort();
			assert_eq!(first, second);
			for name in &first {
				assert_eq!(
					fs::read(out1.join(name)).unwrap(),
					fs::read(out2.join(name)).unwrap(),
					"{label} file {}",
					name.to_string_lossy(),
				);
			}

			let room_file = out1.join(format!("room-{}.jsonl", safe_name("!room:example.org")));
			let mut positions = BTreeMap::new();
			for line in fs::read_to_string(&room_file).unwrap().lines() {
				let record = Value::parse_bytes(line.as_bytes()).unwrap();
				if record.get("t").and_then(Value::as_str) != Some("event") {
					continue;
				}
				let id = record
					.get("event_id")
					.and_then(Value::as_str)
					.unwrap()
					.to_owned();
				let position = record.get("stream_ordering").and_then(|value| {
					value.as_i64().or_else(|| value.as_u64().map(|n| n as i64))
				});
				// The original body survives, and a status the source never
				// recorded stays absent rather than being exported as false.
				let text = record
					.get("pdu")
					.and_then(|pdu| pdu.get("content"))
					.and_then(|content| content.get("body"))
					.and_then(Value::as_str);
				assert_eq!(text, Some(id.as_str()), "{label}");
				for status in ["rejected", "soft_failed", "outlier"] {
					assert!(record.get(status).is_none(), "{label} {id} {status}");
				}
				positions.insert(id, position);
			}
			// Events that no index mentions are kept, but not in the timeline.
			let expected = BTreeMap::from([
				("$backfilled".to_owned(), Some(-7_i64)),
				("$displaced".to_owned(), None),
				("$moved".to_owned(), Some(-20)),
				("$normal".to_owned(), Some(42)),
				("$occupant".to_owned(), Some(30)),
				("$pduid_backfilled".to_owned(), None),
				("$pduid_normal".to_owned(), None),
				("$renumbered".to_owned(), Some(50)),
			]);
			assert_eq!(positions, expected, "{label}");

			let report = fs::read_to_string(out1.join(UNINDEXED_REPORT)).unwrap();
			let mut reported = BTreeMap::new();
			for line in report.lines() {
				let record = Value::parse_bytes(line.as_bytes()).unwrap();
				let text = |field: &str| {
					record
						.get(field)
						.and_then(Value::as_str)
						.map(ToOwned::to_owned)
				};
				assert_eq!(text("source_table").as_deref(), Some("pduid_pdu"), "{label}");
				assert_eq!(text("room_id").as_deref(), Some("!room:example.org"), "{label}");
				let values = (text("source_key").unwrap(), text("position_held_by"));
				reported.insert(text("event_id").unwrap(), values);
			}
			let expected = BTreeMap::from([
				(
					"$displaced".to_owned(),
					(hex(&old_normal_count_key(7, 42)), Some("$normal".to_owned())),
				),
				("$pduid_backfilled".to_owned(), (hex(&old_backfilled_count_key(7, -5)), None)),
				("$pduid_normal".to_owned(), (hex(&old_normal_count_key(7, 17)), None)),
			]);
			assert_eq!(reported, expected, "{label}");
			let _ = fs::remove_dir_all(&root);
		}
	}

	#[test]
	fn bodies_without_any_timeline_index_are_refused() {
		let root = std::env::temp_dir()
			.join(format!("mtxdb-export-missing-indexes-{}", std::process::id()));
		let _ = fs::remove_dir_all(&root);
		fs::create_dir_all(&root).unwrap();
		let rocks = root.join("rocks");
		let mut options = Options::default();
		options.create_if_missing(true);
		options.create_missing_column_families(true);
		let db = DB::open_cf(&options, &rocks, ["pduid_pdu"]).unwrap();
		let body = br#"{"event_id":"$a","room_id":"!room:example.org","type":"m.room.message","content":{},"prev_events":[],"auth_events":[]}"#;
		db.put_cf(db.cf_handle("pduid_pdu").unwrap(), old_normal_count_key(7, 1), body)
			.unwrap();
		drop(db);

		let out = root.join("out");
		let error = export(&rocks, &out, Some("example.org"))
			.unwrap_err()
			.to_string();
		assert!(error.contains("rebuild the timeline indexes"), "{error}");
		assert!(!out.exists());
		let _ = fs::remove_dir_all(&root);
	}
}
