//! Read-only audit of legacy RocksDB per-event state associations.
//!
//! The old server stored each event's association in
//! `shorteventid_shortstatehash` as the state **before** the event, encoded as
//! a `shortstatehash_statediff` chain. This reader resolves those chains and
//! compares them with state replayed from the event DAG, rechecking
//! authorization against the dispatched predecessor state. It only ever opens
//! the source RocksDB as a secondary instance.

use std::{
	borrow::Cow,
	collections::{BTreeMap, BTreeSet, HashMap, HashSet},
	fs::{File, OpenOptions},
	io::{BufRead, BufReader, BufWriter, Write},
	path::{Path, PathBuf},
	sync::{
		Arc, Mutex,
		atomic::{AtomicBool, AtomicUsize, Ordering},
		mpsc,
	},
	time::{Duration, Instant},
};

use rezzy::{LeanEvent, SharedState, StateResVersion};
use rust_rocksdb::{DB, IteratorMode, Options};

use crate::{SecondaryDb, mtxdb_export::verdict_events};

type AuditResult<T> = Result<T, Box<dyn std::error::Error>>;
type LoadedPdus<'a> = Vec<Option<Cow<'a, [u8]>>>;
type LegacyStateMap = HashMap<(String, String), String>;

const DEFAULT_SAMPLES: usize = 20;
const DEFAULT_PDU_CACHE_MB: usize = 0;
#[cfg(test)]
const DEFAULT_PDU_CACHE_BYTES: usize = 16 * 1024 * 1024;
const CHECKPOINT_VERSION: u64 = 1;
const MULTI_GET_BATCH: usize = 1024;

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
	const ALL: [Self; 6] = [
		Self::Verified,
		Self::Mismatched,
		Self::MissingAssociation,
		Self::UnresolvedAssociation,
		Self::Unauthorized,
		Self::Unverifiable,
	];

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

	fn from_label(label: &str) -> Option<Self> {
		Self::ALL
			.into_iter()
			.find(|category| category.label() == label)
	}

	fn is_suspect(self) -> bool { self != Self::Verified }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Sample {
	room_id: String,
	event_id: String,
	detail: String,
}

#[derive(Clone, Debug)]
struct SuspectRecord {
	category: Category,
	event_id: String,
	detail: String,
}

impl SuspectRecord {
	fn write_jsonl(&self, room_id: &str, out: &mut impl Write) -> std::io::Result<()> {
		writeln!(
			out,
			r#"{{"category":"{}","room_id":"{}","event_id":"{}","detail":"{}"}}"#,
			self.category.label(),
			json_escape(room_id),
			json_escape(&self.event_id),
			json_escape(&self.detail),
		)
	}
}

#[derive(Clone, Copy, Debug, Default)]
struct PduLoadStats {
	calls: u64,
	db_calls: u64,
	multi_get_calls: u64,
	keys: u64,
	cache_hits: u64,
	cache_misses: u64,
	primary_hits: u64,
	primary_misses: u64,
	mapping_hits: u64,
	mapped_body_hits: u64,
	outlier_hits: u64,
	misses: u64,
	bytes: u64,
}

#[derive(Clone, Debug, Default)]
struct RoomMetrics {
	pdu_load: Duration,
	pdu_parse: Duration,
	topological_sort: Duration,
	auth_check: Duration,
	fork_resolution: Duration,
	digest_rebuild: Duration,
	legacy_digest: Duration,
	replay_loop: Duration,
	report_record: Duration,
	pdu_load_calls: u64,
	pdu_load_db_calls: u64,
	pdu_load_multi_get_calls: u64,
	pdu_load_keys: u64,
	pdu_cache_hits: u64,
	pdu_cache_misses: u64,
	pdu_load_primary_hits: u64,
	pdu_load_primary_misses: u64,
	pdu_load_mapping_hits: u64,
	pdu_load_mapped_body_hits: u64,
	pdu_load_outlier_hits: u64,
	pdu_load_misses: u64,
	pdu_load_bytes: u64,
	forks_total: u64,
	forks_identical: u64,
	forks_divergent: u64,
	forks_reused_parent: u64,
	auth_context_cache_hits: u64,
	auth_context_cache_misses: u64,
	auth_context_traversals: u64,
	auth_context_events_visited: u64,
	legacy_digest_cache_hits: u64,
	legacy_digest_cache_misses: u64,
	digests_computed: u64,
	state_entries_rebuilt: u64,
	state_entries_applied: u64,
	peak_live_replay_nodes: u64,
}

impl RoomMetrics {
	fn add_pdu_stats(&mut self, stats: &PduLoadStats) {
		self.pdu_load_calls = self.pdu_load_calls.saturating_add(stats.calls);
		self.pdu_load_db_calls = self.pdu_load_db_calls.saturating_add(stats.db_calls);
		self.pdu_load_multi_get_calls = self
			.pdu_load_multi_get_calls
			.saturating_add(stats.multi_get_calls);
		self.pdu_load_keys = self.pdu_load_keys.saturating_add(stats.keys);
		self.pdu_cache_hits = self.pdu_cache_hits.saturating_add(stats.cache_hits);
		self.pdu_cache_misses = self.pdu_cache_misses.saturating_add(stats.cache_misses);
		self.pdu_load_primary_hits = self
			.pdu_load_primary_hits
			.saturating_add(stats.primary_hits);
		self.pdu_load_primary_misses = self
			.pdu_load_primary_misses
			.saturating_add(stats.primary_misses);
		self.pdu_load_mapping_hits = self
			.pdu_load_mapping_hits
			.saturating_add(stats.mapping_hits);
		self.pdu_load_mapped_body_hits = self
			.pdu_load_mapped_body_hits
			.saturating_add(stats.mapped_body_hits);
		self.pdu_load_outlier_hits = self
			.pdu_load_outlier_hits
			.saturating_add(stats.outlier_hits);
		self.pdu_load_misses = self.pdu_load_misses.saturating_add(stats.misses);
		self.pdu_load_bytes = self.pdu_load_bytes.saturating_add(stats.bytes);
	}

	fn merge(&mut self, other: &Self) {
		self.pdu_load = self.pdu_load.saturating_add(other.pdu_load);
		self.pdu_parse = self.pdu_parse.saturating_add(other.pdu_parse);
		self.topological_sort = self.topological_sort.saturating_add(other.topological_sort);
		self.auth_check = self.auth_check.saturating_add(other.auth_check);
		self.fork_resolution = self.fork_resolution.saturating_add(other.fork_resolution);
		self.digest_rebuild = self.digest_rebuild.saturating_add(other.digest_rebuild);
		self.legacy_digest = self.legacy_digest.saturating_add(other.legacy_digest);
		self.replay_loop = self.replay_loop.saturating_add(other.replay_loop);
		self.report_record = self.report_record.saturating_add(other.report_record);
		self.pdu_load_calls = self.pdu_load_calls.saturating_add(other.pdu_load_calls);
		self.pdu_load_db_calls = self
			.pdu_load_db_calls
			.saturating_add(other.pdu_load_db_calls);
		self.pdu_load_multi_get_calls = self
			.pdu_load_multi_get_calls
			.saturating_add(other.pdu_load_multi_get_calls);
		self.pdu_load_keys = self.pdu_load_keys.saturating_add(other.pdu_load_keys);
		self.pdu_cache_hits = self.pdu_cache_hits.saturating_add(other.pdu_cache_hits);
		self.pdu_cache_misses = self.pdu_cache_misses.saturating_add(other.pdu_cache_misses);
		self.pdu_load_primary_hits = self
			.pdu_load_primary_hits
			.saturating_add(other.pdu_load_primary_hits);
		self.pdu_load_primary_misses = self
			.pdu_load_primary_misses
			.saturating_add(other.pdu_load_primary_misses);
		self.pdu_load_mapping_hits = self
			.pdu_load_mapping_hits
			.saturating_add(other.pdu_load_mapping_hits);
		self.pdu_load_mapped_body_hits = self
			.pdu_load_mapped_body_hits
			.saturating_add(other.pdu_load_mapped_body_hits);
		self.pdu_load_outlier_hits = self
			.pdu_load_outlier_hits
			.saturating_add(other.pdu_load_outlier_hits);
		self.pdu_load_misses = self.pdu_load_misses.saturating_add(other.pdu_load_misses);
		self.pdu_load_bytes = self.pdu_load_bytes.saturating_add(other.pdu_load_bytes);
		self.forks_total = self.forks_total.saturating_add(other.forks_total);
		self.forks_identical = self.forks_identical.saturating_add(other.forks_identical);
		self.forks_divergent = self.forks_divergent.saturating_add(other.forks_divergent);
		self.forks_reused_parent = self
			.forks_reused_parent
			.saturating_add(other.forks_reused_parent);
		self.auth_context_cache_hits = self
			.auth_context_cache_hits
			.saturating_add(other.auth_context_cache_hits);
		self.auth_context_cache_misses = self
			.auth_context_cache_misses
			.saturating_add(other.auth_context_cache_misses);
		self.auth_context_traversals = self
			.auth_context_traversals
			.saturating_add(other.auth_context_traversals);
		self.auth_context_events_visited = self
			.auth_context_events_visited
			.saturating_add(other.auth_context_events_visited);
		self.legacy_digest_cache_hits = self
			.legacy_digest_cache_hits
			.saturating_add(other.legacy_digest_cache_hits);
		self.legacy_digest_cache_misses = self
			.legacy_digest_cache_misses
			.saturating_add(other.legacy_digest_cache_misses);
		self.digests_computed = self.digests_computed.saturating_add(other.digests_computed);
		self.state_entries_rebuilt = self
			.state_entries_rebuilt
			.saturating_add(other.state_entries_rebuilt);
		self.state_entries_applied = self
			.state_entries_applied
			.saturating_add(other.state_entries_applied);
		self.peak_live_replay_nodes = self
			.peak_live_replay_nodes
			.max(other.peak_live_replay_nodes);
	}
}

struct ForensicTrace {
	room_id: String,
	writer: Mutex<BufWriter<File>>,
}

struct StateReplayRecord {
	event_id: String,
	event_type: String,
	state_key: Option<String>,
	sender: String,
	depth: u64,
	prev_count: usize,
	allowed: bool,
	state_before: [u8; 32],
	state_after: [u8; 32],
}

struct TraceSnapshot {
	digest: [u8; 32],
	event_id: String,
	depth: u64,
	origin_server_ts: u64,
	event_type: String,
	sender: String,
	relation: &'static str,
}

impl ForensicTrace {
	fn new(room_id: &str, path: &Path) -> AuditResult<Self> {
		let file = File::create(path).map_err(|error| {
			format!("cannot create forensic trace {}: {error}", path.display())
		})?;
		Ok(Self {
			room_id: room_id.to_owned(),
			writer: Mutex::new(BufWriter::new(file)),
		})
	}

	fn matches(&self, room_id: &str) -> bool { self.room_id == room_id }

	fn write_line(&self, line: &str) -> AuditResult<()> {
		let mut writer = self
			.writer
			.lock()
			.map_err(|_| "forensic trace writer poisoned")?;
		writeln!(writer, "{line}").map_err(|error| {
			format!("cannot write forensic trace for {}: {error}", self.room_id).into()
		})
	}

	fn flush(&self) -> AuditResult<()> {
		let mut writer = self
			.writer
			.lock()
			.map_err(|_| "forensic trace writer poisoned")?;
		writer.flush().map_err(|error| {
			format!("cannot flush forensic trace for {}: {error}", self.room_id).into()
		})
	}
}

struct RoomResult {
	short_room: u64,
	stats: RoomStats,
	inventory_errors: u64,
	samples: HashMap<Category, Vec<Sample>>,
	suspects: Vec<SuspectRecord>,
	metrics: RoomMetrics,
}

impl RoomResult {
	fn new(short_room: u64, room_id: String) -> Self {
		Self {
			short_room,
			stats: RoomStats { room_id, ..Default::default() },
			inventory_errors: 0,
			samples: HashMap::new(),
			suspects: Vec::new(),
			metrics: RoomMetrics::default(),
		}
	}

	fn record(
		&mut self,
		category: Category,
		event_id: &str,
		detail: String,
		samples_limit: usize,
	) {
		let started = Instant::now();
		self.stats.total = self.stats.total.saturating_add(1);
		match category {
			| Category::Verified => {
				self.stats.verified = self.stats.verified.saturating_add(1);
			},
			| Category::Mismatched => {
				self.stats.mismatched = self.stats.mismatched.saturating_add(1);
			},
			| Category::MissingAssociation => {
				self.stats.missing_association = self.stats.missing_association.saturating_add(1);
			},
			| Category::UnresolvedAssociation => {
				self.stats.unresolved_association =
					self.stats.unresolved_association.saturating_add(1);
			},
			| Category::Unauthorized => {
				self.stats.unauthorized = self.stats.unauthorized.saturating_add(1);
			},
			| Category::Unverifiable => {
				self.stats.unverifiable = self.stats.unverifiable.saturating_add(1);
			},
		}

		let samples = self.samples.entry(category).or_default();
		if samples.len() < samples_limit {
			samples.push(Sample {
				room_id: self.stats.room_id.clone(),
				event_id: event_id.to_owned(),
				detail: detail.clone(),
			});
		}
		if category.is_suspect() {
			self.suspects.push(SuspectRecord {
				category,
				event_id: event_id.to_owned(),
				detail,
			});
		}
		self.metrics.report_record = self.metrics.report_record.saturating_add(started.elapsed());
	}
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
	snapshot_index: Duration,
	pdu_preload: Duration,
	pdu_preload_rows: u64,
	pdu_preload_matched: u64,
	pdu_preload_bytes: u64,
	pdu_preload_capped: bool,
	metrics: RoomMetrics,
}

impl Report {
	fn new(
		samples_limit: usize,
		suspects: Option<BufWriter<File>>,
		snapshot_index: Duration,
	) -> Self {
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
			snapshot_index,
			pdu_preload: Duration::ZERO,
			pdu_preload_rows: 0,
			pdu_preload_matched: 0,
			pdu_preload_bytes: 0,
			pdu_preload_capped: false,
			metrics: RoomMetrics::default(),
		}
	}

	fn merge_room(&mut self, room: RoomResult) {
		self.rooms = self.rooms.saturating_add(1);
		self.timeline_events = self.timeline_events.saturating_add(room.stats.total);
		self.inventory_errors = self.inventory_errors.saturating_add(room.inventory_errors);
		self.verified = self.verified.saturating_add(room.stats.verified);
		self.mismatched = self.mismatched.saturating_add(room.stats.mismatched);
		self.missing_association = self
			.missing_association
			.saturating_add(room.stats.missing_association);
		self.unresolved_association = self
			.unresolved_association
			.saturating_add(room.stats.unresolved_association);
		self.unauthorized = self.unauthorized.saturating_add(room.stats.unauthorized);
		self.unverifiable = self.unverifiable.saturating_add(room.stats.unverifiable);
		if room.stats.cycle {
			self.cycle_rooms = self.cycle_rooms.saturating_add(1);
		}

		for category in Category::ALL {
			if let Some(samples) = room.samples.get(&category) {
				let target = self.samples.entry(category).or_default();
				for sample in samples {
					if target.len() >= self.samples_limit {
						break;
					}
					target.push(sample.clone());
				}
			}
		}

		let mut suspects_error = None;
		if let Some(out) = &mut self.suspects {
			for suspect in &room.suspects {
				if let Err(error) = suspect.write_jsonl(&room.stats.room_id, out) {
					suspects_error = Some(format!("cannot write suspect output: {error}"));
					break;
				}
			}
		}
		if let Some(error) = suspects_error
			&& self.suspects_error.is_none()
		{
			self.suspects_error = Some(error);
		}

		self.metrics.merge(&room.metrics);
		self.room_rows.push(room.stats);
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

		let metrics = &self.metrics;
		println!("  profiling:");
		println!("    snapshot_index_ms: {:.3}", self.snapshot_index.as_secs_f64() * 1_000.0);
		println!("    pdu_preload_ms: {:.3}", self.pdu_preload.as_secs_f64() * 1_000.0);
		println!("    pdu_preload_rows: {}", self.pdu_preload_rows);
		println!("    pdu_preload_matched: {}", self.pdu_preload_matched);
		println!("    pdu_preload_bytes: {}", self.pdu_preload_bytes);
		println!("    pdu_preload_capped: {}", self.pdu_preload_capped);
		println!("    pdu_load_ms: {:.3}", metrics.pdu_load.as_secs_f64() * 1_000.0);
		println!("    pdu_load_calls: {}", metrics.pdu_load_calls);
		println!("    pdu_load_db_calls: {}", metrics.pdu_load_db_calls);
		println!("    pdu_load_multi_get_calls: {}", metrics.pdu_load_multi_get_calls);
		println!("    pdu_load_keys: {}", metrics.pdu_load_keys);
		println!("    pdu_cache_hits: {}", metrics.pdu_cache_hits);
		println!("    pdu_cache_misses: {}", metrics.pdu_cache_misses);
		println!("    pdu_load_primary_hits: {}", metrics.pdu_load_primary_hits);
		println!("    pdu_load_primary_misses: {}", metrics.pdu_load_primary_misses);
		println!("    pdu_load_mapping_hits: {}", metrics.pdu_load_mapping_hits);
		println!("    pdu_load_mapped_body_hits: {}", metrics.pdu_load_mapped_body_hits);
		println!("    pdu_load_outlier_hits: {}", metrics.pdu_load_outlier_hits);
		println!("    pdu_load_misses: {}", metrics.pdu_load_misses);
		println!("    pdu_load_bytes: {}", metrics.pdu_load_bytes);
		println!("    pdu_parse_ms: {:.3}", metrics.pdu_parse.as_secs_f64() * 1_000.0);
		println!(
			"    topological_sort_ms: {:.3}",
			metrics.topological_sort.as_secs_f64() * 1_000.0
		);
		println!("    auth_check_ms: {:.3}", metrics.auth_check.as_secs_f64() * 1_000.0);
		println!(
			"    fork_resolution_ms: {:.3}",
			metrics.fork_resolution.as_secs_f64() * 1_000.0
		);
		println!("    digest_rebuild_ms: {:.3}", metrics.digest_rebuild.as_secs_f64() * 1_000.0);
		println!("    legacy_digest_ms: {:.3}", metrics.legacy_digest.as_secs_f64() * 1_000.0);
		println!("    replay_loop_ms: {:.3}", metrics.replay_loop.as_secs_f64() * 1_000.0);
		println!("    report_record_ms: {:.3}", metrics.report_record.as_secs_f64() * 1_000.0);
		println!("    events_total: {}", self.timeline_events);
		println!("    forks_total: {}", metrics.forks_total);
		println!("    forks_identical: {}", metrics.forks_identical);
		println!("    forks_divergent: {}", metrics.forks_divergent);
		println!("    forks_reused_parent: {}", metrics.forks_reused_parent);
		println!("    auth_context_cache_hits: {}", metrics.auth_context_cache_hits);
		println!("    auth_context_cache_misses: {}", metrics.auth_context_cache_misses);
		println!("    auth_context_traversals: {}", metrics.auth_context_traversals);
		println!("    auth_context_events_visited: {}", metrics.auth_context_events_visited);
		println!("    legacy_digest_cache_hits: {}", metrics.legacy_digest_cache_hits);
		println!("    legacy_digest_cache_misses: {}", metrics.legacy_digest_cache_misses);
		println!("    digests_computed: {}", metrics.digests_computed);
		println!("    state_entries_rebuilt: {}", metrics.state_entries_rebuilt);
		println!("    state_entries_applied: {}", metrics.state_entries_applied);
		println!("    peak_live_replay_nodes: {}", metrics.peak_live_replay_nodes);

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

#[derive(Clone, Debug, Default, PartialEq, Eq)]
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

fn scan_cf(db: &DB, name: &str, mut each: impl FnMut(&[u8], &[u8])) -> AuditResult<()> {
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

fn batch_get_cf(
	db: &DB,
	cf_name: &str,
	keys: &[&[u8]],
) -> AuditResult<(Vec<Option<Vec<u8>>>, u64)> {
	let Some(cf) = db.cf_handle(cf_name) else {
		return Ok((vec![None; keys.len()], 0));
	};
	let mut out = Vec::with_capacity(keys.len());
	let mut calls = 0_u64;
	for chunk in keys.chunks(MULTI_GET_BATCH) {
		let rows = db.multi_get_cf(chunk.iter().map(|key| (cf, *key)));
		calls = calls.saturating_add(1);
		for row in rows {
			out.push(row?);
		}
	}
	Ok((out, calls))
}

fn load_raw_pdus_from_db(
	db: &DB,
	event_ids: &[String],
) -> AuditResult<(Vec<Option<Vec<u8>>>, PduLoadStats)> {
	let mut stats = PduLoadStats::default();
	let mut raw = vec![None; event_ids.len()];
	if event_ids.is_empty() {
		return Ok((raw, stats));
	}
	stats.calls = stats.calls.saturating_add(1);
	stats.keys = stats
		.keys
		.saturating_add(u64::try_from(event_ids.len()).unwrap_or(u64::MAX));
	let keys: Vec<&[u8]> = event_ids.iter().map(|id| id.as_bytes()).collect();
	let (primary, primary_calls) = batch_get_cf(db, "eventid_pdu", &keys)?;
	stats.multi_get_calls = stats.multi_get_calls.saturating_add(primary_calls);
	for (index, value) in primary.into_iter().enumerate() {
		if value.is_some() {
			stats.primary_hits = stats.primary_hits.saturating_add(1);
		} else {
			stats.primary_misses = stats.primary_misses.saturating_add(1);
		}
		raw[index] = value;
	}

	let remaining: Vec<usize> = raw
		.iter()
		.enumerate()
		.filter_map(|(index, value)| value.is_none().then_some(index))
		.collect();
	if !remaining.is_empty() {
		let id_keys: Vec<&[u8]> = remaining
			.iter()
			.map(|&index| event_ids[index].as_bytes())
			.collect();
		let (pdu_ids, mapping_calls) = batch_get_cf(db, "eventid_pduid", &id_keys)?;
		stats.multi_get_calls = stats.multi_get_calls.saturating_add(mapping_calls);
		let mut mapped_indices = Vec::new();
		let mut pdu_keys = Vec::new();
		for (position, &index) in remaining.iter().enumerate() {
			if let Some(pdu_id) = &pdu_ids[position] {
				stats.mapping_hits = stats.mapping_hits.saturating_add(1);
				mapped_indices.push(index);
				pdu_keys.push(pdu_id.as_slice());
			}
		}
		if !pdu_keys.is_empty() {
			let (bodies, body_calls) = batch_get_cf(db, "pduid_pdu", &pdu_keys)?;
			stats.multi_get_calls = stats.multi_get_calls.saturating_add(body_calls);
			for (position, body) in bodies.into_iter().enumerate() {
				if body.is_some() {
					stats.mapped_body_hits = stats.mapped_body_hits.saturating_add(1);
				}
				raw[mapped_indices[position]] = body;
			}
		}

		let still_missing: Vec<usize> = raw
			.iter()
			.enumerate()
			.filter_map(|(index, value)| value.is_none().then_some(index))
			.collect();
		if !still_missing.is_empty() {
			let outlier_keys: Vec<&[u8]> = still_missing
				.iter()
				.map(|&index| event_ids[index].as_bytes())
				.collect();
			let (outliers, outlier_calls) =
				batch_get_cf(db, "eventid_outlierpdu", &outlier_keys)?;
			stats.multi_get_calls = stats.multi_get_calls.saturating_add(outlier_calls);
			for (position, value) in outliers.into_iter().enumerate() {
				if value.is_some() {
					stats.outlier_hits = stats.outlier_hits.saturating_add(1);
				}
				raw[still_missing[position]] = value;
			}
		}
	}
	for value in &raw {
		match value {
			| Some(bytes) =>
				stats.bytes = stats
					.bytes
					.saturating_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX)),
			| None => stats.misses = stats.misses.saturating_add(1),
		}
	}
	Ok((raw, stats))
}

fn load_raw_pdus_with_stats<'c, 'k>(
	db: &DB,
	event_ids: &[String],
	cache: &'c HashMap<&'k str, Vec<u8>>,
) -> AuditResult<(LoadedPdus<'c>, PduLoadStats)> {
	let mut stats = PduLoadStats::default();
	let mut raw: LoadedPdus<'c> = std::iter::repeat_with(|| None)
		.take(event_ids.len())
		.collect();
	if event_ids.is_empty() {
		return Ok((raw, stats));
	}
	stats.calls = stats.calls.saturating_add(1);
	stats.keys = stats
		.keys
		.saturating_add(u64::try_from(event_ids.len()).unwrap_or(u64::MAX));

	let mut missing_indices = Vec::new();
	let mut missing_ids = Vec::new();
	for (index, event_id) in event_ids.iter().enumerate() {
		if let Some(bytes) = cache.get(event_id.as_str()) {
			raw[index] = Some(Cow::Borrowed(bytes.as_slice()));
			stats.cache_hits = stats.cache_hits.saturating_add(1);
		} else {
			stats.cache_misses = stats.cache_misses.saturating_add(1);
			missing_indices.push(index);
			missing_ids.push(event_id.clone());
		}
	}
	if !missing_ids.is_empty() {
		let (loaded, db_stats) = load_raw_pdus_from_db(db, &missing_ids)?;
		stats.db_calls = stats.db_calls.saturating_add(db_stats.calls);
		stats.multi_get_calls = stats
			.multi_get_calls
			.saturating_add(db_stats.multi_get_calls);
		stats.primary_hits = stats.primary_hits.saturating_add(db_stats.primary_hits);
		stats.primary_misses = stats.primary_misses.saturating_add(db_stats.primary_misses);
		stats.mapping_hits = stats.mapping_hits.saturating_add(db_stats.mapping_hits);
		stats.mapped_body_hits = stats
			.mapped_body_hits
			.saturating_add(db_stats.mapped_body_hits);
		stats.outlier_hits = stats.outlier_hits.saturating_add(db_stats.outlier_hits);
		for (position, value) in loaded.into_iter().enumerate() {
			raw[missing_indices[position]] = value.map(Cow::Owned);
		}
	}
	for value in &raw {
		match value {
			| Some(bytes) =>
				stats.bytes = stats
					.bytes
					.saturating_add(u64::try_from(bytes.len()).unwrap_or(u64::MAX)),
			| None => stats.misses = stats.misses.saturating_add(1),
		}
	}
	Ok((raw, stats))
}

#[cfg(test)]
fn load_raw_pdus(db: &DB, event_ids: &[String]) -> AuditResult<Vec<Option<Vec<u8>>>> {
	let cache: HashMap<&str, Vec<u8>> = HashMap::new();
	let loaded = load_raw_pdus_with_stats(db, event_ids, &cache)?.0;
	Ok(loaded
		.into_iter()
		.map(|value| value.map(Cow::into_owned))
		.collect())
}

#[derive(Default)]
struct PduPreloadStats {
	rows: u64,
	matched: u64,
	bytes: u64,
	capped: bool,
}

fn preload_pdus<'a>(
	db: &DB,
	maps: &'a SnapshotMaps,
	short_rooms: &[u64],
	max_bytes: usize,
) -> AuditResult<(HashMap<&'a str, Vec<u8>>, PduPreloadStats)> {
	let mut cache = HashMap::new();
	let mut stats = PduPreloadStats::default();
	if max_bytes == 0 || short_rooms.is_empty() {
		return Ok((cache, stats));
	}
	let mut needed: HashSet<&str> = HashSet::new();
	for short_room in short_rooms {
		if let Some(ids) = maps.timeline.get(short_room) {
			for event_id in ids {
				needed.insert(event_id.as_str());
			}
		}
	}
	if needed.is_empty() {
		return Ok((cache, stats));
	}
	let needed_total = u64::try_from(needed.len()).unwrap_or(u64::MAX);
	let Some(cf) = db.cf_handle("eventid_pdu") else {
		return Ok((cache, stats));
	};
	let mut cached_bytes = 0_usize;
	for row in db.iterator_cf(cf, IteratorMode::Start) {
		let (key, value) = row?;
		stats.rows = stats.rows.saturating_add(1);
		let Ok(event_id) = std::str::from_utf8(&key) else {
			continue;
		};
		let Some(&needed_id) = needed.get(event_id) else {
			continue;
		};
		let len = value.len();
		if cached_bytes.saturating_add(len) > max_bytes {
			stats.capped = true;
			break;
		}
		cached_bytes = cached_bytes.saturating_add(len);
		stats.matched = stats.matched.saturating_add(1);
		stats.bytes = stats
			.bytes
			.saturating_add(u64::try_from(len).unwrap_or(u64::MAX));
		cache.insert(needed_id, value.into_vec());
		if stats.matched == needed_total {
			break;
		}
	}
	Ok((cache, stats))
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

fn parse_lean_event(
	raw: &[u8],
	event_id: &str,
	room_id: &str,
) -> Result<LeanEvent<String>, String> {
	let value = rezzy::JsonValue::parse_bytes(raw).map_err(|error| error.to_string())?;
	if let Some(stored) = value.get("event_id").and_then(|id| id.as_str())
		&& stored != event_id
	{
		return Err(format!("stored event id {stored} differs from timeline key {event_id}"));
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
	let content = value.get("content").cloned().ok_or("missing content")?;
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
		.and_then(|value| {
			value
				.as_u64()
				.or_else(|| value.as_i64().and_then(|n| u64::try_from(n).ok()))
		})
		.unwrap_or(0);
	let origin_server_ts = value
		.get("origin_server_ts")
		.and_then(|value| {
			value
				.as_u64()
				.or_else(|| value.as_i64().and_then(|n| u64::try_from(n).ok()))
		})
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
	state_map_cache: HashMap<u64, Arc<LegacyStateMap>>,
	digest_cache_hits: u64,
	digest_cache_misses: u64,
	digests_computed: u64,
}

impl<'a> LegacyStateResolver<'a> {
	fn new(db: &'a DB, maps: &'a SnapshotMaps) -> Self {
		Self {
			db,
			short_to_event: &maps.short_to_event,
			short_state_key: &maps.short_state_key,
			diff_cache: HashMap::new(),
			digest_cache: HashMap::new(),
			state_map_cache: HashMap::new(),
			digest_cache_hits: 0,
			digest_cache_misses: 0,
			digests_computed: 0,
		}
	}

	fn resolve_state_map(&mut self, start: u64) -> Result<Arc<LegacyStateMap>, String> {
		if let Some(cached) = self.state_map_cache.get(&start) {
			return Ok(Arc::clone(cached));
		}
		let mut stack: Vec<(u64, Arc<LegacyDiff>)> = Vec::new();
		let mut visiting = HashSet::new();
		let mut current = Some(start);
		let mut base: Option<Arc<LegacyStateMap>> = None;
		while let Some(hash) = current {
			if let Some(cached) = self.state_map_cache.get(&hash) {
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
		let mut current_map = base.unwrap_or_else(|| Arc::new(HashMap::new()));
		while let Some((hash, diff)) = stack.pop() {
			let mut map = (*current_map).clone();
			for entry in &diff.removed {
				let (event_type, state_key, event_id) = self.decode_entry(entry)?;
				let key = (event_type, state_key);
				if map.get(&key).is_some_and(|value| value == &event_id) {
					map.remove(&key);
				}
			}
			for entry in &diff.added {
				let (event_type, state_key, event_id) = self.decode_entry(entry)?;
				map.insert((event_type, state_key), event_id);
			}
			let next = Arc::new(map);
			self.state_map_cache.insert(hash, Arc::clone(&next));
			current_map = next;
		}
		Ok(current_map)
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
			self.digest_cache_hits = self.digest_cache_hits.saturating_add(1);
			return Ok(cached.digest);
		}
		self.digest_cache_misses = self.digest_cache_misses.saturating_add(1);
		let mut stack: Vec<(u64, Arc<LegacyDiff>)> = Vec::new();
		let mut visiting = HashSet::new();
		let mut current = Some(start);
		let mut base: Option<Arc<LegacyDigest>> = None;
		while let Some(hash) = current {
			if let Some(cached) = self.digest_cache.get(&hash) {
				self.digest_cache_hits = self.digest_cache_hits.saturating_add(1);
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
			let mut lattice = current_digest.lattice;
			for entry in &diff.removed {
				let (event_type, state_key, event_id) = self.decode_entry(entry)?;
				lattice.remove(&event_type, &state_key, &event_id);
			}
			for entry in &diff.added {
				let (event_type, state_key, event_id) = self.decode_entry(entry)?;
				lattice.insert(&event_type, &state_key, &event_id);
			}
			let digest = lattice.digest();
			self.digests_computed = self.digests_computed.saturating_add(1);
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
			(rezzy::EventType::from(event_type.to_owned()), state_key.to_owned()),
			event_id.to_owned(),
		);
		let mut lattice = *self.lattice;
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
			AuthOutcome::Unverifiable,
		| Err(_) => AuthOutcome::Denied,
	}
}

#[derive(Default)]
struct AuthContextCache {
	complete: HashMap<String, bool>,
	hits: u64,
	misses: u64,
	traversals: u64,
	events_visited: u64,
}

impl AuthContextCache {
	fn states_complete(
		&mut self,
		states: &[SharedState<String>],
		events: &HashMap<String, LeanEvent<String>>,
	) -> bool {
		states
			.iter()
			.all(|state| self.state_complete(state, events))
	}

	fn state_complete(
		&mut self,
		state: &SharedState<String>,
		events: &HashMap<String, LeanEvent<String>>,
	) -> bool {
		for event_id in state.values() {
			if !self.event_complete(event_id, events) {
				return false;
			}
		}
		true
	}

	fn event_complete(
		&mut self,
		root: &str,
		events: &HashMap<String, LeanEvent<String>>,
	) -> bool {
		let cached = self.complete.get(root).copied();
		if let Some(complete) = cached {
			self.hits = self.hits.saturating_add(1);
			return complete;
		}
		self.misses = self.misses.saturating_add(1);
		self.traversals = self.traversals.saturating_add(1);
		let mut seen: HashSet<&str> = HashSet::new();
		let mut stack: Vec<&str> = vec![root];
		let mut complete = true;
		while let Some(event_id) = stack.pop() {
			let cached = self.complete.get(event_id).copied();
			if let Some(cached) = cached {
				self.hits = self.hits.saturating_add(1);
				if !cached {
					complete = false;
					break;
				}
				continue;
			}
			if !seen.insert(event_id) {
				continue;
			}
			self.events_visited = self.events_visited.saturating_add(1);
			let Some(event) = events.get(event_id) else {
				complete = false;
				break;
			};
			if event.rejected {
				complete = false;
				break;
			}
			for auth in &event.auth_events {
				let auth_id = auth.as_str();
				let cached = self.complete.get(auth_id).copied();
				if let Some(cached) = cached {
					self.hits = self.hits.saturating_add(1);
					if !cached {
						complete = false;
						break;
					}
				} else if !seen.contains(auth_id) {
					stack.push(auth_id);
				}
			}
			if !complete {
				break;
			}
		}
		if complete {
			for event_id in &seen {
				self.complete.insert((*event_id).to_owned(), true);
			}
		} else {
			self.complete.insert(root.to_owned(), false);
		}
		complete
	}
}

fn resolve_fork(
	states: &[SharedState<String>],
	events: &HashMap<String, LeanEvent<String>>,
	version: StateResVersion,
	is_msc3389: bool,
	auth_context: &mut AuthContextCache,
) -> Result<SharedState<String>, String> {
	if states.iter().all(|state| state == &states[0]) {
		return Ok(states[0].clone());
	}
	if states.len() == 1 {
		return Ok(states[0].clone());
	}
	if !auth_context.states_complete(states, events) {
		return Err("missing auth event context for fork resolution".to_owned());
	}
	let resolved = if is_msc3389 {
		rezzy::resolve_state_maps_with(rezzy::unstable::msc3389::Msc3389, states, events, version)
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
		let event = ids.get(idx).and_then(|id| events.get(id));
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
	pdu_cache: &HashMap<&str, Vec<u8>>,
	short_room: u64,
	samples_limit: usize,
	trace: Option<&ForensicTrace>,
	state_output: Option<&Path>,
) -> AuditResult<RoomResult> {
	let room_id = maps
		.short_room_to_room
		.get(&short_room)
		.cloned()
		.unwrap_or_else(|| format!("!unknown-{short_room:016x}"));
	let trace = trace.filter(|trace| trace.matches(&room_id));
	let mut result = RoomResult::new(short_room, room_id.clone());
	let mut state_records: Option<Vec<StateReplayRecord>> = state_output
		.map(|_| Vec::with_capacity(maps.timeline.get(&short_room).map_or(0, HashSet::len)));
	let timeline_ids: Vec<String> = maps
		.timeline
		.get(&short_room)
		.map(|ids| ids.iter().cloned().collect())
		.unwrap_or_default();
	if timeline_ids.is_empty() {
		return Ok(result);
	}
	let mut timeline_ids = timeline_ids;
	timeline_ids.sort();
	let mut timeline_set: HashSet<String> = HashSet::with_capacity(timeline_ids.len());
	for event_id in &timeline_ids {
		timeline_set.insert(event_id.clone());
	}

	let load_start = Instant::now();
	let (raw_pdus, load_stats) = load_raw_pdus_with_stats(db, &timeline_ids, pdu_cache)?;
	result.metrics.pdu_load = result.metrics.pdu_load.saturating_add(load_start.elapsed());
	result.metrics.add_pdu_stats(&load_stats);
	let mut events: HashMap<String, LeanEvent<String>> =
		HashMap::with_capacity(timeline_ids.len());
	let mut unreadable: HashMap<String, String> = HashMap::new();
	let parse_start = Instant::now();
	for (event_id, raw) in timeline_ids.iter().zip(raw_pdus) {
		match raw {
			| Some(raw) => match parse_lean_event(raw.as_ref(), event_id, &room_id) {
				| Ok(mut event) => {
					event.rejected = maps.rejected.contains(event_id);
					events.insert(event_id.clone(), event);
				},
				| Err(error) => {
					result.inventory_errors = result.inventory_errors.saturating_add(1);
					unreadable.insert(event_id.clone(), error);
					events.insert(event_id.clone(), placeholder_event(event_id, &room_id));
				},
			},
			| None => {
				result.inventory_errors = result.inventory_errors.saturating_add(1);
				unreadable.insert(event_id.clone(), "missing PDU body".to_owned());
				events.insert(event_id.clone(), placeholder_event(event_id, &room_id));
			},
		}
	}
	result.metrics.pdu_parse = result
		.metrics
		.pdu_parse
		.saturating_add(parse_start.elapsed());

	// Expand the auth-event closure so state resolution has the context it
	// requires. Failures stay absent and make affected merges unverifiable.
	let mut checked_extra = HashSet::new();
	let mut queue: Vec<String> = events
		.values()
		.flat_map(|event| event.auth_events.iter().cloned())
		.collect();
	while !queue.is_empty() {
		let mut wave = Vec::new();
		for event_id in queue.drain(..) {
			if events.contains_key(&event_id) || !checked_extra.insert(event_id.clone()) {
				continue;
			}
			wave.push(event_id);
		}
		if wave.is_empty() {
			break;
		}
		let load_start = Instant::now();
		let (raw_pdus, load_stats) = load_raw_pdus_with_stats(db, &wave, pdu_cache)?;
		result.metrics.pdu_load = result.metrics.pdu_load.saturating_add(load_start.elapsed());
		result.metrics.add_pdu_stats(&load_stats);
		let parse_start = Instant::now();
		for (event_id, raw) in wave.into_iter().zip(raw_pdus) {
			let Some(raw) = raw else { continue };
			if let Ok(mut event) = parse_lean_event(raw.as_ref(), &event_id, &room_id) {
				event.rejected = maps.rejected.contains(&event_id);
				for auth in &event.auth_events {
					queue.push(auth.clone());
				}
				events.insert(event_id, event);
			}
		}
		result.metrics.pdu_parse = result
			.metrics
			.pdu_parse
			.saturating_add(parse_start.elapsed());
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

	let Some(state_res_version) = state_res_version else {
		result.inventory_errors = result.inventory_errors.saturating_add(1);
		for event_id in &timeline_ids {
			result.record(
				Category::Unverifiable,
				event_id,
				format!("unsupported room version {version_string}"),
				samples_limit,
			);
		}
		return Ok(result);
	};

	let sort_start = Instant::now();
	let (order, cycle) = topological_order(&events, &timeline_set);
	result.metrics.topological_sort = result
		.metrics
		.topological_sort
		.saturating_add(sort_start.elapsed());
	if cycle {
		result.stats.cycle = true;
	}

	let mut remaining_consumers: HashMap<&str, usize> = HashMap::new();
	if !cycle {
		remaining_consumers.reserve(timeline_set.len());
		for event_id in &timeline_set {
			remaining_consumers.insert(event_id.as_str(), 0);
		}
		for event_id in &timeline_set {
			if let Some(event) = events.get(event_id) {
				for parent in &event.prev_events {
					if let Some(count) = remaining_consumers.get_mut(parent.as_str()) {
						*count = count.saturating_add(1);
					}
				}
			}
		}
	}

	let mut resolver = LegacyStateResolver::new(db, maps);
	let mut auth_context = AuthContextCache::default();
	let mut state_after: HashMap<String, ReplayNode> = HashMap::with_capacity(timeline_ids.len());
	let mut tainted: HashMap<String, bool> = HashMap::with_capacity(timeline_ids.len());

	let mut trace_error: Option<String> = None;
	let mut trace_seen_mismatch = false;
	let mut trace_verified_before = 0_u64;
	let mut trace_verified_descendants_after_mismatch = 0_u64;
	let mut trace_mismatches = 0_u64;
	let mut trace_first_mismatch: Option<String> = None;
	let mut trace_ancestry: HashMap<String, bool> = HashMap::new();
	let mut trace_snapshots: Vec<TraceSnapshot> = Vec::new();
	let mut trace_mismatch_legacy: BTreeMap<[u8; 32], Vec<(String, u64)>> = BTreeMap::new();

	let replay_started = Instant::now();
	let state_tips = state_output.map(|_| {
		let mut has_child: HashSet<&str> = HashSet::new();
		for event in events.values() {
			for parent in &event.prev_events {
				if timeline_set.contains(parent) {
					has_child.insert(parent.as_str());
				}
			}
		}
		order
			.iter()
			.filter(|event_id| !has_child.contains(event_id.as_str()))
			.cloned()
			.collect::<Vec<String>>()
	});
	for event_id in order {
		let Some(event) = events.get(&event_id) else {
			continue;
		};
		let trace_descends_from_mismatch = trace.is_some()
			&& event.prev_events.iter().any(|parent| {
				trace_ancestry
					.get(parent.as_str())
					.copied()
					.unwrap_or(false)
			});
		let mut trace_event_mismatch = false;
		let mut trace_event_verified = false;
		{
			let mut process = || {
				if let Some(reason) = unreadable.get(&event_id) {
					let node = ReplayNode::empty();
					state_after.insert(event_id.clone(), node);
					tainted.insert(event_id.clone(), true);
					result.record(
						Category::Unverifiable,
						&event_id,
						format!("unreadable event: {reason}"),
						samples_limit,
					);
					return;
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
					let parent_nodes: Vec<ReplayNode> = event
						.prev_events
						.iter()
						.filter_map(|parent| state_after.get(parent).cloned())
						.collect();
					let states: Vec<SharedState<String>> =
						parent_nodes.iter().map(|node| node.state.clone()).collect();
					result.metrics.forks_total = result.metrics.forks_total.saturating_add(1);
					if states.is_empty() {
						ReplayNode::empty()
					} else if states.iter().all(|state| state == &states[0]) {
						result.metrics.forks_identical =
							result.metrics.forks_identical.saturating_add(1);
						result.metrics.forks_reused_parent =
							result.metrics.forks_reused_parent.saturating_add(1);
						parent_nodes[0].clone()
					} else {
						result.metrics.forks_divergent =
							result.metrics.forks_divergent.saturating_add(1);
						let start = Instant::now();
						let resolved = resolve_fork(
							&states,
							&events,
							state_res_version,
							is_msc3389,
							&mut auth_context,
						);
						result.metrics.fork_resolution = result
							.metrics
							.fork_resolution
							.saturating_add(start.elapsed());
						match resolved {
							| Ok(resolved) => {
								if let Some(parent) =
									parent_nodes.iter().find(|node| node.state == resolved)
								{
									result.metrics.forks_reused_parent =
										result.metrics.forks_reused_parent.saturating_add(1);
									parent.clone()
								} else {
									let entries =
										u64::try_from(resolved.len()).unwrap_or(u64::MAX);
									let start = Instant::now();
									let node = ReplayNode::from_state(resolved);
									result.metrics.digest_rebuild = result
										.metrics
										.digest_rebuild
										.saturating_add(start.elapsed());
									result.metrics.state_entries_rebuilt = result
										.metrics
										.state_entries_rebuilt
										.saturating_add(entries);
									result.metrics.digests_computed =
										result.metrics.digests_computed.saturating_add(1);
									node
								}
							},
							| Err(error) => {
								state_after.insert(event_id.clone(), ReplayNode::empty());
								tainted.insert(event_id.clone(), true);
								result.record(
									Category::Unverifiable,
									&event_id,
									format!("fork replay failed: {error}"),
									samples_limit,
								);
								return;
							},
						}
					}
				};

				let soft_failed = maps.soft_failed.contains(&event_id);
				let auth_result = if missing_parent {
					None
				} else if maps.rejected.contains(&event_id) {
					Some(AuthOutcome::Denied)
				} else {
					let start = Instant::now();
					let outcome = auth_check(
						event,
						&node_before.state,
						&events,
						state_res_version,
						is_msc3389,
					);
					result.metrics.auth_check =
						result.metrics.auth_check.saturating_add(start.elapsed());
					if soft_failed && !matches!(outcome, AuthOutcome::Denied) {
						Some(AuthOutcome::Unverifiable)
					} else {
						Some(outcome)
					}
				};
				let allowed = matches!(auth_result, Some(AuthOutcome::Allowed));
				let node_after = if allowed {
					if let Some(state_key) = &event.state_key {
						let node = node_before.apply(&event_id, &event.event_type, state_key);
						result.metrics.state_entries_applied =
							result.metrics.state_entries_applied.saturating_add(1);
						result.metrics.digests_computed =
							result.metrics.digests_computed.saturating_add(1);
						node
					} else {
						node_before.clone()
					}
				} else {
					node_before.clone()
				};
				let state_before_digest = node_before.digest;
				let state_after_digest = node_after.digest;
				if let Some(records) = state_records.as_mut() {
					records.push(StateReplayRecord {
						event_id: event_id.clone(),
						event_type: event.event_type.clone(),
						state_key: event.state_key.clone(),
						sender: event.sender.clone(),
						depth: event.depth,
						prev_count: event.prev_events.len(),
						allowed,
						state_before: state_before_digest,
						state_after: state_after_digest,
					});
				}
				state_after.insert(event_id.clone(), node_after);
				if trace.is_some() {
					for (digest, relation) in
						[(state_before_digest, "before"), (state_after_digest, "after")]
					{
						trace_snapshots.push(TraceSnapshot {
							digest,
							event_id: event_id.clone(),
							depth: event.depth,
							origin_server_ts: event.origin_server_ts,
							event_type: event.event_type.clone(),
							sender: event.sender.clone(),
							relation,
						});
					}
				}

				let event_tainted = missing_parent || prev_tainted || !allowed;
				tainted.insert(event_id.clone(), event_tainted);

				if missing_parent {
					result.record(
						Category::Unverifiable,
						&event_id,
						"missing predecessor".to_owned(),
						samples_limit,
					);
					return;
				}
				if prev_tainted {
					result.record(
						Category::Unverifiable,
						&event_id,
						"unverifiable predecessor".to_owned(),
						samples_limit,
					);
					return;
				}
				match auth_result {
					| Some(AuthOutcome::Denied) => {
						result.record(
							Category::Unauthorized,
							&event_id,
							"event authorization failed".to_owned(),
							samples_limit,
						);
						return;
					},
					| Some(AuthOutcome::Unverifiable) | None => {
						let detail = if soft_failed {
							"soft-failed event excluded from authorized history".to_owned()
						} else {
							"event authorization could not be verified".to_owned()
						};
						result.record(Category::Unverifiable, &event_id, detail, samples_limit);
						return;
					},
					| Some(AuthOutcome::Allowed) => {},
				}

				let Some(&short_event) = maps.event_to_short.get(&event_id) else {
					result.record(
						Category::MissingAssociation,
						&event_id,
						"no short event id".to_owned(),
						samples_limit,
					);
					return;
				};
				let Some(&state_hash) = maps.short_event_statehash.get(&short_event) else {
					result.record(
						Category::MissingAssociation,
						&event_id,
						"no stored legacy association".to_owned(),
						samples_limit,
					);
					return;
				};
				let start = Instant::now();
				let resolved = resolver.resolve_digest(state_hash);
				result.metrics.legacy_digest =
					result.metrics.legacy_digest.saturating_add(start.elapsed());
				match resolved {
					| Ok(legacy_digest) if legacy_digest == state_before_digest => {
						if trace.is_some() {
							trace_event_verified = true;
						}
						result.record(
							Category::Verified,
							&event_id,
							String::new(),
							samples_limit,
						);
					},
					| Ok(legacy_digest) => {
						if trace.is_some() {
							trace_event_mismatch = true;
							trace_seen_mismatch = true;
							trace_mismatches = trace_mismatches.saturating_add(1);
							if trace_first_mismatch.is_none() {
								trace_first_mismatch = Some(event_id.clone());
							}
							trace_mismatch_legacy
								.entry(legacy_digest)
								.or_default()
								.push((event_id.clone(), event.depth));
							let replay_after_digest = state_after
								.get(&event_id)
								.map(|node| node.digest)
								.unwrap_or([0_u8; 32]);
							let detailed = trace_mismatches <= 5;
							let (legacy_map, legacy_map_error) = if detailed {
								match resolver.resolve_state_map(state_hash) {
									| Ok(map) => (Some(map), None),
									| Err(error) => (None, Some(error)),
								}
							} else {
								(None, None)
							};
							let (legacy_only, replay_only, changed, diffs) = if let Some(map) =
								&legacy_map
							{
								let mut diffs = Vec::new();
								let mut legacy_only = 0_u64;
								let mut replay_only = 0_u64;
								let mut changed = 0_u64;
								for (key, legacy_id) in map.iter() {
									let replay_key =
										(rezzy::EventType::from(key.0.clone()), key.1.clone());
									match node_before.state.get(&replay_key) {
										| Some(replay_id) if replay_id == legacy_id => {},
										| Some(replay_id) => {
											changed = changed.saturating_add(1);
											diffs.push((
												key.0.clone(),
												key.1.clone(),
												Some(legacy_id.clone()),
												Some(replay_id.clone()),
											));
										},
										| None => {
											legacy_only = legacy_only.saturating_add(1);
											diffs.push((
												key.0.clone(),
												key.1.clone(),
												Some(legacy_id.clone()),
												None,
											));
										},
									}
								}
								for ((event_type, state_key), replay_id) in &node_before.state {
									let event_type = event_type.as_str().to_owned();
									let state_key = state_key.clone();
									if !map.contains_key(&(event_type.clone(), state_key.clone()))
									{
										replay_only = replay_only.saturating_add(1);
										diffs.push((
											event_type,
											state_key,
											None,
											Some(replay_id.clone()),
										));
									}
								}
								diffs.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
								(legacy_only, replay_only, changed, diffs)
							} else {
								(0, 0, 0, Vec::new())
							};
							let opt_json = |value: &Option<String>| match value {
								| Some(value) => format!("\"{}\"", json_escape(value)),
								| None => "null".to_owned(),
							};
							let state_key_json = match &event.state_key {
								| Some(key) => format!("\"{}\"", json_escape(key)),
								| None => "null".to_owned(),
							};
							let legacy_map_json = match &legacy_map_error {
								| Some(error) => format!("\"{}\"", json_escape(error)),
								| None => "null".to_owned(),
							};
							let diffs_truncated = diffs.len() > 40;
							let mut line = format!(
								r#"{{"kind":"mismatch","room_id":"{}","event_id":"{}","event_type":"{}","state_key":{},"sender":"{}","depth":{},"origin_server_ts":{},"prev_count":{},"legacy_before":"{}","replay_before":"{}","replay_after":"{}","legacy_equals_after":{},"details_included":{},"legacy_map":{},"legacy_map_error":{},"legacy_only":{},"replay_only":{},"changed":{},"diffs_truncated":{},"diffs":["#,
								json_escape(&room_id),
								json_escape(&event_id),
								json_escape(&event.event_type),
								state_key_json,
								json_escape(&event.sender),
								event.depth,
								event.origin_server_ts,
								event.prev_events.len(),
								hex(&legacy_digest),
								hex(&state_before_digest),
								hex(&replay_after_digest),
								legacy_digest == replay_after_digest,
								detailed,
								legacy_map.is_some(),
								legacy_map_json,
								legacy_only,
								replay_only,
								changed,
								diffs_truncated,
							);
							for (index, (event_type, state_key, legacy_id, replay_id)) in
								diffs.iter().take(40).enumerate()
							{
								if index > 0 {
									line.push(',');
								}
								line.push_str(&format!(
									r#"{{"event_type":"{}","state_key":"{}","legacy":{},"replay":{}}}"#,
									json_escape(event_type),
									json_escape(state_key),
									opt_json(legacy_id),
									opt_json(replay_id),
								));
							}
							line.push_str("]}");
							if trace_error.is_none()
								&& let Some(trace) = trace
								&& let Err(error) = trace.write_line(&line)
							{
								trace_error = Some(error.to_string());
							}
						}
						result.record(
							Category::Mismatched,
							&event_id,
							format!(
								"legacy_before={} replay_before={}",
								hex(&legacy_digest),
								hex(&state_before_digest)
							),
							samples_limit,
						);
					},
					| Err(error) => {
						result.record(
							Category::UnresolvedAssociation,
							&event_id,
							error,
							samples_limit,
						);
					},
				}
			};
			process();
		}
		if trace.is_some() {
			let mismatch_on_path = trace_descends_from_mismatch || trace_event_mismatch;
			trace_ancestry.insert(event_id.clone(), mismatch_on_path);
			if trace_event_verified {
				if trace_descends_from_mismatch {
					trace_verified_descendants_after_mismatch =
						trace_verified_descendants_after_mismatch.saturating_add(1);
				} else if !trace_seen_mismatch {
					trace_verified_before = trace_verified_before.saturating_add(1);
				}
			}
		}
		result.metrics.peak_live_replay_nodes = result
			.metrics
			.peak_live_replay_nodes
			.max(state_after.len() as u64);
		if !cycle {
			for parent in &event.prev_events {
				if let Some(count) = remaining_consumers.get_mut(parent.as_str()) {
					*count = count.saturating_sub(1);
					if *count == 0 {
						state_after.remove(parent);
						tainted.remove(parent);
					}
				}
			}
		}
	}
	result.metrics.replay_loop = result
		.metrics
		.replay_loop
		.saturating_add(replay_started.elapsed());

	if let Some(trace) = trace {
		for (legacy_digest, mut mismatch_events) in trace_mismatch_legacy {
			mismatch_events.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
			let mut matches: Vec<&TraceSnapshot> = trace_snapshots
				.iter()
				.filter(|snapshot| snapshot.digest == legacy_digest)
				.collect();
			matches.sort_by(|a, b| {
				a.depth
					.cmp(&b.depth)
					.then_with(|| a.event_id.cmp(&b.event_id))
					.then_with(|| a.relation.cmp(b.relation))
			});
			let mismatch_min_depth = mismatch_events.first().map_or(0, |entry| entry.1);
			let mismatch_max_depth = mismatch_events.last().map_or(0, |entry| entry.1);
			let mut line = format!(
				r#"{{"kind":"reverse_match","legacy_before":"{}","mismatch_count":{},"mismatch_min_depth":{},"mismatch_max_depth":{},"mismatch_events":["#,
				hex(&legacy_digest),
				mismatch_events.len(),
				mismatch_min_depth,
				mismatch_max_depth,
			);
			for (index, (event_id, _)) in mismatch_events.iter().take(10).enumerate() {
				if index > 0 {
					line.push(',');
				}
				line.push_str(&format!("\"{}\"", json_escape(event_id)));
			}
			line.push_str(&format!(
				r#"],"match_count":{},"matches_truncated":{},"matches":["#,
				matches.len(),
				matches.len() > 25,
			));
			for (index, snapshot) in matches.iter().take(25).enumerate() {
				if index > 0 {
					line.push(',');
				}
				line.push_str(&format!(
					r#"{{"event_id":"{}","depth":{},"origin_server_ts":{},"event_type":"{}","sender":"{}","relation":"{}"}}"#,
					json_escape(&snapshot.event_id),
					snapshot.depth,
					snapshot.origin_server_ts,
					json_escape(&snapshot.event_type),
					json_escape(&snapshot.sender),
					snapshot.relation,
				));
			}
			line.push_str("]}");
			if trace_error.is_none()
				&& let Err(error) = trace.write_line(&line)
			{
				trace_error = Some(error.to_string());
			}
		}
		let first = trace_first_mismatch
			.as_deref()
			.map(json_escape)
			.unwrap_or_default();
		let summary = format!(
			r#"{{"kind":"summary","room_id":"{}","mismatches":{},"verified_before_first_mismatch":{},"verified_descendants_after_mismatch":{},"first_mismatch":"{}"}}"#,
			json_escape(&room_id),
			trace_mismatches,
			trace_verified_before,
			trace_verified_descendants_after_mismatch,
			first,
		);
		if trace_error.is_none()
			&& let Err(error) = trace.write_line(&summary)
		{
			trace_error = Some(error.to_string());
		}
		if trace_error.is_none()
			&& let Err(error) = trace.flush()
		{
			trace_error = Some(error.to_string());
		}
	}
	if let Some(error) = trace_error {
		return Err(format!("forensic trace failed: {error}").into());
	}
	if let (Some(path), Some(records)) = (state_output, state_records) {
		let tips = state_tips.unwrap_or_default();
		let mut tip_nodes: Vec<ReplayNode> = Vec::new();
		let mut missing_tip = false;
		for tip in &tips {
			match state_after.get(tip) {
				| Some(node) => tip_nodes.push(node.clone()),
				| None => {
					missing_tip = true;
					break;
				},
			}
		}
		let final_state = if missing_tip || tip_nodes.is_empty() {
			None
		} else if tip_nodes.len() == 1 {
			Some(Ok(tip_nodes[0].digest))
		} else {
			let states: Vec<SharedState<String>> =
				tip_nodes.iter().map(|node| node.state.clone()).collect();
			Some(
				resolve_fork(&states, &events, state_res_version, is_msc3389, &mut auth_context)
					.map(|resolved| ReplayNode::from_state(resolved).digest),
			)
		};
		let mut writer = BufWriter::new(File::create(path).map_err(|error| {
			format!("cannot create state output {}: {error}", path.display())
		})?);
		for record in records {
			let state_key = match &record.state_key {
				| Some(key) => format!("\"{}\"", json_escape(key)),
				| None => "null".to_owned(),
			};
			writeln!(
				writer,
				r#"{{"event_id":"{}","event_type":"{}","state_key":{},"sender":"{}","depth":{},"prev_count":{},"allowed":{},"state_before":"{}","state_after":"{}"}}"#,
				json_escape(&record.event_id),
				json_escape(&record.event_type),
				state_key,
				json_escape(&record.sender),
				record.depth,
				record.prev_count,
				record.allowed,
				hex(&record.state_before),
				hex(&record.state_after),
			)
			.map_err(|error| {
				format!("cannot write state output {}: {error}", path.display())
			})?;
		}
		match final_state {
			| Some(Ok(digest)) => {
				let tips_json = tips
					.iter()
					.map(|tip| format!("\"{}\"", json_escape(tip)))
					.collect::<Vec<_>>()
					.join(",");
				writeln!(
					writer,
					r#"{{"kind":"final_state","event_id":null,"event_type":null,"state_key":null,"tips":[{}],"state_after":"{}"}}"#,
					tips_json,
					hex(&digest),
				)
				.map_err(|error| {
					format!("cannot write state output {}: {error}", path.display())
				})?;
			},
			| Some(Err(error)) => {
				writeln!(
					writer,
					r#"{{"kind":"final_state","event_id":null,"event_type":null,"state_key":null,"tips":[],"state_after":null,"error":"{}"}}"#,
					json_escape(&error),
				)
				.map_err(|error| {
					format!("cannot write state output {}: {error}", path.display())
				})?;
			},
			| None => {},
		}
		writer
			.flush()
			.map_err(|error| format!("cannot flush state output {}: {error}", path.display()))?;
	}

	result.metrics.auth_context_cache_hits = auth_context.hits;
	result.metrics.auth_context_cache_misses = auth_context.misses;
	result.metrics.auth_context_traversals = auth_context.traversals;
	result.metrics.auth_context_events_visited = auth_context.events_visited;
	result.metrics.legacy_digest_cache_hits = resolver.digest_cache_hits;
	result.metrics.legacy_digest_cache_misses = resolver.digest_cache_misses;
	result.metrics.digests_computed = result
		.metrics
		.digests_computed
		.saturating_add(resolver.digests_computed);
	Ok(result)
}

fn duration_micros(duration: Duration) -> u64 {
	u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

fn serialize_checkpoint_room(room: &RoomResult) -> String {
	let stats = &room.stats;
	let mut out = String::new();
	out.push_str(&format!(
		r#"{{"version":{CHECKPOINT_VERSION},"short_room":{},"room_id":"{}","stats":{{"total":{},"verified":{},"mismatched":{},"missing_association":{},"unresolved_association":{},"unauthorized":{},"unverifiable":{},"cycle":{}}}"#,
		room.short_room,
		json_escape(&stats.room_id),
		stats.total,
		stats.verified,
		stats.mismatched,
		stats.missing_association,
		stats.unresolved_association,
		stats.unauthorized,
		stats.unverifiable,
		if stats.cycle { "true" } else { "false" },
	));
	out.push_str(&format!(",\"inventory_errors\":{}", room.inventory_errors));
	out.push_str(",\"samples\":{");
	let mut first_category = true;
	for category in Category::ALL {
		let Some(samples) = room.samples.get(&category) else {
			continue;
		};
		if !first_category {
			out.push(',');
		}
		first_category = false;
		out.push_str(&format!("\"{}\":[", category.label()));
		for (index, sample) in samples.iter().enumerate() {
			if index > 0 {
				out.push(',');
			}
			out.push_str(&format!(
				r#"{{"event_id":"{}","detail":"{}"}}"#,
				json_escape(&sample.event_id),
				json_escape(&sample.detail),
			));
		}
		out.push(']');
	}
	out.push_str("},\"suspects\":[");
	for (index, suspect) in room.suspects.iter().enumerate() {
		if index > 0 {
			out.push(',');
		}
		out.push_str(&format!(
			r#"{{"category":"{}","event_id":"{}","detail":"{}"}}"#,
			suspect.category.label(),
			json_escape(&suspect.event_id),
			json_escape(&suspect.detail),
		));
	}
	out.push_str("],\"metrics\":{");
	let metrics = &room.metrics;
	out.push_str(&format!(
		r#""pdu_load_us":{},"pdu_parse_us":{},"topological_sort_us":{},"auth_check_us":{},"fork_resolution_us":{},"digest_rebuild_us":{},"legacy_digest_us":{},"replay_loop_us":{},"report_record_us":{},"pdu_load_calls":{},"pdu_load_db_calls":{},"pdu_load_multi_get_calls":{},"pdu_load_keys":{},"pdu_cache_hits":{},"pdu_cache_misses":{},"pdu_load_primary_hits":{},"pdu_load_primary_misses":{},"pdu_load_mapping_hits":{},"pdu_load_mapped_body_hits":{},"pdu_load_outlier_hits":{},"pdu_load_misses":{},"pdu_load_bytes":{},"forks_total":{},"forks_identical":{},"forks_divergent":{},"forks_reused_parent":{},"auth_context_cache_hits":{},"auth_context_cache_misses":{},"auth_context_traversals":{},"auth_context_events_visited":{},"legacy_digest_cache_hits":{},"legacy_digest_cache_misses":{},"digests_computed":{},"state_entries_rebuilt":{},"state_entries_applied":{},"peak_live_replay_nodes":{}"#,
		duration_micros(metrics.pdu_load),
		duration_micros(metrics.pdu_parse),
		duration_micros(metrics.topological_sort),
		duration_micros(metrics.auth_check),
		duration_micros(metrics.fork_resolution),
		duration_micros(metrics.digest_rebuild),
		duration_micros(metrics.legacy_digest),
		duration_micros(metrics.replay_loop),
		duration_micros(metrics.report_record),
		metrics.pdu_load_calls,
		metrics.pdu_load_db_calls,
		metrics.pdu_load_multi_get_calls,
		metrics.pdu_load_keys,
		metrics.pdu_cache_hits,
		metrics.pdu_cache_misses,
		metrics.pdu_load_primary_hits,
		metrics.pdu_load_primary_misses,
		metrics.pdu_load_mapping_hits,
		metrics.pdu_load_mapped_body_hits,
		metrics.pdu_load_outlier_hits,
		metrics.pdu_load_misses,
		metrics.pdu_load_bytes,
		metrics.forks_total,
		metrics.forks_identical,
		metrics.forks_divergent,
		metrics.forks_reused_parent,
		metrics.auth_context_cache_hits,
		metrics.auth_context_cache_misses,
		metrics.auth_context_traversals,
		metrics.auth_context_events_visited,
		metrics.legacy_digest_cache_hits,
		metrics.legacy_digest_cache_misses,
		metrics.digests_computed,
		metrics.state_entries_rebuilt,
		metrics.state_entries_applied,
		metrics.peak_live_replay_nodes,
	));
	out.push_str("}}");
	out
}

fn checkpoint_field<'a>(
	value: &'a rezzy::JsonValue,
	name: &str,
) -> AuditResult<&'a rezzy::JsonValue> {
	match value.get(name) {
		| Some(value) => Ok(value),
		| None => Err(format!("checkpoint missing field {name}").into()),
	}
}

fn checkpoint_str<'a>(value: &'a rezzy::JsonValue, name: &str) -> AuditResult<&'a str> {
	match checkpoint_field(value, name)?.as_str() {
		| Some(value) => Ok(value),
		| None => Err(format!("checkpoint field {name} is not a string").into()),
	}
}

fn checkpoint_u64(value: &rezzy::JsonValue, name: &str) -> AuditResult<u64> {
	match checkpoint_field(value, name)?.as_u64() {
		| Some(value) => Ok(value),
		| None => Err(format!("checkpoint field {name} is not an unsigned integer").into()),
	}
}

fn checkpoint_u64_default(value: &rezzy::JsonValue, name: &str) -> u64 {
	value
		.get(name)
		.and_then(|field| field.as_u64())
		.unwrap_or(0)
}

fn checkpoint_bool(value: &rezzy::JsonValue, name: &str) -> AuditResult<bool> {
	match checkpoint_field(value, name)?.as_bool() {
		| Some(value) => Ok(value),
		| None => Err(format!("checkpoint field {name} is not a boolean").into()),
	}
}

fn parse_checkpoint_room(line: &str) -> AuditResult<RoomResult> {
	let value = rezzy::JsonValue::parse(line)
		.map_err(|error| format!("invalid checkpoint JSON: {error}"))?;
	let version = checkpoint_u64(&value, "version")?;
	if version != CHECKPOINT_VERSION {
		return Err(format!("unsupported checkpoint version {version}").into());
	}
	let short_room = checkpoint_u64(&value, "short_room")?;
	let room_id = checkpoint_str(&value, "room_id")?.to_owned();
	let stats_value = checkpoint_field(&value, "stats")?;
	let stats = RoomStats {
		room_id: room_id.clone(),
		total: checkpoint_u64(stats_value, "total")?,
		verified: checkpoint_u64(stats_value, "verified")?,
		mismatched: checkpoint_u64(stats_value, "mismatched")?,
		missing_association: checkpoint_u64(stats_value, "missing_association")?,
		unresolved_association: checkpoint_u64(stats_value, "unresolved_association")?,
		unauthorized: checkpoint_u64(stats_value, "unauthorized")?,
		unverifiable: checkpoint_u64(stats_value, "unverifiable")?,
		cycle: checkpoint_bool(stats_value, "cycle")?,
	};
	let inventory_errors = checkpoint_u64(&value, "inventory_errors")?;

	let mut samples = HashMap::new();
	if let Some(samples_value) = value.get("samples") {
		let object = match samples_value.as_object() {
			| Some(object) => object,
			| None => return Err("checkpoint samples is not an object".into()),
		};
		for (label, values) in object {
			let Some(category) = Category::from_label(label) else {
				return Err(format!("unknown checkpoint sample category {label}").into());
			};
			let values = match values.as_array() {
				| Some(values) => values,
				| None => {
					return Err(format!("checkpoint samples {label} is not an array").into());
				},
			};
			let mut list = Vec::with_capacity(values.len());
			for sample in values {
				list.push(Sample {
					room_id: room_id.clone(),
					event_id: checkpoint_str(sample, "event_id")?.to_owned(),
					detail: checkpoint_str(sample, "detail")?.to_owned(),
				});
			}
			samples.insert(category, list);
		}
	}

	let mut suspects = Vec::new();
	if let Some(suspects_value) = value.get("suspects") {
		let values = match suspects_value.as_array() {
			| Some(values) => values,
			| None => return Err("checkpoint suspects is not an array".into()),
		};
		for suspect in values {
			let label = checkpoint_str(suspect, "category")?;
			let Some(category) = Category::from_label(label) else {
				return Err(format!("unknown checkpoint suspect category {label}").into());
			};
			suspects.push(SuspectRecord {
				category,
				event_id: checkpoint_str(suspect, "event_id")?.to_owned(),
				detail: checkpoint_str(suspect, "detail")?.to_owned(),
			});
		}
	}

	let metrics_value = checkpoint_field(&value, "metrics")?;
	let metrics = RoomMetrics {
		pdu_load: Duration::from_micros(checkpoint_u64(metrics_value, "pdu_load_us")?),
		pdu_parse: Duration::from_micros(checkpoint_u64(metrics_value, "pdu_parse_us")?),
		topological_sort: Duration::from_micros(checkpoint_u64(
			metrics_value,
			"topological_sort_us",
		)?),
		auth_check: Duration::from_micros(checkpoint_u64(metrics_value, "auth_check_us")?),
		fork_resolution: Duration::from_micros(checkpoint_u64(
			metrics_value,
			"fork_resolution_us",
		)?),
		digest_rebuild: Duration::from_micros(checkpoint_u64(
			metrics_value,
			"digest_rebuild_us",
		)?),
		legacy_digest: Duration::from_micros(checkpoint_u64(metrics_value, "legacy_digest_us")?),
		replay_loop: Duration::from_micros(checkpoint_u64_default(
			metrics_value,
			"replay_loop_us",
		)),
		report_record: Duration::from_micros(checkpoint_u64_default(
			metrics_value,
			"report_record_us",
		)),
		pdu_load_calls: checkpoint_u64_default(metrics_value, "pdu_load_calls"),
		pdu_load_db_calls: checkpoint_u64_default(metrics_value, "pdu_load_db_calls"),
		pdu_load_multi_get_calls: checkpoint_u64_default(
			metrics_value,
			"pdu_load_multi_get_calls",
		),
		pdu_load_keys: checkpoint_u64_default(metrics_value, "pdu_load_keys"),
		pdu_cache_hits: checkpoint_u64_default(metrics_value, "pdu_cache_hits"),
		pdu_cache_misses: checkpoint_u64_default(metrics_value, "pdu_cache_misses"),
		pdu_load_primary_hits: checkpoint_u64_default(metrics_value, "pdu_load_primary_hits"),
		pdu_load_primary_misses: checkpoint_u64_default(metrics_value, "pdu_load_primary_misses"),
		pdu_load_mapping_hits: checkpoint_u64_default(metrics_value, "pdu_load_mapping_hits"),
		pdu_load_mapped_body_hits: checkpoint_u64_default(
			metrics_value,
			"pdu_load_mapped_body_hits",
		),
		pdu_load_outlier_hits: checkpoint_u64_default(metrics_value, "pdu_load_outlier_hits"),
		pdu_load_misses: checkpoint_u64_default(metrics_value, "pdu_load_misses"),
		pdu_load_bytes: checkpoint_u64_default(metrics_value, "pdu_load_bytes"),
		forks_total: checkpoint_u64(metrics_value, "forks_total")?,
		forks_identical: checkpoint_u64(metrics_value, "forks_identical")?,
		forks_divergent: checkpoint_u64(metrics_value, "forks_divergent")?,
		forks_reused_parent: checkpoint_u64(metrics_value, "forks_reused_parent")?,
		auth_context_cache_hits: checkpoint_u64(metrics_value, "auth_context_cache_hits")?,
		auth_context_cache_misses: checkpoint_u64(metrics_value, "auth_context_cache_misses")?,
		auth_context_traversals: checkpoint_u64_default(metrics_value, "auth_context_traversals"),
		auth_context_events_visited: checkpoint_u64_default(
			metrics_value,
			"auth_context_events_visited",
		),
		legacy_digest_cache_hits: checkpoint_u64(metrics_value, "legacy_digest_cache_hits")?,
		legacy_digest_cache_misses: checkpoint_u64(metrics_value, "legacy_digest_cache_misses")?,
		digests_computed: checkpoint_u64_default(metrics_value, "digests_computed"),
		state_entries_rebuilt: checkpoint_u64_default(metrics_value, "state_entries_rebuilt"),
		state_entries_applied: checkpoint_u64_default(metrics_value, "state_entries_applied"),
		peak_live_replay_nodes: checkpoint_u64(metrics_value, "peak_live_replay_nodes")?,
	};

	Ok(RoomResult {
		short_room,
		stats,
		inventory_errors,
		samples,
		suspects,
		metrics,
	})
}

struct Checkpoint {
	path: PathBuf,
	file: File,
}

impl Checkpoint {
	fn open(path: &Path, resume: bool) -> AuditResult<(Self, HashMap<u64, RoomResult>)> {
		let mut loaded = HashMap::new();
		if resume {
			match File::open(path) {
				| Ok(file) => {
					let mut reader = BufReader::new(file);
					let mut line = String::new();
					let mut valid_offset = 0_u64;
					let mut total_offset = 0_u64;
					loop {
						line.clear();
						let read = reader.read_line(&mut line)?;
						if read == 0 {
							break;
						}
						total_offset = total_offset.saturating_add(read as u64);
						if !line.ends_with('\n') {
							break;
						}
						let trimmed = line.trim_end_matches(['\r', '\n']);
						if trimmed.is_empty() {
							valid_offset = total_offset;
							continue;
						}
						let room = parse_checkpoint_room(trimmed)?;
						loaded.insert(room.short_room, room);
						valid_offset = total_offset;
					}
					drop(reader);
					if valid_offset < total_offset {
						let file = OpenOptions::new().write(true).open(path)?;
						file.set_len(valid_offset)?;
					}
				},
				| Err(error) if error.kind() == std::io::ErrorKind::NotFound => {},
				| Err(error) => {
					return Err(
						format!("cannot read checkpoint {}: {error}", path.display()).into()
					);
				},
			}
		} else {
			File::create(path).map_err(|error| {
				format!("cannot create checkpoint {}: {error}", path.display())
			})?;
		}
		let file = OpenOptions::new()
			.create(true)
			.append(true)
			.open(path)
			.map_err(|error| format!("cannot open checkpoint {}: {error}", path.display()))?;
		Ok((Self { path: path.to_owned(), file }, loaded))
	}

	fn append(&mut self, room: &RoomResult) -> AuditResult<()> {
		let line = serialize_checkpoint_room(room);
		self.file
			.write_all(line.as_bytes())
			.and_then(|_| self.file.write_all(b"\n"))
			.and_then(|_| self.file.flush())
			.and_then(|_| self.file.sync_data())
			.map_err(|error| {
				format!("cannot write checkpoint {}: {error}", self.path.display()).into()
			})
	}
}

struct AuditCliOptions {
	room_filter: Option<String>,
	rooms_file: Option<String>,
	samples_limit: usize,
	suspects_path: Option<String>,
	jobs: usize,
	pdu_cache_mb: usize,
	trace_room: Option<String>,
	trace_output: Option<String>,
	state_output: Option<String>,
	checkpoint: Option<String>,
	resume: bool,
}

impl Default for AuditCliOptions {
	fn default() -> Self {
		Self {
			room_filter: None,
			rooms_file: None,
			samples_limit: DEFAULT_SAMPLES,
			suspects_path: None,
			jobs: 1,
			pdu_cache_mb: DEFAULT_PDU_CACHE_MB,
			trace_room: None,
			trace_output: None,
			state_output: None,
			checkpoint: None,
			resume: false,
		}
	}
}

struct AuditConfig<'a> {
	room_filter: Option<&'a str>,
	selected_rooms: Option<&'a HashSet<String>>,
	samples_limit: usize,
	suspects_path: Option<&'a str>,
	jobs: usize,
	pdu_cache_bytes: usize,
	trace_room: Option<&'a str>,
	trace_output: Option<&'a Path>,
	state_output: Option<&'a Path>,
	checkpoint: Option<&'a Path>,
	resume: bool,
}

fn read_rooms_file(path: &Path) -> AuditResult<Vec<String>> {
	let file = File::open(path)
		.map_err(|error| format!("cannot open rooms file {}: {error}", path.display()))?;
	let reader = BufReader::new(file);
	let mut rooms = Vec::new();
	for line in reader.lines() {
		let line =
			line.map_err(|error| format!("cannot read rooms file {}: {error}", path.display()))?;
		let room = line.trim();
		if room.is_empty() || room.starts_with('#') {
			continue;
		}
		rooms.push(room.to_owned());
	}
	Ok(rooms)
}

fn usage() -> ! {
	eprintln!(
		"usage: conduwuit-db-migrate audit-state <rocksdb> [--room <room_id>] [--rooms-file \
		 <path>] [--samples <n>] [--suspects <jsonl>] [--jobs <n>] [--pdu-cache-mb <n>] \
		 [--trace-room <room_id> --trace-output <jsonl>] [--state-output <jsonl>] [--checkpoint \
		 <jsonl> [--resume]]"
	);
	std::process::exit(2);
}

pub fn audit_cli(args: &[String]) -> AuditResult<()> {
	let rocks = args.first().ok_or("missing rocksdb path").map_err(|e| {
		eprintln!("{e}");
		usage();
	})?;
	let mut options = AuditCliOptions::default();
	let mut index = 1_usize;
	while let Some(arg) = args.get(index) {
		index += 1;
		match arg.as_str() {
			| "--room" => {
				options.room_filter =
					Some(args.get(index).cloned().ok_or("--room needs a value")?);
				index += 1;
			},
			| "--rooms-file" => {
				options.rooms_file = Some(
					args.get(index)
						.cloned()
						.ok_or("--rooms-file needs a value")?,
				);
				index += 1;
			},
			| "--samples" => {
				options.samples_limit = args
					.get(index)
					.ok_or("--samples needs a value")?
					.parse()
					.map_err(|_| "--samples must be a positive integer")?;
				index += 1;
			},
			| "--suspects" => {
				options.suspects_path =
					Some(args.get(index).cloned().ok_or("--suspects needs a value")?);
				index += 1;
			},
			| "--jobs" => {
				options.jobs = args
					.get(index)
					.ok_or("--jobs needs a value")?
					.parse()
					.map_err(|_| "--jobs must be a positive integer")?;
				index += 1;
			},
			| "--pdu-cache-mb" => {
				options.pdu_cache_mb = args
					.get(index)
					.ok_or("--pdu-cache-mb needs a value")?
					.parse()
					.map_err(|_| "--pdu-cache-mb must be an unsigned integer")?;
				index += 1;
			},
			| "--trace-room" => {
				options.trace_room = Some(
					args.get(index)
						.cloned()
						.ok_or("--trace-room needs a value")?,
				);
				index += 1;
			},
			| "--trace-output" => {
				options.trace_output = Some(
					args.get(index)
						.cloned()
						.ok_or("--trace-output needs a value")?,
				);
				index += 1;
			},
			| "--state-output" => {
				options.state_output = Some(
					args.get(index)
						.cloned()
						.ok_or("--state-output needs a value")?,
				);
				index += 1;
			},
			| "--checkpoint" => {
				options.checkpoint = Some(
					args.get(index)
						.cloned()
						.ok_or("--checkpoint needs a value")?,
				);
				index += 1;
			},
			| "--resume" => {
				options.resume = true;
			},
			| _ => {
				eprintln!("unknown argument: {arg}");
				usage();
			},
		}
	}
	if options.room_filter.is_some() && options.rooms_file.is_some() {
		return Err("use either --room or --rooms-file, not both".into());
	}
	if options.trace_room.is_some() != options.trace_output.is_some() {
		return Err("--trace-room and --trace-output must be used together".into());
	}
	if options.state_output.is_some() && options.room_filter.is_none() {
		return Err("--state-output requires --room".into());
	}
	if options.state_output.is_some() && options.jobs != 1 {
		return Err("--state-output requires --jobs 1".into());
	}
	if options.resume && options.checkpoint.is_none() {
		return Err("--resume requires --checkpoint".into());
	}
	if options.jobs == 0 {
		return Err("--jobs must be a positive integer".into());
	}
	if options.samples_limit == 0 {
		return Err("--samples must be a positive integer".into());
	}
	audit(Path::new(rocks), options)
}

fn audit(rocks_path: &Path, options: AuditCliOptions) -> AuditResult<()> {
	let started = Instant::now();
	let selected_rooms: Option<HashSet<String>> = match &options.rooms_file {
		| Some(path) => Some(read_rooms_file(Path::new(path))?.into_iter().collect()),
		| None => None,
	};
	let mut db_options = Options::default();
	db_options.create_if_missing(false);
	db_options.set_track_and_verify_wals_in_manifest(true);
	let names = DB::list_cf(&db_options, rocks_path)?;
	let db = SecondaryDb::open(&db_options, rocks_path, &names)?;
	let checkpoint = options.checkpoint.as_deref().map(Path::new);
	let trace_output = options.trace_output.as_deref().map(Path::new);
	let config = AuditConfig {
		room_filter: options.room_filter.as_deref(),
		selected_rooms: selected_rooms.as_ref(),
		samples_limit: options.samples_limit,
		suspects_path: options.suspects_path.as_deref(),
		jobs: options.jobs,
		pdu_cache_bytes: options.pdu_cache_mb.saturating_mul(1024 * 1024),
		trace_room: options.trace_room.as_deref(),
		trace_output,
		state_output: options.state_output.as_deref().map(Path::new),
		checkpoint,
		resume: options.resume,
	};
	let report = audit_database_config(&db, &config)?;
	report.print(started.elapsed());
	Ok(())
}

#[cfg(test)]
fn audit_database(
	db: &DB,
	room_filter: Option<&str>,
	samples_limit: usize,
	suspects_path: Option<&str>,
) -> AuditResult<Report> {
	audit_database_config(db, &AuditConfig {
		room_filter,
		selected_rooms: None,
		samples_limit,
		suspects_path,
		jobs: 1,
		pdu_cache_bytes: DEFAULT_PDU_CACHE_BYTES,
		trace_room: None,
		trace_output: None,
		state_output: None,
		checkpoint: None,
		resume: false,
	})
}

fn audit_database_config(db: &DB, config: &AuditConfig<'_>) -> AuditResult<Report> {
	if config.jobs == 0 {
		return Err("--jobs must be a positive integer".into());
	}
	if config.resume && config.checkpoint.is_none() {
		return Err("--resume requires --checkpoint".into());
	}
	if config.trace_room.is_some() != config.trace_output.is_some() {
		return Err("--trace-room and --trace-output must be used together".into());
	}
	if config.state_output.is_some() && config.room_filter.is_none() {
		return Err("--state-output requires --room".into());
	}
	if config.state_output.is_some() && config.jobs != 1 {
		return Err("--state-output requires --jobs 1".into());
	}
	let forensic_trace = match (config.trace_room, config.trace_output) {
		| (Some(room_id), Some(path)) => Some(ForensicTrace::new(room_id, path)?),
		| _ => None,
	};
	let index_start = Instant::now();
	let maps = load_snapshot_maps(db)?;
	let snapshot_index = index_start.elapsed();
	let suspects = match config.suspects_path {
		| Some(path) => Some(BufWriter::new(
			File::create(path)
				.map_err(|error| format!("cannot create suspect output {path}: {error}"))?,
		)),
		| None => None,
	};
	let mut report = Report::new(config.samples_limit, suspects, snapshot_index);
	report.inventory_errors = maps.inventory_errors;

	let mut short_rooms: Vec<u64> = maps
		.timeline
		.iter()
		.filter(|(_, ids)| !ids.is_empty())
		.map(|(short_room, _)| *short_room)
		.collect();
	short_rooms.sort_unstable();
	short_rooms.retain(|&short_room| {
		let room_id_owned;
		let room_id = match maps.short_room_to_room.get(&short_room) {
			| Some(room_id) => room_id.as_str(),
			| None => {
				room_id_owned = format!("!unknown-{short_room:016x}");
				room_id_owned.as_str()
			},
		};
		config.room_filter.is_none_or(|wanted| wanted == room_id)
			&& config
				.selected_rooms
				.is_none_or(|selected| selected.contains(room_id))
	});

	let mut results: HashMap<u64, RoomResult> = HashMap::new();
	let mut checkpoint = match config.checkpoint {
		| Some(path) => {
			let (checkpoint, loaded) = Checkpoint::open(path, config.resume)?;
			for (short_room, room) in loaded {
				if !short_rooms.contains(&short_room) {
					continue;
				}
				if let Some(expected) = maps.short_room_to_room.get(&short_room)
					&& expected != &room.stats.room_id
				{
					return Err(format!(
						"checkpoint room {} does not match snapshot room {expected} for \
						 {short_room:016x}",
						room.stats.room_id
					)
					.into());
				}
				results.insert(short_room, room);
			}
			Some(checkpoint)
		},
		| None => None,
	};

	let mut schedule: Vec<(u64, usize)> = short_rooms
		.iter()
		.filter(|short_room| !results.contains_key(short_room))
		.map(|&short_room| (short_room, maps.timeline.get(&short_room).map_or(0, HashSet::len)))
		.collect();
	schedule.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

	let preload_rooms: Vec<u64> = schedule.iter().map(|&(short_room, _)| short_room).collect();
	let preload_start = Instant::now();
	let (pdu_cache, preload_stats) =
		preload_pdus(db, &maps, &preload_rooms, config.pdu_cache_bytes)?;
	report.pdu_preload = preload_start.elapsed();
	report.pdu_preload_rows = preload_stats.rows;
	report.pdu_preload_matched = preload_stats.matched;
	report.pdu_preload_bytes = preload_stats.bytes;
	report.pdu_preload_capped = preload_stats.capped;

	let mut first_error: Option<String> = None;
	if !schedule.is_empty() {
		let worker_count = config.jobs.min(schedule.len()).max(1);
		let next = AtomicUsize::new(0);
		let stop = AtomicBool::new(false);
		let (sender, receiver) = mpsc::channel();
		let maps = &maps;
		let pdu_cache = &pdu_cache;
		let trace = forensic_trace.as_ref();
		std::thread::scope(|scope| {
			for _ in 0..worker_count {
				let sender = sender.clone();
				let next = &next;
				let stop = &stop;
				let schedule = &schedule;
				scope.spawn(move || {
					loop {
						if stop.load(Ordering::Relaxed) {
							break;
						}
						let index = next.fetch_add(1, Ordering::Relaxed);
						let Some(&(short_room, _)) = schedule.get(index) else {
							break;
						};
						let outcome = audit_room(
							db,
							maps,
							pdu_cache,
							short_room,
							config.samples_limit,
							trace,
							config.state_output,
						)
						.map_err(|error| {
							format!("room audit failed for {short_room:016x}: {error}")
						});
						if outcome.is_err() {
							stop.store(true, Ordering::Relaxed);
						}
						if sender.send((short_room, outcome)).is_err() {
							break;
						}
					}
				});
			}
			drop(sender);
			for (short_room, outcome) in receiver {
				match outcome {
					| Ok(room) => {
						if first_error.is_none()
							&& let Some(checkpoint) = &mut checkpoint
							&& let Err(error) = checkpoint.append(&room)
						{
							first_error = Some(error.to_string());
							stop.store(true, Ordering::Relaxed);
						}
						results.insert(short_room, room);
					},
					| Err(error) => {
						if first_error.is_none() {
							first_error = Some(error);
						}
						stop.store(true, Ordering::Relaxed);
					},
				}
			}
		});
	}
	if let Some(trace) = &forensic_trace
		&& let Err(error) = trace.flush()
		&& first_error.is_none()
	{
		first_error = Some(error.to_string());
	}
	if let Some(error) = first_error {
		return Err(error.into());
	}

	let mut ordered_rooms: Vec<u64> = results.keys().copied().collect();
	ordered_rooms.sort_unstable();
	for short_room in ordered_rooms {
		if let Some(room) = results.remove(&short_room) {
			report.merge_room(room);
		}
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

	use super::{
		AuditConfig, Category, DEFAULT_PDU_CACHE_BYTES, Report, audit_database,
		audit_database_config, load_raw_pdus, parse_checkpoint_room, read_rooms_file,
	};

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

	struct TestPdu<'a> {
		id: &'a str,
		kind: &'a str,
		state_key: Option<&'a str>,
		content: &'a str,
		prev: &'a [&'a str],
		auth: &'a [&'a str],
		depth: u64,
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
		pdu_in_room("!room:test", &TestPdu {
			id,
			kind,
			state_key,
			content,
			prev,
			auth,
			depth,
		})
	}

	fn pdu_in_room(room_id: &str, pdu: &TestPdu<'_>) -> String {
		let state_key = pdu
			.state_key
			.map(|key| format!(r#","state_key":"{key}""#))
			.unwrap_or_default();
		let prev = pdu
			.prev
			.iter()
			.map(|id| format!("\"{id}\""))
			.collect::<Vec<_>>()
			.join(",");
		let auth = pdu
			.auth
			.iter()
			.map(|id| format!("\"{id}\""))
			.collect::<Vec<_>>()
			.join(",");
		let id = pdu.id;
		let kind = pdu.kind;
		let content = pdu.content;
		let depth = pdu.depth;
		format!(
			r#"{{"room_id":"{room_id}","event_id":"{id}","sender":"@alice:test","type":"{kind}"{state_key},"content":{content},"prev_events":[{prev}],"auth_events":[{auth}],"depth":{depth},"origin_server_ts":100}}"#
		)
	}

	#[test]
	fn compares_legacy_state_before_event_and_classifies_associations() {
		let dir =
			std::env::temp_dir().join(format!("conduwuit-legacy-audit-{}", std::process::id()));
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
		db.put_cf(cf("roomid_shortroomid"), room, short_room)
			.unwrap();
		db.put_cf(cf("roomid_roomversion"), room, b"11").unwrap();

		let events = [
			(
				"$create:test",
				"m.room.create",
				Some(""),
				r#"{"creator":"@alice:test","room_version":"11"}"#,
				vec![],
				vec![],
				1_u64,
				1_u64,
			),
			(
				"$join:test",
				"m.room.member",
				Some("@alice:test"),
				r#"{"membership":"join"}"#,
				vec!["$create:test"],
				vec!["$create:test"],
				2,
				2,
			),
			(
				"$pl:test",
				"m.room.power_levels",
				Some(""),
				r#"{"users":{"@alice:test":100}}"#,
				vec!["$join:test"],
				vec!["$create:test", "$join:test"],
				3,
				3,
			),
			(
				"$msg:test",
				"m.room.message",
				None,
				r#"{"body":"hi"}"#,
				vec!["$pl:test"],
				vec!["$create:test", "$pl:test"],
				4,
				4,
			),
			(
				"$topic:test",
				"m.room.topic",
				Some(""),
				r#"{"topic":"x"}"#,
				vec!["$msg:test"],
				vec!["$create:test", "$pl:test"],
				5,
				5,
			),
			(
				"$after:test",
				"m.room.message",
				None,
				r#"{"body":"bye"}"#,
				vec!["$topic:test"],
				vec!["$create:test", "$pl:test"],
				6,
				6,
			),
			(
				"$topic2:test",
				"m.room.topic",
				Some(""),
				r#"{"topic":"y"}"#,
				vec!["$after:test"],
				vec!["$create:test", "$pl:test"],
				7,
				7,
			),
			(
				"$after2:test",
				"m.room.message",
				None,
				r#"{"body":"last"}"#,
				vec!["$topic2:test"],
				vec!["$create:test", "$pl:test"],
				8,
				8,
			),
		];
		for (index, (id, kind, state_key, content, prev, auth, depth, short_event)) in
			events.iter().enumerate()
		{
			let json = pdu(id, kind, *state_key, content, prev, auth, *depth);
			db.put_cf(cf("eventid_pdu"), id.as_bytes(), json.as_bytes())
				.unwrap();
			db.put_cf(cf("shorteventid_eventid"), short_event.to_be_bytes(), id.as_bytes())
				.unwrap();
			db.put_cf(cf("eventid_shorteventid"), id.as_bytes(), short_event.to_be_bytes())
				.unwrap();
			let mut key = [0_u8; 16];
			key[..8].copy_from_slice(&short_room);
			key[8..].copy_from_slice(&(u64::try_from(index + 1).unwrap()).to_be_bytes());
			db.put_cf(cf("room_pducount_eventid"), key, id.as_bytes())
				.unwrap();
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
			db.put_cf(cf("shortstatehash_statediff"), hash.to_be_bytes(), value)
				.unwrap();
		}

		// Associations store the state *before* each event. create has none;
		// power_levels deliberately points at the wrong pre-state; msg points
		// at a missing diff; topic and after point at their true pre-states.
		for (short_event, state_hash) in
			[(2_u64, 10_u64), (3, 10), (4, 999), (5, 30), (6, 40), (7, 40), (8, 50)]
		{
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
		assert_eq!(
			report.verified, 5,
			"join, topic, after, topic2, after2 use the true pre-state"
		);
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
			(
				fork,
				"m.room.topic",
				Some(""),
				vec!["$msg:test"],
				vec!["$create:test", rejected],
				5,
			),
			(
				merge,
				"m.room.message",
				None,
				vec!["$topic:test", fork],
				vec!["$create:test", "$pl:test"],
				6,
			),
		] {
			let json = pdu(id, kind, key, "{}", &prev, &auth, depth);
			db.put_cf(cf("eventid_pdu"), id, json).unwrap();
		}
		for (count, id) in [(9_u64, fork), (10, merge)] {
			let key = [short_room, count.to_be_bytes()].concat();
			db.put_cf(cf("room_pducount_eventid"), key, id).unwrap();
		}
		db.put_cf(cf("eventid_rejections"), rejected, b"auth_check_failed")
			.unwrap();
		let report = audit_database(&db, None, 10, None).unwrap();
		assert!(
			report.samples[&Category::Unverifiable]
				.iter()
				.any(|sample| {
					sample.event_id == merge && sample.detail.contains("fork replay failed")
				})
		);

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
		db.put_cf(cf("roomid_shortroomid"), room, short_room)
			.unwrap();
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
			(
				"$create:test",
				"m.room.create",
				Some(""),
				r#"{"creator":"@alice:test","room_version":"11"}"#,
				vec![],
				vec![],
				1_u64,
				1_u64,
			),
			(
				"$join:test",
				"m.room.member",
				Some("@alice:test"),
				r#"{"membership":"join"}"#,
				vec!["$create:test"],
				vec!["$create:test"],
				2,
				2,
			),
			(
				"$pl:test",
				"m.room.power_levels",
				Some(""),
				r#"{"users":{"@alice:test":100}}"#,
				vec!["$join:test"],
				vec!["$create:test", "$join:test"],
				3,
				3,
			),
			(
				"$rejected:test",
				"m.room.message",
				None,
				r#"{"body":"bad"}"#,
				vec!["$pl:test"],
				vec!["$create:test", "$pl:test"],
				4,
				4,
			),
			(
				"$branch1:test",
				"m.room.topic",
				Some(""),
				r#"{"topic":"one"}"#,
				vec!["$pl:test"],
				vec!["$create:test", "$pl:test", "$rejected:test"],
				5,
				5,
			),
			(
				"$branch2:test",
				"m.room.topic",
				Some(""),
				r#"{"topic":"two"}"#,
				vec!["$pl:test"],
				vec!["$create:test", "$pl:test"],
				5,
				6,
			),
			(
				"$merge:test",
				"m.room.message",
				None,
				r#"{"body":"merge"}"#,
				vec!["$branch1:test", "$branch2:test"],
				vec!["$create:test", "$pl:test"],
				6,
				7,
			),
		];
		for (index, (id, kind, state_key, content, prev, auth, depth, short_event)) in
			events.iter().enumerate()
		{
			let json = pdu(id, kind, *state_key, content, prev, auth, *depth);
			db.put_cf(cf("eventid_pdu"), id.as_bytes(), json.as_bytes())
				.unwrap();
			db.put_cf(cf("shorteventid_eventid"), short_event.to_be_bytes(), id.as_bytes())
				.unwrap();
			db.put_cf(cf("eventid_shorteventid"), id.as_bytes(), short_event.to_be_bytes())
				.unwrap();
			let mut key = [0_u8; 16];
			key[..8].copy_from_slice(&short_room);
			key[8..].copy_from_slice(&(u64::try_from(index + 1).unwrap()).to_be_bytes());
			db.put_cf(cf("room_pducount_eventid"), key, id.as_bytes())
				.unwrap();
		}
		db.put_cf(cf("eventid_rejections"), b"$rejected:test", b"auth")
			.unwrap();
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
			unverifiable
				.iter()
				.any(|sample| sample.event_id == "$merge:test"),
			"merge depending on rejected auth-chain event must be unverifiable"
		);

		drop(db);
		let _ = std::fs::remove_dir_all(&dir);
	}

	fn assert_reports_match(left: &Report, right: &Report) {
		assert_eq!(left.rooms, right.rooms);
		assert_eq!(left.timeline_events, right.timeline_events);
		assert_eq!(left.inventory_errors, right.inventory_errors);
		assert_eq!(left.verified, right.verified);
		assert_eq!(left.mismatched, right.mismatched);
		assert_eq!(left.missing_association, right.missing_association);
		assert_eq!(left.unresolved_association, right.unresolved_association);
		assert_eq!(left.unauthorized, right.unauthorized);
		assert_eq!(left.unverifiable, right.unverifiable);
		assert_eq!(left.cycle_rooms, right.cycle_rooms);
		assert_eq!(left.room_rows, right.room_rows);
		assert_eq!(left.samples, right.samples);
		assert_eq!(left.metrics.forks_total, right.metrics.forks_total);
		assert_eq!(left.metrics.forks_identical, right.metrics.forks_identical);
		assert_eq!(left.metrics.forks_divergent, right.metrics.forks_divergent);
		assert_eq!(left.metrics.forks_reused_parent, right.metrics.forks_reused_parent);
		assert_eq!(left.metrics.pdu_load_calls, right.metrics.pdu_load_calls);
		assert_eq!(left.metrics.pdu_load_db_calls, right.metrics.pdu_load_db_calls);
		assert_eq!(left.metrics.pdu_load_multi_get_calls, right.metrics.pdu_load_multi_get_calls);
		assert_eq!(left.metrics.pdu_load_keys, right.metrics.pdu_load_keys);
		assert_eq!(left.metrics.pdu_cache_hits, right.metrics.pdu_cache_hits);
		assert_eq!(left.metrics.pdu_cache_misses, right.metrics.pdu_cache_misses);
		assert_eq!(left.metrics.pdu_load_primary_hits, right.metrics.pdu_load_primary_hits);
		assert_eq!(left.metrics.pdu_load_bytes, right.metrics.pdu_load_bytes);
		assert_eq!(left.metrics.auth_context_cache_hits, right.metrics.auth_context_cache_hits);
		assert_eq!(
			left.metrics.auth_context_cache_misses,
			right.metrics.auth_context_cache_misses
		);
		assert_eq!(left.metrics.auth_context_traversals, right.metrics.auth_context_traversals);
		assert_eq!(
			left.metrics.auth_context_events_visited,
			right.metrics.auth_context_events_visited
		);
		assert_eq!(left.metrics.legacy_digest_cache_hits, right.metrics.legacy_digest_cache_hits);
		assert_eq!(
			left.metrics.legacy_digest_cache_misses,
			right.metrics.legacy_digest_cache_misses
		);
		assert_eq!(left.metrics.digests_computed, right.metrics.digests_computed);
		assert_eq!(left.metrics.state_entries_rebuilt, right.metrics.state_entries_rebuilt);
		assert_eq!(left.metrics.state_entries_applied, right.metrics.state_entries_applied);
		assert_eq!(left.metrics.peak_live_replay_nodes, right.metrics.peak_live_replay_nodes);
	}

	#[test]
	fn batched_parallel_and_resumed_audit_match_serial_classifications() {
		use std::{collections::HashSet, fs::OpenOptions, io::Write as _};

		let base = std::env::temp_dir()
			.join(format!("conduwuit-legacy-audit-batch-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&base);
		let dir = base.join("db");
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

		for (short, value) in [
			(10_u64, b"m.room.create\xff".as_slice()),
			(20, b"m.room.member\xff@alice:test".as_slice()),
			(30, b"m.room.power_levels\xff".as_slice()),
			(40, b"m.room.topic\xff".as_slice()),
		] {
			db.put_cf(cf("shortstatekey_statekey"), short.to_be_bytes(), value)
				.unwrap();
		}

		let add_room = |room_id: &str,
		                short_room: u64,
		                prefix: &str,
		                base_hash: u64,
		                short_base: u64| {
			db.put_cf(cf("roomid_shortroomid"), room_id, short_room.to_be_bytes())
				.unwrap();
			db.put_cf(cf("roomid_roomversion"), room_id, b"11").unwrap();
			let id = |suffix: &str| format!("${prefix}_{suffix}:test");
			let create = id("create");
			let join = id("join");
			let power = id("power");
			let message1 = id("message1");
			let message2 = id("message2");
			let merge = id("merge");
			let topic = id("topic");
			let events = [
				(
					create.as_str(),
					"m.room.create",
					Some(""),
					r#"{"creator":"@alice:test","room_version":"11"}"#,
					vec![],
					vec![],
					1_u64,
					short_base,
				),
				(
					join.as_str(),
					"m.room.member",
					Some("@alice:test"),
					r#"{"membership":"join"}"#,
					vec![create.as_str()],
					vec![create.as_str()],
					2,
					short_base + 1,
				),
				(
					power.as_str(),
					"m.room.power_levels",
					Some(""),
					r#"{"users":{"@alice:test":100}}"#,
					vec![join.as_str()],
					vec![create.as_str(), join.as_str()],
					3,
					short_base + 2,
				),
				(
					message1.as_str(),
					"m.room.message",
					None,
					r#"{"body":"one"}"#,
					vec![power.as_str()],
					vec![create.as_str(), power.as_str()],
					4,
					short_base + 3,
				),
				(
					message2.as_str(),
					"m.room.message",
					None,
					r#"{"body":"two"}"#,
					vec![power.as_str()],
					vec![create.as_str(), power.as_str()],
					4,
					short_base + 4,
				),
				(
					merge.as_str(),
					"m.room.message",
					None,
					r#"{"body":"merge"}"#,
					vec![message1.as_str(), message2.as_str()],
					vec![create.as_str(), power.as_str()],
					5,
					short_base + 5,
				),
				(
					topic.as_str(),
					"m.room.topic",
					Some(""),
					r#"{"topic":"x"}"#,
					vec![merge.as_str()],
					vec![create.as_str(), power.as_str()],
					6,
					short_base + 6,
				),
			];
			for (index, (id, kind, state_key, content, prev, auth, depth, short_event)) in
				events.iter().enumerate()
			{
				let json = pdu_in_room(room_id, &TestPdu {
					id,
					kind,
					state_key: *state_key,
					content,
					prev,
					auth,
					depth: *depth,
				});
				db.put_cf(cf("eventid_pdu"), id.as_bytes(), json.as_bytes())
					.unwrap();
				db.put_cf(cf("shorteventid_eventid"), short_event.to_be_bytes(), id.as_bytes())
					.unwrap();
				db.put_cf(cf("eventid_shorteventid"), id.as_bytes(), short_event.to_be_bytes())
					.unwrap();
				let mut key = [0_u8; 16];
				key[..8].copy_from_slice(&short_room.to_be_bytes());
				key[8..].copy_from_slice(&(u64::try_from(index + 1).unwrap()).to_be_bytes());
				db.put_cf(cf("room_pducount_eventid"), key, id.as_bytes())
					.unwrap();
			}
			let diffs = [
				(base_hash + 1, state_diff(0, &[(10, short_base)], &[])),
				(base_hash + 2, state_diff(base_hash + 1, &[(20, short_base + 1)], &[])),
				(base_hash + 3, state_diff(base_hash + 2, &[(30, short_base + 2)], &[])),
				(base_hash + 4, state_diff(base_hash + 3, &[(40, short_base + 6)], &[])),
			];
			for (hash, value) in diffs {
				db.put_cf(cf("shortstatehash_statediff"), hash.to_be_bytes(), value)
					.unwrap();
			}
			for (short_event, state_hash) in [
				(short_base + 1, base_hash + 1),
				(short_base + 2, base_hash + 2),
				(short_base + 3, base_hash + 3),
				(short_base + 4, base_hash + 3),
				(short_base + 5, base_hash + 3),
				(short_base + 6, base_hash + 2),
			] {
				db.put_cf(
					cf("shorteventid_shortstatehash"),
					short_event.to_be_bytes(),
					state_hash.to_be_bytes(),
				)
				.unwrap();
			}
		};
		add_room("!room-a:test", 1, "a", 1000, 100);
		add_room("!room-b:test", 2, "b", 2000, 200);

		let serial_suspects = base.join("serial-suspects.jsonl");
		let parallel_suspects = base.join("parallel-suspects.jsonl");
		let resume_suspects = base.join("resume-suspects.jsonl");
		let resume_again_suspects = base.join("resume-again-suspects.jsonl");
		let first_suspects = base.join("first-suspects.jsonl");
		let checkpoint = base.join("progress.jsonl");

		let serial = audit_database_config(&db, &AuditConfig {
			room_filter: None,
			selected_rooms: None,
			samples_limit: 10,
			suspects_path: Some(serial_suspects.to_str().unwrap()),
			jobs: 1,
			pdu_cache_bytes: DEFAULT_PDU_CACHE_BYTES,
			trace_room: None,
			trace_output: None,
			state_output: None,
			checkpoint: None,
			resume: false,
		})
		.unwrap();
		assert_eq!(serial.rooms, 2);
		assert_eq!(serial.timeline_events, 14);
		assert_eq!(serial.verified, 10);
		assert_eq!(serial.mismatched, 2);
		assert_eq!(serial.missing_association, 2);
		assert_eq!(serial.metrics.forks_total, 2);
		assert_eq!(serial.metrics.forks_identical, 2);
		assert_eq!(serial.metrics.forks_reused_parent, 2);
		assert_eq!(serial.metrics.pdu_load_calls, 2);
		assert_eq!(serial.metrics.pdu_load_db_calls, 0);
		assert_eq!(serial.metrics.pdu_load_multi_get_calls, 0);
		assert_eq!(serial.metrics.pdu_load_keys, 14);
		assert_eq!(serial.metrics.pdu_cache_hits, 14);
		assert_eq!(serial.metrics.pdu_cache_misses, 0);
		assert_eq!(serial.pdu_preload_matched, 14);
		assert!(serial.metrics.peak_live_replay_nodes < serial.timeline_events);

		let parallel = audit_database_config(&db, &AuditConfig {
			room_filter: None,
			selected_rooms: None,
			samples_limit: 10,
			suspects_path: Some(parallel_suspects.to_str().unwrap()),
			jobs: 4,
			pdu_cache_bytes: DEFAULT_PDU_CACHE_BYTES,
			trace_room: None,
			trace_output: None,
			state_output: None,
			checkpoint: None,
			resume: false,
		})
		.unwrap();
		assert_reports_match(&serial, &parallel);
		assert_eq!(
			std::fs::read(&serial_suspects).unwrap(),
			std::fs::read(&parallel_suspects).unwrap()
		);

		let selected: HashSet<String> = ["!room-a:test".to_owned()].into_iter().collect();
		let partial = audit_database_config(&db, &AuditConfig {
			room_filter: None,
			selected_rooms: Some(&selected),
			samples_limit: 10,
			suspects_path: Some(first_suspects.to_str().unwrap()),
			jobs: 2,
			pdu_cache_bytes: DEFAULT_PDU_CACHE_BYTES,
			trace_room: None,
			trace_output: None,
			state_output: None,
			checkpoint: Some(&checkpoint),
			resume: false,
		})
		.unwrap();
		assert_eq!(partial.rooms, 1);
		let mut file = OpenOptions::new().append(true).open(&checkpoint).unwrap();
		file.write_all(b"{\"version\":1,\"short_room\":").unwrap();
		drop(file);

		let resumed = audit_database_config(&db, &AuditConfig {
			room_filter: None,
			selected_rooms: None,
			samples_limit: 10,
			suspects_path: Some(resume_suspects.to_str().unwrap()),
			jobs: 4,
			pdu_cache_bytes: DEFAULT_PDU_CACHE_BYTES,
			trace_room: None,
			trace_output: None,
			state_output: None,
			checkpoint: Some(&checkpoint),
			resume: true,
		})
		.unwrap();
		assert_reports_match(&serial, &resumed);
		assert_eq!(
			std::fs::read(&serial_suspects).unwrap(),
			std::fs::read(&resume_suspects).unwrap()
		);
		let lines = std::fs::read_to_string(&checkpoint)
			.unwrap()
			.lines()
			.map(str::to_owned)
			.collect::<Vec<_>>();
		assert_eq!(lines.len(), 2);
		for line in &lines {
			parse_checkpoint_room(line).unwrap();
		}

		let resumed_again = audit_database_config(&db, &AuditConfig {
			room_filter: None,
			selected_rooms: None,
			samples_limit: 10,
			suspects_path: Some(resume_again_suspects.to_str().unwrap()),
			jobs: 3,
			pdu_cache_bytes: DEFAULT_PDU_CACHE_BYTES,
			trace_room: None,
			trace_output: None,
			state_output: None,
			checkpoint: Some(&checkpoint),
			resume: true,
		})
		.unwrap();
		assert_reports_match(&serial, &resumed_again);
		assert_eq!(
			std::fs::read(&serial_suspects).unwrap(),
			std::fs::read(&resume_again_suspects).unwrap()
		);
		assert_eq!(
			std::fs::read_to_string(&checkpoint)
				.unwrap()
				.lines()
				.count(),
			2
		);

		let trace_path = base.join("trace-room-a.jsonl");
		let traced = audit_database_config(&db, &AuditConfig {
			room_filter: None,
			selected_rooms: None,
			samples_limit: 10,
			suspects_path: None,
			jobs: 1,
			pdu_cache_bytes: DEFAULT_PDU_CACHE_BYTES,
			trace_room: Some("!room-a:test"),
			trace_output: Some(&trace_path),
			state_output: None,
			checkpoint: None,
			resume: false,
		})
		.unwrap();
		assert_reports_match(&serial, &traced);
		let trace_lines = std::fs::read_to_string(&trace_path)
			.unwrap()
			.lines()
			.map(str::to_owned)
			.collect::<Vec<_>>();
		assert_eq!(trace_lines.len(), 3);
		let trace_mismatch = rezzy::JsonValue::parse(&trace_lines[0]).unwrap();
		assert_eq!(trace_mismatch.get("kind").and_then(|value| value.as_str()), Some("mismatch"));
		assert_eq!(
			trace_mismatch
				.get("details_included")
				.and_then(|value| value.as_bool()),
			Some(true)
		);
		assert_eq!(
			trace_mismatch
				.get("diffs_truncated")
				.and_then(|value| value.as_bool()),
			Some(false)
		);
		assert!(
			trace_mismatch
				.get("diffs")
				.and_then(|value| value.as_array())
				.is_some_and(|diffs| !diffs.is_empty())
		);
		let trace_reverse = rezzy::JsonValue::parse(&trace_lines[1]).unwrap();
		assert_eq!(
			trace_reverse.get("kind").and_then(|value| value.as_str()),
			Some("reverse_match")
		);
		assert_eq!(trace_reverse.get("legacy_before"), trace_mismatch.get("legacy_before"));
		assert_eq!(
			trace_reverse
				.get("mismatch_count")
				.and_then(|value| value.as_u64()),
			Some(1)
		);
		assert!(
			trace_reverse
				.get("matches")
				.and_then(|value| value.as_array())
				.is_some()
		);
		let trace_summary = rezzy::JsonValue::parse(&trace_lines[2]).unwrap();
		assert_eq!(trace_summary.get("kind").and_then(|value| value.as_str()), Some("summary"));
		assert_eq!(
			trace_summary
				.get("mismatches")
				.and_then(|value| value.as_u64()),
			Some(1)
		);
		assert_eq!(
			trace_summary
				.get("first_mismatch")
				.and_then(|value| value.as_str()),
			Some("$a_topic:test")
		);

		let state_path = base.join("state-room-a.jsonl");
		audit_database_config(&db, &AuditConfig {
			room_filter: Some("!room-a:test"),
			selected_rooms: None,
			samples_limit: 10,
			suspects_path: None,
			jobs: 1,
			pdu_cache_bytes: DEFAULT_PDU_CACHE_BYTES,
			trace_room: None,
			trace_output: None,
			state_output: Some(&state_path),
			checkpoint: None,
			resume: false,
		})
		.unwrap();
		let state_lines = std::fs::read_to_string(&state_path)
			.unwrap()
			.lines()
			.map(|line| rezzy::JsonValue::parse(line).unwrap())
			.collect::<Vec<_>>();
		assert_eq!(state_lines.len(), 8);
		assert_eq!(
			state_lines[7].get("kind").and_then(|value| value.as_str()),
			Some("final_state")
		);
		assert!(
			state_lines[7]
				.get("state_after")
				.and_then(|value| value.as_str())
				.is_some()
		);
		assert_eq!(
			state_lines[0]
				.get("event_id")
				.and_then(|value| value.as_str()),
			Some("$a_create:test")
		);
		assert_eq!(
			state_lines[0]
				.get("allowed")
				.and_then(|value| value.as_bool()),
			Some(true)
		);
		assert!(
			state_lines[0]
				.get("state_before")
				.and_then(|value| value.as_str())
				.is_some()
		);
		assert!(
			state_lines[0]
				.get("state_after")
				.and_then(|value| value.as_str())
				.is_some()
		);

		drop(db);
		let _ = std::fs::remove_dir_all(&base);
	}

	#[test]
	fn batched_pdu_load_preserves_fallback_precedence() {
		let dir = std::env::temp_dir()
			.join(format!("conduwuit-legacy-audit-pdu-batch-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(&dir).unwrap();
		let cfs = ["eventid_pdu", "eventid_pduid", "pduid_pdu", "eventid_outlierpdu"];
		let mut options = Options::default();
		options.create_if_missing(true);
		options.create_missing_column_families(true);
		let db = DB::open_cf(&options, &dir, cfs).unwrap();
		let cf = |name: &str| db.cf_handle(name).unwrap();
		db.put_cf(cf("eventid_pdu"), b"$primary", b"primary-body")
			.unwrap();
		db.put_cf(cf("eventid_outlierpdu"), b"$primary", b"outlier")
			.unwrap();
		db.put_cf(cf("eventid_pduid"), b"$mapped", b"pdu1").unwrap();
		db.put_cf(cf("pduid_pdu"), b"pdu1", b"mapped-body").unwrap();
		db.put_cf(cf("eventid_outlierpdu"), b"$mapped", b"outlier")
			.unwrap();
		db.put_cf(cf("eventid_pduid"), b"$fallback", b"missing-pdu")
			.unwrap();
		db.put_cf(cf("eventid_outlierpdu"), b"$fallback", b"outlier-body")
			.unwrap();
		db.put_cf(cf("eventid_outlierpdu"), b"$outlier", b"outlier-only")
			.unwrap();

		let ids = [
			"$primary".to_owned(),
			"$mapped".to_owned(),
			"$fallback".to_owned(),
			"$outlier".to_owned(),
			"$missing".to_owned(),
		];
		let loaded = load_raw_pdus(&db, &ids).unwrap();
		assert_eq!(loaded, vec![
			Some(b"primary-body".to_vec()),
			Some(b"mapped-body".to_vec()),
			Some(b"outlier-body".to_vec()),
			Some(b"outlier-only".to_vec()),
			None,
		]);

		drop(db);
		let _ = std::fs::remove_dir_all(&dir);
	}

	#[test]
	fn rooms_file_skips_blank_and_comment_lines() {
		let path = std::env::temp_dir()
			.join(format!("conduwuit-legacy-audit-rooms-{}.txt", std::process::id()));
		std::fs::write(&path, "# audit rooms\n\n!a:test\n  !b:test  \n").unwrap();
		let rooms = read_rooms_file(&path).unwrap();
		assert_eq!(rooms, vec!["!a:test".to_owned(), "!b:test".to_owned()]);
		let _ = std::fs::remove_file(&path);
	}
}
