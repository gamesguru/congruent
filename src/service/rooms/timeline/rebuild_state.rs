use std::{
	collections::{HashMap, HashSet},
	mem::size_of,
	time::Instant,
};

use conduwuit::utils::timeline_sorter::sort_timeline_events;
use conduwuit_core::{
	Result, debug, err, info,
	info::room_version::is_msc3389,
	matrix::{StateKey, event::Event, state_res::StateMap},
	rt::JoinHandle,
	warn,
};
use conduwuit_mtxdb::lattice::LatticeDelta;
use rezzy::bitmap::Bitmap;
use slipstream::{
	EventId, OwnedEventId, OwnedRoomId, OwnedUserId, RoomId, RoomVersionId,
	events::{StateEventType, TimelineEventType, room::create::RoomCreateEventContent},
};

use super::data::{EventBodyError, TimelineReadDiagnostics};
use crate::rooms::{
	self,
	state_hamt::{StateHamtKey, StateHamtValue, hamt_key},
};

/// Event metadata extracted during Phase 1 streaming.
/// Carries auth_events and (event_type, state_key) so we never need to load
/// full PduEvents into RAM during the walk. Only fork resolution (rare) needs
/// on-demand DB reads.
/// (event_id, prev_events, auth_events, Option<(event_type, state_key)>, depth)
type EventMeta = (
	OwnedEventId,
	Vec<OwnedEventId>,
	Vec<OwnedEventId>,
	Option<(String, String)>,
	u64,
);

/// Maximum number of event IDs listed per category in an audit report.
const MAX_AUDIT_SAMPLES: usize = 20;

/// Read-only comparison between stored per-event state roots and state replayed
/// from each event's predecessors in the timeline.
#[derive(Debug, Clone)]
pub struct StateAuditReport {
	pub room_id: OwnedRoomId,
	pub total: usize,
	pub verified: usize,
	/// Events whose replay depends on missing or unverified predecessor history.
	pub unverified: usize,
	/// Events reconstructed only from an explicit provisional current-state
	/// anchor. These are never historical authorization evidence.
	pub provisionally_anchored: usize,
	pub mismatched: usize,
	pub missing_roots: usize,
	pub unauthorized: usize,
	pub unverifiable: usize,
	pub index_errors: usize,
	pub malformed_entries: usize,
	pub mismatched_samples: Vec<OwnedEventId>,
	pub missing_root_samples: Vec<OwnedEventId>,
	pub unauthorized_samples: Vec<OwnedEventId>,
	pub unverifiable_samples: Vec<OwnedEventId>,
	pub reader_samples: Vec<String>,
	pub replay_error: Option<String>,
}

impl StateAuditReport {
	fn record_sample(samples: &mut Vec<OwnedEventId>, event_id: &OwnedEventId) {
		if samples.len() < MAX_AUDIT_SAMPLES {
			samples.push(event_id.clone());
		}
	}
}

/// Outcome of rebuilding one room's current state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateRebuildStatus {
	/// The current state was rebuilt and published from verified live tips.
	Completed,
	/// Live tips depend on unverified history, so the existing current root was
	/// preserved as an explicitly provisional state snapshot and is not
	/// historical authorization evidence.
	ProvisionallyRecovered,
	/// Live tips depend on unverified history and no readable existing current
	/// root could be preserved. No current state was published.
	Incomplete,
}

/// Summary of one room rebuild, with verified and unverified event counts kept
/// separate from provisional anchoring.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StateRebuildReport {
	pub status: StateRebuildStatus,
	pub total: usize,
	pub verified: usize,
	pub unverified: usize,
	/// Timeline events whose bodies could not be read or parsed. They are
	/// treated as missing history and force the room off a verified rebuild.
	pub unreadable: usize,
	pub provisionally_anchored: usize,
}

#[derive(Debug, Clone)]
pub struct StateRepairChange {
	pub event_id: OwnedEventId,
	pub before_digest: [u8; 32],
	pub after_digest: [u8; 32],
	pub before_root: [u8; 32],
	pub after_root: [u8; 32],
}

/// Result of repairing stored historical state associations in one room.
#[derive(Debug, Clone)]
pub struct StateRepairReport {
	pub room_id: OwnedRoomId,
	pub audit: StateAuditReport,
	pub repaired: usize,
	pub quarantined: usize,
	pub repaired_samples: Vec<StateRepairChange>,
	pub quarantined_samples: Vec<(OwnedEventId, String)>,
	pub fail_closed: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplayOutcome {
	Verified,
	Mismatched,
	MissingRoot,
	Unauthorized,
	Unverifiable,
	UnverifiableMissingPredecessor,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReplayTaint {
	Clean,
	MissingPredecessor,
	Untrusted,
}

impl ReplayTaint {
	fn combine(self, other: Self) -> Self {
		use ReplayTaint::{Clean, MissingPredecessor, Untrusted};
		match (self, other) {
			| (Untrusted, _) | (_, Untrusted) => Untrusted,
			| (MissingPredecessor, _) | (_, MissingPredecessor) => MissingPredecessor,
			| (Clean, Clean) => Clean,
		}
	}
}

#[derive(Clone)]
struct MismatchReplay {
	before: rezzy::SharedState<String>,
	after: rezzy::SharedState<String>,
	prev: Vec<OwnedEventId>,
	state_key: Option<(String, String)>,
	stored_root: rezzy::hamt::RootHandle,
	stored_digest: [u8; 32],
	digest_after: [u8; 32],
}

#[derive(Clone)]
struct MissingRootReplay {
	before: rezzy::SharedState<String>,
	after: rezzy::SharedState<String>,
	prev: Vec<OwnedEventId>,
	state_key: Option<(String, String)>,
	digest_after: [u8; 32],
}

struct ReplayData {
	report: StateAuditReport,
	outcomes: Vec<(OwnedEventId, ReplayOutcome)>,
	verified_roots: HashMap<OwnedEventId, rezzy::hamt::RootHandle>,
	mismatches: HashMap<OwnedEventId, MismatchReplay>,
	missing_roots: HashMap<OwnedEventId, MissingRootReplay>,
}

fn typed_unverifiable(report: &mut StateAuditReport, event_id: &OwnedEventId) {
	report.unverifiable = report.unverifiable.saturating_add(1);
	StateAuditReport::record_sample(&mut report.unverifiable_samples, event_id);
}

struct AuditStateProvider<'a> {
	state: &'a rezzy::SharedState<String>,
	events: &'a HashMap<String, rezzy::LeanEvent>,
}

impl rezzy::auth::StateProvider<String> for AuditStateProvider<'_> {
	fn get_event(&self, event_type: &str, state_key: &str) -> Option<&rezzy::LeanEvent<String>> {
		let key = (rezzy::EventType::from(event_type.to_owned()), state_key.to_owned());
		let event_id = self.state.get(&key)?;
		self.events.get(event_id)
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AuditAuthOutcome {
	Allowed,
	Denied,
	Unverifiable,
}

fn audit_auth_check(
	event: &rezzy::LeanEvent<String>,
	state: &rezzy::SharedState<String>,
	events: &HashMap<String, rezzy::LeanEvent>,
	room_version: &RoomVersionId,
) -> AuditAuthOutcome {
	if event.event_type != "m.room.create" {
		let create_key = (rezzy::EventType::from("m.room.create".to_owned()), String::new());
		if state.get(&create_key).is_none() {
			return AuditAuthOutcome::Unverifiable;
		}
	}
	let provider = AuditStateProvider { state, events };
	let version = rooms::auth_adapter::to_state_res_version(room_version);
	let result = if is_msc3389(room_version) {
		rezzy::auth::check_auth_with_rules::<rezzy::unstable::msc3389::Msc3389, _>(
			event, &provider, version, None,
		)
	} else {
		rezzy::auth::check_auth(event, &provider, version, None)
	};
	match result {
		| Ok(()) => AuditAuthOutcome::Allowed,
		| Err(
			rezzy::auth::AuthError::MissingAuthEvent(_)
			| rezzy::auth::AuthError::MissingCreate
			| rezzy::auth::AuthError::UnsupportedOverlays { .. },
		) => AuditAuthOutcome::Unverifiable,
		| Err(rezzy::auth::AuthError::InvalidSyntax(message))
			if message.contains("resolver version is not admitted")
				|| message.contains("missing m.room.create in room state") =>
			AuditAuthOutcome::Unverifiable,
		| Err(_) => AuditAuthOutcome::Denied,
	}
}

fn shared_state_lattice(state: &rezzy::SharedState<String>) -> rezzy::incremental::LtHash {
	let mut lattice = rezzy::incremental::LtHash::default();
	for ((kind, key), event_id) in state {
		lattice.insert(kind.as_str(), key.as_str(), event_id.as_str());
	}
	lattice
}

fn shared_state_digest(state: &rezzy::SharedState<String>) -> [u8; 32] {
	shared_state_lattice(state).digest()
}

fn shared_state_entries(
	state: &rezzy::SharedState<String>,
) -> Vec<(StateHamtKey, StateHamtValue)> {
	state
		.iter()
		.map(|((kind, key), event_id)| {
			let event_type = StateEventType::from(kind.as_str().to_owned());
			let state_key = StateKey::from(key.clone());
			(hamt_key(&event_type, &state_key), event_id.clone())
		})
		.collect()
}

fn hex_bytes(bytes: &[u8]) -> String {
	let mut out = String::with_capacity(bytes.len().saturating_mul(2));
	for byte in bytes {
		use std::fmt::Write as _;
		let _ = write!(out, "{byte:02x}");
	}
	out
}

fn shared_to_state_map(state: &rezzy::SharedState<String>) -> StateMap<OwnedEventId> {
	state
		.iter()
		.filter_map(|((kind, key), event_id)| {
			let event_id = OwnedEventId::parse(event_id.as_str()).ok()?;
			Some((
				(StateEventType::from(kind.to_string()), StateKey::from(key.clone())),
				event_id,
			))
		})
		.collect()
}

fn state_map_to_shared(state: StateMap<OwnedEventId>) -> rezzy::SharedState<String> {
	state
		.into_iter()
		.map(|((kind, key), event_id)| {
			(
				(rezzy::EventType::from(kind.to_string()), key.to_string()),
				event_id.to_string(),
			)
		})
		.collect()
}

fn timeline_has_cycle(events_meta: &[EventMeta], event_set: &HashSet<OwnedEventId>) -> bool {
	let mut indegree: HashMap<&OwnedEventId, usize> =
		events_meta.iter().map(|(eid, ..)| (eid, 0_usize)).collect();
	let mut children: HashMap<&OwnedEventId, Vec<&OwnedEventId>> = HashMap::new();
	for (eid, prev, ..) in events_meta {
		for parent in prev {
			if event_set.contains(parent) {
				*indegree.entry(eid).or_default() = indegree
					.get(eid)
					.copied()
					.unwrap_or_default()
					.saturating_add(1);
				children.entry(parent).or_default().push(eid);
			}
		}
	}
	let mut ready: Vec<&OwnedEventId> = indegree
		.iter()
		.filter_map(|(eid, degree)| (*degree == 0).then_some(*eid))
		.collect();
	let mut processed = 0_usize;
	while let Some(eid) = ready.pop() {
		processed = processed.saturating_add(1);
		if let Some(next) = children.get(eid) {
			for child in next {
				if let Some(degree) = indegree.get_mut(child) {
					*degree = degree.saturating_sub(1);
					if *degree == 0 {
						ready.push(child);
					}
				}
			}
		}
	}
	processed != events_meta.len()
}

/// Safe u32 -> usize for Vec indexing of bitmap indices.
#[inline]
fn to_usize(v: u32) -> usize { usize::try_from(v).expect("u32 fits in usize") }

/// Verdict flags for the timeline events being replayed.
#[derive(Default)]
struct RebuildVerdicts {
	rejected_ids: HashSet<OwnedEventId>,
	soft_failed_ids: HashSet<OwnedEventId>,
}

/// Shared context threaded through all phases of rebuild_state.
/// Metadata carries everything needed for the walk; state event PDUs
/// are kept in-memory so fork resolution never hits RocksDB.
struct RebuildCtx {
	room_version: RoomVersionId,
	state_res_version: rezzy::StateResVersion,
	events_meta: Vec<EventMeta>,
	event_set: HashSet<OwnedEventId>,
	eid_to_idx: HashMap<OwnedEventId, u32>,
	idx_to_eid: Vec<OwnedEventId>,
	auth_chain_bitmaps: Vec<Bitmap>,
	/// Whether an event's auth chain is incomplete because it references a
	/// missing event or a cycle. Fork resolution must not certify a merge whose
	/// auth context is incomplete or contains untrusted records.
	auth_chain_incomplete: Vec<bool>,
	/// State event PDUs indexed by the same u32 as eid_to_idx.
	/// `None` for message events (never needed for resolution).
	state_pdus: Vec<Option<rezzy::LeanEvent>>,
	/// Rejected events never contribute to state. In a rebuild, this includes
	/// unauthorized events without a stored verdict.
	rejected_ids: HashSet<OwnedEventId>,
	/// Events whose historical state cannot be verified because a predecessor is
	/// missing or itself unverified. Their roots are not published and any
	/// current state depending on them is left unchanged.
	unverified_ids: HashSet<OwnedEventId>,
	/// Events with a state event before them whose auth chain is incomplete.
	/// Their own state is known, but it cannot be resolved against another.
	unresolvable_ids: HashSet<OwnedEventId>,
	/// Soft-failed events contribute to the state of the events after them, but
	/// are not forward extremities.
	soft_failed_ids: HashSet<OwnedEventId>,
	/// Timeline events whose bodies were unusable. They are omitted from the
	/// replay graph, marked unverified, and treated as missing history.
	unreadable_ids: Vec<OwnedEventId>,
}

impl RebuildCtx {
	fn auth_chain_contains_untrusted(&self, idx: u32, untrusted: &HashSet<OwnedEventId>) -> bool {
		for auth_idx in &self.auth_chain_bitmaps[to_usize(idx)] {
			let auth_usize = to_usize(auth_idx);
			if self
				.auth_chain_incomplete
				.get(auth_usize)
				.copied()
				.unwrap_or(true)
				|| untrusted.contains(&self.idx_to_eid[auth_usize])
			{
				return true;
			}
		}
		false
	}

	/// Whether fork resolution for a merge depends on an incomplete auth chain
	/// or on events which were rejected or could not be verified. Such a merge and its descendants must be unverifiable.
	fn fork_resolution_untrusted(
		&self,
		merge_event_id: &OwnedEventId,
		fork_states: &[&StateMap<OwnedEventId>],
		untrusted: &HashSet<OwnedEventId>,
	) -> bool {
		let Some(&merge_idx) = self.eid_to_idx.get(merge_event_id) else {
			return true;
		};
		if self.auth_chain_incomplete[to_usize(merge_idx)]
			|| self.auth_chain_contains_untrusted(merge_idx, untrusted)
		{
			return true;
		}

		for map in fork_states {
			for event_id in map.values() {
				let Some(&idx) = self.eid_to_idx.get(event_id) else {
					return true;
				};
				if self.auth_chain_incomplete[to_usize(idx)]
					|| untrusted.contains(event_id)
					|| self.auth_chain_contains_untrusted(idx, untrusted)
				{
					return true;
				}
			}
		}
		false
	}
}

fn pdu_to_lean(pdu: &conduwuit::PduEvent, room_id: &RoomId) -> rezzy::LeanEvent {
	let content_val =
		rezzy::JsonValue::parse(pdu.content.get()).expect("PDU content must be valid JSON");
	let power_level = content_val
		.get("power_level")
		.and_then(|pl| {
			pl.as_i64()
				.or_else(|| pl.as_str().and_then(|s| s.parse().ok()))
		})
		.unwrap_or(0);
	rezzy::LeanEvent {
		event_id: pdu.event_id.to_string(),
		event_type: pdu.kind.to_string(),
		state_key: pdu.state_key.as_ref().map(|k| format!("{k}")),
		power_level,
		origin_server_ts: pdu.origin_server_ts,
		sender: pdu.sender.to_string(),
		content: content_val,
		prev_events: pdu.prev_events.iter().map(|id| format!("{id}")).collect(),
		auth_events: pdu.auth_events.iter().map(|id| format!("{id}")).collect(),
		depth: pdu.depth,
		room_id: Some(rezzy::RoomId::new(room_id.as_str())),
		..Default::default()
	}
}

impl super::Service {
	/// Rebuilds room state entirely in-memory, then batch-writes the result to
	/// DB. Memory usage is dominated by metadata vectors and state groups, NOT
	/// by full PduEvent JSON. For a 60K-event room this uses ~50MB instead of
	/// the previous ~4GB.
	///
	/// Rejected events are excluded from state resolution. Soft-failed events
	/// take part in it like any other, because later events may build on them.
	/// Neither counts as one of the room's latest events. A rebuild does not
	/// change verdicts: being in the timeline does not make up for a rejection.
	///
	/// Events which fail authorization are treated as rejected, but this is only
	/// logged, not stored. The events after them are judged by themselves. Events
	/// whose history is incomplete are marked unverified and never supply
	/// historical roots or fabricated current state. Their events remain visible
	/// subject to independently established visibility.
	pub async fn rebuild_state(&self, room_id: &RoomId) -> Result<()> {
		let _ = self.rebuild_state_report(room_id).await?;
		Ok(())
	}

	/// Rebuild a room and report whether its current state was completed,
	/// preserved provisionally, or left incomplete. Callers such as migrations
	/// use this to avoid treating skipped rooms as rebuilt.
	pub async fn rebuild_state_report(&self, room_id: &RoomId) -> Result<StateRebuildReport> {
		let ctx = self.build_rebuild_ctx(room_id).await?;
		let unreadable = ctx.unreadable_ids.len();
		let total = ctx.events_meta.len().saturating_add(unreadable);
		let unverified = ctx.unverified_ids.len();
		let verified = total.saturating_sub(unverified).saturating_sub(unreadable);
		info!(
			%room_id,
			total,
			verified,
			unverified,
			unreadable,
			provisionally_anchored = 0,
			"rebuild_state: historical provenance counts"
		);

		// Phase 3+4: In-memory state walk with eviction + inline DB writes
		eprintln!("[rebuild_state] Phase 3+4: walk and write...");
		let event_root = Box::pin(self.rebuild_walk_and_write(room_id, &ctx)).await?;
		eprintln!("[rebuild_state] Phase 3+4 done: {} roots computed", event_root.len());

		// Do not publish current state when a live extremity depends on missing
		// or unverified history. Preserve an existing readable current root only
		// as an explicitly provisional snapshot; otherwise leave the room
		// incomplete and blocked from state writes.
		let stored_tips = self
			.services
			.state
			.try_get_forward_extremities(room_id)
			.await?;
		let LiveTips { tips: live_tips, missing, left_out } =
			reconcile_live_tips(&ctx, &stored_tips);
		if !missing.is_empty() || !left_out.is_empty() {
			warn!(
				%room_id,
				stored = stored_tips.len(),
				live = live_tips.len(),
				?missing,
				left_out = left_out.len(),
				"rebuild_state: the stored forward extremities differ from the ends of the \
				 timeline"
			);
		}
		// Resolving different states needs all of the auth chains behind them.
		let needs_resolution = live_tips
			.iter()
			.filter_map(|eid| event_root.get(eid))
			.collect::<HashSet<_>>()
			.len() > 1;
		if unreadable > 0
			|| !missing.is_empty()
			|| live_tips.iter().any(|eid| {
				ctx.unverified_ids.contains(eid)
					|| needs_resolution && ctx.unresolvable_ids.contains(eid)
			}) {
			let status = self
				.preserve_unverified_current_state(room_id, &ctx, &live_tips)
				.await?;
			warn!(
				%room_id,
				?status,
				unverified_events = ctx.unverified_ids.len(),
				unreadable_events = unreadable,
				live_extremities = live_tips.len(),
				"rebuild_state: leaving current room state unverified because live extremities \
				 depend on unverified history"
			);
			return Ok(StateRebuildReport {
				status,
				total,
				verified,
				unverified,
				unreadable,
				provisionally_anchored: 0,
			});
		}

		// Phase 5: Final multi-head extremity merge
		eprintln!("[rebuild_state] Phase 5: merge extremities...");
		let current_root =
			self.rebuild_merge_extremities(room_id, &ctx, &event_root, &live_tips)?;
		eprintln!("[rebuild_state] Phase 5 done");

		// Phase 6: Apply final state. This mirrors the legacy `force_state_quiet`
		// admin bypass: commit the rebuilt root and refresh the joined count
		// without running the full added/removed cache delta (`force_state`
		// would resolve and fan out every state event, which can fail on state
		// events that only exist as outliers). Callers that need the derived
		// membership cache rebuilt run `reconcile_membership` afterwards.
		let state_lock = self.services.state.mutex.lock(room_id).await;
		self.services.state.set_room_state_hamt_after_rebuild(
			room_id,
			&current_root,
			&state_lock,
			&[],
		)?;
		self.services.state_cache.update_joined_count(room_id).await;
		self.services.state.clear_state_rebuild_pending(room_id);
		self.services.state.clear_room_state_provisional(room_id);

		eprintln!("[rebuild_state] Phase 6 done: state applied");
		Ok(StateRebuildReport {
			status: StateRebuildStatus::Completed,
			total,
			verified,
			unverified,
			unreadable,
			provisionally_anchored: 0,
		})
	}

	/// Handle unverified live tips without fabricating current state. An existing
	/// current root is preserved only when its encoding is readable under the
	/// current format and it has a create event. It is then marked as provisional
	/// and serves as current state only, so that the room stays usable. Otherwise
	/// the room is blocked from state writes, which would build on nothing.
	///
	/// Failing to read the database is an error, not a room without state.
	async fn preserve_unverified_current_state(
		&self,
		room_id: &RoomId,
		ctx: &RebuildCtx,
		live_tips: &[OwnedEventId],
	) -> Result<StateRebuildStatus> {
		let state = &self.services.state;
		let blocked = state.is_state_repair_blocked(room_id);
		let root = if blocked {
			None
		} else {
			state.stored_room_root(room_id).await?
		};
		let usable = match root {
			| Some(root) if self.is_state_of_room(room_id, &root, ctx)? => Some(root),
			| _ => None,
		};

		// New events build on the live tips, so they are at least as deep.
		let live_tips: HashSet<&OwnedEventId> = live_tips.iter().collect();
		let depth = ctx
			.events_meta
			.iter()
			.filter(|(eid, ..)| live_tips.contains(eid))
			.map(|(.., depth)| *depth)
			.max()
			.unwrap_or(u64::MAX);
		let last = self.last_timeline_count(room_id).await?;

		let Some(root) = usable else {
			if !blocked
				&& let Some((entries, lattice)) =
					self.read_legacy_current_state(room_id, ctx).await?
			{
				state
					.publish_legacy_provisional_state(room_id, entries, &lattice, last, depth)?;
				warn!(
					%room_id,
					"rebuild_state: recovered legacy current state as provisional"
				);
				state.clear_state_rebuild_pending(room_id);
				return Ok(StateRebuildStatus::ProvisionallyRecovered);
			}
			state.mark_state_rebuild_pending(room_id);
			return Ok(StateRebuildStatus::Incomplete);
		};

		state.mark_room_state_provisional(room_id, &root, last, depth)?;
		state.clear_state_rebuild_pending(room_id);
		Ok(StateRebuildStatus::ProvisionallyRecovered)
	}

	/// Resolve the room's current state from the legacy `roomid_shortstatehash`
	/// and `shortstatehash_statediff` maps. The result is only usable as
	/// provisional current state. Missing, malformed, cyclic or unresolvable
	/// legacy state yields `None`; database read failures propagate.
	async fn read_legacy_current_state(
		&self,
		room_id: &RoomId,
		ctx: &RebuildCtx,
	) -> Result<Option<(Vec<(StateHamtKey, StateHamtValue)>, rezzy::incremental::LtHash)>> {
		let room_map = self.db.db.deprecated("roomid_shortstatehash")?;
		let raw = match room_map.get(room_id.as_bytes()).await {
			| Ok(raw) => raw,
			| Err(error) if error.is_not_found() => return Ok(None),
			| Err(error) => return Err(error),
		};
		let bytes: &[u8] = &raw;
		let Ok(hash_bytes) = <[u8; size_of::<u64>()]>::try_from(bytes) else {
			warn!(%room_id, "rebuild_state: malformed legacy room state hash");
			return Ok(None);
		};
		let mut state_hash = u64::from_be_bytes(hash_bytes);

		let diff_map = self.db.db.deprecated("shortstatehash_statediff")?;
		let mut seen: HashSet<u64> = HashSet::new();
		let mut stack = Vec::new();
		loop {
			if !seen.insert(state_hash) {
				warn!(%room_id, state_hash, "rebuild_state: legacy state diff cycle");
				return Ok(None);
			}
			let raw = match diff_map.get(&state_hash.to_be_bytes()).await {
				| Ok(raw) => raw,
				| Err(error) if error.is_not_found() => {
					warn!(%room_id, state_hash, "rebuild_state: legacy state diff is missing");
					return Ok(None);
				},
				| Err(error) => return Err(error),
			};
			let Some(diff) = parse_legacy_state_diff(&raw) else {
				warn!(%room_id, state_hash, "rebuild_state: malformed legacy state diff");
				return Ok(None);
			};
			let parent = diff.parent;
			stack.push(diff);
			match parent {
				| Some(parent) => state_hash = parent,
				| None => break,
			}
		}

		let mut full_state: HashSet<[u8; 16]> = HashSet::new();
		for diff in stack.iter().rev() {
			for removed in &diff.removed {
				full_state.remove(removed);
			}
			for added in &diff.added {
				full_state.insert(*added);
			}
		}

		let mut state: StateMap<OwnedEventId> = StateMap::new();
		for entry in &full_state {
			let short_state_key =
				u64::from_be_bytes(entry[..8].try_into().expect("eight-byte short state key"));
			let short_event_id =
				u64::from_be_bytes(entry[8..].try_into().expect("eight-byte short event id"));
			let Some((event_type, state_key)) = self
				.services
				.short
				.get_statekey_from_short_if_present(short_state_key)?
			else {
				warn!(
					%room_id,
					short_state_key,
					"rebuild_state: legacy state key has no short-ID mapping"
				);
				return Ok(None);
			};
			let Some(event_id) = self
				.services
				.short
				.get_eventid_from_short_if_present(short_event_id)?
			else {
				warn!(
					%room_id,
					short_event_id,
					"rebuild_state: legacy state event has no short-ID mapping"
				);
				return Ok(None);
			};
			if state.insert((event_type, state_key), event_id).is_some() {
				warn!(%room_id, "rebuild_state: legacy state has duplicate state keys");
				return Ok(None);
			}
		}

		if !self.is_state_map_of_room(room_id, &state, ctx)? {
			return Ok(None);
		}

		let mut lattice = rezzy::incremental::LtHash::default();
		let mut entries = Vec::with_capacity(state.len());
		for ((event_type, state_key), event_id) in state {
			let (event_type, state_key) = (event_type.to_string(), state_key.to_string());
			lattice.insert(event_type.as_str(), state_key.as_str(), event_id.as_str());
			entries.push(((event_type, state_key), event_id.to_string()));
		}
		Ok(Some((entries, lattice)))
	}

	/// Whether a stored state can be read, and has the create event of this very
	/// room. Fails only if the database cannot be read.
	fn is_state_of_room(
		&self,
		room_id: &RoomId,
		root: &rezzy::hamt::RootHandle,
		ctx: &RebuildCtx,
	) -> Result<bool> {
		let structural_key = rooms::state_hamt::room_structural_key(room_id);
		let Some(leaves) = self.services.state_hamt.store.collect_entries_if_readable(
			room_id.as_bytes(),
			&structural_key,
			&root.structural_hash,
		)?
		else {
			return Ok(false);
		};
		let state: Result<StateMap<OwnedEventId>> = leaves
			.iter()
			.map(|(key, value)| {
				self.services
					.state_hamt
					.parse_entry_in(&ctx.room_version, key, value)
			})
			.collect();
		let state = match state {
			| Ok(state) => state,
			| Err(error) => {
				warn!(%room_id, %error, "rebuild_state: the stored state has an invalid entry");
				return Ok(false);
			},
		};
		self.is_state_map_of_room(room_id, &state, ctx)
	}

	/// Whether every state entry decodes as a state event for this room, and the
	/// state has a valid create event. Fails only if the database cannot be read.
	fn is_state_map_of_room(
		&self,
		room_id: &RoomId,
		state: &StateMap<OwnedEventId>,
		ctx: &RebuildCtx,
	) -> Result<bool> {
		const SNAPSHOT_BATCH: usize = 1024;

		let entries: Vec<_> = state
			.iter()
			.map(|(key, event_id)| (key.clone(), event_id.clone()))
			.collect();
		let verdicts = self
			.services
			.pdu_metadata
			.get_verdicts(entries.iter().map(|(_, event_id)| event_id))?;
		for (chunk, chunk_verdicts) in entries
			.chunks(SNAPSHOT_BATCH)
			.zip(verdicts.chunks(SNAPSHOT_BATCH))
		{
			let ids: Vec<OwnedEventId> =
				chunk.iter().map(|(_, event_id)| event_id.clone()).collect();
			let pdus = self.db.get_room_event_pdus_batch(room_id, &ids);
			for ((((event_type, state_key), event_id), result), verdict) in
				chunk.iter().zip(pdus).zip(chunk_verdicts.iter())
			{
				let pdu = match result {
					| Ok(pdu) => pdu,
					| Err(EventBodyError::Storage(error)) => {
						return Err(conduwuit::err!(Database(
							"rebuild_state: reading state event {event_id} failed: {error}"
						)));
					},
					| Err(error) => {
						warn!(
							%room_id,
							%event_id,
							%error,
							"rebuild_state: the state references an unreadable event"
						);
						return Ok(false);
					},
				};
				if pdu.room_id_or_hash().as_deref() != Some(room_id) {
					warn!(
						%room_id,
						%event_id,
						"rebuild_state: the state references an event of another room"
					);
					return Ok(false);
				}
				if StateEventType::from(pdu.kind().to_string()) != *event_type
					|| pdu.state_key() != Some(state_key.as_str())
				{
					warn!(
						%room_id,
						%event_id,
						"rebuild_state: the state entry does not match its event's type or key"
					);
					return Ok(false);
				}
				if ctx.rejected_ids.contains(event_id)
					|| verdict
						.as_ref()
						.is_some_and(|verdict| verdict.rejection.is_some())
				{
					warn!(
						%room_id,
						%event_id,
						"rebuild_state: the state references a rejected event"
					);
					return Ok(false);
				}
			}
		}

		let Some(create_id) =
			state.get(&(StateEventType::RoomCreate, StateKey::from(String::new())))
		else {
			warn!(%room_id, "rebuild_state: the state has no create event");
			return Ok(false);
		};
		// Without asserting the room, so that an error is one of reading.
		let create = match self.get_pdu(create_id) {
			| Ok(create) => create,
			| Err(error) if error.is_not_found() => {
				warn!(%room_id, %create_id, "rebuild_state: the create event is missing");
				return Ok(false);
			},
			| Err(error) => return Err(error),
		};
		let same_room = create.kind == TimelineEventType::RoomCreate
			&& create.state_key() == Some("")
			&& create.room_id_or_hash().as_deref() == Some(room_id)
			&& create
				.get_content::<RoomCreateEventContent>()
				.is_ok_and(|content| content.room_version == ctx.room_version)
			&& !ctx.rejected_ids.contains(create_id)
			&& !ctx.events_meta.iter().any(|(eid, _, _, key, _)| {
				key.as_ref()
					.is_some_and(|(kind, _)| kind == "m.room.create")
					&& eid != create_id
					&& !ctx.rejected_ids.contains(eid)
			});
		if !same_room {
			warn!(
				%room_id,
				%create_id,
				"rebuild_state: the stored state belongs to another room"
			);
		}

		Ok(same_room)
	}

	async fn build_rebuild_ctx(&self, room_id: &RoomId) -> Result<RebuildCtx> {
		// Phase 1: Stream events and extract metadata + keep state PDUs
		eprintln!("[rebuild_state] Phase 1: streaming events...");
		let (events_meta, room_version, mut state_pdus, diagnostics, mut verdicts) =
			self.rebuild_stream_events(room_id, false).await?;
		eprintln!("[rebuild_state] Phase 1 done: {} events", events_meta.len());

		let event_set: HashSet<OwnedEventId> =
			events_meta.iter().map(|(eid, ..)| eid.clone()).collect();

		// The timeline sort appends the events of a cycle in arbitrary order, so
		// their state would depend on that order rather than on their parents.
		if timeline_has_cycle(&events_meta, &event_set) {
			return Err(err!(Database(
				"rebuild_state: predecessor graph of {room_id} contains a cycle"
			)));
		}

		// Phase 2b: Pre-compute auth chains bottom-up (iterative DFS)
		eprintln!("[rebuild_state] Phase 2b: computing auth chains...");
		let (eid_to_idx, idx_to_eid, auth_chain_bitmaps, auth_chain_incomplete) =
			Self::rebuild_auth_chains(&events_meta);
		eprintln!("[rebuild_state] Phase 2b done: {} chains", auth_chain_bitmaps.len());

		// Resolution panics on a merge whose auth chains are incomplete, so what the
		// graph alone tells to be unverified is not even computed.
		let mut unverified_ids = events_after_a_gap(&events_meta, &event_set);
		withhold_unresolvable_merges(&events_meta, &auth_chain_incomplete, &mut unverified_ids);
		let targets: Vec<String> = events_meta
			.iter()
			.filter(|(eid, ..)| !unverified_ids.contains(eid))
			.map(|(eid, ..)| eid.to_string())
			.collect();

		let state_res_version = rooms::auth_adapter::try_state_res_version(&room_version)?;
		let events: HashMap<String, rezzy::LeanEvent> = state_pdus
			.iter()
			.flatten()
			.map(|event| (event.event_id.clone(), event.clone()))
			.collect();
		let version = room_version.clone();
		let mut judge = self.services.server.runtime().spawn_blocking(move || {
			find_unauthorized(&version, &targets, events, state_res_version)
		});
		let (mut unauthorized, unverified) = join_resolver(&mut judge).await?;
		for event_id in &unverified {
			unverified_ids.insert(OwnedEventId::parse(event_id.as_str()).map_err(|e| {
				err!(Database("rebuild_state: invalid unverified event ID {event_id}: {e}"))
			})?);
		}
		// Messages were only needed for authorization.
		for event in &mut state_pdus {
			if event
				.as_ref()
				.is_some_and(|event| event.state_key.is_none())
			{
				*event = None;
			}
		}

		let unresolvable_ids = withhold_unresolvable_merges(
			&events_meta,
			&auth_chain_incomplete,
			&mut unverified_ids,
		);
		if !unverified_ids.is_empty() {
			warn!(
				%room_id,
				unverified = unverified_ids.len(),
				"rebuild_state: events with missing or unverified history"
			);
		}
		for event_id in unauthorized.drain() {
			let event_id = OwnedEventId::parse(event_id.as_str())?;
			// It was judged by a state which turned out not to be known.
			if unverified_ids.contains(&event_id) {
				continue;
			}
			warn!(%room_id, %event_id, "rebuild_state: leaving out unauthorized event");
			verdicts.rejected_ids.insert(event_id);
		}

		Ok(RebuildCtx {
			state_res_version,
			room_version,
			events_meta,
			event_set,
			eid_to_idx,
			idx_to_eid,
			auth_chain_bitmaps,
			auth_chain_incomplete,
			state_pdus,
			rejected_ids: verdicts.rejected_ids,
			unverified_ids,
			unresolvable_ids,
			soft_failed_ids: verdicts.soft_failed_ids,
			unreadable_ids: diagnostics.unreadable_events,
		})
	}

	/// Explicitly reconsider one rejected timeline event. The stored reason must
	/// be one which an authorization recheck can resolve; failed signatures and
	/// other permanent failures are left untouched. The event is checked against
	/// the complete state and auth context before the event, and a rejection is
	/// cleared only if the event is allowed. The room state is then rebuilt so
	/// later rebuilds see the same verdict and state.
	///
	/// Returns `true` only when this call cleared the rejection and published the
	/// matching rebuilt state.
	pub async fn reauthorize_rejected_event(
		&self,
		room_id: &RoomId,
		event_id: &OwnedEventId,
	) -> Result<bool> {
		let metadata = &self.services.pdu_metadata;
		// Watch before reading the verdict so a concurrent re-rejection is not
		// cleared by this attempt.
		let watch = metadata.watch_rejections();
		let Some(code) = metadata.get_rejection_code(event_id)? else {
			return Ok(false);
		};
		if !code.is_reauthorizable() {
			debug!(
				%event_id,
				code = code.tag(),
				"reauthorize: rejection reason cannot be cleared by auth recheck"
			);
			return Ok(false);
		}

		let ctx = self.build_rebuild_ctx(room_id).await?;
		if !ctx.event_set.contains(event_id) {
			debug!(%event_id, "reauthorize: event is not in the timeline");
			return Ok(false);
		}
		let event_root = Box::pin(self.rebuild_walk_and_write(room_id, &ctx)).await?;
		let Some(root) = event_root.get(event_id) else {
			return Ok(false);
		};
		let state = self.load_rebuilt_state(room_id, root, &ctx.room_version)?;
		let pdu = self.get_pdu_in_room(room_id, event_id)?;
		if !self.reauthorization_auth_passes(room_id, event_id, &pdu, &state, &ctx) {
			return Ok(false);
		}

		let mut rejections = HashMap::new();
		rejections.insert(event_id.clone(), code.to_u8());
		metadata.clear_rejections(&rejections, &watch)?;
		if metadata.get_rejection_code(event_id)?.is_some() {
			debug!(%event_id, "reauthorize: rejection changed during check; keeping it");
			return Ok(false);
		}

		match Box::pin(self.rebuild_state(room_id)).await {
			| Ok(()) => {
				if metadata.get_rejection_code(event_id)?.is_some() {
					// A concurrent rejection landed while rebuilding. Rebuild again so
					// the published state agrees with the stored verdict.
					Box::pin(self.rebuild_state(room_id)).await?;
					return Ok(false);
				}
				Ok(true)
			},
			| Err(error) => {
				if let Err(restore_error) = metadata.restore_event_rejection(event_id, code) {
					warn!(
						%event_id,
						?restore_error,
						"reauthorize: failed to restore rejection after rebuild failure"
					);
				}
				Err(error)
			},
		}
	}

	fn reauthorization_auth_passes(
		&self,
		room_id: &RoomId,
		event_id: &OwnedEventId,
		pdu: &conduwuit::PduEvent,
		state: &StateMap<OwnedEventId>,
		ctx: &RebuildCtx,
	) -> bool {
		let Ok(content) = rezzy::JsonValue::parse(pdu.content.get()) else {
			return false;
		};
		let create_key = (StateEventType::RoomCreate, StateKey::from(String::new()));
		let Some(create_id) = state.get(&create_key).cloned() else {
			return false;
		};

		let mut starting_ids = vec![event_id.clone(), create_id];
		let mut required = Vec::new();
		for (kind, state_key) in rezzy::auth::auth_types_for_event(
			pdu.kind.as_ref(),
			pdu.sender.as_str(),
			pdu.state_key(),
			&content,
			ctx.state_res_version,
			rooms::auth_adapter::auth_selection_version(&ctx.room_version),
		) {
			let kind = StateEventType::from(kind.as_str());
			let state_key = StateKey::from(state_key);
			let Some(id) = state.get(&(kind.clone(), state_key.clone())) else {
				continue;
			};
			if !starting_ids.contains(id) {
				starting_ids.push(id.clone());
			}
			required.push((kind, state_key, id.clone()));
		}

		let Ok(events) = self.get_mtxdb_auth_context(room_id, &starting_ids) else {
			debug!(
				%event_id,
				"reauthorize: keeping rejection; auth context is incomplete"
			);
			return false;
		};
		let context: HashMap<OwnedEventId, conduwuit::PduEvent> = events
			.into_iter()
			.map(|event| (event.event_id.clone(), event))
			.collect();
		let Some(create_pdu) = context.get(&starting_ids[1]) else {
			return false;
		};
		let mut auth_events = HashMap::new();
		for (kind, state_key, id) in required {
			let Some(auth_pdu) = context.get(&id) else {
				return false;
			};
			if auth_pdu.kind != TimelineEventType::from(kind.clone())
				|| auth_pdu.state_key() != Some(state_key.as_str())
			{
				return false;
			}
			auth_events.insert((kind, state_key), auth_pdu.clone());
		}
		let provider = rooms::auth_adapter::PduStateProvider::from_ruma_map(&auth_events)
			.with_create_event(Some(create_pdu));
		rooms::auth_adapter::rezzy_auth_check(pdu, &provider, &ctx.room_version)
	}

	/// Loads a root the rebuild computed, using the room version of the rebuild.
	fn load_rebuilt_state(
		&self,
		room_id: &RoomId,
		root: &rezzy::hamt::RootHandle,
		room_version: &RoomVersionId,
	) -> Result<StateMap<OwnedEventId>> {
		if self.services.state.is_state_repair_blocked(room_id) {
			return Err(err!(Request(Forbidden(
				"Room state is blocked by an incomplete historical state repair"
			))));
		}
		let structural_key = rooms::state_hamt::room_structural_key(room_id);
		let leaves = self.services.state_hamt.store.collect_entries_batched(
			room_id.as_bytes(),
			&structural_key,
			&root.structural_hash,
		)?;
		leaves
			.into_iter()
			.map(|(key, value)| {
				self.services
					.state_hamt
					.parse_entry_in(room_version, &key, &value)
			})
			.collect()
	}

	/// Reads the timeline and checks stored per-event state roots against state
	/// replayed from the event's predecessors. This does not write room state,
	/// roots, metadata, or relationship indexes.
	pub async fn audit_state_associations(&self, room_id: &RoomId) -> Result<StateAuditReport> {
		Ok(self.replay_state_associations(room_id, false).await?.report)
	}

	/// Repair verified per-event state association mismatches and quarantine
	/// events whose replay is unauthorized or incomplete. The room state mutex
	/// is held for the whole pass so timeline writes cannot race the replay.
	/// Each repaired root is published atomically before the next event is
	/// considered, so an interrupted pass can be resumed by rerunning it and a
	/// second pass is a no-op. Rejection/soft-fail flags are never cleared.
	pub async fn repair_state_associations(&self, room_id: &RoomId) -> Result<StateRepairReport> {
		let _guard = self.services.state.mutex.lock(room_id).await;

		// Block room state writes before replay reads or mutates anything. The
		// block stays durable until a complete pass reconciles every marker and
		// root, including when replay itself returns an error.
		self.services.state.mark_state_repair_blocked(room_id);
		let mut replay = self.replay_state_associations(room_id, true).await?;
		let mut report = StateRepairReport {
			room_id: room_id.to_owned(),
			audit: replay.report.clone(),
			repaired: 0,
			quarantined: 0,
			repaired_samples: Vec::new(),
			quarantined_samples: Vec::new(),
			fail_closed: None,
		};

		let fail_closed = if let Some(error) = &replay.report.replay_error {
			Some(format!("predecessor replay error: {error}"))
		} else if replay.report.index_errors > 0 || replay.report.malformed_entries > 0 {
			Some(format!(
				"timeline inventory incomplete: {} index errors, {} malformed rows",
				replay.report.index_errors, replay.report.malformed_entries
			))
		} else {
			None
		};
		if let Some(reason) = fail_closed {
			for (event_id, _) in &replay.outcomes {
				let changed = self
					.services
					.state
					.quarantine_state_association(room_id, event_id, &reason)?;
				if changed {
					info!(
						%room_id,
						%event_id,
						reason = %reason,
						"Quarantined historical state association",
					);
				}
				report.quarantined = report.quarantined.saturating_add(1);
				if report.quarantined_samples.len() < MAX_AUDIT_SAMPLES {
					report
						.quarantined_samples
						.push((event_id.clone(), reason.clone()));
				}
			}
			report.fail_closed = Some(reason);
			// Keep the durable room block in place: an incomplete inventory cannot
			// prove every suspect event was found, so only a later complete pass
			// may clear it.
			return Ok(report);
		}

		let mut corrected_roots = replay.verified_roots;
		for (event_id, outcome) in replay.outcomes {
			match outcome {
				| ReplayOutcome::Verified => {
					if self
						.services
						.state
						.is_state_association_quarantined(&event_id)
					{
						self.services
							.state
							.clear_state_association_quarantine(&event_id)?;
						info!(
							%room_id,
							%event_id,
							reason = "verified",
							"Cleared historical state association quarantine",
						);
					}
					self.services
						.state
						.mark_state_association_verified(&event_id);
					self.services
						.state
						.clear_state_association_unverified(&event_id)?;
				},
				| ReplayOutcome::MissingRoot => {
					if self
						.services
						.state
						.is_state_association_quarantined(&event_id)
					{
						let detail = replay.missing_roots.remove(&event_id).ok_or_else(|| {
							err!(Database("missing replay detail for quarantined missing root"))
						})?;
						let new_root = self
							.repair_event_root_from_parts(
								room_id,
								&event_id,
								&detail.before,
								&detail.after,
								&detail.prev,
								detail.state_key.as_ref(),
								detail.digest_after,
								&corrected_roots,
							)
							.await?;
						self.services
							.state
							.clear_state_association_quarantine(&event_id)?;
						info!(
							%room_id,
							%event_id,
							after_root = %hex_bytes(&new_root.structural_hash),
							after_digest = %hex_bytes(&new_root.state_group_id),
							"Restored missing historical state association",
						);
						info!(
							%room_id,
							%event_id,
							reason = "missing root restored",
							"Cleared historical state association quarantine",
						);
						self.services
							.state
							.mark_state_association_verified(&event_id);
						self.services
							.state
							.clear_state_association_unverified(&event_id)?;
						corrected_roots.insert(event_id, new_root);
					}
				},
				// A gap alone neither establishes corruption nor clears a prior verdict,
				// but its stored state association must not remain usable as verified.
				| ReplayOutcome::UnverifiableMissingPredecessor => {
					self.services.state.mark_state_association_unverified(
						room_id,
						&event_id,
						"missing or unverified predecessor",
					)?;
					if self.services.pdu_metadata.is_event_soft_failed(&event_id)? {
						let reason = "unverifiable historical state".to_owned();
						let changed = self
							.services
							.state
							.quarantine_state_association(room_id, &event_id, &reason)?;
						if changed {
							info!(
								%room_id,
								%event_id,
								reason = %reason,
								"Quarantined historical state association",
							);
						}
						report.quarantined = report.quarantined.saturating_add(1);
						if report.quarantined_samples.len() < MAX_AUDIT_SAMPLES {
							report.quarantined_samples.push((event_id.clone(), reason));
						}
					}
				},
				| ReplayOutcome::Unauthorized => {
					let reason = "unauthorized historical state".to_owned();
					let changed = self
						.services
						.state
						.quarantine_state_association(room_id, &event_id, &reason)?;
					if changed {
						info!(
							%room_id,
							%event_id,
							reason = %reason,
							"Quarantined historical state association",
						);
					}
					report.quarantined = report.quarantined.saturating_add(1);
					if report.quarantined_samples.len() < MAX_AUDIT_SAMPLES {
						report.quarantined_samples.push((event_id.clone(), reason));
					}
					// Never clear an existing verdict; only add a permanent
					// authorization rejection when the event had no verdict.
					if !self.services.pdu_metadata.is_event_rejected(&event_id)? {
						self.services.pdu_metadata.mark_event_rejected(
							&event_id,
							rooms::pdu_metadata::RejectionCode::AuthCheckFailed.tag(),
						)?;
					}
					self.services
						.state
						.clear_state_association_unverified(&event_id)?;
				},
				| ReplayOutcome::Unverifiable => {
					let reason = "unverifiable historical state".to_owned();
					let changed = self
						.services
						.state
						.quarantine_state_association(room_id, &event_id, &reason)?;
					if changed {
						info!(
							%room_id,
							%event_id,
							reason = %reason,
							"Quarantined historical state association",
						);
					}
					report.quarantined = report.quarantined.saturating_add(1);
					if report.quarantined_samples.len() < MAX_AUDIT_SAMPLES {
						report.quarantined_samples.push((event_id.clone(), reason));
					}
					self.services
						.state
						.clear_state_association_unverified(&event_id)?;
				},
				| ReplayOutcome::Mismatched => {
					let detail = replay
						.mismatches
						.get(&event_id)
						.expect("mismatched outcome has replay details");
					let stored_root = detail.stored_root.clone();
					let stored_digest = detail.stored_digest;
					let digest_after = detail.digest_after;
					info!(
						%room_id,
						%event_id,
						before_digest = %hex_bytes(&stored_digest),
						after_digest = %hex_bytes(&digest_after),
						before_root = %hex_bytes(&stored_root.structural_hash),
						"Repairing historical state association",
					);
					let new_root = self
						.repair_event_root(room_id, &event_id, detail, &corrected_roots)
						.await?;
					let new_digest = new_root.state_group_id;
					if self
						.services
						.state
						.is_state_association_quarantined(&event_id)
					{
						self.services
							.state
							.clear_state_association_quarantine(&event_id)?;
						info!(
							%room_id,
							%event_id,
							reason = "repaired",
							"Cleared historical state association quarantine",
						);
					}
					info!(
						%room_id,
						%event_id,
						before_root = %hex_bytes(&stored_root.structural_hash),
						after_root = %hex_bytes(&new_root.structural_hash),
						after_digest = %hex_bytes(&new_digest),
						"Repaired historical state association",
					);
					report.repaired = report.repaired.saturating_add(1);
					if report.repaired_samples.len() < MAX_AUDIT_SAMPLES {
						report.repaired_samples.push(StateRepairChange {
							event_id: event_id.clone(),
							before_digest: stored_digest,
							after_digest: new_digest,
							before_root: stored_root.structural_hash,
							after_root: new_root.structural_hash,
						});
					}
					self.services
						.state
						.mark_state_association_verified(&event_id);
					self.services
						.state
						.clear_state_association_unverified(&event_id)?;
					corrected_roots.insert(event_id, new_root);
				},
			}
		}

		self.services.state.clear_state_repair_block(room_id);
		Ok(report)
	}

	async fn repair_event_root(
		&self,
		room_id: &RoomId,
		event_id: &OwnedEventId,
		detail: &MismatchReplay,
		corrected_roots: &HashMap<OwnedEventId, rezzy::hamt::RootHandle>,
	) -> Result<rezzy::hamt::RootHandle> {
		self.repair_event_root_from_parts(
			room_id,
			event_id,
			&detail.before,
			&detail.after,
			&detail.prev,
			detail.state_key.as_ref(),
			detail.digest_after,
			corrected_roots,
		)
		.await
	}

	#[allow(clippy::too_many_arguments)]
	async fn repair_event_root_from_parts(
		&self,
		room_id: &RoomId,
		event_id: &OwnedEventId,
		before: &rezzy::SharedState<String>,
		after: &rezzy::SharedState<String>,
		prev: &[OwnedEventId],
		state_key: Option<&(String, String)>,
		digest_after: [u8; 32],
		corrected_roots: &HashMap<OwnedEventId, rezzy::hamt::RootHandle>,
	) -> Result<rezzy::hamt::RootHandle> {
		let lattice = shared_state_lattice(after);
		let parent_root = (prev.len() == 1)
			.then(|| corrected_roots.get(&prev[0]).cloned())
			.flatten();

		let (root_handle, nodes) = if let Some(parent_root) = parent_root {
			if let Some((kind, key)) = state_key {
				let event_type = StateEventType::from(kind.as_str().to_owned());
				let state_key = StateKey::from(key.clone());
				let hamt_key = hamt_key(&event_type, &state_key);
				let mut deltas = Vec::new();
				if let Some(old_id) =
					before.get(&(rezzy::EventType::from(kind.clone()), key.clone()))
				{
					deltas.push(LatticeDelta::Remove {
						event_type: kind.clone(),
						state_key: key.clone(),
						event_id: old_id.clone(),
					});
				}
				deltas.push(LatticeDelta::Insert {
					event_type: kind.clone(),
					state_key: key.clone(),
					event_id: event_id.to_string(),
				});
				// Warm the base lattice cache so the live writer can persist
				// a delta link instead of an early full checkpoint.
				let _ = self.services.state.get_root_lattice(&parent_root).await;
				let structural_key = rooms::state_hamt::room_structural_key(room_id);
				self.services.state.persist_state_hamt_mutations(
					room_id,
					&structural_key,
					&parent_root,
					vec![(hamt_key, Some(event_id.to_string()))],
					&lattice,
					&deltas,
				)?
			} else {
				(parent_root, Vec::new())
			}
		} else {
			let entries = shared_state_entries(after);
			self.services.state.persist_repaired_hamt_root(
				room_id,
				entries,
				&lattice,
				None,
				&[],
			)?
		};

		if root_handle.state_group_id != digest_after {
			return Err(conduwuit::err!(Database(
				"repaired state root digest does not match replayed state"
			)));
		}
		let shorteventid = self
			.services
			.short
			.get_or_create_shorteventid(event_id)
			.await;
		self.services.state.publish_repaired_event_root(
			room_id,
			event_id,
			shorteventid,
			&root_handle,
			&nodes,
		)?;
		Ok(root_handle)
	}

	async fn replay_state_associations(
		&self,
		room_id: &RoomId,
		collect_repair: bool,
	) -> Result<ReplayData> {
		let (events_meta, room_version, state_pdus, diagnostics, verdicts) =
			self.rebuild_stream_events(room_id, true).await?;

		let event_set: HashSet<OwnedEventId> =
			events_meta.iter().map(|(eid, ..)| eid.clone()).collect();
		let (eid_to_idx, idx_to_eid, auth_chain_bitmaps, auth_chain_incomplete) =
			Self::rebuild_auth_chains(&events_meta);

		let ctx = RebuildCtx {
			state_res_version: rooms::auth_adapter::try_state_res_version(&room_version)?,
			room_version,
			events_meta,
			event_set,
			eid_to_idx,
			idx_to_eid,
			auth_chain_bitmaps,
			auth_chain_incomplete,
			state_pdus,
			rejected_ids: verdicts.rejected_ids,
			unverified_ids: HashSet::new(),
			unresolvable_ids: HashSet::new(),
			soft_failed_ids: verdicts.soft_failed_ids,
			unreadable_ids: diagnostics.unreadable_events,
		};

		let mut lean_events: HashMap<String, rezzy::LeanEvent> =
			HashMap::with_capacity(ctx.events_meta.len());
		for (i, (eid, prev, auth, _state_key, depth)) in ctx.events_meta.iter().enumerate() {
			let mut lean = if let Some(Some(lean_ev)) = ctx.state_pdus.get(i) {
				lean_ev.clone()
			} else {
				rezzy::LeanEvent {
					event_id: eid.to_string(),
					prev_events: prev.iter().map(|id| format!("{id}")).collect(),
					auth_events: auth.iter().map(|id| format!("{id}")).collect(),
					depth: *depth,
					room_id: Some(rezzy::RoomId::new(room_id.as_str())),
					rejected: false,
					soft_fail: false,
					..Default::default()
				}
			};
			lean.rejected = ctx.rejected_ids.contains(eid) || ctx.unverified_ids.contains(eid);
			lean.soft_fail = ctx.soft_failed_ids.contains(eid);
			lean_events.insert(eid.to_string(), lean);
		}

		let mut untrusted_fork_events = ctx.rejected_ids.clone();

		let empty_hash = rezzy::incremental::LtHash::default().digest();
		let mut state_after: HashMap<OwnedEventId, rezzy::SharedState<String>> =
			HashMap::with_capacity(ctx.events_meta.len());
		let mut digests: HashMap<OwnedEventId, [u8; 32]> =
			HashMap::with_capacity(ctx.events_meta.len());
		let mut tainted: HashMap<OwnedEventId, ReplayTaint> =
			HashMap::with_capacity(ctx.events_meta.len());
		let mut history_unverified: HashMap<OwnedEventId, bool> =
			HashMap::with_capacity(ctx.events_meta.len());
		let mut outcomes: Vec<(OwnedEventId, ReplayOutcome)> =
			Vec::with_capacity(ctx.events_meta.len());
		let mut verified_roots = HashMap::new();
		let mut mismatches = HashMap::new();
		let mut missing_roots = HashMap::new();
		let mut report = StateAuditReport {
			room_id: room_id.to_owned(),
			total: ctx.events_meta.len(),
			verified: 0,
			unverified: 0,
			provisionally_anchored: 0,
			mismatched: 0,
			missing_roots: 0,
			unauthorized: 0,
			unverifiable: 0,
			index_errors: diagnostics.index_errors,
			malformed_entries: diagnostics.malformed_entries,
			mismatched_samples: Vec::new(),
			missing_root_samples: Vec::new(),
			unauthorized_samples: Vec::new(),
			unverifiable_samples: Vec::new(),
			reader_samples: diagnostics.samples,
			replay_error: timeline_has_cycle(&ctx.events_meta, &ctx.event_set)
				.then(|| "predecessor graph contains a cycle".to_owned()),
		};

		for (eid, prev, _auth, state_key, _depth) in &ctx.events_meta {
			let is_create = lean_events
				.get(eid.as_str())
				.is_some_and(|event| event.event_type == "m.room.create");
			let missing_parent = prev.iter().any(|parent| !state_after.contains_key(parent));
			let parent_unverified = prev
				.iter()
				.any(|parent| history_unverified.get(parent).copied().unwrap_or(true));
			let event_history_unverified = if prev.is_empty() {
				!is_create
			} else {
				missing_parent || parent_unverified
			};
			history_unverified.insert(eid.clone(), event_history_unverified);
			let prev_taint = prev.iter().fold(ReplayTaint::Clean, |taint, parent| {
				taint.combine(
					tainted
						.get(parent)
						.copied()
						.unwrap_or(ReplayTaint::MissingPredecessor),
				)
			});

			let (state_before, untrusted_fork) = if event_history_unverified || prev.is_empty() {
				(rezzy::SharedState::new(), false)
			} else if prev.len() == 1 {
				(state_after.get(&prev[0]).cloned().unwrap_or_default(), false)
			} else {
				let fork_states: Vec<StateMap<OwnedEventId>> = prev
					.iter()
					.filter_map(|parent| state_after.get(parent))
					.map(shared_to_state_map)
					.collect();
				let refs: Vec<&StateMap<OwnedEventId>> = fork_states.iter().collect();
				let untrusted = ctx.fork_resolution_untrusted(eid, &refs, &untrusted_fork_events);
				// A merge whose fork resolution depends on an incomplete auth chain
				// or on rejected or unverified records is not trusted; do not let its
				// output feed any later state association either.
				let resolved = if untrusted {
					StateMap::new()
				} else {
					Self::resolve_fork_with_states(&ctx, &refs)
				};
				(state_map_to_shared(resolved), untrusted)
			};

			let base_digest = if event_history_unverified || prev.is_empty() {
				empty_hash
			} else if prev.len() == 1 {
				digests.get(&prev[0]).copied().unwrap_or(empty_hash)
			} else {
				shared_state_digest(&state_before)
			};

			let early_taint = if event_history_unverified {
				Some(ReplayTaint::MissingPredecessor)
			} else if untrusted_fork || prev_taint == ReplayTaint::Untrusted {
				Some(ReplayTaint::Untrusted)
			} else {
				None
			};

			let auth_result = if early_taint.is_some() {
				None
			} else {
				let event = lean_events
					.get(eid.as_str())
					.expect("every event has a LeanEvent");
				if ctx.rejected_ids.contains(eid) {
					Some(AuditAuthOutcome::Denied)
				} else {
					Some(audit_auth_check(event, &state_before, &lean_events, &ctx.room_version))
				}
			};

			let allowed = matches!(auth_result, Some(AuditAuthOutcome::Allowed));
			let repair_before = collect_repair.then(|| state_before.clone());
			let (state_after_event, digest_after) = if allowed
				&& let Some((kind, key)) = state_key
			{
				let mut next = state_before;
				next.insert((rezzy::EventType::from(kind.clone()), key.clone()), eid.to_string());
				let digest = shared_state_digest(&next);
				(next, digest)
			} else {
				(state_before, base_digest)
			};
			let repair_after = collect_repair.then(|| state_after_event.clone());
			state_after.insert(eid.clone(), state_after_event);
			digests.insert(eid.clone(), digest_after);

			let event_taint = if let Some(taint) = early_taint {
				taint
			} else if allowed {
				ReplayTaint::Clean
			} else {
				ReplayTaint::Untrusted
			};
			tainted.insert(eid.clone(), event_taint);
			if event_taint == ReplayTaint::Untrusted {
				untrusted_fork_events.insert(eid.clone());
			}

			if let Some(taint) = early_taint {
				report.unverifiable = report.unverifiable.saturating_add(1);
				if taint == ReplayTaint::MissingPredecessor {
					report.unverified = report.unverified.saturating_add(1);
				}
				StateAuditReport::record_sample(&mut report.unverifiable_samples, eid);
				outcomes.push((
					eid.clone(),
					if taint == ReplayTaint::MissingPredecessor {
						ReplayOutcome::UnverifiableMissingPredecessor
					} else {
						ReplayOutcome::Unverifiable
					},
				));
				continue;
			}
			match auth_result {
				| Some(AuditAuthOutcome::Denied) => {
					report.unauthorized = report.unauthorized.saturating_add(1);
					StateAuditReport::record_sample(&mut report.unauthorized_samples, eid);
					outcomes.push((eid.clone(), ReplayOutcome::Unauthorized));
					continue;
				},
				| Some(AuditAuthOutcome::Unverifiable) | None => {
					report.unverifiable = report.unverifiable.saturating_add(1);
					StateAuditReport::record_sample(&mut report.unverifiable_samples, eid);
					outcomes.push((eid.clone(), ReplayOutcome::Unverifiable));
					continue;
				},
				| Some(AuditAuthOutcome::Allowed) => {},
			}
			// A soft-failed event counts towards the state after it, but must stay
			// quarantined, which is what hides it from clients.
			if ctx.soft_failed_ids.contains(eid) {
				typed_unverifiable(&mut report, eid);
				outcomes.push((eid.clone(), ReplayOutcome::Unverifiable));
				continue;
			}

			let stored_root = match self
				.services
				.state_accessor
				.pdu_roothandle_after_event_raw(eid)
				.await
			{
				| Ok(root) => root,
				| Err(e) if e.is_not_found() => {
					report.missing_roots = report.missing_roots.saturating_add(1);
					StateAuditReport::record_sample(&mut report.missing_root_samples, eid);
					outcomes.push((eid.clone(), ReplayOutcome::MissingRoot));
					if collect_repair {
						missing_roots.insert(eid.clone(), MissingRootReplay {
							before: repair_before.clone().unwrap_or_default(),
							after: repair_after.clone().unwrap_or_default(),
							prev: prev.clone(),
							state_key: state_key.clone(),
							digest_after,
						});
					}
					continue;
				},
				| Err(_) => {
					typed_unverifiable(&mut report, eid);
					outcomes.push((eid.clone(), ReplayOutcome::Unverifiable));
					continue;
				},
			};
			let Ok(stored_state) = self
				.services
				.state_accessor
				.load_full_state_hamt_read_only(room_id, &stored_root)
			else {
				typed_unverifiable(&mut report, eid);
				outcomes.push((eid.clone(), ReplayOutcome::Unverifiable));
				continue;
			};
			let mut stored_lattice = rezzy::incremental::LtHash::default();
			for ((kind, key), event_id) in &stored_state {
				stored_lattice.insert(kind.as_str(), key.as_str(), event_id.as_str());
			}
			let stored_digest = stored_lattice.digest();
			if stored_digest == digest_after {
				report.verified = report.verified.saturating_add(1);
				outcomes.push((eid.clone(), ReplayOutcome::Verified));
				if collect_repair {
					verified_roots.insert(eid.clone(), stored_root);
				}
			} else {
				report.mismatched = report.mismatched.saturating_add(1);
				StateAuditReport::record_sample(&mut report.mismatched_samples, eid);
				outcomes.push((eid.clone(), ReplayOutcome::Mismatched));
				if collect_repair {
					mismatches.insert(eid.clone(), MismatchReplay {
						before: repair_before.unwrap_or_default(),
						after: repair_after.unwrap_or_default(),
						prev: prev.clone(),
						state_key: state_key.clone(),
						stored_root,
						stored_digest,
						digest_after,
					});
				}
			}
		}

		Ok(ReplayData {
			report,
			outcomes,
			verified_roots,
			mismatches,
			missing_roots,
		})
	}

	// ── Phase 1: Stream events and collect metadata ──
	// Now extracts auth_events and event_type directly, eliminating the need
	// for Phase 2 (prefetch).
	//
	// Never writes verdicts. The last element holds the verdict flags observed
	// for the timeline events, so replay and resolution agree on them.

	async fn rebuild_stream_events(
		&self,
		room_id: &RoomId,
		read_only: bool,
	) -> Result<(
		Vec<EventMeta>,
		RoomVersionId,
		Vec<Option<rezzy::LeanEvent>>,
		TimelineReadDiagnostics,
		RebuildVerdicts,
	)> {
		// Small in tests, so that they cross batch boundaries.
		const PDU_BATCH: usize = if cfg!(test) { 4 } else { 4096 };

		info!("rebuild_state: streaming events in topological order...");
		let start = Instant::now();

		let (entries, graph, _metadata_cache, mut diagnostics) = if read_only {
			self.db.collect_reorder_entries_read_only(room_id).await?
		} else {
			let (entries, graph, metadata_cache) =
				self.db.collect_reorder_entries(room_id).await?;
			(entries, graph, metadata_cache, TimelineReadDiagnostics::default())
		};
		let sorted = sort_timeline_events(&entries, &graph);
		if sorted.len() != entries.len() {
			diagnostics.record_index_error(&format!(
				"timeline sorter returned {} of {} entries",
				sorted.len(),
				entries.len()
			));
		}

		let mut events_meta: Vec<EventMeta> = Vec::new();
		let mut state_pdus: Vec<Option<rezzy::LeanEvent>> = Vec::new();
		let mut verdict_flags = RebuildVerdicts::default();
		let mut room_version = if read_only {
			self.services
				.short
				.get_room_version_read_only(room_id)
				.await
				.unwrap_or(RoomVersionId::V1)
		} else {
			self.services
				.state
				.get_room_version(room_id)
				.await
				.unwrap_or(RoomVersionId::V1)
		};

		for chunk in sorted.chunks(PDU_BATCH) {
			let chunk_verdicts = self.services.pdu_metadata.get_verdicts(chunk.iter())?;
			let mut references: Vec<OwnedEventId> = Vec::new();
			let mut joins: Vec<OwnedUserId> = Vec::new();
			let db = self.db.clone();
			let runtime = self.services.server.runtime().clone();
			let room = room_id.to_owned();
			let ids = chunk.to_vec();
			let lookup = runtime
				.spawn_blocking(move || db.get_room_event_pdus_batch(&room, &ids))
				.await;
			let batch = match lookup {
				| Ok(batch) => batch,
				| Err(e) if read_only => {
					for eid in chunk {
						diagnostics.record_index_error(&format!(
							"rebuild_state: blocking PDU batch read failed for {eid}: {e}"
						));
					}
					continue;
				},
				| Err(e) =>
					return Err(conduwuit::err!(Database(
						"rebuild_state: blocking PDU batch read failed: {e}"
					))),
			};
			for ((eid, result), verdict) in chunk.iter().cloned().zip(batch).zip(chunk_verdicts) {
				let count = entries.get(&eid).map(|entry| entry.0);
				let pdu = match result {
					| Ok(pdu) => pdu,
					| Err(error) if !read_only && matches!(&error, EventBodyError::Storage(_)) =>
					{
						return Err(conduwuit::err!(Database(
							"rebuild_state: {error} for {eid}"
						)));
					},
					| Err(error) => {
						diagnostics.record_event_body_error(&eid, &error);
						continue;
					},
				};
				let rejected = verdict
					.as_ref()
					.is_some_and(|value| value.rejection.is_some());
				let soft_failed = verdict
					.as_ref()
					.is_some_and(|value| value.soft_fail.is_some());
				if rejected {
					verdict_flags.rejected_ids.insert(eid.clone());
				}
				if soft_failed {
					verdict_flags.soft_failed_ids.insert(eid.clone());
				}
				let prev: Vec<OwnedEventId> = pdu.prev_events().map(ToOwned::to_owned).collect();
				let auth: Vec<OwnedEventId> = pdu.auth_events().map(ToOwned::to_owned).collect();
				let state_key = pdu
					.state_key()
					.map(|sk| (pdu.kind().to_string(), sk.to_owned()));
				let depth = pdu.depth();

				if *pdu.kind() == TimelineEventType::RoomCreate {
					if let Ok(create_content) =
						slipstream::codec::from_str::<RoomCreateEventContent>(pdu.content().get())
					{
						room_version = create_content.room_version;
					} else {
						warn!(
							"rebuild_state: create event {eid} could not be parsed for room \
							 version; using cached room version {room_version}"
						);
					}
				}

				// Derive the DAG-only caches in the same pass. These are pure
				// functions of the event bodies, so imports can omit them.
				if !read_only && *pdu.kind() == TimelineEventType::RoomMember {
					if let Some(Ok(user_id)) = pdu.state_key().map(OwnedUserId::parse) {
						if pdu
							.get_content::<slipstream::events::room::member::RoomMemberEventContent>(
							)
							.is_ok_and(|content| {
								content.membership
									== slipstream::events::room::member::MembershipState::Join
							}) {
							joins.push(user_id);
						}
					}
				}

				if !read_only {
					if let Some(count) = count {
						if let Ok(content) = pdu.get_content::<super::ExtractRelatesToEventId>() {
							match self.get_pdu_count(&content.relates_to.event_id).await {
								| Ok(related_count) => {
									self.services
										.pdu_metadata
										.try_add_relation(count, related_count)?;
								},
								// A dangling relation target is not a cache write failure.
								| Err(e) if e.is_not_found() => {},
								| Err(e) => return Err(e),
							}
						}
					}

					references.extend(prev.iter().cloned());
				}

				events_meta.push((eid.clone(), prev, auth, state_key, depth));
				// State events are needed for fork resolution, and all events to
				// check their authorization.
				let mut lean = pdu_to_lean(&pdu, room_id);
				lean.rejected = rejected;
				lean.soft_fail = soft_failed;
				state_pdus.push(Some(lean));
			}
			if !references.is_empty() {
				self.services
					.pdu_metadata
					.mark_as_referenced_batch(room_id, references.iter().map(AsRef::as_ref))?;
			}
			if !joins.is_empty() {
				self.services
					.state_cache
					.mark_as_once_joined_batch(room_id, &joins)?;
			}
		}

		let state_count = events_meta
			.iter()
			.filter(|(_, _, _, state_key, _)| state_key.is_some())
			.count();
		info!(
			"rebuild_state: streamed {} events ({} state) in {:?} | room version: {}",
			events_meta.len(),
			state_count,
			start.elapsed(),
			room_version,
		);
		Ok((events_meta, room_version, state_pdus, diagnostics, verdict_flags))
	}

	// ── Phase 2b: Pre-compute auth chains bottom-up ──
	// Uses an iterative post-order DFS with cycle detection to correctly handle
	// busted DAGs where auth events may appear out of order.
	// Now reads auth_events directly from EventMeta instead of event_cache.

	fn rebuild_auth_chains(
		events_meta: &[EventMeta],
	) -> (HashMap<OwnedEventId, u32>, Vec<OwnedEventId>, Vec<Bitmap>, Vec<bool>) {
		let start = Instant::now();

		// Pass 1: Index all events
		let eid_to_idx: HashMap<OwnedEventId, u32> = events_meta
			.iter()
			.enumerate()
			.map(|(i, (eid, ..))| {
				(eid.clone(), u32::try_from(i).expect("room has > 2^32 (4B) events"))
			})
			.collect();
		let idx_to_eid: Vec<OwnedEventId> =
			events_meta.iter().map(|(eid, ..)| eid.clone()).collect();

		// Pass 2: Iterative post-order traversal on auth DAG for transitive closures.
		// Uses an explicit stack instead of recursion (Rust has no TCO).
		let n = events_meta.len();
		let mut bitmaps: Vec<Option<Bitmap>> = vec![None; n];
		let mut incomplete = vec![false; n];
		let mut visiting = vec![false; n]; // Cycle detection

		for i in 0..n {
			let mut stack = vec![i];
			while let Some(&curr) = stack.last() {
				if bitmaps[curr].is_some() {
					stack.pop();
					continue;
				}

				visiting[curr] = true;

				// Read auth_events from metadata (index 2 in the tuple)
				let auth_events = &events_meta[curr].2;
				let mut all_resolved = true;
				let mut cycle = false;
				for auth_id in auth_events {
					if let Some(&auth_idx) = eid_to_idx.get(auth_id) {
						let auth_usize = to_usize(auth_idx);
						if bitmaps[auth_usize].is_none() {
							if visiting[auth_usize] {
								warn!(
									"rebuild_state: auth chain cycle at {} -> {}",
									idx_to_eid[curr], auth_id,
								);
								cycle = true;
							} else {
								stack.push(auth_usize);
								all_resolved = false;
							}
						}
					}
				}

				if all_resolved {
					let mut chain = Bitmap::new();
					let mut chain_incomplete = cycle;
					for auth_id in auth_events {
						match eid_to_idx.get(auth_id) {
							| Some(&auth_idx) => {
								let auth_usize = to_usize(auth_idx);
								if let Some(resolved_chain) = &bitmaps[auth_usize] {
									chain.insert(auth_idx);
									chain |= resolved_chain;
								} else {
									chain_incomplete = true;
								}
								chain_incomplete |= incomplete[auth_usize];
							},
							| None => chain_incomplete = true,
						}
					}
					bitmaps[curr] = Some(chain);
					incomplete[curr] = chain_incomplete;
					visiting[curr] = false;
					stack.pop();
				}
			}
		}

		// Unwrap all Options into final Vec
		let final_bitmaps: Vec<Bitmap> =
			bitmaps.into_iter().map(Option::unwrap_or_default).collect();

		debug!(
			"rebuild_state: pre-computed {} auth chains ({} incomplete) in {:?}",
			final_bitmaps.len(),
			incomplete.iter().filter(|incomplete| **incomplete).count(),
			start.elapsed(),
		);
		(eid_to_idx, idx_to_eid, final_bitmaps, incomplete)
	}
}

impl super::Service {
	/// Applies a set of mutations to an existing root and persists only the
	/// changed spines.
	///
	/// This is the incremental counterpart to [`Self::store_hamt_root`]: a
	/// single-parent state event changes exactly one entry, so rebuilding the
	/// whole tree only to hash and re-emit every unchanged node is wasted work.
	/// The supplied `lattice` is the already-computed full lattice for the
	/// post-mutation state; it is recorded as a checkpoint, matching the
	/// rebuild path's existing lattice records.
	fn store_hamt_mutation(
		&self,
		room_id: &RoomId,
		prev: &rezzy::hamt::RootHandle,
		mutations: Vec<(StateHamtKey, Option<StateHamtValue>)>,
		lattice: &rezzy::incremental::LtHash,
	) -> Result<rezzy::hamt::RootHandle> {
		let structural_key = rooms::state_hamt::room_structural_key(room_id);
		let (root_handle, deferred_nodes) = self.services.state.persist_state_hamt_mutations(
			room_id,
			&structural_key,
			prev,
			mutations,
			lattice,
			&[],
		)?;

		self.services
			.state_hamt
			.store
			.publish_nodes(room_id.as_bytes(), &deferred_nodes)?;

		Ok(root_handle)
	}

	/// Builds and persists a HAMT root for `entries`, using the supplied
	/// pre-computed state lattice.
	///
	/// The root node and its recursively-resolved children are written to the
	/// HAMT node store, and the lattice is recorded under the root's structural
	/// hash so a subsequent `state::append_to_state` can apply a single event
	/// without re-materializing the whole tree.
	fn store_hamt_root(
		&self,
		room_id: &RoomId,
		entries: Vec<(StateHamtKey, StateHamtValue)>,
		lattice: &rezzy::incremental::LtHash,
	) -> Result<rezzy::hamt::RootHandle> {
		let structural_key = rooms::state_hamt::room_structural_key(room_id);
		let (root_handle, root_node) =
			rooms::state_hamt::build_root(&structural_key, lattice, entries)
				.map_err(|e| err!(error!("rebuild_state: failed to build HAMT root: {e:?}")))?;

		self.services
			.state_hamt
			.store
			.persist_node_recursive(room_id.as_bytes(), root_node)?;

		// Rebuild materializes a complete lattice for every root it computes,
		// so each one is a checkpoint rather than a chain. Write it directly to
		// mtxdb; the redb lattice mirror is now read-only compatibility for
		// data written before this path existed.
		let encoded = lattice.to_bytes();
		let record = conduwuit_mtxdb::lattice::encode_checkpoint(&encoded).ok_or_else(|| {
			err!(Database(error!("rebuild_state: failed to encode root lattice checkpoint")))
		})?;
		self.services
			.state_hamt
			.store
			.put_root_lattice(&root_handle.structural_hash, &record)?;

		Ok(root_handle)
	}

	/// Writes a chunk of `shorteventid -> serialized RootHandle` mappings to
	/// the `shorteventid_roothandle` map. Used by rebuild-state to bound the
	/// number of pending writes; the caller holds a database cork, so these
	/// land in the same in-memory batch.
	fn write_roothandle_entries(&self, entries: &[(u64, Vec<u8>)]) -> Result<()> {
		// mtxdb is authoritative for short-ID event roots; the redb map is the
		// legacy mirror. Write mtxdb first so a failure leaves both stores on
		// the old roots instead of shadowing a partially repaired mirror.
		let roots: Vec<(u64, &[u8])> = entries
			.iter()
			.map(|(shorteventid, bytes)| (*shorteventid, bytes.as_slice()))
			.collect();
		self.services
			.state_hamt
			.store
			.put_short_event_roots(&roots)?;

		let map = self.db.db["shorteventid_roothandle"].clone();
		for (shorteventid, bytes) in entries {
			map.insert(&shorteventid.to_be_bytes(), bytes);
		}
		Ok(())
	}
}

/// One legacy state-diff record: the parent snapshot and its added/removed
/// `(shortstatekey, shorteventid)` pairs.
struct LegacyStateDiff {
	parent: Option<u64>,
	added: HashSet<[u8; 16]>,
	removed: HashSet<[u8; 16]>,
}

/// Parse a legacy `shortstatehash_statediff` value. Any truncation or trailing
/// bytes make the record unusable rather than partially trusted.
fn parse_legacy_state_diff(value: &[u8]) -> Option<LegacyStateDiff> {
	let parent = u64::from_be_bytes(value.get(..8)?.try_into().ok()?);
	let parent = (parent != 0).then_some(parent);

	let mut added = HashSet::new();
	let mut removed = HashSet::new();
	let mut add_mode = true;
	let mut index = 8_usize;
	while index < value.len() {
		if add_mode && value.get(index..index.saturating_add(8)) == Some([0_u8; 8].as_slice()) {
			add_mode = false;
			index = index.saturating_add(8);
			continue;
		}
		let entry: [u8; 16] = value
			.get(index..index.saturating_add(16))?
			.try_into()
			.ok()?;
		if add_mode {
			added.insert(entry);
		} else {
			removed.insert(entry);
		}
		index = index.saturating_add(16);
	}

	Some(LegacyStateDiff { parent, added, removed })
}

/// Mark merges as unverified, with everything after them, if an auth chain behind
/// them is incomplete: resolving them could then give a wrong result, as the audit
/// has it too. Returns the events after which a merge would be one of those.
fn withhold_unresolvable_merges(
	events_meta: &[EventMeta],
	auth_chain_incomplete: &[bool],
	unverified_ids: &mut HashSet<OwnedEventId>,
) -> HashSet<OwnedEventId> {
	let mut unresolvable: HashSet<OwnedEventId> = HashSet::new();
	// Parents come before their children.
	for ((event_id, prev, _, state_key, _), incomplete) in
		events_meta.iter().zip(auth_chain_incomplete)
	{
		let inherited = prev.iter().any(|prev| unresolvable.contains(prev));
		if prev.iter().any(|prev| unverified_ids.contains(prev))
			|| prev.len() > 1 && (inherited || *incomplete)
		{
			unverified_ids.insert(event_id.clone());
		}
		if inherited || *incomplete && state_key.is_some() {
			unresolvable.insert(event_id.clone());
		}
	}
	unresolvable
}

/// Owned variant of `rezzy::StateUpdate` for sending across thread boundaries.
enum StateUpdateOwned {
	New {
		state: rezzy::SharedState<String>,
		/// Incrementally maintained LtHash from rezzy, used as dedup key to
		/// skip O(N) compression loop if the same state has already been seen.
		hash: Box<rezzy::incremental::LtHash>,
	},
	Unchanged {
		parent_event_id: String,
	},
}

/// Resolution fails once it reaches this event, after resolving everything
/// before it.
#[cfg(test)]
pub(crate) const UNRESOLVABLE: &str = "$unresolvable:test.conduwuit.local";

/// The events with a missing predecessor anywhere before them, going by the graph.
fn events_after_a_gap(
	events_meta: &[EventMeta],
	event_set: &HashSet<OwnedEventId>,
) -> HashSet<OwnedEventId> {
	let mut gapped: HashSet<OwnedEventId> = HashSet::new();
	// Parents come before their children.
	for (event_id, prev, _, state_key, _) in events_meta {
		let is_create = state_key
			.as_ref()
			.is_some_and(|(kind, _)| kind == "m.room.create");
		if prev.is_empty() && !is_create
			|| prev
				.iter()
				.any(|prev| !event_set.contains(prev) || gapped.contains(prev))
		{
			gapped.insert(event_id.clone());
		}
	}
	gapped
}

/// Find which of `targets` the state before them does not allow, or which cite a
/// rejected auth event. Also returns those which could not be judged, because
/// their history or the create event is missing.
fn find_unauthorized(
	room_version: &RoomVersionId,
	targets: &[String],
	events: HashMap<String, rezzy::LeanEvent>,
	version: rezzy::StateResVersion,
) -> Result<(HashSet<String>, HashSet<String>)> {
	if is_msc3389(room_version) {
		let rules = rezzy::unstable::msc3389::Msc3389;
		find_unauthorized_with(rules, room_version, targets, events, version)
	} else {
		find_unauthorized_with(
			rezzy::basespec::rules::Stable,
			room_version,
			targets,
			events,
			version,
		)
	}
}

fn find_unauthorized_with<R: rezzy::basespec::rules::Rules>(
	rules: R,
	room_version: &RoomVersionId,
	targets: &[String],
	mut events: HashMap<String, rezzy::LeanEvent>,
	version: rezzy::StateResVersion,
) -> Result<(HashSet<String>, HashSet<String>)> {
	let targets: Vec<&String> = targets.iter().collect();
	let empty_key = String::new();
	let mut denied: HashSet<String> = HashSet::new();
	let mut unverified: HashSet<String> = HashSet::new();
	loop {
		let mut found: HashSet<String> = HashSet::new();
		// Events with a missing predecessor anywhere before them.
		let mut gapped: HashSet<&str> = HashSet::new();
		rezzy::StreamingInputs::with_rules(rules, &targets, &events, version, &empty_key)
			.try_compute_admitting(
				|event, state| {
					let id = event.event_id.as_str();
					let no_history =
						event.prev_events.is_empty() && event.event_type != "m.room.create";
					if no_history
						|| event.prev_events.iter().any(|prev| {
							!events.contains_key(prev) || gapped.contains(prev.as_str())
						}) {
						if let Some((id, _)) = events.get_key_value(id) {
							gapped.insert(id);
							// Provenance is independent of rejection/soft-fail.
							unverified.insert(id.to_owned());
						}
					}
					if event.rejected {
						return false;
					}
					let cites_rejected = event.auth_events.iter().any(|auth| {
						found.contains(auth)
							|| events.get(auth).is_some_and(|event| event.rejected)
					});
					let outcome = if gapped.contains(id) {
						AuditAuthOutcome::Unverifiable
					} else if cites_rejected {
						AuditAuthOutcome::Denied
					} else {
						audit_auth_check(event, state, &events, room_version)
					};
					match outcome {
						| AuditAuthOutcome::Allowed => true,
						| AuditAuthOutcome::Denied => {
							found.insert(id.to_owned());
							false
						},
						| AuditAuthOutcome::Unverifiable => {
							unverified.insert(id.to_owned());
							// The events after it are no better known.
							if let Some((id, _)) = events.get_key_value(id) {
								gapped.insert(id);
							}
							true
						},
					}
				},
				|_, _| Ok::<(), std::convert::Infallible>(()),
			)
			.map_err(|e| err!(Database("rebuild_state: state computation failed: {e}")))?;

		if found.is_empty() {
			return Ok((denied, unverified));
		}
		// Repeat with these marked, so that no merge or citation uses them.
		for id in &found {
			if let Some(event) = events.get_mut(id) {
				event.rejected = true;
			}
		}
		denied.extend(found);
	}
}

/// Compute the state at each target event and send it to `tx`. Rezzy's stable
/// rules reject every event of an MSC3389 room, so those name their own rules.
fn stream_state(
	room_version: &RoomVersionId,
	target_ids: &[String],
	events: &HashMap<String, rezzy::LeanEvent>,
	version: rezzy::StateResVersion,
	tx: &tokio::sync::mpsc::Sender<(String, StateUpdateOwned)>,
) -> Result<()> {
	if is_msc3389(room_version) {
		let rules = rezzy::unstable::msc3389::Msc3389;
		stream_state_with(rules, target_ids, events, version, tx)
	} else {
		stream_state_with(rezzy::basespec::rules::Stable, target_ids, events, version, tx)
	}
}

fn stream_state_with<R: rezzy::basespec::rules::Rules>(
	rules: R,
	target_ids: &[String],
	events: &HashMap<String, rezzy::LeanEvent>,
	version: rezzy::StateResVersion,
	tx: &tokio::sync::mpsc::Sender<(String, StateUpdateOwned)>,
) -> Result<()> {
	let target_refs: Vec<&String> = target_ids.iter().collect();
	// Empty (`""`) state-key sentinel for the `(EventType, K)` lookups
	let empty_key = String::new();
	rezzy::StreamingInputs::with_rules(rules, &target_refs, events, version, &empty_key)
		.try_compute_optimized(|id, update| {
			#[cfg(test)]
			if id == UNRESOLVABLE {
				return Err("injected failure");
			}
			let owned_update = match update {
				| rezzy::StateUpdate::New { state, hash } =>
					StateUpdateOwned::New { state, hash: Box::new(*hash) },
				| rezzy::StateUpdate::Unchanged { parent_event_id, .. } =>
					StateUpdateOwned::Unchanged { parent_event_id: parent_event_id.clone() },
			};
			tx.blocking_send((id, owned_update))
				.map_err(|_| "state output channel closed")
		})
		.map_err(|e| err!(Database("rebuild_state: state computation failed: {e}")))
}

/// Consumer side of the state producer task.
///
/// A closed channel alone says nothing about why the producer stopped. It also
/// closes when the resolver panics, so every target must be received explicitly
/// and the producer must be joined before its output counts as complete.
struct StateUpdates {
	rx: tokio::sync::mpsc::Receiver<(String, StateUpdateOwned)>,
	producer: JoinHandle<Result<()>>,
	/// Updates received ahead of the event that needs them.
	pending: HashMap<String, StateUpdateOwned>,
}

impl StateUpdates {
	fn new(
		rx: tokio::sync::mpsc::Receiver<(String, StateUpdateOwned)>,
		producer: JoinHandle<Result<()>>,
	) -> Self {
		Self { rx, producer, pending: HashMap::new() }
	}

	/// The update for `event_id`. Fails if the producer stopped without one.
	async fn take(&mut self, event_id: &str) -> Result<StateUpdateOwned> {
		if let Some(update) = self.pending.remove(event_id) {
			return Ok(update);
		}
		while let Some((resolved_id, update)) = self.rx.recv().await {
			if resolved_id == event_id {
				return Ok(update);
			}
			self.pending.insert(resolved_id, update);
		}

		self.join().await?;
		Err(err!(Database("rebuild_state: no state was computed for {event_id}")))
	}

	/// Confirms that the producer succeeded and that all its output was used.
	async fn finish(mut self) -> Result<()> {
		// Drain first: the producer blocks on a full channel.
		while let Some((resolved_id, update)) = self.rx.recv().await {
			self.pending.insert(resolved_id, update);
		}
		self.join().await?;

		if let Some(event_id) = self.pending.keys().next() {
			return Err(err!(Database(
				"rebuild_state: {} computed states were never used, including {event_id}",
				self.pending.len()
			)));
		}
		Ok(())
	}

	async fn join(&mut self) -> Result<()> { join_resolver(&mut self.producer).await }
}

/// Waits for a resolver task, turning a panic into an error.
async fn join_resolver<T>(task: &mut JoinHandle<Result<T>>) -> Result<T> {
	match task.await {
		| Ok(result) => result,
		| Err(e) if e.is_panic() => {
			let panic = e.into_panic();
			// `panic!` with format arguments carries a `String`.
			let reason = panic
				.downcast_ref::<String>()
				.map(String::as_str)
				.or_else(|| panic.downcast_ref::<&str>().copied())
				.unwrap_or("unknown panic");
			Err(err!(Database("rebuild_state: state resolution panicked: {reason}")))
		},
		| Err(e) => Err(err!(Database("rebuild_state: state resolution stopped: {e}"))),
	}
}

/// The events which a room's current state is computed from.
#[derive(Debug, Default, PartialEq, Eq)]
struct LiveTips {
	tips: Vec<OwnedEventId>,
	/// Stored forward extremities which are not in the timeline, so that the
	/// state after them is not known.
	missing: Vec<OwnedEventId>,
	/// Ends of the timeline which are left out, as their history is not known and
	/// the room has moved on without them.
	left_out: Vec<OwnedEventId>,
}

/// Reconciles the stored forward extremities with the ends of the timeline.
///
/// The stored ones say where the room is at, but may be out of date, in which case
/// the ends which descend from them count. Any other end is either a branch which
/// is fully known, and takes part as such, or a fragment of history with something
/// missing, which says nothing about the present. Without stored ones, there is
/// nothing to tell such fragments apart by, so every end counts.
fn reconcile_live_tips(ctx: &RebuildCtx, stored: &[OwnedEventId]) -> LiveTips {
	let flagged =
		|eid: &OwnedEventId| ctx.rejected_ids.contains(eid) || ctx.soft_failed_ids.contains(eid);
	let ends = latest_event_ids(&ctx.events_meta, &ctx.event_set, flagged);
	let (stored, missing): (Vec<_>, Vec<_>) =
		stored.iter().partition(|eid| ctx.event_set.contains(*eid));
	let missing: Vec<_> = missing.into_iter().cloned().collect();

	let mut children: HashMap<&OwnedEventId, Vec<&OwnedEventId>> = HashMap::new();
	let mut parents: HashMap<&OwnedEventId, &[OwnedEventId]> = HashMap::new();
	for (eid, prev_events, ..) in &ctx.events_meta {
		parents.insert(eid, prev_events);
		for parent in prev_events {
			children.entry(parent).or_default().push(eid);
		}
	}

	// A flagged event is no extremity. The accepted ones before it are.
	let mut seen: HashSet<&OwnedEventId> = HashSet::new();
	let mut current = Vec::new();
	let mut queue = stored;
	while let Some(eid) = queue.pop() {
		if !seen.insert(eid) {
			continue;
		}
		if flagged(eid) {
			queue.extend(parents.get(eid).copied().unwrap_or_default());
		} else if ctx.event_set.contains(eid) {
			current.push(eid);
		}
	}

	let mut reached: HashSet<&OwnedEventId> = HashSet::new();
	while let Some(eid) = current.pop() {
		if reached.insert(eid) {
			current.extend(children.get(eid).into_iter().flatten().copied());
		}
	}

	let (mut tips, others): (Vec<_>, Vec<_>) =
		ends.into_iter().partition(|eid| reached.contains(eid));
	if tips.is_empty() && missing.is_empty() {
		return LiveTips {
			tips: others.into_iter().cloned().collect(),
			..Default::default()
		};
	}

	// Another branch must not make a room need what is missing from its auth chains.
	let resolvable = !tips.iter().any(|eid| ctx.unresolvable_ids.contains(*eid));
	let (known, left_out): (Vec<_>, Vec<_>) = others.into_iter().partition(|eid| {
		resolvable && !ctx.unverified_ids.contains(*eid) && !ctx.unresolvable_ids.contains(*eid)
	});
	tips.extend(known);

	LiveTips {
		tips: tips.into_iter().cloned().collect(),
		missing,
		left_out: left_out.into_iter().cloned().collect(),
	}
}

/// The ends of a room's timeline: the accepted events without an accepted
/// descendant. Flagged (rejected or soft-failed) events only connect the events
/// around them, as in `accepted_extremity_graph`.
fn latest_event_ids<'a>(
	events_meta: &'a [EventMeta],
	event_set: &HashSet<OwnedEventId>,
	flagged: impl Fn(&OwnedEventId) -> bool,
) -> Vec<&'a OwnedEventId> {
	let mut children: HashMap<&'a OwnedEventId, usize> =
		events_meta.iter().map(|(eid, ..)| (eid, 0_usize)).collect();
	let prev_by_id: HashMap<&'a OwnedEventId, &'a [OwnedEventId]> = events_meta
		.iter()
		.map(|(eid, prev, ..)| (eid, prev.as_slice()))
		.collect();
	for (_, prev_events, ..) in events_meta {
		for parent in prev_events {
			if event_set.contains(parent)
				&& let Some(count) = children.get_mut(parent)
			{
				*count = count.saturating_add(1);
			}
		}
	}

	let mut queue: Vec<&'a OwnedEventId> = children
		.iter()
		.filter_map(|(&eid, &count)| (count == 0).then_some(eid))
		.collect();
	let mut latest = Vec::new();
	while let Some(eid) = queue.pop() {
		if !flagged(eid) {
			latest.push(eid);
			continue;
		}
		let Some(parents) = prev_by_id.get(eid) else {
			continue;
		};
		for parent in *parents {
			if let Some(count) = children.get_mut(parent) {
				*count = count.saturating_sub(1);
				if *count == 0 {
					queue.push(parent);
				}
			}
		}
	}
	latest
}

impl super::Service {
	// ── Phase 3+4: Batch state computation via rezzy + inline DB writes ──
	//
	// Delegates the entire state walk (topological sort, fork resolution at
	// merge points, state event application) to rezzy's compute_state_at_batch.
	// This replaces the previous per-event walk loop with state groups, fork
	// caching, superset optimization, and group eviction.

	async fn rebuild_walk_and_write(
		&self,
		room_id: &RoomId,
		ctx: &RebuildCtx,
	) -> Result<HashMap<OwnedEventId, rezzy::hamt::RootHandle>> {
		let start = Instant::now();
		let mut cork = Some(self.db.db.cork());

		// ── Pre-cache short IDs ──
		let precache_start = Instant::now();
		let mut sei_cache: HashMap<OwnedEventId, u64> = HashMap::with_capacity(
			ctx.events_meta
				.len()
				.saturating_add(ctx.unreadable_ids.len()),
		);
		for (eid, ..) in &ctx.events_meta {
			let sei = self.services.short.get_or_create_shorteventid(eid).await;
			sei_cache.insert(eid.clone(), sei);
		}
		for eid in &ctx.unreadable_ids {
			let sei = self.services.short.get_or_create_shorteventid(eid).await;
			sei_cache.insert(eid.clone(), sei);
		}
		debug!(
			"rebuild_state: pre-cached {} shorteventids in {:?}",
			sei_cache.len(),
			precache_start.elapsed(),
		);

		// ── Build LeanEvent map from events_meta + state_pdus ──
		let lean_start = Instant::now();
		let mut lean_events: HashMap<String, rezzy::LeanEvent> =
			HashMap::with_capacity(ctx.events_meta.len());

		for (i, (eid, prev, auth, _state_key, depth)) in ctx.events_meta.iter().enumerate() {
			let mut lean = if let Some(Some(lean_ev)) = ctx.state_pdus.get(i) {
				// State event: full LeanEvent with content for resolution
				lean_ev.clone()
			} else {
				// Non-state event: skeleton for DAG traversal only
				rezzy::LeanEvent {
					event_id: eid.to_string(),
					prev_events: prev.iter().map(|id| format!("{id}")).collect(),
					auth_events: auth.iter().map(|id| format!("{id}")).collect(),
					depth: *depth,
					room_id: Some(rezzy::RoomId::new(room_id.as_str())),
					rejected: false,
					soft_fail: false,
					..Default::default()
				}
			};
			lean.rejected = ctx.rejected_ids.contains(eid) || ctx.unverified_ids.contains(eid);
			lean.soft_fail = ctx.soft_failed_ids.contains(eid);
			lean_events.insert(eid.to_string(), lean);
		}
		debug!(
			"rebuild_state: built {} LeanEvents in {:?}",
			lean_events.len(),
			lean_start.elapsed(),
		);

		let version = ctx.state_res_version;

		// ── Compute state at all events via rezzy streaming ──
		let batch_start = Instant::now();
		let target_ids_owned: Vec<String> = ctx
			.events_meta
			.iter()
			.filter(|(eid, prev, _, state_key, _)| {
				!ctx.unverified_ids.contains(eid) && (state_key.is_some() || prev.len() != 1)
			})
			.map(|(eid, ..)| eid.to_string())
			.collect();
		debug!(
			"rebuild_state: targeting {} / {} events for rezzy state computation",
			target_ids_owned.len(),
			ctx.events_meta.len(),
		);

		let (tx, rx) = tokio::sync::mpsc::channel(100);

		// Spawn synchronous rezzy pipeline on a blocking thread
		let lean_events_moved = lean_events;
		let room_version = ctx.room_version.clone();
		let producer = self.services.server.runtime().spawn_blocking(move || {
			stream_state(&room_version, &target_ids_owned, &lean_events_moved, version, &tx)
		});

		// ── Consume stream and write a HAMT root for each event ──
		// Root handle for the empty state; events whose parent has no computed
		// root (e.g. the first event in the room) inherit it.
		let empty_root =
			self.store_hamt_root(room_id, Vec::new(), &rezzy::incremental::LtHash::default())?;

		let mut event_root: HashMap<OwnedEventId, rezzy::hamt::RootHandle> = HashMap::new();
		let mut lthash_to_root: HashMap<rezzy::incremental::LtHash, rezzy::hamt::RootHandle> =
			HashMap::new();
		let mut groups_compressed = 0_usize;
		let mut groups_deduped = 0_usize;
		let mut processed = 0_usize;
		let total_events = ctx.events_meta.len();
		let mut updates = StateUpdates::new(rx, producer);

		// ── Instrumentation counters ──
		let mut n_unchanged = 0_usize;
		let mut n_new = 0_usize;
		let mut n_new_deduped = 0_usize;
		let mut n_inherited = 0_usize;
		let mut t_unchanged = std::time::Duration::ZERO;
		let mut t_compress = std::time::Duration::ZERO;
		let mut t_save = std::time::Duration::ZERO;
		let mut t_write = std::time::Duration::ZERO;
		let mut t_recv_wait = std::time::Duration::ZERO;
		// Published only once the producer is known to have succeeded.
		let mut pdu_root_entries: Vec<(u64, Vec<u8>)> = Vec::with_capacity(total_events);

		for (eid, prev, _, state_key, _) in &ctx.events_meta {
			processed = processed.saturating_add(1);

			if processed.is_multiple_of(1000) {
				debug!(
					"rebuild_state: writing {}/{} roots | {} compressed, {} deduped | elapsed: \
					 {:?}",
					processed,
					total_events,
					groups_compressed,
					groups_deduped,
					batch_start.elapsed(),
				);
			}

			let is_rezzy_target = state_key.is_some() || prev.len() != 1;
			if ctx.unverified_ids.contains(eid) {
				// There is no state to give it, nor to the events after it.
				continue;
			}
			let root = if is_rezzy_target {
				let t0 = Instant::now();
				let owned_update = updates.take(eid.as_str()).await?;
				t_recv_wait = t_recv_wait.saturating_add(t0.elapsed());

				match owned_update {
					| StateUpdateOwned::Unchanged { parent_event_id } => {
						let t0 = Instant::now();
						n_unchanged = n_unchanged.saturating_add(1);
						groups_deduped = groups_deduped.saturating_add(1);
						// Look up parent's root by string key to avoid OwnedEventId parsing
						let parent_eid = OwnedEventId::parse(parent_event_id.as_str())?;
						let result = event_root.get(&parent_eid).cloned().ok_or_else(|| {
							err!(Database(
								"rebuild_state: {eid} inherits state from {parent_eid}, which \
								 has no computed root"
							))
						})?;
						t_unchanged = t_unchanged.saturating_add(t0.elapsed());
						result
					},
					| StateUpdateOwned::New { state, hash } => {
						n_new = n_new.saturating_add(1);

						// LtHash pre-check: skip rebuilding the whole tree if we've
						// already seen this exact resolved state. LtHash is a
						// cryptographic lattice hash — collision is a non-issue.
						if let Some(existing_root) = lthash_to_root.get(&*hash) {
							groups_deduped = groups_deduped.saturating_add(1);
							n_new_deduped = n_new_deduped.saturating_add(1);
							existing_root.clone()
						} else {
							// A state event with at most one parent changes exactly
							// one logical entry. Apply that entry to the parent's
							// already-persisted root and write only its changed
							// spines, instead of rebuilding and re-hashing the whole
							// state tree.
							let incremental = if state_key.is_some() && prev.len() <= 1 {
								// A missing parent root means this room has a gap;
								// only the full resolved state can be trusted.
								let parent = match prev.first() {
									| Some(parent) => event_root.get(parent).cloned(),
									| None => Some(empty_root.clone()),
								};
								let (ty, sk) =
									state_key.as_ref().expect("state_key checked above");
								parent.and_then(|parent| {
									self.store_hamt_mutation(
										room_id,
										&parent,
										vec![(
											(ty.clone(), sk.clone()),
											Some(
												self.services
													.state_hamt
													.leaf_value_in(
														&ctx.room_version,
														eid.as_str(),
													)
													.ok()?,
											),
										)],
										&hash,
									)
									.ok()
								})
							} else {
								None
							};

							let root = if let Some(root) = incremental {
								root
							} else {
								// Fork resolution or a missing parent root: fall
								// back to building the complete tree.
								let tc0 = Instant::now();
								let entries: Vec<(StateHamtKey, StateHamtValue)> = state
									.iter()
									.map(|(key, ev_id_str)| {
										Ok((
											(key.0.as_str().to_owned(), key.1.clone()),
											self.services
												.state_hamt
												.leaf_value_in(&ctx.room_version, ev_id_str)?,
										))
									})
									.collect::<Result<_>>()?;
								t_compress = t_compress.saturating_add(tc0.elapsed());

								let ts0 = Instant::now();
								// `hash` is rezzy's incrementally-maintained lattice
								// for this exact state, so reuse it directly as the
								// root's state-group lattice.
								let root = self.store_hamt_root(room_id, entries, &hash)?;
								t_save = t_save.saturating_add(ts0.elapsed());
								root
							};

							lthash_to_root.insert(*hash, root.clone());
							groups_compressed = groups_compressed.saturating_add(1);
							root
						}
					},
				}
			} else {
				n_inherited = n_inherited.saturating_add(1);
				event_root.get(&prev[0]).cloned().ok_or_else(|| {
					err!(Database(
						"rebuild_state: {eid} follows {}, which has no computed root",
						prev[0]
					))
				})?
			};

			let tw0 = Instant::now();
			// Write this event's post-event HAMT root handle.
			let shorteventid = sei_cache.get(eid).copied().unwrap_or(0);
			if shorteventid != 0 {
				pdu_root_entries.push((shorteventid, rooms::state::root_handle_to_bytes(&root)));
			}
			t_write = t_write.saturating_add(tw0.elapsed());

			event_root.insert(eid.clone(), root);

			if groups_compressed.is_multiple_of(100) && groups_compressed > 0 {
				drop(cork.take());
				smol::future::yield_now().await;
				cork = Some(self.db.db.cork());
			}
		}

		updates.finish().await?;

		// The markers and the roots are in different databases. At no point may a
		// crash leave a root which is trusted without being the one computed here,
		// so each step is durable before the next one.
		let state = &self.services.state;
		let sei_cache = &sei_cache;
		let short_ids = |verified: Option<bool>| {
			ctx.events_meta.iter().filter_map(move |(eid, ..)| {
				let is_verified = !ctx.unverified_ids.contains(eid);
				let event_id: &EventId = eid;
				(verified.is_none() || verified == Some(is_verified))
					.then(|| (event_id, sei_cache.get(eid).copied().unwrap_or(0)))
			})
		};
		state.mark_state_associations(room_id, short_ids(None), false)?;
		state.mark_state_associations(
			room_id,
			ctx.unreadable_ids.iter().map(|eid| {
				let event_id: &EventId = eid;
				(event_id, sei_cache.get(eid).copied().unwrap_or(0))
			}),
			false,
		)?;
		for entries in pdu_root_entries.chunks(4096) {
			self.write_roothandle_entries(entries)?;
		}
		self.services.state_hamt.store.sync()?;
		state.mark_state_associations(room_id, short_ids(Some(true)), true)?;

		drop(cork.take());

		info!(
			"rebuild_state: walk+write done in {:?} | {} events, {} groups compressed, {} \
			 deduped",
			start.elapsed(),
			processed,
			groups_compressed,
			groups_deduped,
		);
		eprintln!(
			"  [PERF] consumer breakdown: inherited={n_inherited} unchanged={n_unchanged} \
			 new={n_new} new_deduped={n_new_deduped}"
		);
		eprintln!(
			"  [PERF]   t_recv_wait={t_recv_wait:?}  t_unchanged={t_unchanged:?}  \
			 t_compress={t_compress:?}  t_save={t_save:?}  t_write={t_write:?}"
		);

		Ok(event_root)
	}

	/// Resolve a fork between multiple parent state sets using in-memory PDUs
	/// and `rezzy`. Pre-separates unconflicted/conflicted, computes auth
	/// difference via bitmap set operations, then builds LeanEvents from the
	/// pre-cached state PDUs (zero RocksDB I/O).
	fn resolve_fork_with_states(
		ctx: &RebuildCtx,
		fork_states: &[&StateMap<OwnedEventId>],
	) -> StateMap<OwnedEventId> {
		// 1. Pre-separate into unconflicted and conflicted keys
		let num_maps = fork_states.len();
		let mut counts: HashMap<(String, String, String), usize> = HashMap::new();
		let mut key_to_ids: HashMap<(String, String), HashSet<String>> = HashMap::new();

		for map in fork_states {
			for ((ty, sk), id) in *map {
				let ty_s = ty.to_string();
				let sk_s = sk.to_string();
				let id_s = id.to_string();
				let count = counts
					.entry((ty_s.clone(), sk_s.clone(), id_s.clone()))
					.or_insert(0);
				*count = count.saturating_add(1);
				key_to_ids.entry((ty_s, sk_s)).or_default().insert(id_s);
			}
		}

		let mut unconflicted: std::collections::BTreeMap<
			(rezzy::basespec::event_types::EventType, String),
			String,
		> = std::collections::BTreeMap::new();
		let mut conflicted_keys: HashSet<(String, String)> = HashSet::new();

		for (key, ids) in &key_to_ids {
			if ids.len() == 1 {
				let id = ids.iter().next().unwrap();
				let count = counts
					.get(&(key.0.clone(), key.1.clone(), id.clone()))
					.copied()
					.unwrap_or(0);
				if count == num_maps {
					unconflicted.insert((key.0.clone().into(), key.1.clone()), id.clone());
					continue;
				}
			}
			conflicted_keys.insert(key.clone());
		}

		let mut conflicted_eids: HashSet<OwnedEventId> = HashSet::new();
		for map in fork_states {
			for ((ty, sk), id) in *map {
				if conflicted_keys.contains(&(ty.to_string(), sk.to_string())) {
					conflicted_eids.insert(id.clone());
				}
			}
		}

		// Early exit: no conflicts means all states agree
		if conflicted_eids.is_empty() {
			eprintln!("[resolve_fork] 0 conflicts, early exit");
			return fork_states[0]
				.iter()
				.map(|((ty, key), event_id)| {
					((StateEventType::from(ty.as_str()), key.clone()), event_id.clone())
				})
				.collect();
		}

		eprintln!(
			"[resolve_fork] {} conflicted keys, {} conflicted eids, {} unconflicted keys",
			conflicted_keys.len(),
			conflicted_eids.len(),
			unconflicted.len(),
		);

		// 2. The room version decides auth chain diff vs subgraph
		let version = ctx.state_res_version;
		let is_v2_1_plus = version.is_v2_1_plus();

		// 3. Compute auth chains (needed for both V2 auth diff and V2_1+ context)
		let mut union_auth = Bitmap::new();
		let mut intersect_auth = Bitmap::new();
		let mut first = true;

		for map in fork_states {
			let mut chain = Bitmap::new();
			for eid in map.values() {
				if let Some(&idx) = ctx.eid_to_idx.get(eid) {
					chain.insert(idx);
					chain |= &ctx.auth_chain_bitmaps[to_usize(idx)];
				}
			}
			if first {
				union_auth.clone_from(&chain);
				intersect_auth = chain;
				first = false;
			} else {
				union_auth |= &chain;
				intersect_auth &= &chain;
			}
		}

		// V2 only: auth chain diff events are also conflicted.
		// V2_1+ (MSC4297): uses conflicted state subgraph instead.
		if !is_v2_1_plus {
			let auth_diff = std::ops::Sub::sub(union_auth.clone(), &intersect_auth);
			for idx in auth_diff {
				conflicted_eids.insert(ctx.idx_to_eid[to_usize(idx)].clone());
			}
		}

		// 4. Collect all event IDs we need for resolution (auth context + conflicted)
		let mut all_needed_indices: HashSet<u32> = HashSet::new();
		for idx in &union_auth {
			all_needed_indices.insert(idx);
		}
		for state in fork_states {
			for eid in state.values() {
				if let Some(&idx) = ctx.eid_to_idx.get(eid) {
					all_needed_indices.insert(idx);
				}
			}
		}
		for eid in &conflicted_eids {
			if let Some(&idx) = ctx.eid_to_idx.get(eid) {
				all_needed_indices.insert(idx);
			}
		}

		// 5. Build LeanEvents from in-memory state_pdus (zero RocksDB I/O and zero JSON
		//    parsing!)
		let mut auth_context: HashMap<String, rezzy::LeanEvent> = HashMap::new();
		for &idx in &all_needed_indices {
			if let Some(Some(lean_ev)) = ctx.state_pdus.get(to_usize(idx)) {
				let eid = &ctx.idx_to_eid[to_usize(idx)];
				let mut lean = lean_ev.clone();
				lean.rejected =
					ctx.rejected_ids.contains(eid) || ctx.unverified_ids.contains(eid);
				lean.soft_fail = ctx.soft_failed_ids.contains(eid);
				auth_context.insert(eid.to_string(), lean);
			}
		}
		eprintln!(
			"[resolve_fork] auth_context: {} events (from {} needed indices)",
			auth_context.len(),
			all_needed_indices.len(),
		);

		// 6. Build full context ONCE, then extract conflicted via remove()

		let conflicted_events: HashMap<String, rezzy::LeanEvent> = if is_v2_1_plus {
			// MSC4297 (V2.1+): rezzy computes the exact HashMap we need
			let direct_conflicted: Vec<String> =
				conflicted_eids.iter().map(|id| format!("{id}")).collect();
			eprintln!(
				"[resolve_fork] computing V2.1+ conflicted subgraph ({} direct_conflicted, {} \
				 auth_context)...",
				direct_conflicted.len(),
				auth_context.len(),
			);
			let subgraph_start = Instant::now();
			let v2_1_conflicted_subgraph =
				rezzy::compute_v2_1_conflicted_subgraph(&auth_context, &direct_conflicted);
			eprintln!(
				"[resolve_fork] subgraph took {:?}, {} events",
				subgraph_start.elapsed(),
				v2_1_conflicted_subgraph.len(),
			);

			// Remove conflicted events from auth_context (mutually exclusive)
			for id in v2_1_conflicted_subgraph.keys() {
				auth_context.remove(id);
			}

			v2_1_conflicted_subgraph
		} else {
			// V1 or V2: pull known conflicted_eids (state diff + auth chain diff) out
			let mut v2_conflicted_auth_context = HashMap::with_capacity(conflicted_eids.len());
			for eid in &conflicted_eids {
				let id_str = eid.to_string();
				if let Some(lean) = auth_context.remove(&id_str) {
					v2_conflicted_auth_context.insert(id_str, lean);
				}
			}
			v2_conflicted_auth_context
		};

		eprintln!(
			"[resolve_fork] conflicted_events={}, auth_context={}, version={:?} — calling \
			 rezzy::resolve_iterative_sort...",
			conflicted_events.len(),
			auth_context.len(),
			version,
		);
		let rezzy_start = Instant::now();
		let mut pl_cache = HashMap::new();
		// Empty (`""`) state-key sentinel for the `(EventType, K)` lookups
		let empty_key = String::new();
		let unconflicted_state: rezzy::state::at::SharedState = unconflicted
			.iter()
			.map(|(key, value)| (key.clone(), value.clone()))
			.collect();
		let inputs = rezzy::IterativeInputs::new(
			&unconflicted_state,
			&conflicted_events,
			&auth_context,
			version,
			&mut pl_cache,
			&empty_key,
		);
		let resolved_lean = if is_msc3389(&ctx.room_version) {
			rezzy::resolve::iterative::resolve_iterative_sort_rules(
				rezzy::unstable::msc3389::Msc3389,
				inputs,
			)
		} else {
			rezzy::resolve_iterative_sort(inputs)
		};
		eprintln!(
			"[resolve_fork] rezzy::resolve_iterative_sort took {:?}",
			rezzy_start.elapsed()
		);

		// 8. Convert back to Ruma StateMap
		let mut resolved = StateMap::new();
		for ((ty_str, sk_str), eid_str) in resolved_lean {
			let ty: StateEventType = ty_str.to_string().into();
			let sk: StateKey = sk_str.into();
			if let Ok(eid) = OwnedEventId::parse(eid_str.as_str()) {
				resolved.insert((ty, sk), eid);
			}
		}

		resolved
	}

	// ── Phase 5: Final multi-head extremity merge ──
	// Handles rooms with multiple forward extremities by merging their state.

	fn rebuild_merge_extremities(
		&self,
		room_id: &RoomId,
		ctx: &RebuildCtx,
		event_root: &HashMap<OwnedEventId, rezzy::hamt::RootHandle>,
		latest: &[OwnedEventId],
	) -> Result<rezzy::hamt::RootHandle> {
		let num_extremities = latest.len();
		let extremity_roots: Vec<rezzy::hamt::RootHandle> = latest
			.iter()
			.map(|eid| {
				event_root.get(eid).cloned().ok_or_else(|| {
					err!(Database("rebuild_state: forward extremity {eid} has no computed root"))
				})
			})
			.collect::<Result<HashSet<_>>>()?
			.into_iter()
			.collect();

		if extremity_roots.is_empty() {
			return Err(err!(Database(
				"rebuild_state: {room_id} has no accepted forward extremity"
			)));
		}
		if let [root] = extremity_roots.as_slice() {
			eprintln!(
				"[rebuild_state] Phase 5: {num_extremities} extremities, all share 1 root — \
				 skip merge",
			);
			return Ok(root.clone());
		}

		eprintln!(
			"[rebuild_state] Phase 5: {} extremities, {} unique roots — loading state...",
			num_extremities,
			extremity_roots.len(),
		);

		// Materialize the extremity states, aborting rather than merging a
		// partial union: dropping an extremity's state would commit incomplete
		// room state.
		let mut fork_states: Vec<StateMap<OwnedEventId>> =
			Vec::with_capacity(extremity_roots.len());
		for root in &extremity_roots {
			fork_states.push(self.load_rebuilt_state(room_id, root, &ctx.room_version)?);
		}

		let mut all_entries: StateMap<OwnedEventId> = StateMap::new();
		let mut conflicting = 0_usize;
		for state in &fork_states {
			for (key, event_id) in state {
				if let Some(existing) = all_entries.insert(key.clone(), event_id.clone()) {
					if existing != *event_id {
						conflicting = conflicting.saturating_add(1);
					}
				}
			}
		}

		if conflicting == 0 {
			eprintln!(
				"[rebuild_state] Phase 5: trivial merge, {} state entries, 0 conflicts",
				all_entries.len(),
			);
			let (entries, lattice) = self.hamt_entries_with_lattice(ctx, &all_entries)?;
			let merged_root = self.store_hamt_root(room_id, entries, &lattice)?;
			return Ok(merged_root);
		}

		eprintln!(
			"[rebuild_state] Phase 5: {conflicting} conflicts across {} unique roots — running \
			 N-way resolution...",
			extremity_roots.len(),
		);

		debug!(
			"rebuild_state: {} forward extremities with {} unique roots ({conflicting} \
			 conflicts) — merging via n-way resolution...",
			num_extremities,
			extremity_roots.len(),
		);

		let fork_state_refs: Vec<&StateMap<OwnedEventId>> = fork_states.iter().collect();
		eprintln!(
			"[rebuild_state] Phase 5: loaded {} fork state maps, calling \
			 resolve_fork_with_states...",
			fork_state_refs.len()
		);
		let resolve_start = Instant::now();
		let resolved_map = Self::resolve_fork_with_states(ctx, &fork_state_refs);
		eprintln!(
			"[rebuild_state] Phase 5: resolve_fork_with_states took {:?}, {} entries",
			resolve_start.elapsed(),
			resolved_map.len()
		);

		let (entries, lattice) = self.hamt_entries_with_lattice(ctx, &resolved_map)?;

		debug!("rebuild_state: merged state has {} entries", entries.len());
		let merged_root = self.store_hamt_root(room_id, entries, &lattice)?;

		Ok(merged_root)
	}

	/// The state-HAMT leaves and lattice for a resolved state map.
	fn hamt_entries_with_lattice(
		&self,
		ctx: &RebuildCtx,
		state: &StateMap<OwnedEventId>,
	) -> Result<(Vec<(StateHamtKey, StateHamtValue)>, rezzy::incremental::LtHash)> {
		let mut lattice = rezzy::incremental::LtHash::default();
		let mut entries = Vec::with_capacity(state.len());
		for ((ty, sk), id) in state {
			lattice.insert(ty.to_string().as_str(), sk.as_str(), id.as_str());
			entries.push((
				hamt_key(ty, sk),
				self.services
					.state_hamt
					.leaf_value_in(&ctx.room_version, id.as_str())?,
			));
		}
		Ok((entries, lattice))
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::rooms::auth_adapter::{forked_room, to_state_res_version};

	const VERSIONS: [&str; 2] = ["10", "org.matrix.msc3389.10"];

	/// A merge is not vouched for if what it is resolved with is incomplete, and
	/// neither is what follows on it. The branches by themselves still are.
	#[test]
	fn merges_with_an_incomplete_auth_chain_are_unverified() {
		let id = |name: &str| OwnedEventId::parse(format!("${name}:example.org")).unwrap();
		let meta = |name: &str, prev: &[&str], auth: &[&str], is_state: bool| -> EventMeta {
			(
				id(name),
				prev.iter().map(|name| id(name)).collect(),
				auth.iter().map(|name| id(name)).collect(),
				is_state.then(|| ("m.room.topic".to_owned(), name.to_owned())),
				1,
			)
		};
		let unverified = |left_auth: &[&str]| {
			let events = [
				meta("create", &[], &[], true),
				meta("left", &["create"], left_auth, true),
				meta("left_after", &["left"], &["create"], false),
				meta("right", &["create"], &["create"], true),
				meta("merge", &["left_after", "right"], &["create"], false),
				meta("after", &["merge"], &["create"], false),
			];
			let (.., incomplete) = super::super::Service::rebuild_auth_chains(&events);
			let mut unverified = HashSet::new();
			let unresolvable =
				withhold_unresolvable_merges(&events, &incomplete, &mut unverified);
			(unverified, unresolvable)
		};

		assert_eq!(unverified(&["create"]), (HashSet::new(), HashSet::new()));
		let (unverified, unresolvable) = unverified(&["create", "never_received"]);
		assert_eq!(unverified, HashSet::from([id("merge"), id("after")]));
		assert!(unresolvable.contains(&id("left_after")) && !unresolvable.contains(&id("right")));
	}

	#[test]
	fn streaming_a_forked_msc3389_room_matches_v10() {
		for id in VERSIONS {
			let room_version = RoomVersionId::try_from(id).unwrap();
			let version = to_state_res_version(&room_version);
			let events = forked_room::events(id);
			let targets = [forked_room::MERGE.to_owned()];
			let (tx, mut rx) = tokio::sync::mpsc::channel(8);
			stream_state(&room_version, &targets, &events, version, &tx).unwrap();

			let (_, update) = rx.try_recv().unwrap();
			let StateUpdateOwned::New { state, .. } = update else {
				panic!("a merge resolves to a new state");
			};
			let topic = state.get(&("m.room.topic".into(), String::new()));
			assert_eq!(topic.map(String::as_str), Some(forked_room::WINNER), "version {id}");
			assert_eq!(state.len(), 4, "version {id}");
		}
	}

	fn updates_from<F>(producer: F) -> StateUpdates
	where
		F: FnOnce(tokio::sync::mpsc::Sender<(String, StateUpdateOwned)>) -> Result<()>
			+ Send
			+ 'static,
	{
		let (tx, rx) = tokio::sync::mpsc::channel(1);
		let handle =
			conduwuit_core::rt::RuntimeHandle::new().spawn_blocking(move || producer(tx));
		StateUpdates::new(rx, handle)
	}

	fn unchanged() -> StateUpdateOwned {
		StateUpdateOwned::Unchanged { parent_event_id: "$parent".to_owned() }
	}

	#[test]
	fn a_producer_panic_fails_the_targets_it_never_reached() {
		smol::block_on(async {
			let missing = "$missing";
			let mut updates = updates_from(move |tx| {
				tx.blocking_send(("$a".to_owned(), unchanged())).unwrap();
				panic!("events_map missing {missing}");
			});

			updates.take("$a").await.unwrap();
			let Err(e) = updates.take("$b").await else {
				panic!("an unresolved target must not get a fallback state");
			};
			assert!(e.to_string().contains("events_map missing $missing"), "{e}");
		});
	}

	#[test]
	fn a_producer_panic_after_the_last_target_fails_completion() {
		smol::block_on(async {
			let mut updates = updates_from(|tx| {
				tx.blocking_send(("$a".to_owned(), unchanged())).unwrap();
				panic!("late failure");
			});

			updates.take("$a").await.unwrap();
			assert!(updates.finish().await.is_err());
		});
	}

	#[test]
	fn a_producer_that_skips_a_target_fails() {
		smol::block_on(async {
			let mut updates = updates_from(|_tx| Ok(()));
			assert!(updates.take("$a").await.is_err());
		});
	}

	#[test]
	fn out_of_order_updates_complete() {
		smol::block_on(async {
			let mut updates = updates_from(|tx| {
				for id in ["$b", "$a"] {
					tx.blocking_send((id.to_owned(), unchanged())).unwrap();
				}
				Ok(())
			});

			updates.take("$a").await.unwrap();
			updates.take("$b").await.unwrap();
			updates.finish().await.unwrap();
		});
	}

	#[test]
	fn resolving_a_forked_msc3389_room_matches_v10() {
		for id in VERSIONS {
			let mut events: Vec<_> = forked_room::events(id).into_values().collect();
			events.sort_by_key(|event| event.depth);
			let parse = |ids: &[String]| -> Vec<OwnedEventId> {
				ids.iter()
					.map(|id| OwnedEventId::parse(id.as_str()).unwrap())
					.collect()
			};
			let events_meta: Vec<EventMeta> = events
				.iter()
				.map(|event| {
					(
						OwnedEventId::parse(event.event_id.as_str()).unwrap(),
						parse(&event.prev_events),
						parse(&event.auth_events),
						event
							.state_key
							.clone()
							.map(|key| (event.event_type.clone(), key)),
						event.depth,
					)
				})
				.collect();
			let (eid_to_idx, idx_to_eid, auth_chain_bitmaps, auth_chain_incomplete) =
				super::super::Service::rebuild_auth_chains(&events_meta);
			let room_version = RoomVersionId::try_from(id).unwrap();
			let ctx = RebuildCtx {
				state_res_version: to_state_res_version(&room_version),
				room_version,
				event_set: events_meta.iter().map(|(id, ..)| id.clone()).collect(),
				events_meta,
				eid_to_idx,
				idx_to_eid,
				auth_chain_bitmaps,
				auth_chain_incomplete,
				state_pdus: events.into_iter().map(Some).collect(),
				rejected_ids: HashSet::new(),
				unverified_ids: HashSet::new(),
				unresolvable_ids: HashSet::new(),
				soft_failed_ids: HashSet::new(),
				unreadable_ids: Vec::new(),
			};
			let states: Vec<StateMap<OwnedEventId>> =
				forked_room::states(&forked_room::events(id))
					.iter()
					.map(|state| {
						state
							.iter()
							.map(|((kind, key), id)| {
								(
									(kind.to_string().into(), key.as_str().into()),
									OwnedEventId::parse(id.as_str()).unwrap(),
								)
							})
							.collect()
					})
					.collect();
			let states: Vec<_> = states.iter().collect();

			let resolved = super::super::Service::resolve_fork_with_states(&ctx, &states);
			let topic = resolved.get(&(StateEventType::RoomTopic, StateKey::new()));
			assert_eq!(topic.map(AsRef::as_ref), Some(forked_room::WINNER), "version {id}");
			assert_eq!(resolved.len(), 4, "version {id}");
		}
	}
}
