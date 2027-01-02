use std::{
	collections::{HashMap, HashSet, hash_map::DefaultHasher},
	hash::{Hash, Hasher},
	iter::once,
	sync::{
		Arc,
		atomic::{AtomicUsize, Ordering},
	},
	time::Instant,
};

use async_lock::Mutex;
use conduwuit::{Err, Error, PduEvent, RoomVersion, matrix::pdu::RawJson as RawJsonValue};
use conduwuit_core::{
	Result, debug, err, error, implement, info,
	matrix::{
		event::Event,
		pdu::{PduCount, PduId, RawPduId},
	},
	utils::{IterStream, ReadyExt, stream::WidebandExt},
	validated, warn,
};
use futures::{FutureExt, StreamExt};
use slipstream::{
	CanonicalJsonObject, CanonicalJsonValue, EventId, Int, OwnedEventId, RoomId, RoomVersionId,
	ServerName, UInt,
	api::federation,
	events::{
		StateEventType,
		room::{create::RoomCreateEventContent, power_levels::RoomPowerLevelsEventContent},
	},
};

use super::{PromotionClaims, TopoToken};

/// Maximum number of prev_event hops [`materialize_remote_history_limited`]
/// (and, transitively, [`get_remote_pdu_limited`]'s recursive remote
/// fetches) will walk backwards from a single [`get_remote_pdu`] call. Must
/// be threaded through every recursive/fallback call as a shrinking budget
/// rather than handed out fresh at each hop -- see
/// [`get_remote_pdu_limited`]'s doc comment.
const MAX_REMOTE_HISTORY_DEPTH: usize = 64;

/// How many open gaps one backfill round asks `/get_missing_events` about.
/// The rest wait for the next round, so a room with many holes cannot turn a
/// single `/messages` request into a burst of federation calls.
const MAX_FALLBACK_GAPS_PER_ROUND: usize = 4;

/// `limit` of a gap-fill `/get_missing_events` request.
const MISSING_EVENTS_LIMIT: u32 = 50;

/// How many of the nearest older events we hold are sent as `earliest_events`.
const MISSING_EVENTS_EARLIEST_MARKERS: usize = 10;

struct RemoteHistoryBudget {
	remaining: AtomicUsize,
	visited: Mutex<HashSet<OwnedEventId>>,
}

impl RemoteHistoryBudget {
	fn new(limit: usize, root: OwnedEventId) -> Self {
		let mut visited = HashSet::with_capacity(limit.saturating_add(1));
		visited.insert(root);

		Self {
			remaining: AtomicUsize::new(limit),
			visited: Mutex::new(visited),
		}
	}

	async fn try_visit(&self, event_id: &EventId) -> bool {
		let mut visited = self.visited.lock().await;
		if !visited.insert(event_id.to_owned()) {
			return false;
		}
		drop(visited);

		let mut remaining = self.remaining.load(Ordering::Relaxed);
		while let Some(next) = remaining.checked_sub(1) {
			match self.remaining.compare_exchange_weak(
				remaining,
				next,
				Ordering::Relaxed,
				Ordering::Relaxed,
			) {
				| Ok(_) => return true,
				| Err(observed) => remaining = observed,
			}
		}

		let mut visited = self.visited.lock().await;
		visited.remove(event_id);
		false
	}
}

#[implement(super::Service)]
pub async fn backfill_if_required(
	&self,
	room_id: &RoomId,
	from: TopoToken,
	limit: usize,
) -> Result<()> {
	let joined_count = self
		.services
		.state_cache
		.room_joined_count(room_id)
		.await
		.unwrap_or(0);

	// A partial-state join omits remote members, so room_servers lacks the join
	// server until resync completes; it can still serve backfill.
	let has_remote_servers = self
		.services
		.state_cache
		.room_servers(room_id)
		.ready_any(|server| !self.services.globals.server_is_ours(&server))
		.await || self
		.services
		.state_partial
		.partial_server(room_id)
		.await
		.is_ok_and(|s| s.is_some());

	info!(
		%room_id, %from, %limit, %joined_count, %has_remote_servers,
		"backfill: evaluating"
	);

	// NOTE: this is the best check for previously joined.
	if !has_remote_servers
		&& !self
			.services
			.state_accessor
			.is_world_readable(room_id)
			.await
	{
		info!("backfill: SKIPPING room {room_id} -- no remote servers in room");
		return Ok(());
	}

	// Singleflight the scan-and-decide phase per room: concurrent backward
	// /messages calls on the same room would otherwise each run a full scan,
	// reach the same gap conclusion, and fire duplicate /backfill requests.
	// The eventual inserts are already race-safe (backfill_pdu takes its own
	// per-room lock with a post-lock existence recheck), so this is purely
	// about not doing the scan and the federation round-trip N times over.
	let _backfill_lock = self.mutex_backfill.lock(room_id).await;

	// Tier 2: skip the scan entirely if this exact `(state_hash, from, limit)`
	// window was already verified gap-free. A larger previously-verified
	// window covers this request too, but only while the room state hash still
	// matches the one observed during the scan.
	let scan_limit_u32: u32 = limit.clamp(100, 500).try_into().unwrap_or(100);
	// Fingerprint the room's current state with the leading bytes of its HAMT
	// root handle structural hash, so the gap-free cache is invalidated when
	// the room state transitions.
	let current_state_fingerprint = self
		.services
		.state
		.get_room_state_hamt(room_id)
		.await
		.map_or(0, |root_handle| {
			u64::from_be_bytes(
				root_handle.structural_hash[..8]
					.try_into()
					.expect("structural hash is at least 8 bytes"),
			)
		});
	if Self::backfill_gap_free_cache_hit(
		self.backfill_gap_free_cache.get(&room_id.to_owned()),
		current_state_fingerprint,
		from,
		usize::try_from(scan_limit_u32).unwrap_or(100),
	) {
		debug!(
			%room_id, %from, %limit,
			"backfill: skipping scan, already verified gap-free for this state window"
		);
		return Ok(());
	}

	let power_levels: RoomPowerLevelsEventContent = self
		.services
		.state_accessor
		.room_state_get_content(room_id, &StateEventType::RoomPowerLevels, "")
		.await
		.unwrap_or_default();
	let create_event_content: RoomCreateEventContent = self
		.services
		.state_accessor
		.room_state_get_content(room_id, &StateEventType::RoomCreate, "")
		.await?;
	let create_event = self
		.services
		.state_accessor
		.room_state_get(room_id, &StateEventType::RoomCreate, "")
		.await?;

	let room_version =
		RoomVersion::new(&create_event_content.room_version).expect("supported room version");
	let mut users = power_levels.users.clone();
	if room_version.explicitly_privilege_room_creators {
		users.insert(create_event.sender().to_owned(), Int::MAX);
		if let Some(additional_creators) = &create_event_content.additional_creators {
			for user_id in additional_creators {
				users.insert(user_id.to_owned(), Int::MAX);
			}
		}
	}

	let room_mods: Vec<slipstream::OwnedServerName> = users
		.iter()
		.filter_map(|(user_id, level)| {
			let remote_powered = level > &power_levels.users_default
				&& !self.services.globals.user_is_local(user_id);
			let creator = if room_version.explicitly_privilege_room_creators {
				create_event.sender() == user_id
					|| create_event_content
						.additional_creators
						.as_ref()
						.is_some_and(|c| c.contains(user_id))
			} else {
				false
			};

			if remote_powered || creator {
				debug!(%remote_powered, %creator, "User {user_id} can backfill in room {room_id}");
				Some(user_id.server_name())
			} else {
				debug!(%remote_powered, %creator, "User {user_id} cannot backfill in room {room_id}");
				None
			}
		})
		.collect();

	// Iterative backfill loop: after each successful /backfill response, re-scan
	// for new backward extremities created by the newly inserted events'
	// prev_events. This matches Synapse's behavior where backfilled events create
	// new backward extremities that are discovered on subsequent pagination calls.
	let scan_limit: usize = usize::try_from(scan_limit_u32).expect("u32 fits in usize");
	let mut saw_extra_timeline_pdu = false;
	let mut verify_after_promotion = false;
	let mut budget = 5_u32;
	// `backfill_gap_repeat_cache` below (keyed on this same fingerprint) is
	// meant to short-circuit a repeat of the identical unresolved gap, but was
	// observed in production logs not doing so: the same gap/fingerprint
	// repeated 5 times within one call (budget 4->0), each round asking the
	// same server and getting back the same response that didn't resolve it,
	// before finally falling through to "budget exhausted". The cache's TTL
	// (15s) is far longer than that ~3s loop, so expiry isn't why, and the
	// actual reason wasn't tracked down. Track the fingerprint locally as
	// well so this call can short-circuit on its own re-entering with the
	// same unresolved fingerprint, independent of whatever the cache's issue
	// turns out to be.
	let mut last_repeat_fingerprint: Option<u64> = None;

	loop {
		// Phase 1: Collect scanned PDUs into an event map. With `impl DagNode
		// for Pdu`, rezzy operates directly on PduEvent — no LeanEvent conversion.
		let mut event_map: HashMap<OwnedEventId, PduEvent> = HashMap::new();
		// Where each scanned event sits, so a gap's nearest older held events
		// can be found for the /get_missing_events fallback.
		let mut token_by_id: HashMap<OwnedEventId, TopoToken> = HashMap::new();
		let mut scanned = 0_usize;
		let t_scan = Instant::now();
		let mut pdus = self
			.topo_pdus_rev(room_id, Some(from))
			.take(scan_limit.saturating_add(1))
			.boxed();
		while let Some(Ok((topo_token, pdu))) = pdus.next().await {
			if scanned == scan_limit {
				saw_extra_timeline_pdu = true;
				break;
			}
			scanned = scanned.saturating_add(1);
			debug!(
				?topo_token,
				event_id = %pdu.event_id,
				prev_events = ?pdu.prev_events,
				"backfill: scanned timeline PDU"
			);
			token_by_id.insert(pdu.event_id.clone(), topo_token);
			event_map.insert(pdu.event_id.clone(), pdu);
		}

		let scan_ms = t_scan.elapsed().as_secs_f64() * 1000.0;
		let t_known = Instant::now();

		// Phase 2: Pre-collect which prev_event IDs exist in the DB so the
		// rezzy `exists` predicate is synchronous.
		let mut all_prev_ids: Vec<OwnedEventId> = Vec::new();
		for pdu in event_map.values() {
			for prev_id in &pdu.prev_events {
				if !event_map.contains_key(prev_id) {
					all_prev_ids.push(prev_id.clone());
				}
			}
		}
		let mut known_ids: HashSet<OwnedEventId> = HashSet::with_capacity(all_prev_ids.len());
		for prev_id in &all_prev_ids {
			// Outliers exist in mtxdb, but they are still gaps in the
			// timeline because `/messages` scans the non-outlier topo index. If
			// we treat an outlier parent as "known" here, pagination can advance
			// past its depth and only upgrade it later during a deeper backfill,
			// permanently stranding that event behind the cursor.
			if self.non_outlier_pdu_exists(prev_id).await {
				known_ids.insert(prev_id.clone());
			}
		}

		let known_ms = t_known.elapsed().as_secs_f64() * 1000.0;
		let t_gaps = Instant::now();

		// Phase 3: Call rezzy for correct backward extremity detection.
		let mut gaps = rezzy::find_backward_extremities(&event_map, |id| known_ids.contains(id));

		let gaps_ms = t_gaps.elapsed().as_secs_f64() * 1000.0;
		info!(
			target: "backfill_debug",
			%room_id,
			scanned,
			parent_lookups = all_prev_ids.len(),
			scan_ms,
			known_parent_checks_ms = known_ms,
			gap_detect_ms = gaps_ms,
			"backfill phase timing"
		);

		// Leave out gaps that already failed both /backfill and the
		// /get_missing_events fallback, so they stop costing budget and the
		// gaps behind them are reached.
		let total_gaps = gaps.len();
		gaps.retain(|gap| {
			!self
				.backfill_failed_gaps
				.contains_key(&(room_id.to_owned(), gap.event_id.clone()))
		});
		if gaps.is_empty() && total_gaps > 0 {
			// Not gap-free: every remaining gap is a known failure, so do not
			// record this window as verified.
			info!(
				"backfill: {total_gaps} gaps in {room_id} all failed recently; not retrying \
				 them (scanned {scanned} events from {from})"
			);
			return Ok(());
		}

		if gaps.is_empty() {
			info!("backfill: no gaps in {room_id} (scanned {scanned} events from {from})");
			if !saw_extra_timeline_pdu {
				let promoted = self.promote_room_state_outliers(room_id).await?;
				if promoted > 0 {
					info!("backfill: promoted {promoted} state outliers at timeline boundary");
					verify_after_promotion = true;
					continue;
				}
			}
			if verify_after_promotion {
				// A promotion can expose a previously hidden ancestor chain. Require one
				// additional gap-free pass before caching the window as stable.
				verify_after_promotion = false;
				continue;
			}

			if current_state_fingerprint != 0 {
				self.backfill_gap_free_cache
					.insert(room_id.to_owned(), (current_state_fingerprint, from, scan_limit));
			}
			return Ok(());
		}

		// Build the /backfill request from the missing parents, as Synapse and
		// Dendrite do: the remote returns each event named in `v` and its
		// ancestors, so the missing parent is exactly where history resumes.
		// Naming the child instead only works if the remote knows the child (an
		// event only we hold, such as a local message or join, makes the remote
		// return nothing for that gap) and always returns an event we already have.
		// `gaps` iterates a HashMap-backed event_map, so its order is not
		// stable across runs; sort so the request (and any resulting
		// insertion order) is reproducible for debugging and testing.
		let mut unique_missing: Vec<&EventId> = gaps
			.iter()
			.flat_map(|gap| gap.missing_prev_events.iter().map(AsRef::as_ref))
			.collect();
		unique_missing.sort_unstable_by(|a, b| a.as_str().cmp(b.as_str()));
		unique_missing.dedup();
		let backwards_extremities: Vec<OwnedEventId> =
			unique_missing.iter().map(|id| (*id).to_owned()).collect();

		let mut repeat_hasher = DefaultHasher::new();
		room_id.as_str().hash(&mut repeat_hasher);
		from.to_string().hash(&mut repeat_hasher);
		scan_limit_u32.hash(&mut repeat_hasher);
		for extremity in &backwards_extremities {
			extremity.as_str().hash(&mut repeat_hasher);
		}
		for missing in &unique_missing {
			missing.as_str().hash(&mut repeat_hasher);
		}
		let repeat_fingerprint = repeat_hasher.finish();

		if last_repeat_fingerprint == Some(repeat_fingerprint)
			|| self
				.backfill_gap_repeat_cache
				.get(&(room_id.to_owned(), repeat_fingerprint))
				.is_some()
		{
			debug!(
				%room_id, %from, %scan_limit_u32, %repeat_fingerprint,
				"backfill: suppressing repeated unresolved gap window"
			);
			return Ok(());
		}
		self.backfill_gap_repeat_cache
			.insert((room_id.to_owned(), repeat_fingerprint), ());
		last_repeat_fingerprint = Some(repeat_fingerprint);

		if budget == 0 {
			info!(
				"backfill: budget exhausted for {room_id} with {} gaps ({} unique missing \
				 parents)",
				gaps.len(),
				unique_missing.len()
			);
			return Ok(());
		}
		budget = budget.saturating_sub(1);

		for gap in &gaps {
			info!(
				"backfill: gap at {} (missing: {:?}) in {room_id}",
				gap.event_id, gap.missing_prev_events
			);
		}
		info!(
			"backfill: {room_id} has {} gaps ({} unique missing parents, scanned {scanned}, \
			 budget {budget})",
			gaps.len(),
			unique_missing.len()
		);

		let mut servers = self
			.get_backfill_servers(room_id, room_mods.iter().map(AsRef::as_ref))
			.await
			.boxed();
		let mut federated_room = false;
		let mut got_events = false;

		while let Some(ref backfill_server) = servers.next().await {
			if !self.services.globals.server_is_ours(backfill_server) {
				federated_room = true;
			}
			info!(
				"Asking {backfill_server} for backfill in {room_id} (extremities: \
				 {backwards_extremities:?})"
			);
			match self
				.services
				.sending
				.send_federation_request(
					backfill_server,
					federation::backfill::get_backfill::v1::Request {
						room_id: room_id.to_owned(),
						v: backwards_extremities.clone(),
						limit: UInt::from(scan_limit_u32),
					},
				)
				.await
			{
				| Ok(response) => {
					let pdus = response.pdus;
					info!(
						"backfill: {backfill_server} returned {} events for {room_id}",
						pdus.len()
					);
					if pdus.is_empty() {
						continue;
					}

					self.insert_backfilled_batch(room_id, backfill_server, pdus)
						.await?;
					got_events = true;
					break; // Got events from this server, re-scan for new gaps
				},
				| Err(ref e) => {
					// If the server explicitly forbids us, drop it from candidates
					if matches!(e, Error::Federation(_, _))
						&& e.to_string().contains("not allowed")
					{
						info!("{backfill_server} forbade backfill for {room_id}, skipping");
						continue;
					}
					warn!("{backfill_server} failed to provide backfill for room {room_id}: {e}");
				},
			}
		}

		// /backfill walks back through the gap's missing parent, so a parent the
		// remote will not serve (or a walk cut off by the limit) leaves the gap
		// open. Ask /get_missing_events for those gaps, bounded by the nearest
		// events we hold below each one, then remember what still cannot be
		// filled so it stops costing budget.
		let mut attempted_fallback = false;
		let mut fallback_filled = false;
		let mut fallback_gaps = 0_usize;
		for gap in &gaps {
			let mut resolved = false;
			for missing in &gap.missing_prev_events {
				if self.non_outlier_pdu_exists(missing).await {
					resolved = true;
					break;
				}
			}
			if resolved {
				continue;
			}
			if fallback_gaps >= MAX_FALLBACK_GAPS_PER_ROUND {
				// Left for the next round; not a failure.
				continue;
			}
			fallback_gaps = fallback_gaps.saturating_add(1);
			attempted_fallback = true;
			info!(
				"backfill: trying /get_missing_events for gap at {} (missing: {:?}) in {room_id}",
				gap.event_id, gap.missing_prev_events
			);

			let earliest = match token_by_id.get(&gap.event_id) {
				| Some(anchor) =>
					self.nearest_older_events(room_id, *anchor, &gap.event_id)
						.await,
				| None => Vec::new(),
			};
			if self
				.fill_gap_with_missing_events(room_id, &gap.event_id, earliest, &room_mods)
				.await?
			{
				fallback_filled = true;
			}

			let mut filled = false;
			for missing in &gap.missing_prev_events {
				if self.non_outlier_pdu_exists(missing).await {
					filled = true;
					break;
				}
			}
			if !filled {
				info!(
					"backfill: gap at {} in {room_id} could not be filled by /backfill or \
					 /get_missing_events; not retrying it for a while",
					gap.event_id
				);
				self.backfill_failed_gaps
					.insert((room_id.to_owned(), gap.event_id.clone()), ());
			}
		}

		if !got_events && !fallback_filled {
			if federated_room {
				warn!("No servers could backfill, but backfill was needed in room {room_id}");
			}
			// Without the fallback having run there is nothing new to scan for.
			// With it, the failures just recorded drop out of the next scan, so
			// the gaps behind them still get their turn.
			if !attempted_fallback {
				return Ok(());
			}
		}
		// Loop back to re-scan for new gaps created by backfilled events
	}
}

/// Newest events we hold strictly below `anchor`, used as the stop markers
/// (`earliest_events`) of a `/get_missing_events` request for a gap at
/// `anchor`. The remote does not expand past them, so the answer stays between
/// the gap and what we already have.
#[implement(super::Service)]
async fn nearest_older_events(
	&self,
	room_id: &RoomId,
	anchor: TopoToken,
	anchor_id: &EventId,
) -> Vec<OwnedEventId> {
	let mut found = Vec::new();
	let mut stream = self.topo_pdus_rev(room_id, Some(anchor)).boxed();
	while let Some(Ok((_, pdu))) = stream.next().await {
		if pdu.event_id.as_str() == anchor_id.as_str() {
			continue;
		}
		found.push(pdu.event_id.clone());
		if found.len() >= MISSING_EVENTS_EARLIEST_MARKERS {
			break;
		}
	}
	found
}

/// Fills the gap below `extremity` with `/get_missing_events`, for when
/// `/backfill` cannot reach its missing parent. Returns whether a server
/// answered with events, which are inserted as backfilled history.
#[implement(super::Service)]
async fn fill_gap_with_missing_events(
	&self,
	room_id: &RoomId,
	extremity: &EventId,
	earliest_events: Vec<OwnedEventId>,
	room_mods: &[slipstream::OwnedServerName],
) -> Result<bool> {
	let mut servers = self
		.get_backfill_servers(room_id, room_mods.iter().map(AsRef::as_ref))
		.await
		.boxed();
	while let Some(ref server) = servers.next().await {
		info!(
			"Asking {server} for /get_missing_events below {extremity} in {room_id} (earliest: \
			 {})",
			earliest_events.len()
		);
		let request = federation::event::get_missing_events::v1::Request {
			room_id: room_id.to_owned(),
			earliest_events: earliest_events.clone(),
			latest_events: vec![extremity.to_owned()],
			limit: UInt::from(MISSING_EVENTS_LIMIT),
			min_depth: UInt::from(0_u32),
		};
		match self
			.services
			.sending
			.send_federation_request(server, request)
			.await
		{
			| Ok(response) => {
				if response.events.is_empty() {
					info!(
						"backfill: {server} returned no events below {extremity} for {room_id}"
					);
					continue;
				}
				info!(
					"backfill: {server} returned {} events below {extremity} for {room_id}",
					response.events.len()
				);
				self.insert_backfilled_batch(room_id, server, response.events)
					.await?;
				return Ok(true);
			},
			| Err(e) => {
				warn!("{server} failed /get_missing_events below {extremity} in {room_id}: {e}");
			},
		}
	}

	Ok(false)
}

/// Inserts a batch of PDUs received from `server` as backfilled history.
#[implement(super::Service)]
async fn insert_backfilled_batch(
	&self,
	room_id: &RoomId,
	server: &ServerName,
	pdus: Vec<RawJsonValue>,
) -> Result<()> {
	// Sort the batch by actual DAG topology before assigning Backfilled
	// positions. `backfill_pdu` hands out each event's
	// `PduCount::Backfilled` slot from a bare `next_count()` call in
	// whatever order it's given the batch, so the order we hand it *is*
	// the timeline order. The wire order the spec asks servers to send
	// (newest-first) is not guaranteed to be a total order -- same-depth
	// siblings can legally arrive in either relative order, and a remote
	// server's tiebreak need not match ours. Left untreated, that drift
	// becomes a permanent wrong position for one event, which then falls
	// outside a `/messages` page boundary and looks like a dropped event.
	let pdus = topo_sort_backfill_batch(pdus);

	// Reserve stream positions in newest-first order, then process
	// oldest-first so each event's predecessors from this batch are
	// already available during auth and state resolution. The assigned
	// positions preserve the existing newest-first timeline ordering.
	let batch_size = u64::try_from(pdus.len())?;
	let mut count = self.services.globals.next_count_batch(batch_size)?;
	let mut counts = Vec::with_capacity(pdus.len());
	for _ in &pdus {
		count = count
			.checked_add(1)
			.ok_or_else(|| err!(Arithmetic("Counter overflow")))?;
		counts.push(count);
	}

	for (pdu, count) in pdus.into_iter().zip(counts).rev() {
		if let Err(e) = self.backfill_pdu(server, pdu, Some(count)).boxed().await {
			warn!("Failed to add backfilled pdu in room {room_id}: {e}");
		}
	}

	Ok(())
}

/// Gaps (and their missing parents) sent in one forward-gap `/backfill`.
const FORWARD_GAPS_PER_REQUEST: usize = 25;

/// Most `/backfill` requests one forward `/messages` call makes, so a room with
/// thousands of holes cannot turn a single page into an unbounded burst.
const MAX_FORWARD_GAP_REQUESTS: usize = 40;

/// Most stored events a forward request scans for gaps.
const FORWARD_GAP_SCAN_LIMIT: usize = 2_000;

/// Return bounded, ordered batches of missing-parent IDs plus their source gap
/// ranges. The ranges let the caller record which gaps failed after each
/// federation request without copying the gap records.
fn forward_gap_batches<Id>(
	gaps: &[rezzy::state::at::BackwardExtremity<Id>],
) -> Vec<(usize, usize, Vec<Id>)>
where
	Id: Clone + Ord,
{
	let mut batches = Vec::new();
	for (batch_index, chunk) in gaps
		.chunks(FORWARD_GAPS_PER_REQUEST)
		.take(MAX_FORWARD_GAP_REQUESTS)
		.enumerate()
	{
		let start = batch_index
			.checked_mul(FORWARD_GAPS_PER_REQUEST)
			.expect("forward gap batch index is bounded");
		let end = start
			.checked_add(chunk.len())
			.expect("forward gap batch end is bounded");
		let mut parents: Vec<Id> = chunk
			.iter()
			.flat_map(|gap| gap.missing_prev_events.iter().cloned())
			.collect();
		parents.sort_unstable();
		parents.dedup();
		batches.push((start, end, parents));
	}
	batches
}

/// Fills the backward extremities that lie ahead of a forward cursor.
///
/// Forward pagination only walks stored events, so a hole ahead of the cursor
/// would otherwise stay open for ever. Gaps are taken oldest first, each is
/// asked about by its missing parent (as the backward path does), and one that
/// is still open afterwards is remembered in `backfill_failed_gaps`, so a
/// wedged gap neither repeats on every request nor keeps newer gaps from being
/// tried. Work per call is bounded by [`FORWARD_GAP_SCAN_LIMIT`] events and
/// [`MAX_FORWARD_GAP_REQUESTS`] requests.
#[implement(super::Service)]
pub async fn backfill_forward_gaps(&self, room_id: &RoomId, from: TopoToken) -> Result<()> {
	let has_remote_servers = self
		.services
		.state_cache
		.room_servers(room_id)
		.ready_any(|server| !self.services.globals.server_is_ours(&server))
		.await || self
		.services
		.state_partial
		.partial_server(room_id)
		.await
		.is_ok_and(|s| s.is_some());
	if !has_remote_servers {
		return Ok(());
	}

	// One scan-and-fetch at a time per room, as in the backward path.
	let _backfill_lock = self.mutex_backfill.lock(room_id).await;

	let mut event_map: HashMap<OwnedEventId, PduEvent> = HashMap::new();
	let mut pdus = self
		.topo_pdus(room_id, Some(from))
		.take(FORWARD_GAP_SCAN_LIMIT)
		.boxed();
	while let Some(Ok((_, pdu))) = pdus.next().await {
		event_map.insert(pdu.event_id.clone(), pdu);
	}
	drop(pdus);

	let mut known_ids: HashSet<OwnedEventId> = HashSet::new();
	for pdu in event_map.values() {
		for prev_id in &pdu.prev_events {
			if !event_map.contains_key(prev_id)
				&& !known_ids.contains(prev_id)
				&& self.non_outlier_pdu_exists(prev_id).await
			{
				known_ids.insert(prev_id.clone());
			}
		}
	}

	let mut gaps = rezzy::find_backward_extremities(&event_map, |id| known_ids.contains(id));
	gaps.retain(|gap| {
		!self
			.backfill_failed_gaps
			.contains_key(&(room_id.to_owned(), gap.event_id.clone()))
	});
	if gaps.is_empty() {
		return Ok(());
	}
	gaps.sort_by(|a, b| {
		let depth = |id: &OwnedEventId| event_map.get(id).map(Event::depth);
		depth(&a.event_id)
			.cmp(&depth(&b.event_id))
			.then_with(|| a.event_id.cmp(&b.event_id))
	});
	info!(
		"backfill: {} open forward gaps in {room_id} (scanned {} events from {from})",
		gaps.len(),
		event_map.len()
	);

	let servers: Vec<slipstream::OwnedServerName> = self
		.get_backfill_servers(room_id, std::iter::empty())
		.await
		.boxed()
		.collect()
		.await;

	for (start, end, parents) in forward_gap_batches(&gaps) {
		let chunk = &gaps[start..end];
		for server in &servers {
			let request = federation::backfill::get_backfill::v1::Request {
				room_id: room_id.to_owned(),
				v: parents.clone(),
				limit: UInt::from(100_u32),
			};
			match self
				.services
				.sending
				.send_federation_request(server, request)
				.await
			{
				| Ok(response) if !response.pdus.is_empty() => {
					self.insert_backfilled_batch(room_id, server, response.pdus)
						.await?;
					break;
				},
				| Ok(_) => {},
				| Err(e) => {
					warn!("{server} failed forward /backfill for {room_id}: {e}");
				},
			}
		}

		// A gap whose parent is still missing is not retried for a while.
		for gap in chunk {
			for missing in &gap.missing_prev_events {
				if !self.non_outlier_pdu_exists(missing).await {
					self.backfill_failed_gaps
						.insert((room_id.to_owned(), gap.event_id.clone()), ());
					break;
				}
			}
		}
	}

	Ok(())
}

#[cfg(test)]
mod forward_gap_tests {
	use super::*;

	fn gap(event_id: &str, missing: &[&str]) -> rezzy::state::at::BackwardExtremity<String> {
		rezzy::state::at::BackwardExtremity {
			event_id: event_id.to_owned(),
			missing_prev_events: missing.iter().map(|id| (*id).to_owned()).collect(),
		}
	}

	#[test]
	fn forward_gap_batches_deduplicate_and_sort_parents_without_reordering_gaps() {
		let gaps = vec![
			gap("gap-a", &["parent-z", "parent-a", "parent-a"]),
			gap("gap-b", &["parent-z"]),
		];

		assert_eq!(forward_gap_batches(&gaps), vec![(0, 2, vec![
			"parent-a".to_owned(),
			"parent-z".to_owned()
		])]);
	}

	#[test]
	fn forward_gap_batches_bound_requests_and_keep_oldest_gaps_first() {
		let gaps: Vec<_> = (0..=(FORWARD_GAPS_PER_REQUEST * MAX_FORWARD_GAP_REQUESTS))
			.map(|i| {
				let event_id = format!("gap-{i:04}");
				let parent_id = format!("parent-{i:04}");
				gap(&event_id, &[&parent_id])
			})
			.collect();
		let batches = forward_gap_batches(&gaps);

		assert_eq!(batches.len(), MAX_FORWARD_GAP_REQUESTS);
		assert_eq!(batches.first().map(|batch| (batch.0, batch.1)), Some((0, 25)));
		assert_eq!(batches.last().map(|batch| (batch.0, batch.1)), Some((975, 1_000)));
		assert_eq!(batches.iter().map(|batch| batch.2.len()).sum::<usize>(), 1_000);
	}
}

#[implement(super::Service)]
async fn promote_room_state_outliers(&self, room_id: &RoomId) -> Result<usize> {
	let state_pdus = self
		.services
		.state_accessor
		.room_state_full_pdus(room_id)
		.filter_map(|result| async move { result.ok() })
		.collect::<Vec<_>>()
		.await;

	let state_event_ids: Vec<OwnedEventId> = state_pdus
		.iter()
		.map(|pdu| pdu.event_id().to_owned())
		.collect();
	let state_metadata = self.db.get_event_metadata_batch(&state_event_ids).await;

	let mut outlier_state_event_ids = Vec::new();
	for (pdu, metadata) in state_pdus.into_iter().zip(state_metadata) {
		let event_id = pdu.event_id().to_owned();
		let is_outlier = match metadata {
			| Ok(meta) => meta.is_outlier,
			| Err(_) => {
				// No batch metadata to inspect here (the batch lookup itself
				// failed) -- fall back to the same live check-and-clear as
				// the branch below, so this path neither force-promotes an
				// event whose own auth chain never finished resolving nor
				// queues a still (permanently) rejected event without
				// clearing its marker.
				if !self
					.services
					.pdu_metadata
					.take_retry_if_rejection_retryable_for_promotion(&event_id)?
				{
					continue;
				}
				if self.non_outlier_pdu_exists(&event_id).await {
					continue;
				}
				outlier_state_event_ids.push(event_id);
				continue;
			},
		};

		// Outlier-ness comes from `EventMetadata`; rejection now lives in the
		// authoritative mtxdb verdict collection. Retryable rejections are
		// recovery markers, not permanent evidence that the event is invalid.
		// Route the decision through
		// `take_retry_if_rejection_retryable_for_promotion`, which does a
		// *fresh* read of the current rejection reason and -- unless it's
		// `MissingAuthEvent` (this event's own auth chain never finished
		// resolving, so there is no validated verdict to trust;
		// `promote_outlier` skips all auth checks and force-promoting it
		// would be an auth bypass, not a legitimate retry -- see
		// `is_event_pending_auth_resolution`'s doc comment) -- atomically
		// clears the marker before we queue the event.
		//
		// The atomicity here matters: `promote_outlier_batch` re-checks
		// `is_event_rejected` under its insert lock before writing, so
		// queueing an event whose *current* marker was never actually cleared
		// makes that recheck silently skip the write while
		// `promote_outliers_sorted`'s caller still counts it as promoted --
		// leaving the event permanently invisible despite looking
		// successfully promoted.
		if !is_outlier {
			continue;
		}
		// A single fresh read (via
		// `take_retry_if_rejection_retryable_for_promotion`) decides both
		// whether the event is safe to promote *and* clears any retryable
		// marker, atomically. Calling it unconditionally avoids the TOCTOU
		// where a retryable rejection is recorded *after*
		// `is_event_rejected` returned false here but before
		// `promote_outlier_batch` re-checks it under its insert lock -- in
		// that window the old two-read branch would queue the event without
		// clearing the marker, so promotion would silently skip it.
		if self
			.services
			.pdu_metadata
			.take_retry_if_rejection_retryable_for_promotion(&event_id)?
		{
			outlier_state_event_ids.push(event_id);
		}
	}

	if outlier_state_event_ids.is_empty() {
		return Ok(0);
	}

	self.promote_outliers_sorted(room_id, &outlier_state_event_ids)
		.await
}

/// Reorder a raw `/backfill` response batch into strict newest-first DAG
/// order before insertion. See the call site comment in
/// `backfill_if_required` for why the wire order can't be trusted directly.
///
/// This deliberately does *not* use `rezzy::resolve::sorting::lean_kahn_sort`
/// (the tool `promote_outliers_sorted` uses for the auth chain): that sort
/// builds its graph from `auth_events` and tie-breaks by sender power level,
/// which is correct for ordering create/power_levels/membership during a
/// `/send_join` promotion, but wrong here -- ordinary timeline messages in
/// the same room mostly share the same three `auth_events` (create, power
/// levels, sender's join), so it produces near-empty graph edges between
/// them and falls back to ranking messages by their *sender's power level*
/// instead of DAG order. That's a worse bug than the wire-order race it
/// would be replacing.
///
/// Instead this sorts by `depth` directly, matching what Synapse's
/// `_process_pulled_events` does (`sorted(new_events, key=lambda x: x.depth)`)
/// for the exact same reason stated in its own comment: wire order isn't
/// trustworthy, but `depth` is a reliable enough total order for a single
/// fetched batch, and same-depth ties are broken by insertion order same as
/// Synapse's `stream_ordering` tiebreak -- there's no secondary signal in
/// this batch that would resolve concurrent siblings any more "correctly"
/// than that.
///
/// Events that fail to parse (missing/invalid `event_id`, malformed
/// content, etc.) are dropped from the batch and logged rather than
/// aborting the whole reorder -- `backfill_pdu` already tolerates and
/// skips individual bad events without failing the batch, so this matches
/// existing behavior.
fn topo_sort_backfill_batch(pdus: Vec<RawJsonValue>) -> Vec<RawJsonValue> {
	let mut keyed: Vec<(u64, RawJsonValue)> = Vec::with_capacity(pdus.len());

	for pdu in pdus {
		// Deliberately not `parse_incoming_pdu` here: this pass only ever reads
		// `depth` out of the raw JSON, but that call also resolves `room_id` --
		// which, for a v12 non-create event with no inline `room_id`, falls back
		// to sequentially awaiting up to 10 auth-event DB lookups
		// (`MAX_AUTH_EVENTS_ROOM_ID_FALLBACK` in parse_incoming_pdu.rs). Paying
		// that for every event in a batch, on top of `backfill_pdu` doing the
		// exact same full parse again a moment later for the real insertion,
		// turns a 500-event v12 backfill response into thousands of sequential
		// lookups just to sort it. `backfill_pdu` remains the sole place actual
		// validation and malformed-event dropping happens for this batch -- a
		// syntactically-broken event here just can't contribute a depth, so it
		// sorts as depth 0 and gets caught (and logged) by backfill_pdu's own
		// parse when it's inserted.
		let depth = slipstream::codec::from_str::<CanonicalJsonObject>(pdu.get())
			.ok()
			.and_then(|value| value.get("depth").and_then(CanonicalJsonValue::as_u64))
			.unwrap_or_default();

		keyed.push((depth, pdu));
	}

	// Newest-first (descending depth): `backfill_pdu` hands out
	// increasingly-negative `PduCount::Backfilled` slots in call order, so
	// the oldest event must be *inserted last* to receive the
	// most-negative (furthest-in-past) slot. `sort_by` is stable, so
	// same-depth ties keep their relative wire order -- matching Synapse's
	// `sorted(new_events, key=lambda x: x.depth)`, which relies on the same
	// stability for its own ties. No secondary key: a hash-based (event_id)
	// tiebreak would be more deterministic across repeated runs, but it has
	// no causal meaning either, and it would throw away whatever ordering
	// signal the remote server's wire order actually carries -- which is at
	// least as likely to reflect real send order as a hash comparison is.
	keyed.sort_by(|(depth_a, _), (depth_b, _)| depth_b.cmp(depth_a));

	keyed.into_iter().map(|(_, pdu)| pdu).collect()
}

#[implement(super::Service)]
pub async fn get_remote_pdu(&self, room_id: &RoomId, event_id: &EventId) -> Result<PduEvent> {
	let budget =
		Arc::new(RemoteHistoryBudget::new(MAX_REMOTE_HISTORY_DEPTH, event_id.to_owned()));
	self.get_remote_pdu_limited(room_id, event_id, &budget)
		.await
}

/// Same as [`Self::get_remote_pdu`], but threading a shared per-request
/// budget through to the predecessor-chain materialization that follows a
/// successful fetch. Called directly (recursively, via
/// [`Self::materialize_remote_history_limited`]) whenever a predecessor
/// turns out to be unknown even as an outlier and has to be fetched from
/// federation in turn -- handing each sibling branch a fresh budget would
/// let remote-history fanout multiply the total work for one request.
#[implement(super::Service)]
async fn get_remote_pdu_limited(
	&self,
	room_id: &RoomId,
	event_id: &EventId,
	budget: &Arc<RemoteHistoryBudget>,
) -> Result<PduEvent> {
	let _mutex = self.mutex_fetch.lock(event_id).await;

	let local = self.get_pdu(event_id);
	if let Ok(pdu) = &local {
		// The lookup is not room-scoped. Bail before promotion, which would insert
		// another room's outlier into this room's timeline.
		if pdu.room_id_or_hash().as_deref() != Some(room_id) {
			return Err!(Request(NotFound("Event {event_id} not found in {room_id}.")));
		}

		// `get_pdu` also finds outliers, e.g. one a resync stored first. Those have
		// no timeline position yet, so give them the same treatment as a freshly
		// fetched event; promotion itself leaves rejected outliers alone.
		if self.get_pdu_id(event_id).await.is_err() {
			if let Err(e) = self
				.materialize_remote_history_limited(
					&pdu.sender().server_name(),
					room_id,
					event_id,
					budget,
				)
				.await
			{
				warn!("Failed to promote outlier {event_id} in {room_id}: {e}");
				return Err(e);
			}
		}
		// We already have this PDU, no need to fetch it
		debug!("We already have {event_id} in {room_id}, no need to backfill.");
		return local;
	}
	debug!("Preparing to fetch event {event_id} in room {room_id} from remote servers.");
	// Similar to backfill_if_required, but only for a single PDU
	// Fetch a list of servers to try
	let has_remote_servers = self
		.services
		.state_cache
		.room_servers(room_id)
		.ready_any(|server| !self.services.globals.server_is_ours(&server))
		.await || self
		.services
		.state_partial
		.partial_server(room_id)
		.await
		.is_ok_and(|s| s.is_some());

	if !has_remote_servers
		&& !self
			.services
			.state_accessor
			.is_world_readable(room_id)
			.await
	{
		// No remote servers in the room, there is no one that can backfill
		return Err!(Request(NotFound(
			"No one can backfill this PDU, no remote servers in room."
		)));
	}

	let power_levels: RoomPowerLevelsEventContent = self
		.services
		.state_accessor
		.room_state_get_content(room_id, &StateEventType::RoomPowerLevels, "")
		.await
		.unwrap_or_default();

	let room_mods: Vec<slipstream::OwnedServerName> = power_levels
		.users
		.iter()
		.filter_map(|(user_id, level)| {
			if level > &power_levels.users_default
				&& !self.services.globals.user_is_local(user_id)
			{
				Some(user_id.server_name())
			} else {
				None
			}
		})
		.collect();

	let room_version_id = self.services.state.get_room_version(room_id).await?;
	let mut servers = self
		.get_backfill_servers(room_id, room_mods.iter().map(AsRef::as_ref))
		.await
		.boxed();

	while let Some(ref backfill_server) = servers.next().await {
		info!("Asking {backfill_server} for event {}", event_id);
		let value = self
			.services
			.sending
			.send_federation_request(backfill_server, federation::event::get_event::v1::Request {
				event_id: event_id.to_owned(),
				include_unredacted_content: Some(false),
			})
			.await
			.and_then(|response| {
				let raw_pdu = response.pdus.first().ok_or_else(|| {
					err!(BadServerResponse("Empty pdus from {backfill_server}"))
				})?;
				slipstream::codec::from_str::<CanonicalJsonObject>(raw_pdu.get()).map_err(|e| {
					err!(BadServerResponse(debug_warn!(
						"Error parsing incoming event {e:?} from {backfill_server}"
					)))
				})
			});
		let pdu = match value {
			| Ok(value) => match self
				.services
				.event_handler
				// `/event`, `/context` and `/timestamp_to_event` fetch arbitrary
				// historical events. Ingest them as outliers first, then
				// materialize their predecessor chain into the backfilled
				// timeline so they keep their historical position instead of
				// becoming new forward timeline/extremity events.
				.handle_incoming_pdu(
					backfill_server,
					room_id,
					event_id,
					value,
					false,
					&room_version_id,
				)
				.boxed()
				.await
			{
				| Ok(_) => {
					self.materialize_remote_history_limited(
						backfill_server,
						room_id,
						event_id,
						budget,
					)
					.await?;
					debug!("Successfully backfilled {event_id} from {backfill_server}");
					Some(self.get_pdu(event_id))
				},
				| Err(e) => {
					warn!(
						"{backfill_server} provided an invalid PDU or failed state resolution \
						 for {event_id}: {e}"
					);

					if e.to_string().contains("Server was denied by room ACL") {
						return Err(e);
					}

					None
				},
			},
			| Err(e) => {
				warn!("{backfill_server} failed to provide backfill for room {room_id}: {e}");
				None
			},
		};
		if let Some(pdu) = pdu {
			debug!("Fetched {event_id} from {backfill_server}");
			return pdu;
		}
	}

	Err!("No servers could be used to fetch {} in {}.", room_id, event_id)
}

#[implement(super::Service)]
async fn materialize_remote_history_limited(
	&self,
	origin: &ServerName,
	room_id: &RoomId,
	event_id: &EventId,
	budget: &Arc<RemoteHistoryBudget>,
) -> Result<()> {
	if self.get_pdu_id(event_id).await.is_ok() {
		return Ok(());
	}

	let pdu = self.get_pdu(event_id)?;
	// `prev_events` may name an event of another room. Skip it without failing, so
	// that it cannot hold back the event that cites it either.
	if pdu.room_id_or_hash().as_deref() != Some(room_id) {
		return Ok(());
	}

	for prev_id in pdu.prev_events() {
		if self.get_pdu_id(prev_id).await.is_ok() {
			continue;
		}

		if !budget.try_visit(prev_id).await {
			continue;
		}

		if self.get_pdu(prev_id).is_err() {
			let _ = Box::pin(self.get_remote_pdu_limited(room_id, prev_id, budget)).await;
		} else {
			// The event may well be allowed even if one before it is not.
			if let Err(e) = Box::pin(
				self.materialize_remote_history_limited(origin, room_id, prev_id, budget),
			)
			.await
			{
				debug!("Not adding {prev_id} to the history of {room_id}: {e}");
			}
		}
	}

	if self.get_pdu_id(event_id).await.is_err() {
		self.promote_fetched(origin, room_id, event_id).await?;
	}

	Ok(())
}

/// Validates and inserts a historical PDU, associates its resolved state, and
/// invalidates the room's reconciliation snapshot. Already-visible events are
/// skipped. `count` supplies a stream count to negate for the backfill
/// position; when omitted, a new global count is allocated.
///
/// # Errors
/// Propagates parsing, room-version, auth, state-association, count-allocation,
/// and integer-conversion errors. Missing auth context leaves the event as an
/// outlier and returns the validation error.
#[implement(super::Service)]
pub async fn backfill_pdu(
	&self,
	origin: &ServerName,
	pdu: RawJsonValue,
	count: Option<u64>,
) -> Result<()> {
	let (room_id, event_id, value) = self.services.event_handler.parse_incoming_pdu(&pdu).await?;

	// Lock so we cannot backfill the same pdu twice at the same time
	let mutex_lock = self
		.services
		.event_handler
		.mutex_federation
		.lock(&room_id)
		.await;

	// If the PDU already exists in the timeline, skip. A concurrent
	// federation /send may have raced with /backfill and inserted the
	// event with a Normal count. Keeping Normal is correct — it sorts
	// in the live timeline where the user expects it. Demoting to
	// Backfilled would inject the event into the wrong stream position.
	if self.non_outlier_pdu_exists(&event_id).await {
		info!(target: "backfill_debug", %event_id, "backfill_pdu: already in timeline (pre-lock check), skipping");
		return Ok(());
	}

	// An event which was not allowed anymore when it arrived does not become part of
	// the history by arriving again. See also `promote_outlier_batch`.
	self.refuse_soft_failed(&event_id)?;

	// Backfill events come from a trusted /backfill response. We still need
	// auth validation, but backfill can recover missing auth context via the
	// post-state recovery stage before giving up.
	let room_version_id = self.services.state.get_room_version(&room_id).await?;

	let (pdu_event, json_value) = match Box::pin(self.services.event_handler.handle_outlier_pdu(
		origin,
		None::<&PduEvent>,
		&event_id,
		&room_id,
		value.clone(),
		false,
		false,
		true,
		&room_version_id,
		crate::rooms::event_handler::AuthRecoveryStage::AfterStateIds,
	))
	.await
	{
		| Ok(result) => result,
		| Err(e @ Error::MissingAuthEvents(_)) => {
			// `handle_outlier_pdu` already persists the event as an outlier when
			// auth recovery cannot complete. Do not bypass validation by inserting
			// the raw PDU into the timeline.
			warn!(
				target: "backfill_debug",
				"handle_outlier_pdu could not fully validate backfill event {event_id}; leaving it as an outlier"
			);
			return Err(e);
		},
		| Err(e) => {
			warn!("handle_outlier_pdu rejected backfill event {event_id}: {e}");
			return Err(e);
		},
	};

	// Do not publish state-at-event until the signing bodies are durably pinned.
	// If evidence is unavailable, keep the validated PDU as an outlier and retry
	// this backfill operation later with its original server-assigned count.
	if let Err(error) = self
		.pin_signing_keys(&room_id, &event_id, &json_value)
		.await
	{
		if !crate::server_keys::is_deferral(&error) {
			return Err(error);
		}
		self.services
			.event_handler
			.defer_pin_backfill(&event_id, &room_id, origin, &json_value, &room_version_id, count)
			.await?;
		return Ok(());
	}

	// Compute the event's genuine state-at-event via real state resolution
	// BEFORE acquiring insert_lock. This can involve federation I/O
	// (/state_ids or single-hop /event fallback if local resolution can't
	// determine state-at-event) and must not run inside mutex_insert's
	// room-wide critical section -- otherwise one slow backfilled event
	// serializes every other concurrent insert into this room, live /send
	// included.
	if let Err(e) = self
		.associate_resolved_state(&room_id, &pdu_event, origin)
		.await
	{
		warn!(target: "backfill_debug", %event_id, "backfill_pdu: associate_resolved_state FAILED: {e}");
		return Err(e);
	}

	let shortroomid = self
		.services
		.short
		.get_or_create_shortroomid(&room_id)
		.await;

	// Serialize historical inserts with reconciliation scans. Backfilled
	// positions do not advance the live timeline watermark, so the ordinary
	// before/after position check cannot detect them. The federation lock is
	// released first so inbound /send is not held up behind a scan; the insert
	// lock and its post-lock recheck still guard against concurrent inserts.
	drop(mutex_lock);
	let reconciliation_lock = self.mutex_reconciliation.lock(&room_id).await;
	let insert_lock = self.mutex_insert.lock(&room_id).await;

	// Re-check after acquiring insert lock to prevent TOCTOU races
	// with concurrent /send transactions inserting the same event. If a
	// concurrent insert won this race, the state association written above
	// is harmless (redundant, not wrong -- state resolution is deterministic
	// and reads only from already-persisted ancestors) and we still skip the
	// actual timeline insert.
	if self.non_outlier_pdu_exists(&event_id).await {
		warn!(
			target: "backfill_debug",
			%event_id,
			"backfill_pdu: already in timeline (post-lock check) -- TOCTOU race caught, \
			 skipping redundant insert"
		);
		return Ok(());
	}
	// It may just have been sent, as the federation lock is not held anymore.
	self.refuse_soft_failed(&event_id)?;
	// An administrator may remove the validated outlier while state
	// association is running. Do not resurrect it from this in-flight backfill.
	match self.get_event_metadata(&event_id).await {
		| Ok(metadata) if metadata.is_outlier => (),
		| Ok(_) => return Ok(()),
		| Err(error) if error.is_not_found() => return Ok(()),
		| Err(error) => return Err(error),
	}

	// The pin above ran before this lock, so a queued release may have dropped
	// it since. Releases hold `mutex_insert`, so pins present here stay.
	if !self.services.server_keys.has_event_pins(&event_id)? {
		if let Err(error) = self
			.pin_signing_keys(&room_id, &event_id, &json_value)
			.await
		{
			if !crate::server_keys::is_deferral(&error) {
				return Err(error);
			}
			self.services
				.event_handler
				.defer_pin_backfill(
					&event_id,
					&room_id,
					origin,
					&json_value,
					&room_version_id,
					count,
				)
				.await?;
			return Ok(());
		}
	}

	let count: i64 = match count {
		| Some(count) => count.try_into()?,
		| None => self.services.globals.next_count()?.try_into()?,
	};
	let count = count
		.checked_neg()
		.expect("backfill counts are strictly positive before negation");

	let pdu_id: RawPduId = PduId {
		shortroomid,
		shorteventid: PduCount::Backfilled(count),
	}
	.into();

	info!(target: "backfill_debug", %event_id, count, "backfill_pdu: about to insert");

	// Insert pdu
	self.db
		.append_pdu(&pdu_id, &pdu_event, &json_value, pdu_id.pdu_count())
		.await?;
	self.invalidate_reconciliation(&room_id);
	drop(reconciliation_lock);

	info!(target: "backfill_debug", %event_id, count, "backfill_pdu: insert complete");

	drop(insert_lock);

	debug!("Prepended backfill pdu");
	Ok(())
}

#[implement(super::Service)]
fn refuse_soft_failed(&self, event_id: &EventId) -> Result {
	if self.services.pdu_metadata.is_event_soft_failed(event_id)? {
		return Err!(Request(InvalidParam("Event has been soft failed")));
	}

	Ok(())
}

/// Places an outlier which was fetched by itself in the history of its room, given
/// that the state before it allows it.
#[implement(super::Service)]
async fn promote_fetched(
	&self,
	origin: &ServerName,
	room_id: &RoomId,
	event_id: &EventId,
) -> Result<PromoteOutlierOutcome> {
	let metadata = &self.services.pdu_metadata;
	if metadata.is_event_rejected(event_id)? || metadata.is_event_soft_failed(event_id)? {
		return Ok(PromoteOutlierOutcome::Skipped);
	}

	let pdu = self.get_pdu_in_room(room_id, event_id)?;
	self.associate_resolved_state(room_id, &pdu, origin).await?;
	self.promote_outlier(room_id, event_id).await
}

/// Promote a validated outlier into the backfilled timeline.
/// This skips all auth checks — the caller is responsible for ensuring
/// the event is valid (e.g. it came from a send_join response). See
/// [`Self::promote_fetched`] for events of which that is not known.
#[implement(super::Service)]
pub async fn promote_outlier(
	&self,
	room_id: &RoomId,
	event_id: &EventId,
) -> Result<PromoteOutlierOutcome> {
	let mut batch = database::Batch::new();
	let outcome = self
		.promote_outlier_batch(&mut batch, room_id, event_id)
		.await?;
	if matches!(outcome, PromoteOutlierOutcome::Queued) {
		self.db_apply_batch(batch);
		self.finish_promote_outlier(room_id, event_id);
	}
	Ok(outcome)
}

/// See [`PromotionClaims::try_claim_promotion`].
#[implement(super::Service)]
fn try_claim_promotion(&self, event_id: &EventId) -> bool {
	self.pending_promotions.try_claim_promotion(event_id)
}

/// Whether [`Service::promote_outlier_batch`] queued a write into the
/// caller's batch, or found nothing to do.
pub enum PromoteOutlierOutcome {
	/// Nothing was queued: already in the timeline, already reserved by a
	/// concurrent/duplicate call, or rejected before promotion began.
	Skipped,
	/// A write was queued into `batch`. The caller must apply the batch and
	/// then call [`Service::finish_promote_outlier`] with the same
	/// `room_id`/`event_id` to release the reservation and finalize
	/// rejection markers.
	Queued,
}

struct PendingPromotionGuard<'a> {
	pending_promotions: &'a PromotionClaims,
	event_id: &'a EventId,
	armed: bool,
}

impl<'a> PendingPromotionGuard<'a> {
	fn new(pending_promotions: &'a PromotionClaims, event_id: &'a EventId) -> Self {
		Self {
			pending_promotions,
			event_id,
			armed: true,
		}
	}

	fn disarm(&mut self) { self.armed = false; }
}

impl Drop for PendingPromotionGuard<'_> {
	fn drop(&mut self) {
		if self.armed {
			self.pending_promotions
				.release_promotion_claim(self.event_id);
		}
	}
}

/// Batched variant of [`Self::promote_outlier`]. The caller owns the
/// `Batch` and is responsible for applying it (typically once per chunk of
/// events, mirroring [`Self::force_insert_pdu_batch`]) so bulk promotions
/// don't fire one DB commit -- and one `/sync` wake -- per event.
///
/// On [`PromoteOutlierOutcome::Queued`], the caller must apply `batch` and
/// then call [`Self::finish_promote_outlier`] -- see that method's docs for
/// why the two steps can't be collapsed here.
#[implement(super::Service)]
pub async fn promote_outlier_batch<'a>(
	&'a self,
	batch: &mut database::Batch<'a>,
	room_id: &RoomId,
	event_id: &EventId,
) -> Result<PromoteOutlierOutcome> {
	// Skip if already in timeline
	if self.non_outlier_pdu_exists(event_id).await {
		return Ok(PromoteOutlierOutcome::Skipped);
	}

	let value = self.get_outlier_pdu_json(event_id)?;

	let pdu: PduEvent =
		slipstream::codec::from_value(&slipstream::json::Value::Object(value.clone()))
			.map_err(|e| err!(Database("Bad outlier PDU: {e:?}")))?;

	let shortroomid = self.services.short.get_or_create_shortroomid(room_id).await;

	let insert_lock = self.mutex_insert.lock(room_id).await;

	// Re-check after acquiring insert lock to prevent TOCTOU races with a
	// concurrent backfill_pdu/append_pdu/force_insert_pdu inserting the
	// same event (see docs/development-gg/backfill-append-toctou-race.md).
	//
	// The DB-existence check alone isn't enough here: a batched promotion
	// queued into another (not-yet-applied) batch won't show up as an
	// existing row yet, so also consult the pending-reservation set --
	// see `Service::pending_promotions`'s doc comment.
	if self.non_outlier_pdu_exists(event_id).await || !self.try_claim_promotion(event_id) {
		warn!(
			target: "backfill_debug",
			%event_id,
			%room_id,
			"promote_outlier: event already in timeline or already queued -- \
			 skipping redundant insert (TOCTOU race caught)"
		);
		drop(insert_lock);
		return Ok(PromoteOutlierOutcome::Skipped);
	}
	let mut reservation_guard = PendingPromotionGuard::new(&self.pending_promotions, event_id);

	// A concurrent retry may have rejected this event after the caller's
	// earlier metadata check but before we acquired the insertion lock.
	// Do not promote an event that is now explicitly rejected.
	if self.services.pdu_metadata.is_event_rejected(event_id)? {
		warn!(
			target: "backfill_debug",
			%event_id,
			%room_id,
			"promote_outlier: event was rejected before insert-lock promotion, skipping"
		);
		drop(insert_lock);
		return Ok(PromoteOutlierOutcome::Skipped);
	}

	// Likewise never promote a soft-failed event: it failed auth against the
	// current room state and must stay out of the visible timeline. Admin
	// rescue clears the marker explicitly before promoting.
	if self.services.pdu_metadata.is_event_soft_failed(event_id)? {
		warn!(
			target: "backfill_debug",
			%event_id,
			%room_id,
			"promote_outlier: event is soft-failed, skipping"
		);
		drop(insert_lock);
		return Ok(PromoteOutlierOutcome::Skipped);
	}

	// Use backfill (negative) PDU count — these are historical events
	// that predate the join, not new forward events.
	let count: i64 = self.services.globals.next_count()?.try_into()?;

	let pdu_id: RawPduId = PduId {
		shortroomid,
		shorteventid: PduCount::Backfilled(validated!(0 - count)),
	}
	.into();

	if let Err(error) = self.pin_signing_keys(room_id, event_id, &value).await {
		if !crate::server_keys::is_deferral(&error) {
			return Err(error);
		}
		// Keep the event as an outlier and queue the promotion. The retry pins
		// with freshly fetched evidence and then re-enters this path from
		// history.
		let room_version = self.services.state.get_room_version(room_id).await?;
		self.services
			.event_handler
			.defer_pin_promotion(
				event_id,
				room_id,
				&pdu.sender.server_name(),
				&value,
				&room_version,
			)
			.await?;
		return Ok(PromoteOutlierOutcome::Skipped);
	}

	// A join can supply an event without its historical state. Leave its root
	// absent so descendants must recover that state from its own predecessors.
	self.db
		.append_pdu_batch(batch, &pdu_id, &pdu, &value, pdu_id.pdu_count())
		.await?;

	drop(insert_lock);

	// Remove from outlier room index
	self.clear_outlier_flag(event_id);
	reservation_guard.disarm();

	Ok(PromoteOutlierOutcome::Queued)
}

/// Completes a [`Self::promote_outlier_batch`] promotion after the caller
/// has applied its batch: releases the `pending_promotions` reservation and
/// finalizes rejection/soft-fail markers.
///
/// This must run *after* the batch write lands, not before: the queued
/// write carries a `soft_failed`/`rejected` snapshot taken when the batch
/// was built, so clearing markers first would just be silently overwritten
/// back to their stale values once the batch is applied.
///
/// Rejection during promotion: Rejection decisions write directly to flat
/// atomic single-key storage (`mark_event_rejected`). If a rejection lands
/// before or during outlier promotion, the rejection status is persisted
/// atomically. the marker to paper over that, or evicting the just-landed row
/// (which would need a safe "remove PDU from timeline" primitive -- search
/// index, state associations, etc. all need unwinding too -- that doesn't exist
/// yet), would both be worse than surfacing it. So this stays `error!`
/// rather than a silent `warn!`: if it ever fires, it should page someone
/// rather than scroll past in a debug-level log.
#[implement(super::Service)]
pub fn finish_promote_outlier(&self, room_id: &RoomId, event_id: &EventId) {
	self.pending_promotions.release_promotion_claim(event_id);

	let finished = self
		.services
		.pdu_metadata
		.finish_promotion(event_id)
		.unwrap_or_else(|error| {
			error!(target: "backfill_debug", %event_id, %room_id, ?error, "promote_outlier: could not read the rejection verdict");
			true
		});
	if !finished {
		error!(
			target: "backfill_debug",
			%event_id,
			%room_id,
			"promote_outlier: event was rejected during promotion; event is now visible on \
			 the timeline despite a permanent rejection marker (residual TOCTOU, see \
			 finish_promote_outlier's doc comment) -- needs manual investigation"
		);
	}
}

/// Associate a backfilled event with its genuine state-at-event, computed via
/// real state resolution over the event's own `prev_events` -- the same
/// pipeline live federation `/send` events use
/// (`event_handler::state_at_incoming_degree_one`/`state_at_incoming_resolved`,
/// normally reached through `upgrade_outlier_to_timeline_pdu`'s
/// `is_forward_extremity: false` branch).
///
/// This replaces a previous implementation that stamped the room's *current*
/// live state onto the backfilled event unmodified -- which silently
/// dropped every backfilled state event's own effect (a member join never
/// showing up as joined, a superseded `join_rules` never actually
/// superseding) because it never folded the event's own `(type, state_key)`
/// into the snapshot it wrote. See
/// docs/development-gg/backfill-state-association-bug.md.
///
/// Only writes the per-event state association (`set_event_roothandle`) --
/// never merges into the room's live current state, matching backfilled
/// events' semantics (they are historical, not the tip).
///
/// `origin` should be the actual server this event was backfilled from
/// (`backfill_pdu`'s own `origin` parameter) wherever the caller has one --
/// it's used as the `/state_ids`/`/event` fallback target if local
/// resolution can't determine state-at-event from events we already have,
/// and the backfill source is the right server to ask, not necessarily the
/// event's sender's homeserver.
#[implement(super::Service)]
async fn associate_resolved_state(
	&self,
	room_id: &RoomId,
	pdu: &PduEvent,
	origin: &ServerName,
) -> Result<()> {
	let create_event = self
		.services
		.state_accessor
		.room_state_get(room_id, &StateEventType::RoomCreate, "")
		.await?;
	let room_version_id = self.services.state.get_room_version(room_id).await?;

	// Resolve the state-at-event purely from the event's own `prev_events`
	// (never folding in the room's current live tip -- this is historical
	// data), and check that it allows the event. Must run before acquiring any
	// state.mutex guard for this room: resolution can perform federation I/O and
	// thousands of short-ID lookups.
	let local_before = self
		.local_state_before_event(room_id, pdu, &room_version_id)
		.await?;
	let verified_before = self
		.services
		.event_handler
		.verified_state_before(origin, &create_event, room_id, &room_version_id, pdu)
		.await?;

	// The stored per-event root is the state *after* the event (see
	// `pdu_roothandle_after_event`), so a state event must include its own
	// change; otherwise membership/join-rule changes vanish from historical
	// reads and `pdu_roothandle_before_event` skips this event for descendants.
	let mut state_at_event = verified_before;
	if let Some(state_key) = pdu.state_key() {
		let shortstatekey = self
			.services
			.short
			.get_or_create_shortstatekey(&pdu.kind().to_string().into(), state_key)
			.await;
		state_at_event.insert(shortstatekey, pdu.event_id().to_owned());
	}

	let (root_handle, pending_nodes) = self
		.services
		.event_handler
		.state_map_to_root_handle(room_id, &state_at_event)
		.await?;

	// Revalidate the local predecessor-root resolution under the same room state
	// mutex held by `repair_state_associations`, without doing federation I/O in
	// the lock. If the roots changed since the initial resolution, reject this
	// publication so a repaired root is never overwritten by a stale snapshot.
	let _state_lock = self.services.state.mutex.lock(room_id).await;
	if self.services.state.is_state_repair_blocked(room_id) {
		return Err!(Request(Forbidden(
			"Room state is blocked by an incomplete historical state repair"
		)));
	}
	let local_after = self
		.local_state_before_event(room_id, pdu, &room_version_id)
		.await?;
	if local_after != local_before {
		return Err!(Database(
			"predecessor state roots changed before backfill root publication"
		));
	}
	self.services
		.state
		.set_event_roothandle_with_nodes(room_id, pdu.event_id(), &root_handle, &pending_nodes)
		.await?;
	self.services
		.state
		.mark_state_association_verified(pdu.event_id());
	Ok(())
}

#[implement(super::Service)]
async fn local_state_before_event(
	&self,
	room_id: &RoomId,
	pdu: &PduEvent,
	room_version_id: &RoomVersionId,
) -> Result<Option<HashMap<u64, OwnedEventId>>> {
	let state = if pdu.prev_events().next().is_none() {
		Some(HashMap::new())
	} else if pdu.prev_events().count() == 1 {
		self.services
			.event_handler
			.state_at_incoming_degree_one(pdu, room_id)
			.await?
	} else {
		self.services
			.event_handler
			.state_at_incoming_resolved(pdu, room_id, room_version_id)
			.await?
	};
	Ok(state)
}

/// Promote a batch of outlier events into the backfilled timeline in
/// topological order (ancestors before descendants), using event depth as the
/// ordering key for the fetched batch.
///
/// This is called during `/send_join` to make auth chain + state events
/// visible when users scroll up. Events already in the timeline are skipped.
#[implement(super::Service)]
pub async fn promote_outliers_sorted(
	&self,
	room_id: &RoomId,
	event_ids: &[OwnedEventId],
) -> Result<usize> {
	use conduwuit_core::debug;

	if event_ids.is_empty() {
		return Ok(0);
	}

	// Build LeanEvent map from outlier PDUs for topo sort
	let mut events_map: HashMap<String, rezzy::LeanEvent<String, rezzy::JsonValue>> =
		HashMap::new();

	for event_id in event_ids {
		// Skip events already in the timeline
		if self.non_outlier_pdu_exists(event_id).await {
			continue;
		}

		let Ok(pdu) = self.get_pdu_outlier(event_id) else {
			continue;
		};

		let lean = rezzy::LeanEvent {
			event_id: event_id.to_string(),
			event_type: pdu.kind.to_string(),
			sender: pdu.sender.to_string(),
			state_key: pdu.state_key.as_ref().map(|k| format!("{k}")),
			content: rezzy::JsonValue::parse(pdu.content.get())
				.expect("PDU content must be valid JSON"),
			origin_server_ts: pdu.origin_server_ts,
			auth_events: pdu.auth_events.iter().map(|id| format!("{id}")).collect(),
			prev_events: pdu.prev_events.iter().map(|id| format!("{id}")).collect(),
			power_level: 0,
			depth: pdu.depth,
			..Default::default()
		};
		events_map.insert(event_id.to_string(), lean);
	}

	if events_map.is_empty() {
		return Ok(0);
	}

	// Depth is the reliable ordering key for a fetched timeline batch.
	let mut sorted_ids: Vec<String> = events_map.keys().cloned().collect();
	sorted_ids.sort_by(|a, b| {
		events_map[a]
			.depth
			.cmp(&events_map[b].depth)
			.then_with(|| a.cmp(b))
	});

	debug!(
		"Promoting {} outliers to timeline in room {} ({} sorted)",
		events_map.len(),
		room_id,
		sorted_ids.len(),
	);

	let mut promoted = 0_usize;
	for event_id_str in &sorted_ids {
		let Ok(event_id) = OwnedEventId::parse(event_id_str.as_str()) else {
			continue;
		};
		let event_id = event_id.as_ref();
		match self.promote_outlier(room_id, event_id).await {
			| Ok(PromoteOutlierOutcome::Queued) => {
				promoted = promoted.saturating_add(1);
			},
			| Ok(PromoteOutlierOutcome::Skipped) => {},
			| Err(e) => {
				debug!("Could not promote {event_id} to timeline: {e}");
			},
		}
	}

	debug!("Promoted {promoted}/{} outliers in {room_id}", sorted_ids.len());
	Ok(promoted)
}

/// Repair derived topological data for events that are already in the
/// timeline (non-outliers), scoped to an explicit list.
///
/// Used by `admin/yolo heal rescue-room --timeline-limit`, which passes a
/// bounded window of recent timeline PDUs for re-processing. These events
/// can't go through [`Self::promote_outliers_sorted`] (it's outlier-only and
/// deliberately skips anything already in the timeline), but the caller
/// still wants their derived data repaired -- mirroring what the removed
/// `heal_room` helper did for non-outlier events in its non-outlier branch
/// (`clear_pdu_markers` + `reindex_topo`; marker
/// clearing is handled separately by the caller's own `--force` handling).
///
/// Events not already present as timeline (non-outlier) PDUs are silently
/// skipped -- this function only repairs, it does not promote outliers.
#[implement(super::Service)]
pub async fn reindex_timeline_events(
	&self,
	room_id: &RoomId,
	event_ids: &[OwnedEventId],
) -> Result<usize> {
	use conduwuit_core::debug;

	let mut repaired = 0_usize;

	// Fetch every non-outlier event up front. This lets us both build a
	// same-batch dependency graph and avoid a duplicate lookup in the loop
	// below.
	let mut pdus: HashMap<OwnedEventId, (RawPduId, PduEvent)> = HashMap::new();
	for event_id in event_ids {
		if !self.non_outlier_pdu_exists(event_id).await {
			continue;
		}
		let Ok(pdu_id) = self.get_pdu_id(event_id).await else {
			continue;
		};
		let Ok(pdu) = self.get_pdu_in_room(room_id, event_id) else {
			continue;
		};
		pdus.insert(event_id.clone(), (pdu_id, pdu));
	}

	// Depth is recomputed from local prev_events metadata, and that
	// metadata is only up to date for a prev_event once *this* pass has
	// already reindexed it. So a parent must always be visited before any
	// child that names it in `prev_events`, regardless of what order the
	// caller passed `event_ids` in (heal.rs's --timeline-limit pulls from
	// `pdus_rev`, which is newest-first; other callers may not be ordered
	// at all). Topologically sort the batch instead of trusting caller
	// order. Edges to events outside the batch are left alone -- those
	// resolve against already-stored metadata, same as before.
	let ordered = topo_sort_by_prev_events(&pdus);

	for event_id in ordered {
		let (pdu_id, pdu) = &pdus[&event_id];

		// Recompute topo depth from local prev_events metadata, same as
		// `heal_room` did. If none of the prev_events have local metadata (a
		// gap we can't reconstruct from), leave the stored depth alone rather
		// than writing a wrong one (e.g. depth 1, jamming the event to the
		// front of the room's topological order).
		let mut max_depth = None;
		for prev_id in pdu.prev_events() {
			if let Ok(meta) = self.get_event_metadata(prev_id).await {
				max_depth = Some(max_depth.unwrap_or(0).max(meta.deprecated_local_topo_depth));
			}
		}

		if let Some(max_depth) = max_depth {
			let new_topo_depth = max_depth.saturating_add(1);
			let mut batch = database::Batch::new();
			self.db
				.reindex_topo_batch(&mut batch, pdu_id, &event_id, new_topo_depth);
			self.db_apply_batch(batch);
		}
		repaired = repaired.saturating_add(1);
	}

	debug!("Reindexed {repaired}/{} already-timeline events in {room_id}", event_ids.len());
	Ok(repaired)
}

/// Topologically sorts `pdus` by `prev_events` (parents before children),
/// restricted to edges within the batch itself. Falls back to appending
/// any events left over by a cycle (shouldn't happen for a real DAG, but
/// this is healing already-corrupted rooms) in their original `pdus`
/// iteration order rather than dropping them.
fn topo_sort_by_prev_events(
	pdus: &HashMap<OwnedEventId, (RawPduId, PduEvent)>,
) -> Vec<OwnedEventId> {
	use std::collections::VecDeque;

	let mut children: HashMap<&OwnedEventId, Vec<&OwnedEventId>> = HashMap::new();
	let mut in_degree: HashMap<&OwnedEventId, usize> = pdus.keys().map(|id| (id, 0)).collect();

	for (event_id, (_, pdu)) in pdus {
		for prev_id in pdu.prev_events() {
			if let Some(count) = in_degree.get_mut(prev_id) {
				*count = count.saturating_add(1);
				children.entry(prev_id).or_default().push(event_id);
			}
		}
	}

	let mut queue: VecDeque<&OwnedEventId> = in_degree
		.iter()
		.filter_map(|(id, count)| (*count == 0).then_some(*id))
		.collect();

	let mut ordered = Vec::with_capacity(pdus.len());
	let mut visited: HashSet<&OwnedEventId> = HashSet::with_capacity(pdus.len());
	while let Some(event_id) = queue.pop_front() {
		if !visited.insert(event_id) {
			continue;
		}
		ordered.push(event_id.to_owned());
		for child in children.get(event_id).into_iter().flatten() {
			if let Some(count) = in_degree.get_mut(child) {
				*count = count.saturating_sub(1);
				if *count == 0 {
					queue.push_back(child);
				}
			}
		}
	}

	if ordered.len() < pdus.len() {
		// A cycle within the batch (shouldn't happen for a valid DAG, but
		// this code exists to heal already-corrupted rooms). Append whatever
		// is left over so nothing is silently dropped.
		for event_id in pdus.keys() {
			if !visited.contains(event_id) {
				ordered.push(event_id.clone());
			}
		}
	}

	ordered
}

/// Force-insert a PDU directly into the timeline, bypassing all auth checks.
/// The caller provides the already-parsed PDU and its canonical JSON.
/// Returns the assigned PduId on success.
///
/// No signing keys are pinned here. This path exists to repair or import data
/// whose signatures and authorization were deliberately not verified, so there
/// is no verified key binding to retain. Events admitted through validation pin
/// in [`Self::append_pdu`], [`Self::backfill_pdu`] and
/// [`Self::promote_outlier_batch`].
#[implement(super::Service)]
pub async fn force_insert_pdu(
	&self,
	room_id: &RoomId,
	event_id: &EventId,
	pdu: &PduEvent,
	value: &CanonicalJsonObject,
	backfill: bool,
) -> Result<RawPduId> {
	// Skip if already in timeline
	if self.non_outlier_pdu_exists(event_id).await {
		return Err!(Database("PDU {event_id} already in timeline"));
	}

	let shortroomid = self.services.short.get_or_create_shortroomid(room_id).await;

	let insert_lock = self.mutex_insert.lock(room_id).await;

	// Re-check after acquiring insert lock to prevent TOCTOU races with a
	// concurrent backfill_pdu/append_pdu/promote_outlier inserting the same
	// event (see docs/development-gg/backfill-append-toctou-race.md).
	if self.non_outlier_pdu_exists(event_id).await {
		warn!(
			target: "backfill_debug",
			%event_id,
			%room_id,
			"force_insert_pdu: event already in timeline under the insert lock -- \
			 skipping redundant insert (TOCTOU race caught)"
		);
		drop(insert_lock);
		return Err!(Database("PDU {event_id} already in timeline"));
	}

	let (pdu_count, pdu_id, value) = self.prepare_pdu_insert(shortroomid, value, backfill)?;

	self.db.append_pdu(&pdu_id, pdu, &value, pdu_count).await?;

	drop(insert_lock);

	Ok(pdu_id)
}

#[implement(super::Service)]
#[allow(clippy::too_many_arguments)]
pub async fn force_insert_pdu_batch<'a>(
	&'a self,
	batch: &mut database::Batch<'a>,
	room_id: &RoomId,
	event_id: &EventId,
	pdu: &PduEvent,
	value: &CanonicalJsonObject,
	backfill: bool,
) -> Result<RawPduId> {
	if self.non_outlier_pdu_exists(event_id).await {
		return Err!(Database("PDU {event_id} already in timeline"));
	}

	let shortroomid = self.services.short.get_or_create_shortroomid(room_id).await;

	let (pdu_count, pdu_id, value) = self.prepare_pdu_insert(shortroomid, value, backfill)?;

	self.db
		.append_pdu_batch(batch, &pdu_id, pdu, &value, pdu_count)
		.await?;

	Ok(pdu_id)
}

#[implement(super::Service)]
/// TODO: Integrate the multi-armed bandit `ServerPool` algorithm here for
/// optimal server selection.
pub async fn get_backfill_servers<'a, I: Iterator<Item = &'a ServerName> + Send + 'a>(
	&'a self,
	room_id: &'a RoomId,
	room_mods: I,
) -> impl futures::Stream<Item = slipstream::OwnedServerName> + Send + 'a {
	let canonical_room_alias_server = once(
		self.services
			.state_accessor
			.get_canonical_alias(room_id)
			.await,
	)
	.filter_map(Result::ok)
	.map(|alias| alias.server_name())
	.stream();

	// The partial-state join server isn't in room_servers until resync finishes.
	let partial_server = self
		.services
		.state_partial
		.partial_server(room_id)
		.await
		.ok()
		.flatten();

	room_mods
		.map(ToOwned::to_owned)
		.stream()
		.chain(canonical_room_alias_server)
		.chain(
			self.services
				.server
				.config
				.trusted_servers
				.iter()
				.map(ToOwned::to_owned)
				.stream(),
		)
		.chain(self.services.state_cache.room_servers(room_id))
		.chain(once(partial_server.clone()).flatten().stream())
		.ready_filter(|server_name| {
			!self.services.globals.server_is_ours(server_name)
				&& !self
					.services
					.server
					.config
					.forbidden_remote_server_names
					.is_match(server_name.host())
		})
		.wide_filter_map(move |server_name| {
			let partial = partial_server.clone();
			async move {
				(partial.as_deref().is_some_and(|p| p == &*server_name)
					|| self
						.services
						.state_cache
						.server_in_room(&server_name, room_id)
						.await)
					.then_some(server_name)
			}
		})
}

#[implement(super::Service)]
pub fn prepare_pdu_insert(
	&self,
	shortroomid: u64,
	value: &CanonicalJsonObject,
	backfill: bool,
) -> Result<(PduCount, RawPduId, CanonicalJsonObject)> {
	let count: u64 = self.services.globals.next_count()?;

	let (pdu_count, pdu_id) = if backfill {
		let count_i64: i64 = count.try_into()?;
		let pcount = PduCount::Backfilled(conduwuit_core::validated!(0 - count_i64));
		(pcount, RawPduId::from(PduId { shortroomid, shorteventid: pcount }))
	} else {
		let pcount = PduCount::Normal(count);
		(pcount, RawPduId::from(PduId { shortroomid, shorteventid: pcount }))
	};

	// Keep the caller's body exactly as given. The force-insert path is used for
	// imports, whose bodies are in the event-exchange format and omit `event_id`
	// from room version 3 onwards. Read paths restore it from the lookup key
	// (`rooms::stored_event::with_event_id`), so injecting it here would both
	// rewrite the imported body and defeat the read-path handling.
	Ok((pdu_count, pdu_id, value.clone()))
}
