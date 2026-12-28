use std::{collections::HashMap, hint::black_box, sync::Arc, time::Instant};

use conduwuit_service::rooms::state_hamt::room_structural_key;

type Node = rezzy::hamt::HamtNode<u64, u64>;
type NodeMap = HashMap<rezzy::hamt::StructuralHash, Arc<Node>>;

fn collect_nodes(node: &Arc<Node>, map: &mut NodeMap) {
	map.insert(node.structural_hash, Arc::clone(node));
	for child in &node.children {
		if let rezzy::hamt::NodeRef::Resolved(child_node) = child {
			collect_nodes(child_node, map);
		}
	}
}

/// Iterations for a case over `elements` inputs, scaled from a fixed work
/// budget so a full sweep stays in the low seconds at every size.
fn iterations(work_budget: u64, elements: u64) -> u64 {
	work_budget
		.checked_div(elements.max(1))
		.unwrap_or(0)
		.clamp(3, 2_000)
}

fn measure(group: &str, case: &str, elements: u64, iters: u64, mut f: impl FnMut()) {
	// one untimed iteration to fault in the tree/page cache before timing
	f();

	let start = Instant::now();
	for _ in 0..iters {
		f();
	}

	let elapsed = start.elapsed();
	let per_op = elapsed
		.as_nanos()
		.checked_div(u128::from(iters))
		.unwrap_or(0);
	let per_element = per_op.checked_div(u128::from(elements.max(1))).unwrap_or(0);

	println!("{group:<22} {case:<22} {elements:>9} {iters:>7} {per_op:>14} {per_element:>16}");
}

fn bench_hamt_construction(measure_iters: bool) {
	let sizes: [u64; 5] = [10, 100, 1_000, 10_000, 50_000];
	let room_id =
		slipstream::OwnedRoomId::parse("!bench_room:test.local").expect("valid room ID");
	let structural_key = room_structural_key(&room_id);
	let lattice = rezzy::incremental::LtHash::default();

	for &size in &sizes {
		let iters = if measure_iters { iterations(200_000, size) } else { 1 };

		measure("hamt_construction", "build_root_handle", size, iters, || {
			// Feed a fresh input iterator each iteration (regenerating lazily is
			// cheaper than the O(n) Vec clone the timer previously paid) so the
			// timed work is construction proper, and black_box the result so the
			// compiler cannot dead-code-eliminate the whole tree build.
			let _ = black_box(rezzy::hamt::build_hamt_root_handle(
				&structural_key,
				&lattice,
				(0..size).map(|i| (i, i.saturating_mul(1_000).saturating_add(7))),
			));
		});
	}
}

fn bench_hamt_point_lookups(measure_iters: bool) {
	let sizes: [u64; 5] = [10, 100, 1_000, 10_000, 50_000];
	let room_id =
		slipstream::OwnedRoomId::parse("!bench_room:test.local").expect("valid room ID");
	let structural_key = room_structural_key(&room_id);

	for &size in &sizes {
		let entries: Vec<(u64, u64)> = (0..size)
			.map(|i| (i, i.saturating_mul(1_000).saturating_add(7)))
			.collect();
		let lattice = rezzy::incremental::LtHash::default();

		let (_root_handle, root_node) =
			rezzy::hamt::build_hamt_root_handle(&structural_key, &lattice, entries);

		let mut node_map = NodeMap::new();
		collect_nodes(&root_node, &mut node_map);

		let target_keys = [0_u64, size / 2, size.saturating_sub(1)];
		let iters = if measure_iters { iterations(2_000_000, size) } else { 1 };

		measure("hamt_point_lookups", "point_lookup_search", size, iters, || {
			let mut resolver = |hash: &rezzy::hamt::StructuralHash| -> Result<
				Arc<rezzy::hamt::HamtNode<u64, u64>>,
				std::convert::Infallible,
			> {
				Ok(node_map
					.get(hash)
					.cloned()
					.expect("node must exist in memory map"))
			};

			for &key in &target_keys {
				let res = root_node.search(&structural_key, &key, &mut resolver);
				let _ = black_box(res);
			}
		});
	}
}

fn bench_hamt_delta_isolation(measure_iters: bool) {
	let base_size: u64 = 50_000;
	let delta_sizes: [u64; 4] = [1, 10, 100, 1_000];
	let room_id =
		slipstream::OwnedRoomId::parse("!bench_room:test.local").expect("valid room ID");
	let structural_key = room_structural_key(&room_id);

	let base_entries: Vec<(u64, u64)> = (0..base_size)
		.map(|i| (i, i.saturating_mul(1_000).saturating_add(7)))
		.collect();
	let base_lattice = rezzy::incremental::LtHash::default();

	let (_base_root_handle, base_root_node) =
		rezzy::hamt::build_hamt_root_handle(&structural_key, &base_lattice, base_entries.clone());

	for &delta_count in &delta_sizes {
		let mut new_entries = base_entries.clone();
		for (i, entry) in new_entries
			.iter_mut()
			.enumerate()
			.take(usize::try_from(delta_count).expect("delta count fits in usize"))
		{
			*entry = (u64::try_from(i).expect("benchmark index fits in u64"), 999_999);
		}

		let (_new_root_handle, new_root_node) =
			rezzy::hamt::build_hamt_root_handle(&structural_key, &base_lattice, new_entries);

		let mut combined_nodes = NodeMap::new();
		collect_nodes(&base_root_node, &mut combined_nodes);
		collect_nodes(&new_root_node, &mut combined_nodes);

		let iters = if measure_iters {
			iterations(200_000, delta_count)
		} else {
			1
		};

		measure("hamt_delta_isolation", "isolate_delta", delta_count, iters, || {
			let mut resolver = |hash: &rezzy::hamt::StructuralHash| -> Result<
				Arc<rezzy::hamt::HamtNode<u64, u64>>,
				std::convert::Infallible,
			> {
				Ok(combined_nodes
					.get(hash)
					.cloned()
					.expect("node must exist in combined map"))
			};

			let res = rezzy::hamt::delta::diff_hamt_nodes::<u64, u64, _, std::convert::Infallible>(
				&base_root_node,
				&new_root_node,
				&mut resolver,
			);
			let _ = black_box(res);
		});
	}
}

fn bench_lthash(measure_iters: bool) {
	let element_counts: [u64; 4] = [100, 1_000, 10_000, 50_000];

	for &count in &element_counts {
		let iters = if measure_iters { iterations(100_000, count) } else { 1 };

		measure("lthash_state_hashing", "lthash_checksum", count, iters, || {
			let event_id = "$bench_event:test.local";
			let mut hash = rezzy::incremental::LtHash::ZERO;
			for i in 0..count {
				let key_str = i.to_string();
				hash.insert("m.room.member", &key_str, &event_id);
			}
			let _ = black_box(hash.digest());
		});
	}
}

fn main() {
	// `cargo bench` passes `--bench`, `cargo test --all-targets` runs this binary
	// with no arguments at all; the latter only smoke-runs every case once.
	let measure_iters = std::env::args().any(|arg| arg == "--bench");

	println!(
		"{:<22} {:<22} {:>9} {:>7} {:>14} {:>16}",
		"group", "case", "elements", "iters", "ns/op", "ns/element",
	);

	bench_hamt_construction(measure_iters);
	bench_hamt_point_lookups(measure_iters);
	bench_hamt_delta_isolation(measure_iters);
	bench_lthash(measure_iters);
	bench_store_prefetch(measure_iters);
}

/// Nodes of a room tree in breadth-first order (root, then each depth).
fn collect_state_nodes(
	root: &Arc<conduwuit_service::rooms::state_hamt::StateHamtNode>,
) -> Vec<Arc<conduwuit_service::rooms::state_hamt::StateHamtNode>> {
	let mut out = Vec::new();
	let mut frontier = vec![Arc::clone(root)];
	while !frontier.is_empty() {
		let mut next = Vec::new();
		for node in frontier {
			for child in &node.children {
				if let rezzy::hamt::NodeRef::Resolved(child) = child {
					next.push(Arc::clone(child));
				}
			}
			out.push(node);
		}
		frontier = next;
	}
	out
}

#[derive(Clone, Copy, Default)]
struct ReadSample {
	elapsed: std::time::Duration,
	reads: u64,
	get_many_calls: u64,
	runs: u64,
	span_bytes: u64,
	prefetch_bytes: u64,
}

/// Measures the real mtxdb read path for a full-tree read at several
/// decoded-node cache hit rates.
///
/// Compares the current per-node resolver (`get_node` per discovered node)
/// against `Store::collect_entries_batched`, which probes `moka` for a whole
/// breadth level, batches the misses into one `StateAdapter::get_nodes` call,
/// verifies and decodes them once, and collects their leaves as it advances.
/// Both paths clone every leaf, and both run with `random_advice()` over bulk
/// and per-node-fragmented packfile builds.
fn bench_store_prefetch(measure_iters: bool) {
	use conduwuit_mtxdb::{ReadPlanPolicy, ShardType, store::MtxdbStore};
	use conduwuit_service::rooms::state_hamt::{build_root, room_structural_key, store::Store};

	let records: usize = std::env::var("CONGRUENT_HAMT_BENCH_ENTRIES")
		.ok()
		.and_then(|value| value.parse().ok())
		.unwrap_or(2_048);

	let room_id =
		slipstream::OwnedRoomId::parse("!bench_store:test.local").expect("valid room ID");
	let structural_key = room_structural_key(&room_id);

	for fragmented in [false, true] {
		let dir = std::env::temp_dir().join(format!(
			"congruent-hamt-read-{}-{}",
			std::process::id(),
			if fragmented { "fragmented" } else { "bulk" },
		));
		let _ = std::fs::remove_dir_all(&dir);
		let mtxdb = Arc::new(MtxdbStore::open(&dir).expect("open bench mtxdb"));
		let writer = Store::new(Arc::clone(&mtxdb));

		let entries = (0..records).map(|index| {
			(
				("m.room.member".to_owned(), format!("@user{index}:bench.local")),
				format!("$event{index}"),
			)
		});
		let (_, root) =
			build_root(&structural_key, &rezzy::incremental::LtHash::default(), entries)
				.expect("build HAMT");
		let nodes = collect_state_nodes(&root);

		if fragmented {
			// One transaction per node, children first, so sibling nodes are
			// scattered instead of sharing one contiguous packfile pass.
			for node in nodes.iter().rev() {
				writer
					.put_node(room_id.as_bytes(), Arc::clone(node))
					.expect("fragmented node write");
			}
		} else {
			writer
				.persist_node_recursive(room_id.as_bytes(), Arc::clone(&root))
				.expect("bulk tree write");
		}

		let shape = if fragmented { "fragmented" } else { "bulk" };
		println!(
			"hamt_store_read shape={shape} records={records} nodes={} iters={}",
			nodes.len(),
			if measure_iters { 3 } else { 1 }
		);

		for hit in [0_usize, 50, 90, 100] {
			let wanted = nodes.len().saturating_mul(hit) / 100;
			let iters = if measure_iters { 3 } else { 1 };
			let mut point = ReadSample::default();
			let mut collect = ReadSample::default();

			for _ in 0..iters {
				// Fresh store per iteration: seeding outside the timed region
				// keeps each sample at the requested hit rate.
				let point_store = Store::new(Arc::clone(&mtxdb));
				let collect_store = Store::new(Arc::clone(&mtxdb));
				// Seed through the read path, not `put_node`: seeding must not
				// append records between hit-rate loops, or the packfile layout
				// (and therefore span_bytes) shifts under the benchmark.
				let seed_hashes = nodes
					.iter()
					.take(wanted)
					.map(|node| node.structural_hash)
					.collect::<Vec<_>>();
				point_store
					.prefetch_nodes(room_id.as_bytes(), &structural_key, &seed_hashes)
					.expect("seed point cache");
				collect_store
					.prefetch_nodes(room_id.as_bytes(), &structural_key, &seed_hashes)
					.expect("seed collect cache");

				let pool = mtxdb.database().pool(ShardType::State);
				pool.set_stats_enabled(true);
				pool.set_read_plan_policy(ReadPlanPolicy::random_advice());

				pool.evict_resident_caches();
				pool.reset_stats();
				let reads_before = mtxdb.operation_stats().reads;
				let start = Instant::now();
				// The real pre-batching path: resolve each child through the
				// per-node resolver while visiting the tree.
				let root_node = point_store
					.get_node(room_id.as_bytes(), &structural_key, &root.structural_hash)
					.expect("root read");
				let mut resolver =
					point_store.get_room_resolver(room_id.as_bytes(), &structural_key);
				let mut visited = Vec::new();
				root_node
					.visit_entries(&mut resolver, &mut |key, value| {
						visited.push((key.clone(), value.clone()));
						Ok::<(), std::convert::Infallible>(())
					})
					.expect("visit tree");
				let _ = black_box(visited);
				point.elapsed = point.elapsed.saturating_add(start.elapsed());
				point.reads = point
					.reads
					.saturating_add(mtxdb.operation_stats().reads.saturating_sub(reads_before));
				let stats = pool.stats();
				point.get_many_calls = point.get_many_calls.saturating_add(stats.get_many_calls);
				point.runs = point.runs.saturating_add(stats.read_many_runs);
				point.span_bytes = point.span_bytes.saturating_add(stats.read_many_span_bytes);
				point.prefetch_bytes = point
					.prefetch_bytes
					.saturating_add(stats.read_plan_prefetch_bytes);

				pool.evict_resident_caches();
				pool.reset_stats();
				let reads_before = mtxdb.operation_stats().reads;
				let start = Instant::now();
				let collected = collect_store
					.collect_entries_batched(
						room_id.as_bytes(),
						&structural_key,
						&root.structural_hash,
					)
					.expect("collect tree");
				black_box(collected);
				collect.elapsed = collect.elapsed.saturating_add(start.elapsed());
				collect.reads = collect
					.reads
					.saturating_add(mtxdb.operation_stats().reads.saturating_sub(reads_before));
				let stats = pool.stats();
				collect.get_many_calls =
					collect.get_many_calls.saturating_add(stats.get_many_calls);
				collect.runs = collect.runs.saturating_add(stats.read_many_runs);
				collect.span_bytes = collect
					.span_bytes
					.saturating_add(stats.read_many_span_bytes);
				collect.prefetch_bytes = collect
					.prefetch_bytes
					.saturating_add(stats.read_plan_prefetch_bytes);
			}

			for (mode, sample) in [("sequential", &point), ("collect", &collect)] {
				let samples = u32::try_from(iters).unwrap_or(1);
				println!(
					"  {shape:<10} hit={hit:>3}% {mode:<10} {:>10.1} us  reads={:<5} \
					 get_many={:<5} runs={:<5} span={:<10} prefetch={:<10}",
					sample.elapsed.as_secs_f64() * 1_000_000.0 / f64::from(samples),
					sample.reads.checked_div(u64::from(samples)).unwrap_or(0),
					sample
						.get_many_calls
						.checked_div(u64::from(samples))
						.unwrap_or(0),
					sample.runs.checked_div(u64::from(samples)).unwrap_or(0),
					sample
						.span_bytes
						.checked_div(u64::from(samples))
						.unwrap_or(0),
					sample
						.prefetch_bytes
						.checked_div(u64::from(samples))
						.unwrap_or(0),
				);
			}
		}

		let _ = std::fs::remove_dir_all(&dir);
	}
}
