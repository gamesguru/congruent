# conduwuit-db-migrate

This migration utility is an isolated Cargo workspace, excluded from the
production workspace so its RocksDB dependency is never resolved by normal
server builds. It exports legacy metadata maps for redb and converts legacy
RocksDB room events and cached signing keys into the `mtxdb-export/v1` JSONL
format consumed by `mtxdb import`.

The metadata archive is UTF-8 JSONL (`conduwuit-metadata/v1`). Keys and values
are hex encoded so arbitrary RocksDB bytes round-trip exactly. The final `end`
record includes the row count; import rejects a truncated or malformed archive.
redb records use the production table name and composite-key encoding from
`src/database/engine/redb.rs`.

Export defaults to every source column family except `default`, the mtxdb-owned
event/DAG/signing-key families, and derived or obsolete maps. The legacy current
state tables (`roomid_shortstatehash` and `shortstatehash_statediff`) and the
short-ID maps needed to resolve them are exported for v23: startup imports the
short-ID mappings into mtxdb, and v23 uses the legacy current state as
provisional current state only for rooms whose timeline history is incomplete.
Their histories are never trusted as verified state, and v25/v26 retire the maps
after v23. Both directions of the short-ID maps are needed, because old servers
could allocate several IDs for one event or state key. The server's v23
migration also rebuilds state HAMTs from the imported timeline. The `tokenids`
search index is skipped; search scans event bodies directly and v28 drops the
map. Legacy root-handle and HAMT-node maps are excluded because the importer and
v23 generate the new state data. The membership cache, join/invite counts,
server lists, once-joined markers, relation index and referenced-event index are
also excluded: v23 reconciles membership from the rebuilt state and derives DAG
indexes from event bodies. The `list` command shows the classification before
export.

The legacy timeline mirrors are the exception: `eventid_pduid`,
`room_pducount_eventid`, `roomid_pduleaves`, `roomid_topologicalorder_pducount`,
and `roomid_timestamp_pducount` are exported even though mtxdb's importer writes
the authoritative timeline. The current server read paths for `/messages`, sync,
forward extremities, and the v20/v23/v29 startup migrations still read those
redb maps, so omitting them leaves imported rooms with no readable timeline.
They are derived from the same events and can be dropped once every read path
moves to `TimelineAdapter`.

Explicit map names can select a subset, but mtxdb-owned and skipped families are
refused. The importer refuses to overwrite an existing redb destination and
publishes the completed temporary database by rename. Stop the source homeserver
before exporting so RocksDB is a stable snapshot; the tool opens it through a
secondary RocksDB instance and never writes to it. `stats` reports the room
membership, once-joined and server-list row counts of a source store without
exporting it.

To reclaim space in an existing metadata database after the server has cleared
or dropped legacy maps, stop the server and run:

```text
cargo run --manifest-path tools/conduwuit-db-migrate/Cargo.toml -- \
  compact /path/to/database/metadata.redb
```

Compaction opens the redb file directly and may take a while on a large file. It
rewrites the file and can temporarily grow to roughly twice the database's size,
so ensure about one database-size of free space is available. Do not run it
while the server is using that database.

`audit-state` opens an original RocksDB snapshot read-only (secondary instance)
and audits its legacy per-event state associations without converting it. The
legacy `shorteventid_shortstatehash` association is the state **before** each
event, so the reader resolves each `shortstatehash_statediff` parent chain,
replays authorized state from the event DAG (including state resolution at
merges), and compares the replay's pre-event state with the stored association.
It reports verified, mismatched, missing, unresolved, unauthorized and
unverifiable events separately, supports `--room <room_id>`, `--rooms-file
<path>` (one room per line, ignoring blank lines and `#` comments),
`--samples <n>`, and can write every non-verified event to JSONL with
`--suspects <path>`. `--jobs <n>` runs rooms with bounded parallelism while
sharing one snapshot index, `--checkpoint <jsonl>` records completed rooms,
and `--resume` skips them (discarding only a truncated trailing checkpoint
line). Output and suspect order remain deterministic by short room id.
Preloading the primary PDU column family is opt-in through `--pdu-cache-mb
<n>` (default 0); it trades memory for sequential reads on full audits.
`--trace-room <room_id> --trace-output <path>` writes mismatch diagnostics and
reverse matches of mismatched legacy state digests against every replay
pre/post-event snapshot for one room, truncating the output file and failing
the audit on trace I/O errors. `--state-output <path>` writes one JSONL record
per replayed room event (`state_before` and `state_after` LtHash digests,
authorization result, type/key/depth metadata) plus a final `final_state`
record for the resolved forward-extremity tips, for migration comparison; it
requires a single `--room` and `--jobs 1`. Unreadable timeline rows or event
bodies are counted as inventory errors and do not abort the scan. The report
includes phase timings, PDU preload counters, and fork/replay counters for
profiling.

```text
cargo run --manifest-path tools/conduwuit-db-migrate/Cargo.toml -- \
  audit-state /run/media/shane/shane4tb-ent/vps/wombatx/var/lib/conduwuit \
  --rooms-file /tmp/wombatx-rooms.txt --jobs 4 \
  --checkpoint /tmp/wombatx-state-progress.jsonl --resume \
  --samples 20 --suspects /tmp/wombatx-state-suspects.jsonl
```

`export-mtxdb` writes one `room-<hex room id>.jsonl` per room plus
`server-keys.jsonl`. It understands both the legacy `pduid_pdu` /
`eventid_outlierpdu` layout and the newer `eventid_pdu` layout. It infers the
homeserver name from the server part of IDs in `userid_password`, and requires
those IDs to agree. Federated user rows can make that ambiguous; pass the
configured server name as the optional third argument in that case. The PDU
body's own `event_id` is authoritative if a legacy index disagrees.

Room event records contain the PDU and its graph references. The exporter
preserves outlier, rejection, and soft-fail metadata where the source database
has it; the importer derives rejection verdicts from event data and available
checks, while retaining source soft-fail verdicts. Pre-v20 boolean flags in
`eventid_metadata` are exported as code-less verdicts; the per-event
`eventid_rejections`/`eventid_softfailed` code maps are exported with their
codes when present. Legacy cached keys are exported as permanent keys; no notary
payload is synthesized.

Only `eventid_pduid` and `room_pducount_eventid` place an event in the timeline.
A `pduid_pdu` body that neither mentions is exported without a position, and its
source key and old position are listed in `unindexed-events.ndjson`. That file is
a report, not an import input. If both indexes are empty the export is refused.

```text
cargo run --manifest-path tools/conduwuit-db-migrate/Cargo.toml -- \
  list /run/media/shane/shane4tb-ent/vps/wombatx/var/lib/conduwuit

cargo run --manifest-path tools/conduwuit-db-migrate/Cargo.toml -- \
  export-mtxdb /run/media/shane/shane4tb-ent/vps/wombatx/var/lib/conduwuit \
  /tmp/wombatx-mtxdb-export

cargo run --manifest-path tools/conduwuit-db-migrate/Cargo.toml -- \
  export /run/media/shane/shane4tb-ent/vps/wombatx/var/lib/conduwuit \
  /tmp/wombatx-metadata.jsonl

cargo run --manifest-path tools/conduwuit-db-migrate/Cargo.toml -- \
  import /tmp/wombatx-metadata.jsonl \
  /tmp/wombatx-redb/metadata.redb

# Import every room file and the keys file in one invocation. State HAMTs are
# built from the events by default. The import marker is only written when the
# complete set succeeds.
mtxdb import --dir /path/to/new-database/mtxdb /tmp/wombatx-mtxdb-export/*.jsonl

# Optional: skip state HAMTs and let the server's v23 migration rebuild them.
mtxdb import --no-state-hamts --dir /path/to/new-database/mtxdb /tmp/wombatx-mtxdb-export/*.jsonl
```

The exporter refuses an existing output directory and never writes to the
RocksDB source. Do not start the new server until both the redb metadata import
and the complete mtxdb import have succeeded.

Archives made by an older build that excluded the legacy state maps cannot
recover rooms whose timeline history is incomplete: v23 has no
`roomid_shortstatehash` / `shortstatehash_statediff` fallback for them and
leaves their current state incomplete. Re-export the metadata with a current
build so those maps and the legacy short-ID mappings are present.

## WombatX migration readiness (2026-11-30)

The current exporter includes the legacy timeline mirrors, converts pre-v20
metadata before the topological rebuild, and repairs timeline positions during
that rebuild. The runbook, known limitations, and acceptance checks live in
[`docs/development-gg/2026-11-30-mtxdb-migration-readiness.md`](../../docs/development-gg/2026-11-30-mtxdb-migration-readiness.md).

Cutover is still gated on a fresh rehearsal. Do not blindly copy stale source
indexes: imported verdicts can differ from the source, and the v23/v29 state
rebuild may change rejection flags. Test ordering, extremities, verdicts, room
state, `/messages`, and sync against the source. The three create-less rooms
below remain excluded.

Rebuild the exporter from the current checkout, export both metadata and
room/key JSONL from the chosen source, import into an empty target, and start an
isolated server copy with federation disabled before cutting over.

After the import, `scripts/check-mtxdb-import.py` (read-only) validates the
export files, metadata version and markers, per-room counts, signing-key rows,
the import log, and `mtxdb room check` findings. It does not replace the
room-by-room `/messages`, state, extremity, and sync comparison.

## Rooms that cannot be imported

`mtxdb import` refuses a room file with no valid `m.room.create` event, and
without a create event the run ends with no completion marker. Exclude those
rooms (`MIGRATE_SKIP_ROOMS` for `make migrate/import`).

The `wombatx.me` export contained three such rooms. Each holds only `leave`
events for `@shane:wombatx.me` (outliers from invites that were declined or
never joined), and none has a `roomid_shortroomid` entry:

| Room                                     | Events   | Status  |
| ---------------------------------------- | -------- | ------- |
| `!GmViaerQkRWufXAOKV:matrix.koolant.net` | 1 leave  | skipped |
| `!KJCvzPiZICmWXQywiv:matrix.org`         | 1 leave  | skipped |
| `!mefQhZzgTaxNCNzAeK:kde.org`            | 2 leaves | skipped |

Their create and auth events were not stored in the source database or in the
`vps16-dev`, `vps16-dev-2026-02-06` and `vps151-nightly` dumps. Fetching them
over federation was tried and failed:

- As `nutra.tk` (signed request accepted): `matrix.koolant.net`, `matrix.org`
  and `kde.org` each answered `403 M_FORBIDDEN "Host not in room."` to both
  `/backfill` and `/event/{id}`.
- As `wombatx.me`: `matrix.org` answered `401 M_UNAUTHORIZED` because the old
  server was offline and its signing key could not be fetched; `kde.org` timed
  out.

Servers only release a room's events to a server that is in the room, so these
can be recovered only from a server or account that is currently joined. Losing
them changes no room state.
