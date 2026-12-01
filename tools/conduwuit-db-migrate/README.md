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
event/DAG/signing-key families, and derived or obsolete maps. This includes the
legacy short-ID maps: mtxdb import builds its own short-ID index and state HAMTs
from event identities and event records, rather than importing the legacy
`shortstatehash_statediff` history or `roomid_shortstatehash` room selection.
The server's v23 migration also rebuilds state HAMTs from the imported timeline.
The `tokenids` search index is skipped; search scans event bodies directly and
v28 drops the map. Copying these maps would only inflate metadata.redb. Legacy
root-handle and HAMT-node maps are excluded because the importer and v23
generate the new state data. The membership cache, join/invite counts, server
lists, once-joined markers, relation index and referenced-event index are also
excluded: v23 reconciles membership from the rebuilt state and derives DAG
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

Archives made by an older build that excluded the legacy state maps cannot build
room state: v20 sees no `roomid_shortstatehash`, falls back to empty HAMT roots,
and leaves `roomid_roothandle` unwritten, so room-state reads fail with
`Missing state for ...`. Re-export the metadata with a current build.

## WombatX migration readiness (2026-11-30)

The exporter/importer pipeline exists, but the supplied artifacts are not a
production-ready cutover. In particular, the current export policy excludes the
server timeline maps `room_pducount_eventid`, `roomid_pduleaves`, and
`roomid_topologicalorder_pducount`. Server `/messages`, sync, room existence,
short-ID reindexing, and the v23/v29 state rebuild depend on timeline indexes
being readable. The mtxdb JSONL import alone does not populate these redb
indexes. Do not start a cutover server from an import until an end-to-end
rehearsal proves timeline and state reads work. The importer-created state HAMTs
are not a substitute for this server-side acceptance check.

### Source and artifact selection

- `/run/media/shane/shane4tb-ent/vps/wombatx/var/lib/conduwuit` and
  `.../_conduwuit.bak-2026-07-16-pre-massive-upgrade` are the Jun 30-era
  database; the latter is a byte-identical copy. Do not treat the July 16 label
  as a newer snapshot.
- `.../_conduwuit.bak-2026-10-14-original-maybe-but-idk` has files through Oct 7
  and newer schema maps, but its membership counts match the Jun 30 database.
  File dates do not prove it contains later writes. Establish from server
  history or event-level comparison whether it is the authoritative source
  before exporting.
- The June 15, June 16, and June 23 backups are historical evidence only.
- `.wombatx-restore/export` is a Jun 30-era 138-room / 1,036,611-event export
  with a 749 MB `metadata.jsonl`, but it predates the timeline-mirror and
  verdict-flag fixes and has no import target beside it. Recreate both metadata
  and mtxdb exports from the selected source.
- `.mtxdb-export-minic10y-2026-11-08` is a 17-room smoke-test set, not WombatX
  production data. Its import log includes a room without `m.room.create`; it
  also targets an older mtxdb build. Re-import only after rebuilding the tool
  and matching current mtxdb/server revisions.
- `.junk-mtxdb/.wombatx-restore` was made with beta.2 / `db.meta` v1 and is
  obsolete for the current beta.3 format.

The release exporter binary dated Nov 8 predates source changes from Nov 12 and
Nov 15. Rebuild from the current source before producing any evidence. The Oct
14 backup is the candidate source, pending confirmation it is not a re-copy.
Preserve all sources unchanged.

### Required work and acceptance gates

1. Resolve source authority by checking service history and comparing the Oct
   backup with the Jun 30 source at event/timeline level. Record the chosen
   snapshot and its identity before export.
2. Fix the missing-index contract. Either extend the import/recovery path to
   construct the required server timeline indexes from imported mtxdb events, or
   prove an alternative supported startup path. Do not blindly copy stale source
   indexes: imported verdicts can differ, and state rebuild may alter rejection
   flags. Test ordering, extremities, event verdicts and room state.
3. Decide where canonical room state is built. For a v19 metadata import, the
   server's v23 and v29 startup migrations rebuild state. Confirm both run
   successfully over imported timelines, or implement and document a compatible
   alternative; do not claim importer HAMTs satisfy this step.
4. Build a fresh exporter, export metadata plus room/key JSONL from the chosen
   source, and import into an empty target. Keep the three create-less rooms
   listed above explicitly skipped. Choose whether missing previous events are
   acceptable; use `--require-complete-prevs` if complete ancestry is a cutover
   requirement.
5. Start an isolated server copy with federation disabled. Require successful
   startup and v23/v29 completion; verify every expected room's timeline order,
   forward extremities, current state, rejected/soft-failed events, `/messages`,
   and sync behavior against the source. Investigate every mismatch and
   missing-prev warning. No current source-to-import comparison tool is
   documented, so retain scripts/results for these checks.
6. Cut over only after all checks pass. Keep the source snapshot and imported
   target untouched until rollback is no longer needed; rollback means restoring
   the original source database and configuration.

Readiness status: **blocked on timeline-index availability and an end-to-end
server rehearsal**, with source authority also unresolved. No supplied export or
old mtxdb database currently passes these gates.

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
