# mtxdb migration readiness (wombatx.me)

Date: 2026-11-30

This note records the state of the RocksDB → redb + mtxdb migration for the
`wombatx.me` database, the evidence from the supplied snapshots, and the runbook
for a fresh rehearsal. It supersedes the operational numbers in
`2026-10-27-mtxdb-content-hashes.md`; that note describes an mtxdb beta.2 run
whose database format is no longer readable by the current server.

## Verdict

The migration path is not ready for cutover. The missing timeline mirrors have
been addressed in the exporter, but the v19 metadata migration order also had to
be corrected before the server could safely rebuild its indexes.

The fixes now have three parts.

- `tools/conduwuit-db-migrate` now exports the legacy redb timeline mirrors
  `eventid_pduid`, `room_pducount_eventid`, `roomid_pduleaves`,
  `roomid_topologicalorder_pducount`, and `roomid_timestamp_pducount` in the
  metadata archive instead of treating them as mtxdb-owned. The current server
  read paths for `/messages`, sync, forward extremities, and the v20/v23/v29
  startup migrations still query those maps. mtxdb import continues to own the
  authoritative timeline and state; the redb maps are compatibility mirrors
  until every read path uses `TimelineAdapter`.
- The v20 `unify_raw_pdu_id_16_byte` migration now walks
  `room_pducount_eventid`, not just `eventid_pduid`. In this source
  `eventid_pduid` has 52,967 rows while the stream index has 654,682; walking
  only the locator map would leave most stream keys in the pre-v20 layout and
  make normal timeline ranges unreadable. The locator map is normalized first
  and then the stream pass writes canonical keys and locators. Rewrites and the
  completion marker are committed in one batch, so an interrupted start can
  safely retry from the original keys.
- The v21 `eventid_metadata` layout conversion now runs before the topological
  index and PDU-count migrations read metadata using the current layout. It
  identifies each row's v19/v20/current layout from the row bytes rather than
  from the source database version, so a v20 database whose rows are still in
  the v19 layout is not misread or overwritten with incorrect positions or lost
  redaction links. The rewrite and its marker are one transaction, so an
  interrupted start re-converts from the original legacy rows. The topological
  rebuild also stores `pdu_count` from each converted stream key, because the
  older locator-based backfill cannot cover the partial `eventid_pduid` map.

A new rehearsal and an open test are still required before cutover.

## Source inventory

All paths were inspected read-only. `ldb` was opened with a secondary path.

| Path                                                                 |  Schema | Rooms with members | Notes                                                                                                                                                    |
| -------------------------------------------------------------------- | ------: | -----------------: | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `vps/wombatx/var/lib/conduwuit`                                      |     v19 |                129 | Data through 2026-06-30. Same membership as the 07-16 copy.                                                                                              |
| `.../_conduwuit.bak-2026-07-16-pre-massive-upgrade`                  |     v19 |                129 | Same membership footprint as `conduwuit`; newest files 07-01.                                                                                            |
| `.../_conduwuit.bak-2026-10-14-original-maybe-but-idk`               |     v19 |                129 | Newest files 10-07; newer schema maps (`eventid_rejections`, `eventid_softfailed`). Contains stale `metadata.redb` and `mtxdb/` from an earlier attempt. |
| `.../_conduwuit.bak-2026-06-15-pre-v19-DB-upgrade`                   | pre-v19 |                  — | Useful only as historical verdict/key evidence.                                                                                                          |
| `.../_conduwuit.bak-2026-06-16-post-v19-DB-upgrade`                  |     v19 |                  — | Historical verdict evidence (`rejectedeventids`).                                                                                                        |
| `.../_conduwuit.bak-2026-06-23-pre-v19-2nd-upgrade-drop-sync-tokens` |     v19 |                  — | Older copy.                                                                                                                                              |

The 10-14 snapshot is the preferred source of record: it is the latest file
state and has the verdict maps the older copies lack. Its membership counts
match the June snapshot, so the old server appears not to have accepted new
rooms or members after June; confirm that the server was actually offline before
treating 10-07 as "latest data" rather than "latest file mtime".

Verified map counts in the 10-14 snapshot:

| Map                                |    Rows |
| ---------------------------------- | ------: |
| `room_pducount_eventid`            | 654,682 |
| `roomid_topologicalorder_pducount` | 876,764 |
| `eventid_pduid`                    |  52,967 |
| `roomid_pduleaves`                 |     185 |
| `roomid_timestamp_pducount`        |       0 |

The source `global.version` is 19. The v20 timeline conversions therefore run
during the first server start; the copied maps must be present for them to work.

## Existing exports and rehearsals

| Artifact                            | Contents                                                                  | Status                                                                                                                                                                                                                                                                                                                   |
| ----------------------------------- | ------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `.wombatx-restore/export`           | 138 rooms, 1,036,611 events, 12,938 signing keys, 749 MB `metadata.jsonl` | Redo. Produced before the timeline-mirror fix; its metadata manifest has no `eventid_pduid`, `room_pducount_eventid`, `roomid_pduleaves`, or `roomid_topologicalorder_pducount`, and no import target exists beside it.                                                                                                  |
| `.junk-mtxdb/.wombatx-restore`      | Completed 2026-10-27 import (1,036,607 events)                            | Obsolete. `db.meta` version 1 / mtxdb beta.2; current mtxdb cannot read it. Kept only for the 10-27 metrics.                                                                                                                                                                                                             |
| `.mtxdb-export-minic10y-2026-11-08` | 17 room files, 64,701 events; 2,200 permanent keys                        | Stale rehearsal. Imported 64,700 events and failed one room (`!eBgZCVRnRRkKchiYzS:monero.social`, no `m.room.create`). Its metadata.redb has no timeline mirrors. The database was created by a beta.3 build with no commit recorded and `mtxdb meta` reports unsupported sidecars/checkpoints. Re-run after rebuilding. |

Relevant minic10y import results: 0 content-differing events out of 3,459
content-hash mismatches, 0 signature verification failures, 35,395 late
verifications, 1,710 of 2,200 keys corroborated. These are useful baselines but
not a clean rehearsal because of the failed room and stale mtxdb format.

## Remaining decisions and gaps

1. **Source of record.** Use the 10-14 snapshot unless the live server accepted
   events after 2026-10-07. The June copies are not a substitute.
2. **Historical verdicts.** The exporter now reads the v18/v19 boolean flags in
   `eventid_metadata` (70 rejected, 257 soft-failed in the 10-14 snapshot) in
   addition to the `eventid_rejections`/`eventid_softfailed` code maps. Source
   soft-fail flags are retained by the importer. Source rejection claims are
   compared with the derived result for the import report; the importer
   re-derives rejections from auth, state, and signature checks. The older
   `rejectedeventids`/`adminrejectedeventids` maps hold about 4,300 additional
   historical rejections and 22 soft-fails, and the `--extra-rejected` /
   `--extra-soft-failed` union was removed on 2026-10-27. Decide whether that
   remaining set needs to be supplied as prior rejections to the importer or
   accepted as report-only history. Because v23/v29 rebuild state from the
   timeline, this is a correctness decision, not bookkeeping.
3. **State build cost.** The source starts at v19, so the server runs both v23
   and v29 state rebuilds. Use `--no-state-hamts` / `MIGRATE_NO_STATE_HAMTS=1`
   to avoid doing the same work once in the importer and twice in startup. Keep
   the default only if import-time state materialization is wanted as a
   cross-check.
4. **Export artifact.** Re-export. The existing `.wombatx-restore` export
   predates the 2026-11-15 exporter fixes and the timeline-mirror change.
5. **Release binary.** `tools/conduwuit-db-migrate/target/release` is older than
   the source. Rebuild it before exporting.
6. **Non-database payload.** Carry `media/` (918 MB), `archive/` (65 MB), the
   config, and the signing key. The runbook below only covers the database.
7. **Validation tooling.** `scripts/check-mtxdb-import.py` checks export
   completeness, the metadata version and migration markers, per-room
   event/verdict counts, signing-key rows, import-log completion, and
   `mtxdb room check` findings offline. It does not compare event identity or
   order, room state, extremities, `/messages`, or sync; the open test must.
   `mtxdb room check` prints findings and can still exit 0, so read the parsed
   report.
8. **Key history.** A raw SST strings scan for `servernamekeyid_response` has
   not been done. No such column family exists in any snapshot; this is optional
   recovery for events whose keys cannot be corroborated.
9. **Metadata row layouts.** The schema version does not determine the
   `eventid_metadata` layout: the `minic10y` source is version 20 and all of its
   rows are v19. The exporter and the v21 migration identify each row from its
   bytes, require every byte to be consumed, and stop on a row that fits no
   layout or more than one. This also covers a restart after the event-store
   SSOT migration, whose current-layout rows are now recognized. Exports made
   before this change from a version 20 source lack the old verdict flags and
   must be redone. v21 folds verdicts into `eventid_rejections` and
   `eventid_softfailed`, which v27 drops, so for an import the room export is
   what carries these verdicts. The SSOT step's own `fold_legacy_status` still
   reads only the v20 layout; its input maps are not exported, so this does not
   affect an import.

**Imported event bodies and failed rebuilds.** Exported bodies omit `event_id`
from room version 3 onwards; the server adds it when reading. If the v23 or v29
state rebuild fails for any room with timeline rows, startup stops without
advancing that version. There is no per-room override, and `yolo rebuild-state`
needs a running server; the startup log lists the rooms.

## Runbook

Paths below are examples. Do not point `MIGRATE_SRC` at a running server.

`make` includes `.env`, which sets `MIGRATE_SRC`, `MIGRATE_OUT`,
`MIGRATE_SERVER`, and `MIGRATE_SKIP_ROOMS`. The `export`/`make` commands below
therefore target whatever `.env` says unless the values are passed on the
command line. Run the sequence in one shell with `umask 077`: the export
contains the server keypair and login state.

```sh
cd /run/media/shane/shane4tb-ent/repos/congruent
umask 077

SRC=/run/media/shane/shane4tb-ent/vps/wombatx/var/lib/_conduwuit.bak-2026-10-14-original-maybe-but-idk
OUT=/run/media/shane/shane4tb-ent/.wombatx-migrate-2026-11-30
SERVER=wombatx.me
SKIP='!GmViaerQkRWufXAOKV:matrix.koolant.net,!KJCvzPiZICmWXQywiv:matrix.org,!mefQhZzgTaxNCNzAeK:kde.org'

M=(
  MIGRATE_SRC=$SRC
  MIGRATE_OUT=$OUT
  MIGRATE_SERVER=$SERVER
  "MIGRATE_SKIP_ROOMS=$SKIP"
  MIGRATE_NO_STATE_HAMTS=1
)
test ! -e "$OUT" || { echo "error: $OUT already exists; choose a fresh output directory" >&2; exit 1; }
echo "ok: $OUT does not exist"
```

1. Confirm `mtxdb --version` matches the `mtxdb` commit in `Cargo.lock`
   (`fe38c6e` at the time of writing).
2. Rebuild the migrator:

    ```sh
    cargo build --release --manifest-path tools/conduwuit-db-migrate/Cargo.toml
    ```

3. Review the source classification. All five timeline mirrors must say
   `redb candidate`, not `mtxdb`:

    ```sh
    tools/conduwuit-db-migrate/target/release/conduwuit-db-migrate list "$SRC" \
      | grep -E 'eventid_pduid|room_pducount_eventid|roomid_pduleaves|roomid_topologicalorder_pducount|roomid_timestamp_pducount'
    ```

4. Export. Preview first; the output directory must not exist:

    ```sh
    make -n migrate/export "${M[@]}"
    make migrate/export "${M[@]}"
    ```

    Check the metadata header includes the five mirrors, and check the mtxdb
    export has one `room-*.jsonl` per source room plus `server-keys.jsonl`.

5. Import metadata, then rooms and keys:

    ```sh
    make migrate/import "${M[@]}"
    ```

    `migrate/import` runs `import-meta` then `import-rooms`. The room import
    must finish with `import complete` and no failed input files. A failed room
    means no completion marker; do not start the server.

6. Run the offline checks. Exit 0 is clean, 1 is a broken export, a failed
   import (including any `failed input file` or missing completion line), or a
   failed command, and 2 lists count or graph differences that need review:

    ```sh
    python3 -I scripts/check-mtxdb-import.py \
      --export-dir "$OUT/export" \
      --mtxdb-dir "$OUT/new/var/lib/conduwuit/mtxdb" \
      --log "$OUT/import.log" \
      --skip-room "$SKIP"
    ```

    `--log` is required for a full check. Expect review items for timeline,
    rejected, or soft-failed counts, import warnings, and `mtxdb room check`
    findings; explain each against the source. The script never prints metadata
    row contents. It does not check event identity or order, room state,
    extremities, `/messages`, or sync.

7. Copy `media/`, `archive/`, the config, and the signing key into the new
   deployment. Do not copy the stale `metadata.redb`/`mtxdb/` from the source
   directory.

8. Open a copy of the new database, not the artifact intended for cutover:

    ```sh
    cp -a "$OUT/new" "$OUT/open-test"
    cat > "$OUT/open-test.toml" <<EOF
    [global]
    server_name = "$SERVER"
    database_path = "$OUT/open-test/var/lib/conduwuit"
    address = ["127.0.0.1"]
    port = 18008
    allow_federation = false
    EOF
    ```

    Run the server with no route to the network where possible (for example
    `unshare -r -n`, then `ip link set lo up`); otherwise at least disable
    federation. Point the log at `"$OUT/startup.log"`, record startup time and
    peak memory, and let v20→v29 finish. Check the migration messages in the
    acceptance checks below.

## Acceptance checks

- `scripts/check-mtxdb-import.py` exits 0, or every review item is explained. A
  pass covers only offline files, markers, counts, and graph findings.
- `mtxdb meta` opens the imported database without fatal format errors.
- The import marker is present and the room count matches the export minus the
  three skipped rooms.
- `metadata.redb` contains the five timeline mirrors; rows for
  `room_pducount_eventid` are non-zero.
- Startup logs `RawPduId unification complete` with roughly 654,682 stream rows
  for this source, not just the ~52,967 locator rows. That migration writes
  every key rewrite and its completion marker in one transaction, so an
  interrupted start leaves the keys untouched and may be retried; discard the
  copy only if it was first opened by an older build.
- Startup logs `Rewrote eventid_metadata rows in status-less layout.` before
  `Successfully populated topological index`, and the 257 soft-failed events are
  present in the rebuilt index rather than skipped. The topological step also
  stores `pdu_count` from each stream key, so normal events are not hidden from
  `/messages`; backfilled events keep it empty. About 61 timeline events have no
  metadata in this source and therefore no topological entry; confirm that is
  the known set.
- Sampled events that were redacted still resolve their redaction link, and
  stored timeline positions survive the conversion.
- A room-by-room `/messages` comparison against the copied timeline matches.
  Startup completing without errors does not catch missing positions.
- Startup reaches `DATABASE_VERSION` 29 with no schema-fingerprint error.
- For sampled rooms, the event ids in the copied `room_pducount_eventid` mirror
  match mtxdb's timeline for that room. If the import reports any new or forced
  rejections, confirm those events are absent from the copied timeline: the
  v23/v29 rebuild can clear rejection flags on timeline events.
- Backward `/messages` paging across the backfilled join point and a
  jump-to-date still resolve, which exercises the copied
  `roomid_topologicalorder_pducount` and `roomid_timestamp_pducount` indexes
  after the v20 key conversion.
- No room logs `Missing state`, `Failed to rebuild state`, or
  `mark_state_rebuild_pending` during v23/v29.
- Sampled rooms return `/messages`, current state, and sync results; forward
  extremities are non-empty.
- Rejected and soft-failed sets match the source (or the accepted loss is
  documented).
- The content-hash and signature sidecars are reviewed; no unexplained failures
  remain.

## Rollback

The source snapshot is never written. Keep it, the old server binary, and the
old config unchanged. Cut over by changing `database_path` to the new directory;
roll back by restoring the previous path and binary. Do not delete the old
snapshot until the new deployment has served production traffic long enough to
validate state and federation.
