#!/usr/bin/env python3
# pylint: disable=invalid-name,too-many-locals,too-many-branches,too-many-statements
# pylint: disable=too-many-nested-blocks
"""Read-only offline checks for a conduwuit-db-migrate export/import pair.

Checks the metadata bundle, room and signing-key JSONL, the import log, and
counts read back from mtxdb. It never writes to either database and never
prints metadata row contents: `global` can hold the server keypair, so only
the version value and migration marker names are reported.

Exit codes: 0 = clean, 1 = broken export or failed command, 2 = review needed.

Only version-19 sources are validated. A v20 database can still contain v19
layout rows, and version-based selection then drops or misreads verdicts, so a
newer source fails instead of producing a misleading pass. For v19 sources the
source `eventid_metadata` boolean verdicts are compared with the export flags.

This does not prove event identity or order, room state, extremities, or
client API behavior. Compare `/messages`, `/context`, jump-to-date, state,
and sync on the running server as described in
docs/development-gg/2026-11-30-mtxdb-migration-readiness.md.
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from collections import Counter
from pathlib import Path
from typing import Any, Iterator

REQUIRED_MIRRORS = {
    "eventid_pduid",
    "room_pducount_eventid",
    "roomid_pduleaves",
    "roomid_topologicalorder_pducount",
}
# Mirrors that only exist from a given source schema version onward. Older
# snapshots cannot have them, so their absence is reported as unavailable rather
# than aborting the checks that do not depend on them.
VERSIONED_MIRRORS = {
    "roomid_timestamp_pducount": 20,
}
GLOBAL_MARKER_PREFIXES = (b"migrate_", b"populate_", b"unify_", b"db_lt_")
FLAG_NAMES = ("present", "timeline", "outlier", "rejected", "soft-failed")

# `mtxdb room check` prints these labels and exits 0 even when the counts are
# non-zero; only a check that cannot run at all is an error.
GRAPH_LABELS = {
    "dangling targets",
    "unreadable records",
    "edge mismatches",
    "no event record",
    "unnamed short ids",
    "bad event records",
    "unreadable event records",
    "state events with no short id",
    "state members with no short id",
}


class CheckError(Exception):
    """An export or CLI result could not be checked safely."""


def is_int(value: Any) -> bool:
    """Whether value is an int, excluding bool (which subclasses int)."""
    return isinstance(value, int) and not isinstance(value, bool)


def records(path: Path) -> Iterator[tuple[int, dict[str, Any]]]:
    """Yield (line number, object) for each non-empty JSONL line."""
    try:
        stream = path.open(encoding="utf-8")
    except OSError as error:
        raise CheckError(f"cannot open {path}: {error}") from error
    with stream:
        for number, line in enumerate(stream, 1):
            line = line.strip()
            if not line:
                continue
            try:
                value = json.loads(line)
            except json.JSONDecodeError as error:
                raise CheckError(f"{path}:{number}: invalid JSON: {error}") from error
            if not isinstance(value, dict):
                raise CheckError(f"{path}:{number}: expected a JSON object")
            yield number, value


def decode_version(value: bytes) -> str:
    """Decode `global.version`; the server stores it as a big-endian u64."""
    if len(value) == 1:
        return str(value[0])
    if len(value) in (2, 8):
        # tools/conduwuit-db-migrate gates the v18 flags on an eight-byte
        # big-endian value, so multi-byte versions are big-endian too.
        return str(int.from_bytes(value, "big"))
    return f"unexpected {len(value)}-byte value"


def metadata_verdict_ids(
    value: bytes, event_id: str, verdicts: dict[str, set[str]]
) -> None:
    """Collect v18/v19 boolean verdicts from a raw eventid_metadata row.

    The legacy prefix is fixed-width: soft_failed is byte 25 and rejected is
    byte 26. This matches the exporter's offsets for pre-v20 rows. It is only
    used for a version-19 source; newer layouts store an enum there.
    """
    if len(value) > 26:
        if value[25]:
            verdicts["soft_failed"].add(event_id)
        if value[26]:
            verdicts["rejected"].add(event_id)


def inspect_metadata(
    path: Path,
) -> tuple[Counter[str], int, str, list[str], dict[str, set[str]], list[str]]:
    """Validate the metadata bundle and return maps, version, markers, verdicts."""
    rows: Counter[str] = Counter()
    verdicts: dict[str, set[str]] = {"soft_failed": set(), "rejected": set()}
    manifest: set[str] | None = None
    source_version = "missing"
    markers: set[str] = set()
    expected_records: int | None = None
    record_count = 0
    ended = False

    for number, row in records(path):
        kind = row.get("type")
        if number == 1:
            if kind != "header" or row.get("format") != "conduwuit-metadata/v1":
                raise CheckError(f"{path}: unsupported or missing metadata header")
            maps = row.get("maps")
            if not isinstance(maps, list) or not all(
                isinstance(name, str) for name in maps
            ):
                raise CheckError(f"{path}: malformed metadata map manifest")
            if len(set(maps)) != len(maps):
                raise CheckError(f"{path}: duplicate map in metadata manifest")
            manifest = set(maps)
            continue

        if ended:
            raise CheckError(f"{path}:{number}: records appear after the end record")
        if kind == "record":
            if manifest is None:
                raise CheckError(f"{path}:{number}: metadata header is missing")
            map_name = row.get("map")
            if not isinstance(map_name, str) or map_name not in manifest:
                raise CheckError(
                    f"{path}:{number}: record map is absent from the manifest"
                )
            try:
                key = bytes.fromhex(row["key_hex"])
                value = bytes.fromhex(row["value_hex"])
            except (KeyError, TypeError, ValueError) as error:
                raise CheckError(f"{path}:{number}: malformed record bytes") from error
            rows[map_name] += 1
            record_count += 1
            if map_name == "eventid_metadata":
                metadata_verdict_ids(
                    value, key.decode("utf-8", "replace"), verdicts
                )
            if map_name == "global":
                if key == b"version":
                    source_version = decode_version(value)
                elif key.startswith(GLOBAL_MARKER_PREFIXES):
                    try:
                        markers.add(key.decode("utf-8"))
                    except UnicodeDecodeError:
                        pass
        elif kind == "end":
            expected_records = row.get("records")
            if not is_int(expected_records) or expected_records != record_count:
                raise CheckError(
                    f"{path}:{number}: end count {expected_records!r} != {record_count} records"
                )
            ended = True
        else:
            raise CheckError(
                f"{path}:{number}: unexpected metadata record type {kind!r}"
            )

    if manifest is None or not ended:
        raise CheckError(f"{path}: missing header or final end record")
    if source_version == "missing":
        raise CheckError(f"{path}: no global.version row")
    source_number = int(source_version) if source_version.isdigit() else None
    unavailable: list[str] = []
    missing = set(REQUIRED_MIRRORS) - manifest
    for name, introduced in VERSIONED_MIRRORS.items():
        if name in manifest:
            continue
        if source_number is not None and source_number < introduced:
            unavailable.append(name)
        else:
            missing.add(name)
    if missing:
        raise CheckError(
            f"{path}: required timeline mirrors missing from manifest: {sorted(missing)}"
        )
    if rows["room_pducount_eventid"] == 0:
        raise CheckError(f"{path}: room_pducount_eventid has no rows")

    print(f"metadata records: {record_count}; source version: {source_version}")
    print("metadata migration markers: " + (", ".join(sorted(markers)) or "none found"))
    for name in sorted(REQUIRED_MIRRORS):
        print(f"  {name}: {rows[name]} rows")
    for name in sorted(unavailable):
        print(f"  {name}: unavailable in source schema {source_version} (not checked)")
    if source_version == "19":
        print(
            f"source verdict flags: {len(verdicts['rejected'])} rejected, "
            f"{len(verdicts['soft_failed'])} soft-failed"
        )
    return rows, record_count, source_version, sorted(markers), verdicts, unavailable


def inspect_room_file(
    path: Path,
) -> tuple[str, Counter[str], set[str], set[str]]:
    """Validate one room JSONL file and return its id, counts, and verdict ids."""
    count = 0
    flags: Counter[str] = Counter()
    verdicts = {"rejected": set(), "soft_failed": set()}
    event_ids: set[str] = set()
    room_id: str | None = None
    expected_events: int | None = None
    ended = False

    for number, row in records(path):
        kind = row.get("t")
        if number == 1:
            if kind != "header" or row.get("format") != "mtxdb-export/v1":
                raise CheckError(f"{path}: unsupported or missing room header")
            room_id = row.get("room_id")
            if not isinstance(room_id, str) or not room_id.startswith("!"):
                raise CheckError(f"{path}: invalid room id in header")
            expected_name = f"room-{room_id.encode().hex()}.jsonl"
            if path.name != expected_name:
                raise CheckError(f"{path}: filename does not match its room id")
            continue

        if ended:
            raise CheckError(f"{path}:{number}: records appear after the end record")
        if kind == "event":
            event_id = row.get("event_id")
            if not isinstance(event_id, str) or not event_id:
                raise CheckError(f"{path}:{number}: event has no event_id")
            if event_id in event_ids:
                raise CheckError(f"{path}:{number}: duplicate event_id {event_id}")
            event_ids.add(event_id)
            pdu = row.get("pdu")
            if not isinstance(pdu, dict):
                raise CheckError(f"{path}:{number}: event PDU is not an object")
            if "stream_ordering" in row and not is_int(row["stream_ordering"]):
                raise CheckError(f"{path}:{number}: stream_ordering is not an integer")
            if "depth" in row and not is_int(row["depth"]):
                raise CheckError(f"{path}:{number}: depth is not an integer")
            count += 1
            # The exporter only assigns a stream ordering to timeline events.
            flags["timeline"] += int(
                "stream_ordering" in row
                and not row.get("outlier")
                and not row.get("rejected")
            )
            # The importer stores rejected events as outliers even when the
            # source row did not carry the outlier flag.
            flags["outlier"] += int(bool(row.get("outlier")) or bool(row.get("rejected")))
            flags["rejected"] += int(bool(row.get("rejected")))
            flags["soft-failed"] += int(bool(row.get("soft_failed")))
            if row.get("rejected"):
                verdicts["rejected"].add(event_id)
            if row.get("soft_failed"):
                verdicts["soft_failed"].add(event_id)
        elif kind == "end":
            expected_events = row.get("events")
            if not is_int(expected_events) or expected_events != count:
                raise CheckError(
                    f"{path}:{number}: end count {expected_events!r} != {count} events"
                )
            ended = True
        else:
            raise CheckError(f"{path}:{number}: unexpected room record type {kind!r}")

    if room_id is None or not ended:
        raise CheckError(f"{path}: missing header or final end record")
    flags["present"] = count
    return room_id, flags, verdicts["rejected"], verdicts["soft_failed"]


def inspect_server_keys(path: Path, reviews: list[str]) -> int:
    """Validate server-keys.jsonl and return the number of permanent rows."""
    if not path.is_file():
        # The exporter removes the file when it writes no rows.
        reviews.append(
            f"{path}: missing; either the source had no cached keys or the export "
            "did not finish"
        )
        return 0
    count = 0
    origins: set[str] = set()
    for number, row in records(path):
        if row.get("t") != "server_keys":
            raise CheckError(
                f"{path}:{number}: unexpected record type {row.get('t')!r}"
            )
        for field in ("origin", "key_id", "key", "valid_until_ts"):
            if field not in row:
                raise CheckError(f"{path}:{number}: server key is missing {field}")
        count += 1
        if isinstance(row.get("origin"), str):
            origins.add(row["origin"])
    print(f"server keys: {count} permanent row(s) from {len(origins)} origin(s)")
    if count == 0:
        reviews.append(f"{path}: no signing-key rows")
    return count


def run_mtxdb(binary: str, args: list[str]) -> subprocess.CompletedProcess[str]:
    """Run a read-only mtxdb command and capture its output."""
    try:
        return subprocess.run(
            [binary, *args], check=False, capture_output=True, text=True
        )
    except OSError as error:
        raise CheckError(f"could not run {binary}: {error}") from error


def command_text(result: subprocess.CompletedProcess[str]) -> str:
    """Return combined stdout and stderr for an error message."""
    return (result.stdout + result.stderr).strip()


def read_count(result: subprocess.CompletedProcess[str], label: str) -> int:
    """Parse the count from `mtxdb room flags --count`."""
    if result.returncode != 0:
        raise CheckError(
            f"{label}: mtxdb exited {result.returncode}: {command_text(result)}"
        )
    # `mtxdb room flags --count` prints
    #   ROOM [flag]: N events (elapsed)
    # so take the number before "events", not the trailing duration.
    match = re.search(r"\]:\s*([0-9]+)\s+events\b", result.stdout)
    if match is None:
        match = re.search(r"([0-9]+)\s+events\b", result.stdout)
    if match is None:
        raise CheckError(f"{label}: expected a count, got {result.stdout.strip()!r}")
    return int(match.group(1))


def graph_findings(output: str) -> list[str]:
    """Extract non-zero findings from `mtxdb room check` output.

    The command prints a report and exits 0 even when a count is non-zero, so
    the exit status alone cannot be used.
    """
    findings: list[str] = []
    for line in output.splitlines():
        match = re.match(r"\s*([a-z][a-z _]+):\s+([0-9]+)\s*$", line)
        if match and match.group(1).strip() in GRAPH_LABELS and int(match.group(2)):
            findings.append(f"{match.group(1).strip()} {match.group(2)}")
        gaps = re.search(r"([0-9]+) tracked gap\(s\)", line)
        if gaps and int(gaps.group(1)):
            findings.append(f"tracked gaps {gaps.group(1)}")
        if "no auth-chain short ids recorded" in line:
            findings.append("auth graph not recorded (no auth-chain short ids)")
        if line.startswith(("DANGLING", "MISMATCH")):
            findings.append(line.strip()[:120])
    return findings


IMPORT_SUCCESS = re.compile(
    r"^\s*import complete:\s*([0-9]+)\s+events,\s*([0-9]+)\s+auth closures\s*$",
    re.MULTILINE,
)


def inspect_log(text: str, expected_events: int) -> tuple[list[str], list[str]]:
    """Compare an mtxdb import log with the expected event count.

    Returns (failures, reviews). A failed input, a missing success summary, or
    a summary whose event count differs from the export is a failure. Other
    warnings and error lines are review items.
    """
    failures: list[str] = []
    reviews: list[str] = []
    summaries = IMPORT_SUCCESS.findall(text)
    if not summaries:
        failures.append(
            "no successful `import complete: N events, N auth closures` line"
        )
    else:
        events = int(summaries[-1][0])
        if events != expected_events:
            failures.append(
                f"import log reports {events} events, export has {expected_events}"
            )
    failed_inputs = len(re.findall(r"(?i)failed input file", text))
    if failed_inputs:
        failures.append(f"log reports {failed_inputs} failed input file line(s)")
    errors = len(re.findall(r"(?im)^\s*error\b", text))
    warnings = len(re.findall(r"(?im)^\s*warning:", text))
    if errors and not failed_inputs:
        reviews.append(f"log has {errors} error line(s); read them")
    if warnings:
        reviews.append(
            f"log has {warnings} warning line(s); confirm the verdict and "
            "state-disagreement warnings are expected"
        )
    return failures, reviews


def check_log(
    path: Path, expected_events: int, failures: list[str], reviews: list[str]
) -> None:
    """Read an import log and record failures and review items."""
    if not path.is_file():
        failures.append(
            f"{path}: import log is missing; do not treat the import as complete"
        )
        return
    text = path.read_text(encoding="utf-8", errors="replace")
    log_failures, log_reviews = inspect_log(text, expected_events)
    failures.extend(f"{path}: {message}" for message in log_failures)
    reviews.extend(f"{path}: {message}" for message in log_reviews)
    summaries = IMPORT_SUCCESS.findall(text)
    print(
        "import log: "
        + (
            f"complete with {summaries[-1][0]} events"
            if summaries
            else "no successful completion line"
        )
        + f"; {len(re.findall(r'(?i)failed input file', text))} failed input line(s)"
        + f"; {len(re.findall(r'(?im)^\\s*warning:', text))} warning line(s)"
    )


def main() -> int:
    """Run the checks and return the process exit status."""
    parser = argparse.ArgumentParser(
        description="Offline, read-only checks for a conduwuit -> mtxdb import.",
        epilog="Exit 0 = clean, 1 = broken input or failed command, 2 = review needed.",
    )
    parser.add_argument(
        "--export-dir",
        "--export",
        dest="export_dir",
        type=Path,
        required=True,
        help="MIGRATE_OUT/export",
    )
    parser.add_argument(
        "--mtxdb-dir",
        "--mtxdb",
        dest="mtxdb_dir",
        type=Path,
        help="imported mtxdb directory (required unless --export-only)",
    )
    parser.add_argument(
        "--skip-room",
        action="append",
        default=[],
        metavar="ROOM_ID",
        help="room excluded from import; may repeat or be comma-separated",
    )
    parser.add_argument(
        "--log",
        type=Path,
        help="import log written by make migrate/import (required for a full check)",
    )
    parser.add_argument(
        "--mtxdb-bin", default="mtxdb", help="mtxdb executable (default: PATH)"
    )
    parser.add_argument(
        "--export-only",
        action="store_true",
        help="validate the export only; do not query mtxdb",
    )
    parser.add_argument(
        "--no-graph-check", action="store_true", help="skip mtxdb room check"
    )
    parser.add_argument(
        "--verbose", action="store_true", help="print one line per room"
    )
    args = parser.parse_args()

    export_dir = args.export_dir
    failures: list[str] = []
    reviews: list[str] = []
    skip = {
        room.strip()
        for value in args.skip_room
        for room in value.split(",")
        if room.strip()
    }

    try:
        _, _, source_version, _, metadata_verdicts, unavailable_mirrors = inspect_metadata(
            export_dir / "metadata.jsonl"
        )
        for mirror in unavailable_mirrors:
            reviews.append(
                f"metadata mirror {mirror} is unavailable in source schema "
                f"{source_version}; the corresponding checks were skipped"
            )
        room_dir = export_dir / "mtxdb"
        room_files = sorted(room_dir.glob("room-*.jsonl"))
        if not room_files:
            raise CheckError(f"{room_dir}: no room-*.jsonl files found")
        rooms: dict[str, Counter[str]] = {}
        export_rejected: set[str] = set()
        export_soft_failed: set[str] = set()
        for path in room_files:
            room_id, counts, rejected, soft_failed = inspect_room_file(path)
            if room_id in rooms:
                raise CheckError(f"duplicate room export for {room_id}")
            rooms[room_id] = counts
            export_rejected |= rejected
            export_soft_failed |= soft_failed
        unknown_skips = skip - rooms.keys()
        if unknown_skips:
            raise CheckError(
                f"skipped rooms have no export file: {sorted(unknown_skips)}"
            )
        imported = {room: counts for room, counts in rooms.items() if room not in skip}
        if not imported:
            raise CheckError("all room files are skipped; nothing to verify")
        expected_total = sum(counts["present"] for counts in imported.values())
        print(
            f"room files: {len(rooms)}; imported rooms expected: {len(imported)}; "
            f"skipped: {len(skip)}; expected events: {expected_total}"
        )
        if source_version != "19":
            failures.append(
                f"source version is {source_version}, not 19; this checker only "
                "validates the v19 layout. A v20 database can still contain v19 "
                "rows, in which case the version-based exporters and decoder drop "
                "or misread verdicts. Fix the layout detection before using this "
                "export."
            )
        else:
            for flag, exported in (
                ("rejected", export_rejected),
                ("soft_failed", export_soft_failed),
            ):
                source = metadata_verdicts[flag]
                missing = source - exported
                extra = exported - source
                if missing or extra:
                    sample = sorted(missing)[:3] + sorted(extra)[:3]
                    reviews.append(
                        f"{flag}: {len(missing)} source flag(s) missing from the "
                        f"export, {len(extra)} export flag(s) absent from source "
                        "metadata"
                        + (f" (e.g. {', '.join(sample)})" if sample else "")
                    )
        inspect_server_keys(room_dir / "server-keys.jsonl", reviews)
        if args.log is None:
            if not args.export_only:
                failures.append(
                    "--log is required for a full import check; pass the import log"
                )
        else:
            check_log(args.log, expected_total, failures, reviews)

        if not args.export_only:
            if args.mtxdb_dir is None:
                raise CheckError(
                    "--mtxdb-dir is required unless --export-only is given"
                )
            meta = run_mtxdb(args.mtxdb_bin, ["meta", "--dir", str(args.mtxdb_dir)])
            if meta.returncode != 0:
                raise CheckError(
                    f"mtxdb meta failed ({meta.returncode}): {command_text(meta)}"
                )
            print("mtxdb meta: opened successfully")

            actual_total = 0
            for room, wanted in sorted(imported.items()):
                if args.verbose:
                    print(room)
                actual: dict[str, int] = {}
                for flag in FLAG_NAMES:
                    result = run_mtxdb(
                        args.mtxdb_bin,
                        [
                            "room",
                            "flags",
                            "--dir",
                            str(args.mtxdb_dir),
                            room,
                            "--flag",
                            flag,
                            "--count",
                        ],
                    )
                    actual[flag] = read_count(result, f"{room} {flag}")
                    if flag == "present":
                        actual_total += actual[flag]
                        # Every exported event, including outliers and rejected
                        # events, should be present.
                        if actual[flag] != wanted[flag]:
                            failures.append(
                                f"{room}: present count export={wanted[flag]} mtxdb={actual[flag]}"
                            )
                    elif actual[flag] != wanted[flag]:
                        reviews.append(
                            f"{room}: {flag} count export={wanted[flag]} mtxdb={actual[flag]}"
                        )
                    if args.verbose:
                        print(f"  {flag}: export={wanted[flag]} mtxdb={actual[flag]}")

                if args.no_graph_check:
                    continue
                check = run_mtxdb(
                    args.mtxdb_bin,
                    [
                        "room",
                        "check",
                        "--dir",
                        str(args.mtxdb_dir),
                        "--auth",
                        "--prevs",
                        "--limit",
                        "10",
                        room,
                    ],
                )
                if check.returncode != 0:
                    failures.append(
                        f"{room}: room check exited {check.returncode}: {command_text(check)}"
                    )
                    continue
                findings = graph_findings(check.stdout)
                if findings:
                    reviews.append(
                        f"{room}: room check findings: {'; '.join(findings)}"
                    )
                if args.verbose:
                    for line in command_text(check).splitlines()[:20]:
                        print(f"  room check: {line}")

            if actual_total != expected_total:
                failures.append(
                    f"total present count export={expected_total} mtxdb={actual_total}"
                )

    except CheckError as error:
        failures.append(str(error))

    if failures:
        print("FAIL", file=sys.stderr)
        for failure in failures:
            print(f"  {failure}", file=sys.stderr)
        if reviews:
            print(f"Also needs review: {len(reviews)} item(s)", file=sys.stderr)
        return 1

    if reviews:
        print(f"NEEDS REVIEW: {len(reviews)} item(s)", file=sys.stderr)
        for review in reviews:
            print(f"  {review}", file=sys.stderr)
        return 2

    print(
        "Offline checks passed. Event identity/order, state, extremities, "
        "`/messages`, and sync remain unverified."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
