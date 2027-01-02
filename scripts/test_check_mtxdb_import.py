#!/usr/bin/env python3
# pylint: disable=missing-function-docstring,missing-class-docstring
"""Tests for scripts/check-mtxdb-import.py.

Run with: python3 -m unittest discover -s scripts -p 'test_*.py' -v
"""

from __future__ import annotations

import importlib.util
import json
import subprocess
import tempfile
import unittest
from pathlib import Path

SPEC = importlib.util.spec_from_file_location(
    "check_mtxdb_import", Path(__file__).with_name("check-mtxdb-import.py")
)
assert SPEC and SPEC.loader
CHECK = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CHECK)

SUCCESS = """\
imported 2 events, 2 auth closures
import: wall time 1.2s
import complete: 2 events, 2 auth closures
signature checks: 0 invalid signatures
"""

FAILED_INPUT = """\
imported 64700 events, 64700 auth closures
import: wall time 33.298279497s
Error: import completed with 1 failed input file(s)
"""


class InspectLogTests(unittest.TestCase):
    def test_successful_log_is_clean(self) -> None:
        failures, reviews = CHECK.inspect_log(SUCCESS, 2)
        self.assertEqual(failures, [])
        self.assertEqual(reviews, [])

    def test_failed_input_is_not_completion(self) -> None:
        failures, _ = CHECK.inspect_log(FAILED_INPUT, 64700)
        self.assertTrue(any("failed input" in line for line in failures), failures)
        self.assertTrue(any("import complete" in line for line in failures), failures)

    def test_missing_completion_line_fails(self) -> None:
        failures, _ = CHECK.inspect_log("imported 2 events\n", 2)
        self.assertTrue(any("import complete" in line for line in failures), failures)

    def test_event_count_must_match_the_export(self) -> None:
        failures, _ = CHECK.inspect_log(SUCCESS, 3)
        self.assertTrue(any("2 events" in line for line in failures), failures)

    def test_warnings_need_review(self) -> None:
        text = (
            SUCCESS
            + "  warning: 5 events have a prev event that is not in the export\n"
        )
        failures, reviews = CHECK.inspect_log(text, 2)
        self.assertEqual(failures, [])
        self.assertTrue(any("warning" in line for line in reviews), reviews)

    def test_error_lines_need_review(self) -> None:
        text = SUCCESS + "Error: signature sidecar unreadable\n"
        _, reviews = CHECK.inspect_log(text, 2)
        self.assertTrue(any("error" in line for line in reviews), reviews)


class GraphTests(unittest.TestCase):
    def test_clean_report_has_no_findings(self) -> None:
        report = """\
room:                !room:example.org
dangling targets:    0
edge mismatches:     0
room !room:example.org: 0 tracked gap(s)
"""
        self.assertEqual(CHECK.graph_findings(report), [])

    def test_non_zero_counts_are_findings(self) -> None:
        report = """\
dangling targets:    2
edge mismatches:     1
room !room:example.org: 3 tracked gap(s)
"""
        findings = CHECK.graph_findings(report)
        self.assertIn("dangling targets 2", findings)
        self.assertIn("edge mismatches 1", findings)
        self.assertIn("tracked gaps 3", findings)

    def test_missing_auth_graph_needs_review(self) -> None:
        report = "no auth-chain short ids recorded for this room\n"
        findings = CHECK.graph_findings(report)
        self.assertTrue(
            any("auth graph not recorded" in line for line in findings), findings
        )


class MetadataVerdictTests(unittest.TestCase):
    def test_legacy_flag_bytes_are_collected(self) -> None:
        verdicts = {"soft_failed": set(), "rejected": set()}
        row = bytearray(37)
        row[25] = 1
        CHECK.metadata_verdict_ids(bytes(row), "$soft", verdicts)
        row[25] = 0
        row[26] = 1
        CHECK.metadata_verdict_ids(bytes(row), "$rejected", verdicts)
        self.assertEqual(verdicts["soft_failed"], {"$soft"})
        self.assertEqual(verdicts["rejected"], {"$rejected"})

    def test_short_rows_are_ignored(self) -> None:
        verdicts = {"soft_failed": set(), "rejected": set()}
        CHECK.metadata_verdict_ids(b"short", "$event", verdicts)
        self.assertEqual(verdicts, {"soft_failed": set(), "rejected": set()})


class MetadataMirrorTests(unittest.TestCase):
    def write_metadata(self, version: int, include_timestamp: bool) -> Path:
        maps = [
            "eventid_pduid",
            "room_pducount_eventid",
            "roomid_pduleaves",
            "roomid_topologicalorder_pducount",
        ]
        if include_timestamp:
            maps.append("roomid_timestamp_pducount")
        rows = [
            {"type": "header", "format": "conduwuit-metadata/v1", "maps": maps},
            {
                "type": "record",
                "map": "global",
                "key_hex": b"version".hex(),
                "value_hex": version.to_bytes(8, "big").hex(),
            },
            {
                "type": "record",
                "map": "room_pducount_eventid",
                "key_hex": "00" * 16,
                "value_hex": b"$event".hex(),
            },
        ]
        for name in [
            "eventid_pduid",
            "roomid_pduleaves",
            "roomid_topologicalorder_pducount",
            *(["roomid_timestamp_pducount"] if include_timestamp else []),
        ]:
            rows.append(
                {
                    "type": "record",
                    "map": name,
                    "key_hex": "00",
                    "value_hex": "00",
                }
            )
        rows.append({"type": "end", "records": len(rows) - 1})
        handle = tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False)
        with handle:
            for row in rows:
                handle.write(json.dumps(row) + "\n")
        self.addCleanup(Path(handle.name).unlink, missing_ok=True)
        return Path(handle.name)

    def test_v19_timestamp_mirror_is_reported_unavailable(self) -> None:
        path = self.write_metadata(19, include_timestamp=False)
        _, _, version, _, _, unavailable = CHECK.inspect_metadata(path)
        self.assertEqual(version, "19")
        self.assertEqual(unavailable, ["roomid_timestamp_pducount"])

    def test_v20_requires_timestamp_mirror(self) -> None:
        path = self.write_metadata(20, include_timestamp=False)
        with self.assertRaisesRegex(CHECK.CheckError, "roomid_timestamp_pducount"):
            CHECK.inspect_metadata(path)


class ParsingTests(unittest.TestCase):
    def test_read_count_ignores_the_elapsed_time(self) -> None:
        result = subprocess.CompletedProcess(
            args=[],
            returncode=0,
            stdout="!room:example.org [present]: 1234 events (2.5ms)\n",
            stderr="",
        )
        self.assertEqual(CHECK.read_count(result, "present"), 1234)

    def test_eight_byte_version_is_big_endian(self) -> None:
        self.assertEqual(CHECK.decode_version((19).to_bytes(8, "big")), "19")

    def test_single_byte_version(self) -> None:
        self.assertEqual(CHECK.decode_version(bytes([19])), "19")


if __name__ == "__main__":
    unittest.main()
