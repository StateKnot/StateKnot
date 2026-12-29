#!/usr/bin/env python3
# Copyright 2026 StateKnot contributors
# SPDX-License-Identifier: Apache-2.0
"""Exercise the operator's storage growth CLI with PostgreSQL sample records."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest


CLI = Path(__file__).resolve().parents[3] / "scripts" / "verify-postgres-growth.py"


def sample(second, size):
    instant = f"2026-12-12T10:00:{second:02d}+00:00"
    return {
        "deployment_id": "growth-check", "database": "stateknot", "database_oid": 16384,
        "server_version_num": 170011, "in_recovery": False, "schema_version": 47,
        "started_at": instant, "sampled_at": instant, "database_bytes": size,
        "stateknot_relation_bytes": 50, "relation_count": 60,
    }


def with_wal(second, size):
    return {**sample(second, 100), "wal_directory_bytes": size,
            "postmaster_started_at": "2026-12-12T09:00:00+00:00"}


class PostgresStorageGrowthTests(unittest.TestCase):
    def run_cli(self, samples, capacity=110, growth=10, gap=10, extra=()):
        with tempfile.TemporaryDirectory() as directory:
            paths = []
            for i, record in enumerate(samples):
                path = Path(directory) / f"sample-{i}.json"
                path.write_text(json.dumps(record), encoding="utf-8")
                paths.append(path)
            return subprocess.run(
                [sys.executable, str(CLI), "--max-database-bytes", str(capacity),
                 "--max-growth-bytes", str(growth), "--max-gap-seconds", str(gap),
                 *extra, *paths],
                text=True, capture_output=True, check=False,
            )

    def test_equal_budgets_and_sampling_interval_pass(self):
        result = self.run_cli([sample(0, 100), sample(10, 110), sample(20, 100)])
        self.assertEqual(result.returncode, 0, result.stderr)
        report = json.loads(result.stdout)
        self.assertIs(report["passed"], True)
        self.assertEqual(report["peak_sampled_database_bytes"], 110)
        self.assertEqual(report["peak_growth_bytes"], 10)
        self.assertNotIn("wal_passed", report)

    def test_wal_peak_is_independent_of_database_growth_and_drain(self):
        records = [with_wal(0, 1000), with_wal(10, 1100), with_wal(20, 900)]
        for limit, growth, expected in [(1100, 100, 0), (1099, 100, 1), (1100, 99, 1)]:
            with self.subTest(limit=limit, growth=growth):
                result = self.run_cli(records, extra=("--max-wal-directory-bytes", str(limit),
                                                      "--max-wal-growth-bytes", str(growth)))
                self.assertEqual(result.returncode, expected, result.stderr)
                report = json.loads(result.stdout)
                self.assertIs(report["database_passed"], True)
                self.assertIs(report["wal_passed"], expected == 0)
                self.assertIs(report["passed"], expected == 0)
                self.assertEqual(report["baseline_wal_directory_bytes"], 1000)
                self.assertEqual(report["peak_sampled_wal_directory_bytes"], 1100)
                self.assertEqual(report["drained_wal_directory_bytes"], 900)
                self.assertEqual(report["peak_wal_growth_bytes"], 100)

    def test_wal_pass_does_not_mask_database_failure(self):
        records = [with_wal(0, 1000), with_wal(10, 1000), with_wal(20, 1000)]
        result = self.run_cli(records, capacity=99, extra=(
            "--max-wal-directory-bytes", "1000", "--max-wal-growth-bytes", "0"))
        self.assertEqual(result.returncode, 1, result.stderr)
        report = json.loads(result.stdout)
        self.assertIs(report["database_passed"], False)
        self.assertIs(report["wal_passed"], True)
        self.assertIs(report["passed"], False)

    def test_wal_samples_require_both_budgets_and_one_server_lifetime(self):
        records = [with_wal(0, 1000), with_wal(10, 1000), with_wal(20, 1000)]
        budgets = ("--max-wal-directory-bytes", "1000", "--max-wal-growth-bytes", "0")
        for flags in ((), budgets[:2], budgets[2:], (*budgets[:3], "-1")):
            with self.subTest(flags=flags):
                self.assertEqual(self.run_cli(records, extra=flags).returncode, 2)
        invalid = [
            sample(10, 100),
            {**sample(10, 100), "wal_directory_bytes": 1000},
            {**records[1], "postmaster_started_at": "2026-12-12T10:00:05Z"},
            {**records[1], "postmaster_started_at": "2026-12-12T10:00:11Z"},
        ]
        invalid.extend({**records[1], "wal_directory_bytes": n}
                       for n in (0, -1, None, True, "1000", 1.5))
        for replacement in invalid:
            with self.subTest(replacement=replacement):
                result = self.run_cli([records[0], replacement, records[2]], extra=budgets)
                self.assertEqual(result.returncode, 2, result.stdout)
                self.assertEqual(result.stdout, "")

    def test_postgres_fractional_seconds_with_trailing_zeroes_omitted(self):
        records = [sample(0, 100), sample(10, 110), sample(20, 100)]
        for record, fraction in zip(records, (".77758", ".7775", ".7")):
            for key in ("started_at", "sampled_at"):
                record[key] = record[key].replace("+00:00", fraction + "+00:00")
        result = self.run_cli(records)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_draining_preserves_either_budget_failure(self):
        for capacity, growth in [(109, 10), (110, 9)]:
            with self.subTest(capacity=capacity, growth=growth):
                result = self.run_cli([sample(0, 100), sample(10, 110), sample(20, 90)],
                                      capacity, growth)
                self.assertEqual(result.returncode, 1, result.stderr)
                report = json.loads(result.stdout)
                self.assertIs(report["passed"], False)
                self.assertEqual(report["drained_database_bytes"], 90)
                self.assertEqual(report["peak_growth_bytes"], 10)

    def test_identity_change_invalidates_the_window(self):
        for key, other in [("database", "elsewhere"), ("database_oid", 16385),
                           ("deployment_id", "other"), ("server_version_num", 160015),
                           ("in_recovery", True)]:
            with self.subTest(key=key):
                result = self.run_cli([sample(0, 100), {**sample(10, 110), key: other},
                                       sample(20, 100)])
                self.assertEqual(result.returncode, 2, result.stdout)

    def test_missing_malformed_and_overlapping_timestamps(self):
        for key, value in [("sampled_at", None), ("started_at", "no timestamp"),
                           ("started_at", "2026-12-12T10:00:10"),
                           ("started_at", "2026-12-12T10:00:00Z")]:
            with self.subTest(key=key, value=value):
                middle = sample(10, 110)
                if value is None:
                    del middle[key]
                else:
                    middle[key] = value
                result = self.run_cli([sample(0, 100), middle, sample(20, 100)])
                self.assertEqual(result.returncode, 2, result.stdout)

    def test_gap_over_limit_or_nonpositive_limit_is_incomplete(self):
        for gap in (10, 0, -1):
            with self.subTest(gap=gap):
                result = self.run_cli([sample(0, 100), sample(10, 110), sample(21, 100)], gap=gap)
                self.assertEqual(result.returncode, 2, result.stdout)

    def test_single_byte_above_binary64_precision_is_counted(self):
        baseline = 2**53
        result = self.run_cli([sample(0, baseline), sample(10, baseline + 1), sample(20, baseline)],
                              capacity=baseline + 1, growth=0)
        self.assertEqual(result.returncode, 1, result.stderr)
        report = json.loads(result.stdout)
        self.assertEqual(report["peak_sampled_database_bytes"], baseline + 1)
        self.assertEqual(report["peak_growth_bytes"], 1)


if __name__ == "__main__":
    unittest.main()
