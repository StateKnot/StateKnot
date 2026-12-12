#!/usr/bin/env python3
# Copyright 2026 StateKnot contributors
# SPDX-License-Identifier: Apache-2.0
"""Run the operator's S3 measurement script with native AWS CLI response shapes."""
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import tempfile
import unittest


CLI = Path(__file__).resolve().parents[3] / "scripts" / "measure-s3-storage-growth.sh"
TYPES = ["StandardStorage", "StandardIAStorage"]


def mock_aws(args):
    fixture = json.loads(Path(os.environ["FIXTURE"]).read_text())
    if "get-caller-identity" in args:
        return {"Account": os.environ["OWNER"]}
    if "head-bucket" in args:
        assert args[-4:] == ["--bucket", "growth", "--expected-bucket-owner", os.environ["OWNER"]]
        return {"BucketRegion": os.environ["REGION"]}
    if "list-metrics" in args:
        assert "--no-paginate" not in args
        assert args[args.index("--dimensions") + 1] == "Name=BucketName,Value=growth"
        return {"Metrics": [
            {"Namespace": "AWS/S3", "MetricName": "BucketSizeBytes", "Dimensions": [
                {"Name": "BucketName", "Value": "growth"}, {"Name": "StorageType", "Value": item}
            ]} for item in fixture["listed"]
        ]}
    assert "get-metric-data" in args
    assert args[args.index("--metric-data-queries") + 1] == "file://queries.json"
    series = []
    for query in json.loads(Path("queries.json").read_text()):
        stat = query["MetricStat"]
        dimensions = {item["Name"]: item["Value"] for item in stat["Metric"]["Dimensions"]}
        kind = dimensions["StorageType"]
        is_count = kind == "AllStorageTypes"
        assert stat["Metric"]["Namespace"] == "AWS/S3" and dimensions["BucketName"] == "growth"
        assert stat["Metric"]["MetricName"] == ("NumberOfObjects" if is_count else "BucketSizeBytes")
        assert stat["Unit"] == ("Count" if is_count else "Bytes")
        assert stat["Period"] == 86400 and stat["Stat"] == "Average"
        values = fixture["values"].get(kind, [])
        # CloudWatch can return both result series and their samples out of order.
        series.append({"Id": query["Id"], "StatusCode": "Complete", "Values": values[::-1],
                       "Timestamps": fixture["days"][:len(values)][::-1]})
    return {"MetricDataResults": series[::-1]}


class S3StorageGrowthTests(unittest.TestCase):
    def measure(self, *, declared=TYPES, listed=TYPES, values=None, days_ago=5):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            # Launch this fixture through the same AWS command line the operator uses.
            fake = directory / "aws"
            command = shlex.join([sys.executable, str(Path(__file__).resolve()), "--mock-aws"])
            fake.write_text(f'#!/bin/sh\nexec {command} "$@"\n')
            fake.chmod(0o700)
            start = datetime.now(timezone.utc).date() - timedelta(days=days_ago)
            days = [(start + timedelta(days=i)).isoformat() + "T00:00:00Z" for i in range(3)]
            fixture = directory / "fixture.json"
            series = {"AllStorageTypes": [2, 4, 3], "StandardStorage": [11, 18, 16],
                      "StandardIAStorage": [5, 12, 11]}
            series.update(values or {})
            fixture.write_text(json.dumps({"listed": listed, "values": series, "days": days}))
            evidence = directory / "evidence"
            env = dict(os.environ, PATH=str(directory) + os.pathsep + os.environ["PATH"],
                       FIXTURE=str(fixture), OWNER="012345678901", REGION="us-east-1", BUCKET="growth",
                       START_DAY=start.isoformat(), END_DAY=(start + timedelta(days=3)).isoformat(),
                       MAX_BYTE_GROWTH="14", MAX_OBJECT_GROWTH="2", STORAGE_TYPES=json.dumps(declared),
                       EVIDENCE_DIR=str(evidence))
            result = subprocess.run(["bash", str(CLI)], env=env, capture_output=True, text=True)
            report = evidence / "report.json"
            return result, json.loads(report.read_text()) if report.exists() and report.stat().st_size else None

    def test_all_tiers_and_inclusive_budgets(self):
        result, report = self.measure()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual([r["bytes"] for r in report["daily"]], [16, 30, 27])
        self.assertEqual([r["objects"] for r in report["daily"]], [2, 4, 3])
        self.assertIs(report["passed"], True)

    def test_omitted_published_tier_even_if_unknown_to_local_catalogue(self):
        result, report = self.measure(listed=TYPES + ["NewStorage"])
        self.assertNotEqual(result.returncode, 0)
        self.assertIsNone(report)

    def test_omitted_tier_with_data_before_discovery(self):
        result, report = self.measure(listed=TYPES[:1], declared=TYPES[:1])
        self.assertNotEqual(result.returncode, 0)
        self.assertIsNone(report)

    def test_missing_sample_in_declared_tier(self):
        result, report = self.measure(values={"StandardIAStorage": [5, 12]})
        self.assertNotEqual(result.returncode, 0)
        self.assertIsNone(report)

    def test_drained_byte_or_object_peak_still_fails(self):
        for values in [{"StandardStorage": [11, 19, 16]}, {"AllStorageTypes": [2, 5, 3]}]:
            with self.subTest(values=values):
                result, report = self.measure(values=values)
                self.assertNotEqual(result.returncode, 0)
                self.assertIs(report["passed"], False)

    def test_discovery_cannot_cover_a_stale_window(self):
        result, report = self.measure(days_ago=16)
        self.assertNotEqual(result.returncode, 0)
        self.assertIsNone(report)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--mock-aws"]:
        print(json.dumps(mock_aws(sys.argv[2:])))
    else:
        unittest.main()
