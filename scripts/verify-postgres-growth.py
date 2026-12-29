#!/usr/bin/env python3
# Copyright 2026 StateKnot contributors
# SPDX-License-Identifier: Apache-2.0
"""Compare consecutive storage-growth.psql samples against an operator's window budgets."""

import argparse
import json
import sys
from datetime import datetime, timedelta
from pathlib import Path


def integer(value, name):
    if type(value) is not int or value < 0:
        raise ValueError(f"{name} must be a nonnegative integer")
    return value


def utc(value):
    if not isinstance(value, str):
        raise ValueError("sample timestamps must be strings")
    # PostgreSQL omits trailing zeroes from fractional seconds.
    pattern = "%Y-%m-%dT%H:%M:%S.%f%z" if "." in value else "%Y-%m-%dT%H:%M:%S%z"
    instant = datetime.strptime(value, pattern)
    if instant.utcoffset() != timedelta(0):
        raise ValueError("sample timestamps must have a UTC offset of zero")
    return instant


def verify(args):
    limit = integer(args.max_database_bytes, "max-database-bytes")
    growth_limit = integer(args.max_growth_bytes, "max-growth-bytes")
    include_wal = args.max_wal_directory_bytes is not None or args.max_wal_growth_bytes is not None
    if include_wal:
        wal_limit = integer(args.max_wal_directory_bytes, "max-wal-directory-bytes")
        wal_growth_limit = integer(args.max_wal_growth_bytes, "max-wal-growth-bytes")
    if args.max_gap_seconds <= 0:
        raise ValueError("max-gap-seconds must be positive")
    if len(args.samples) < 3:
        raise ValueError("supply the baseline, at least one workload sample and the drained sample")

    scope = None
    previous_start = None
    last_end = None
    for path in args.samples:
        sample = json.loads(path.read_text(encoding="utf-8"))
        observed = integer(sample["database_bytes"], "database_bytes")
        relations = integer(sample["stateknot_relation_bytes"], "stateknot_relation_bytes")
        count = integer(sample["relation_count"], "relation_count")
        oid = integer(sample["database_oid"], "database_oid")
        version = integer(sample["server_version_num"], "server_version_num")
        if not all((observed, relations, count, oid)) or version // 10000 not in (16, 17):
            raise ValueError(f"{path}: incomplete PostgreSQL size sample")
        if integer(sample["schema_version"], "schema_version") != 47 or type(sample["in_recovery"]) is not bool:
            raise ValueError(f"{path}: unexpected schema or recovery state")
        for field in ("deployment_id", "database"):
            if not isinstance(sample[field], str) or not sample[field]:
                raise ValueError(f"{path}: missing {field}")
        identity = (sample["deployment_id"], sample["database"], oid, version, sample["in_recovery"])
        start, end = utc(sample["started_at"]), utc(sample["sampled_at"])
        if include_wal:
            wal_bytes = integer(sample["wal_directory_bytes"], "wal_directory_bytes")
            boot = utc(sample["postmaster_started_at"])
            if not wal_bytes or boot > start:
                raise ValueError(f"{path}: invalid WAL directory sample or server start time")
            identity += (boot,)
            if scope is None:
                wal_baseline = wal_peak = wal_bytes
            else:
                wal_peak = max(wal_peak, wal_bytes)
        elif "wal_directory_bytes" in sample or "postmaster_started_at" in sample:
            raise ValueError(f"{path}: supply both WAL budgets for samples that include WAL")
        if end < start or (last_end is not None and start <= last_end):
            raise ValueError(f"{path}: overlapping or unordered samples")
        if previous_start is not None and (start - previous_start).total_seconds() > args.max_gap_seconds:
            raise ValueError(f"{path}: missing coverage between samples")
        if scope is None:
            scope, baseline, peak, first = identity, observed, observed, start
        elif identity != scope:
            raise ValueError(f"{path}: database, node role, server version or start time changed")
        peak = max(peak, observed)
        previous_start, last_end = start, end
    passed = peak <= limit and peak - baseline <= growth_limit
    report = {
        "deployment_id": scope[0],
        "database": scope[1],
        "database_oid": scope[2],
        "server_version_num": scope[3],
        "in_recovery": scope[4],
        "start": first.isoformat(),
        "end": last_end.isoformat(),
        "samples": len(args.samples),
        "max_gap_seconds": args.max_gap_seconds,
        "baseline_database_bytes": baseline,
        "peak_sampled_database_bytes": peak,
        "drained_database_bytes": observed,
        "peak_growth_bytes": peak - baseline,
        "max_database_bytes": limit,
        "max_growth_bytes": growth_limit,
        "passed": passed,
    }
    if include_wal:
        wal_passed = wal_peak <= wal_limit and wal_peak - wal_baseline <= wal_growth_limit
        report.update({
            "postmaster_started_at": boot.isoformat(),
            "baseline_wal_directory_bytes": wal_baseline,
            "peak_sampled_wal_directory_bytes": wal_peak,
            "drained_wal_directory_bytes": wal_bytes,
            "peak_wal_growth_bytes": wal_peak - wal_baseline,
            "max_wal_directory_bytes": wal_limit,
            "max_wal_growth_bytes": wal_growth_limit,
            "database_passed": passed,
            "wal_passed": wal_passed,
            "passed": passed and wal_passed,
        })
    print(json.dumps(report))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--max-database-bytes", type=int, required=True)
    parser.add_argument("--max-growth-bytes", type=int, required=True)
    parser.add_argument("--max-wal-directory-bytes", type=int,
                        help="peak local WAL directory size (requires --max-wal-growth-bytes)")
    parser.add_argument("--max-wal-growth-bytes", type=int,
                        help="peak WAL directory growth from baseline (requires --max-wal-directory-bytes)")
    parser.add_argument("--max-gap-seconds", type=int, required=True)
    parser.add_argument("samples", nargs="+", type=Path, help="JSON files in collection order")
    try:
        sys.exit(verify(parser.parse_args()))
    except (KeyError, TypeError, AttributeError, ValueError, OSError) as error:
        parser.exit(2, f"invalid storage-growth evidence: {error}\n")
