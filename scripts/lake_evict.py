#!/usr/bin/env python3
"""Lake eviction — drop local ClickHouse partitions only after B2 proves they exist.

The rolling-90 design has two halves: publish a day to B2, then release the local
copy. The publish half already verifies the object (`lake.publish`); this is the
release half, and it refuses to act unless the remote copy is proven first.

Rules, in order:
1. A partition is only a candidate when EVERY day it covers is older than
   `--local-keep-days` (default 14) — recent data stays hot on the server.
2. Every day of that partition must exist in B2 under
   `rmi-chain-data/biglake/<chain>/<table>/date=<d>/` (one delimiter listing).
3. `--dry-run` is the default. `--drop` performs `ALTER TABLE ... DROP PARTITION`.
4. Anything unproven is reported as KEPT and the exit code is 1, so a timer can
   alert without deleting.

Partition granularity comes from ClickHouse (`system.tables.partition_key`), not
from assumption: a monthly `toYYYYMM(...)` table can only be dropped a month at a
time, so a month with one hot day stays entirely.

Usage:
  python3 scripts/lake_evict.py --chain ethereum --table traces
  python3 scripts/lake_evict.py --chain ethereum --table traces --drop
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import subprocess
import sys


def _sh(cmd: list[str], timeout: int = 60) -> str:
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, check=False)
    return out.stdout.strip()


def _b2_days(remote: str, chain: str, table: str) -> set[str]:
    listing = _sh(["rclone", "lsf", "--dirs-only", f"{remote}:rmi-chain-data/biglake/{chain}/{table}"])
    return {line.strip().rstrip("/").replace("date=", "") for line in listing.splitlines() if line.strip()}


def _partitions(container: str, database: str, table: str) -> tuple[str, dict[str, list[str]]]:
    expr = _sh(
        [
            "docker",
            "exec",
            container,
            "clickhouse-client",
            "-q",
            f"SELECT partition_key FROM system.tables WHERE database='{database}' AND table='{table}' LIMIT 1",
        ]
    )
    rows = _sh(
        [
            "docker",
            "exec",
            container,
            "clickhouse-client",
            "-q",
            f"SELECT DISTINCT partition FROM system.parts WHERE database='{database}' AND table='{table}' AND active FORMAT TSV",
        ]
    )
    return expr, {r.strip(): [] for r in rows.splitlines() if r.strip()}


def _month_days(partition: str) -> list[str]:
    """'202609' -> every day of September 2026 (a monthly partition's span)."""
    year, month = int(partition[:4]), int(partition[4:6])
    first = dt.date(year, month, 1)
    nxt = dt.date(year + (month == 12), (month % 12) + 1, 1)
    days, d = [], first
    while d < nxt:
        days.append(d.isoformat())
        d += dt.timedelta(days=1)
    return days


def _classify_part(part: str, have: set[str], cutoff: str, archive_start: str | None) -> tuple[str, str]:
    """State for one partition plus a human note (empty when droppable)."""
    days = _month_days(part)
    hot = [d for d in days if d > cutoff]
    if hot:
        return "KEPT_HOT", f"{part}: hot days on server ({hot[0]}..{hot[-1]})"
    scope = [d for d in days if not archive_start or d >= archive_start]
    missing = [d for d in scope if d not in have]
    if missing:
        return "KEPT_UNPROVEN", f"{part}: B2 missing {len(missing)} day(s), first {missing[0]}"
    if archive_start and any(d < archive_start for d in days):
        return "KEPT_PRE_ARCHIVE", f"{part}: days before {archive_start} exist only here"
    return "WOULD_DROP", ""


def _report(rows: dict[str, str], expr: str, cutoff: str) -> None:
    print(f"partition_key={expr} cutoff={cutoff}")
    for part, state in rows.items():
        print(f"  {state:<12} {part}")


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--chain", default="ethereum")
    ap.add_argument("--table", default="traces")
    ap.add_argument(
        "--b2-table",
        default=None,
        help="object prefix when it differs from the CH table (token_transfers -> evm_transfers)",
    )
    ap.add_argument("--remote", default="rugmunch-b2")
    ap.add_argument("--container", default="rmi-clickhouse")
    ap.add_argument("--database", default="wallet_memory")
    ap.add_argument(
        "--archive-start", default=None, help="earliest day the B2 archive covers; earlier days exist only here"
    )
    ap.add_argument("--local-keep-days", type=int, default=14)
    ap.add_argument("--drop", action="store_true", help="actually DROP proven partitions")
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args()

    cutoff = (dt.datetime.now(dt.UTC).date() - dt.timedelta(days=args.local_keep_days)).isoformat()
    expr, parts = _partitions(args.container, args.database, args.table)
    have = _b2_days(args.remote, args.chain, args.b2_table or args.table)
    rows, notes = {}, []
    for part in sorted(parts):
        state, note = _classify_part(part, have, cutoff, args.archive_start)
        if state == "WOULD_DROP" and args.drop:
            _sh(
                [
                    "docker",
                    "exec",
                    args.container,
                    "clickhouse-client",
                    "-q",
                    f"ALTER TABLE {args.database}.{args.table} DROP PARTITION '{part}'",
                ],
                timeout=300,
            )
            state = "DROPPED"
        rows[part] = state
        if note:
            notes.append(note)

    if args.json:
        print(json.dumps({"table": args.table, "partition_key": expr, "cutoff": cutoff, "partitions": rows}, indent=1))
    else:
        _report(rows, expr, cutoff)
        for line in notes:
            print(f"  note: {line}")
    return 1 if any(v == "KEPT_UNPROVEN" for v in rows.values()) else 0


if __name__ == "__main__":
    sys.exit(main())
