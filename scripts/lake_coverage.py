#!/usr/bin/env python3
"""Lake coverage — how many of the last N days exist in B2, per chain and dataset.

The 90-day lake is the product: `rmi-chain-lake-90d/parquet/<chain>/<dataset>/<date>/`.
This script answers, without reading the objects, "which days are missing" and
exits non-zero when a dataset is under target, so a timer can drive the backfill
from the same numbers a human reads.

Usage:
  python3 scripts/lake_coverage.py                       # table, exit 1 if any gap
  python3 scripts/lake_coverage.py --chain ethereum --json
  python3 scripts/lake_coverage.py --days 90 --target 90 --remote rugmunch-b2

Design notes:
- One B2 listing per (chain, dataset): `rclone lsf --dirs-only`, which is a
  delimiter listing, not a recursive scan — cheap even at 90 days x 8 datasets.
- Dates are the directory names; a day counts only when the directory exists AND
  it is inside the window ending yesterday (UTC). Today is never "missing".
- Chains/datasets are discovered from the bucket, so a new chain needs no edit.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import subprocess
import sys

BUCKET = "rmi-chain-lake-90d/parquet"


def _lsf(remote: str, path: str) -> list[str]:
    try:
        out = subprocess.run(
            ["rclone", "lsf", "--dirs-only", f"{remote}:{path}"],
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return []
    return [line.strip().rstrip("/") for line in out.stdout.splitlines() if line.strip()]


def _days_between(start: dt.date, end: dt.date):
    day = start
    while day <= end:
        yield day
        day += dt.timedelta(days=1)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--remote", default="rugmunch-b2")
    ap.add_argument("--days", type=int, default=90)
    ap.add_argument("--target", type=int, default=90)
    ap.add_argument("--chain", action="append", default=[])
    ap.add_argument("--json", action="store_true")
    args = ap.parse_args()

    end = dt.datetime.now(dt.UTC).date() - dt.timedelta(days=1)
    start = end - dt.timedelta(days=args.days - 1)
    window = list(_days_between(start, end))

    chains = args.chain or _lsf(args.remote, BUCKET)
    report: dict[str, dict[str, dict]] = {}
    failures = 0

    for chain in chains:
        datasets = _lsf(args.remote, f"{BUCKET}/{chain}")
        for dataset in datasets:
            have_dirs = set(_lsf(args.remote, f"{BUCKET}/{chain}/{dataset}"))
            have = [d for d in window if d.isoformat() in have_dirs]
            missing = [d.isoformat() for d in window if d.isoformat() not in have_dirs]
            report.setdefault(chain, {})[dataset] = {
                "days": len(have),
                "first": have[0].isoformat() if have else None,
                "last": have[-1].isoformat() if have else None,
                "missing": len(missing),
            }
            if len(have) < args.target:
                failures += 1

    if args.json:
        print(json.dumps({"window": [start.isoformat(), end.isoformat()], "chains": report}, indent=1))
    else:
        print(f"window {start} .. {end} ({args.days}d), target {args.target}d")
        for chain, datasets in sorted(report.items()):
            worst = min((v["days"] for v in datasets.values()), default=0)
            print(f"{chain:<14} datasets={len(datasets):<3} worst={worst:>3}d")
            for name, v in sorted(datasets.items()):
                flag = "OK " if v["days"] >= args.target else "GAP"
                print(f"  {flag} {name:<22} {v['days']:>3}d  {v['first']}..{v['last']}")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
