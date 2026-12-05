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


def _parse() -> argparse.Namespace:
    ap = argparse.ArgumentParser()
    ap.add_argument("--remote", default="rugmunch-b2")
    ap.add_argument("--days", type=int, default=90)
    ap.add_argument("--target", type=int, default=90)
    ap.add_argument("--chain", action="append", default=[])
    ap.add_argument("--json", action="store_true")
    return ap.parse_args()


def _window(days: int) -> tuple[dt.date, dt.date, list[str]]:
    end = dt.datetime.now(dt.UTC).date() - dt.timedelta(days=1)
    start = end - dt.timedelta(days=days - 1)
    return start, end, [d.isoformat() for d in _days_between(start, end)]


def _dataset_row(remote: str, chain: str, dataset: str, window: list[str]) -> dict:
    have_dirs = set(_lsf(remote, f"{BUCKET}/{chain}/{dataset}"))
    have = [d for d in window if d in have_dirs]
    return {
        "days": len(have),
        "first": have[0] if have else None,
        "last": have[-1] if have else None,
        "missing": len(window) - len(have),
    }


def _chain_report(remote: str, chain: str, window: list[str]) -> dict[str, dict]:
    return {d: _dataset_row(remote, chain, d, window) for d in _lsf(remote, f"{BUCKET}/{chain}")}


def _print_plain(report: dict, start: dt.date, end: dt.date, args: argparse.Namespace) -> None:
    print(f"window {start} .. {end} ({args.days}d), target {args.target}d")
    for chain, datasets in sorted(report.items()):
        worst = min((v["days"] for v in datasets.values()), default=0)
        print(f"{chain:<14} datasets={len(datasets):<3} worst={worst:>3}d")
        for name, v in sorted(datasets.items()):
            flag = "OK " if v["days"] >= args.target else "GAP"
            print(f"  {flag} {name:<22} {v['days']:>3}d  {v['first']}..{v['last']}")


def _build_report(remote: str, chains: list[str], window: list[str]) -> dict:
    return {chain: _chain_report(remote, chain, window) for chain in chains}


def _failures(report: dict, target: int) -> int:
    return sum(1 for datasets in report.values() for v in datasets.values() if v["days"] < target)


def main() -> int:
    args = _parse()
    start, end, window = _window(args.days)
    chains = args.chain or _lsf(args.remote, BUCKET)
    report = _build_report(args.remote, chains, window)
    if args.json:
        print(json.dumps({"window": [start.isoformat(), end.isoformat()], "chains": report}, indent=1))
    else:
        _print_plain(report, start, end, args)
    return 1 if _failures(report, args.target) else 0


if __name__ == "__main__":
    sys.exit(main())
