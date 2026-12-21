#!/usr/bin/env python3
"""Backfill the 90-day lake from the old chain-data/parquet bucket.

Copies missing days (where lake_coverage reports gaps) from the legacy
b2-crypt-v2:chain-data/parquet bucket to rugmunch-b2:rmi-chain-lake-90d/parquet.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
import subprocess
import sys
from pathlib import Path

logger = logging.getLogger(__name__)

OLD_REMOTE = "b2-crypt-v2:chain-data/parquet"
NEW_REMOTE = "rugmunch-b2:rmi-chain-lake-90d/parquet"
# fleet-infra's parquet tooling dir: $FLEET_PARQUET_DIR, else the sibling repo.
# Never a literal server path: this repo is public and the methodology gate
# rejects the internal /srv/<a>/<b> shape in committed code (2026-12-20).
PARQUET_TOOLS_DIR = Path(
    os.environ.get(
        "FLEET_PARQUET_DIR", str(Path(__file__).resolve().parents[2] / "fleet-infra" / "scripts" / "parquet")
    )
)
SPEC_PATH = PARQUET_TOOLS_DIR / "spec.tsv"


def _parse_spec() -> list[dict]:
    """Parse spec.tsv into list of table configs."""
    tables = []
    for line in SPEC_PATH.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split("\t")
        if len(parts) >= 5:
            tables.append(
                {
                    "table": parts[0],
                    "cursor": parts[1],
                    "chain_col": parts[2],
                    "mode": parts[3],
                    "time_col": parts[4],
                }
            )
    return tables


def _get_chains() -> list[str]:
    """Get chain list from parquet-chains.sh."""
    script = PARQUET_TOOLS_DIR / "lib" / "parquet-chains.sh"
    if not script.exists():
        return []
    result = subprocess.run(["bash", "-c", f"source {script} && pd_chains"], capture_output=True, text=True, timeout=30)
    if result.returncode != 0:
        return []
    return [c for c in result.stdout.strip().split() if c]


def _lsf_dirs(remote: str, path: str) -> set[str]:
    """List directories under remote:path."""
    try:
        out = subprocess.run(
            ["rclone", "lsf", "--dirs-only", f"{remote}:{path}"],
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        logger.warning("lsf_dirs_failed", remote=remote, path=path)
        return set()
    return {line.strip().rstrip("/") for line in out.stdout.splitlines() if line.strip()}


def _lsf_files(remote: str, path: str) -> set[str]:
    """List files under remote:path (recursive)."""
    try:
        out = subprocess.run(
            ["rclone", "lsf", "--files-only", "--recursive", f"{remote}:{path}"],
            capture_output=True,
            text=True,
            timeout=60,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        logger.warning("lsf_files_failed", remote=remote, path=path)
        return set()
    return {line.strip() for line in out.stdout.splitlines() if line.strip()}


def _copy_object(remote_src: str, path_src: str, remote_dst: str, path_dst: str, dry_run: bool = False) -> bool:
    """Copy one object using rclone copyto."""
    cmd = ["rclone", "copyto", f"{remote_src}:{path_src}", f"{remote_dst}:{path_dst}", "--s3-no-check-bucket"]
    if dry_run:
        print(f"  DRY-RUN: {' '.join(cmd)}")
        return True
    try:
        result = subprocess.run(cmd, capture_output=True, text=True, timeout=120, check=False)
        return result.returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        logger.warning("rclone_copyto_failed", src=path_src, dst=path_dst)
        return False


def _copy_many(prefix_old: str, dest: str, files: list[str], dry_run: bool) -> tuple[int, int]:
    """Copy every file of one old-bucket prefix; returns (copied, failed)."""
    copied = failed = 0
    for f in files:
        if _copy_object(OLD_REMOTE, f"{prefix_old}/{f}", NEW_REMOTE, f"{dest}/{f}", dry_run):
            copied += 1
        else:
            failed += 1
    return copied, failed


def _old_layout_files(chain: str, table: str, day: str) -> list[tuple[str, list[str]]]:
    """The old-bucket layouts that hold files for one day: (prefix, files) list."""
    y, m, d = day[:4], day[5:7], day[8:10]
    out: list[tuple[str, list[str]]] = []
    for prefix in (f"{chain}/{table}/{day}", f"{chain}/{y}/{m}/{d}"):
        files = _lsf_files(OLD_REMOTE, prefix)
        if files:
            out.append((prefix, files))
    return out


def _copy_day(chain: str, table: str, day: str, new_path: str, dry_run: bool) -> tuple[int, int]:
    """Copy the first old layout that answers; (0, N) when the day is unrecoverable."""
    failed = 0
    for prefix, files in _old_layout_files(chain, table, day):
        copied, bad = _copy_many(prefix, new_path, files, dry_run)
        failed += bad
        if copied:
            return copied, failed
    return 0, failed + 1


def _backfill_table(
    chain: str, table: str, mode: str, missing_days: list[str], dry_run: bool = False
) -> tuple[int, int]:
    """Backfill one chain/table for missing days.
    Returns (copied_count, failed_count)."""
    copied = failed = 0
    for day in missing_days:
        new_path = f"{chain}/{table}/{day}"
        if _lsf_dirs(NEW_REMOTE, new_path):
            continue
        day_copied, day_failed = _copy_day(chain, table, day, new_path, dry_run)
        copied += day_copied
        failed += day_failed
        if day_failed:
            print(f"  MISSING in old bucket: {chain}/{table}/{day}")
    return copied, failed


def _parse(argv: list[str] | None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Backfill 90-day lake from old bucket")
    ap.add_argument("--start", default="2026-09-20", help="Start date (inclusive)")
    ap.add_argument("--end", default="2026-12-18", help="End date (inclusive)")
    ap.add_argument("--chain", action="append", default=[], help="Specific chains (default: all)")
    ap.add_argument("--table", action="append", default=[], help="Specific tables (default: all)")
    ap.add_argument("--dry-run", action="store_true", help="Show what would be copied")
    ap.add_argument("--json", action="store_true", help="Output JSON summary")
    return ap.parse_args(argv)


def _window(start: dt.date, end: dt.date) -> list[str]:
    """ISO dates of ``[start, end]`` inclusive."""
    return [(start + dt.timedelta(days=i)).isoformat() for i in range((end - start).days + 1)]


def _select_tables(names: list[str]) -> list[dict]:
    """spec.tsv tables, narrowed to ``names`` when given."""
    tables = _parse_spec()
    if not names:
        return tables
    return [t for t in tables if t["table"] in names]


def _units_for(mode: str, chains: list[str]) -> list[str]:
    """Which chain units a spec table is laid out by (per-chain / solana / global)."""
    if mode == "per-chain":
        return chains
    if mode == "solana":
        return ["solana"] if "solana" in chains else []
    if mode in ("global", "snapshot"):
        return ["_global"]
    return []


def _missing_days(chain: str, table: str, window: list[str]) -> list[str]:
    """Window days whose lake directory is absent for this chain/table."""
    return [day for day in window if not _lsf_dirs(NEW_REMOTE, f"{chain}/{table}/{day}")]


def _still_missing(chain: str, table: str, missing: list[str]) -> list[str]:
    """Days still absent after a backfill attempt (the unrecoverable list)."""
    return [day for day in missing if not _lsf_dirs(NEW_REMOTE, f"{chain}/{table}/{day}")]


def _print_header(start: dt.date, end: dt.date, window: list[str], chains: list[str], tables: list[dict]) -> None:
    print(f"Window: {start} .. {end} ({len(window)} days)")
    print(f"Chains: {len(chains)} ({', '.join(chains[:5])}{'...' if len(chains) > 5 else ''})")
    print(f"Tables: {len(tables)} from spec.tsv")
    print(f"Old remote: {OLD_REMOTE}")
    print(f"New remote: {NEW_REMOTE}")
    print()


def _print_summary(copied: int, failed: int, unrecoverable: list[str], *, json_out: bool) -> None:
    print()
    print("=== SUMMARY ===")
    print(f"Objects copied: {copied}")
    print(f"Objects failed: {failed}")
    if unrecoverable:
        print(f"Unrecoverable (missing in old bucket): {len(unrecoverable)}")
        for m in unrecoverable:
            print(f"  {m}")
    if json_out:
        print(json.dumps({"copied": copied, "failed": failed, "unrecoverable": unrecoverable}, indent=1))


def _run_table(t: dict, chains: list[str], window: list[str], args: argparse.Namespace) -> tuple[int, int, list[str]]:
    """All chains of one spec table: (copied, failed, unrecoverable days)."""
    copied = failed = 0
    unrecoverable: list[str] = []
    for chain in _units_for(t["mode"], chains):
        missing = _missing_days(chain, t["table"], window)
        if not missing:
            continue
        print(f"Backfilling {chain}/{t['table']}: {len(missing)} missing days")
        c, f = _backfill_table(chain, t["table"], t["mode"], missing, args.dry_run)
        copied += c
        failed += f
        if f and not args.dry_run:
            unrecoverable.extend(_still_missing(chain, t["table"], missing))
    return copied, failed, unrecoverable


def main(argv: list[str] | None = None) -> int:
    args = _parse(argv)
    start = dt.date.fromisoformat(args.start)
    end = dt.date.fromisoformat(args.end)
    window = _window(start, end)
    tables = _select_tables(args.table)
    chains = args.chain or _get_chains()
    _print_header(start, end, window, chains, tables)
    copied = failed = 0
    unrecoverable: list[str] = []
    for t in tables:
        c, f, u = _run_table(t, chains, window, args)
        copied += c
        failed += f
        unrecoverable.extend(u)
    _print_summary(copied, failed, unrecoverable, json_out=args.json)
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
