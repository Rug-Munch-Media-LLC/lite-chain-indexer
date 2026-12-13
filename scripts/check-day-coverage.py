#!/usr/bin/env python3
"""Day-coverage gate — fail when a served chain is missing a day in the window.

WHY THIS EXISTS (measured 2026-12-13, the bug this gate prevents)
------------------------------------------------------------------
`wallet_memory.evm_transfers` looked healthy by every surface metric and was
not. It held 682M rows and fresh partitions, while **44 of the last 90 days did
not exist for any chain**: every chain's `block_timestamp` range STARTED on
2026-11-01 (bsc 2026-10-24). 332,190,356 rows carried a `block_timestamp`
before 2026-11-16 but an `ingested_at` on or after 2026-11-16 — they are LATE
ARRIVALS, backfilled months after the fact.

So coverage MUST be measured on `block_timestamp` (when the block happened),
never on partition date or `ingested_at` (when the row landed). A partition
counter says "46 days present"; the truth was "46 of 90". That is the exact
substitution this gate makes impossible.

SECOND TRAP: THE LAKE IS NOT BLOCK-DAY DATA
-------------------------------------------
The 90-day lake (`rmi-chain-lake-90d/parquet/<chain>/evm_transfers/<date>/`)
is an **arrival delta**: its manifest reports `export_mode: arrival_cursor`,
`cursor_col: ingested_at`, and its own note says the retention gate must refuse
it for a drop. Polygon's `2026-12-12` partition held rows whose
`block_timestamp` spanned 2026-11-22..2026-12-13. A day-shaped directory name
is NOT a block-day, so the lake cannot backfill history — it is a delta of what
arrived that day.

The older archive (`rmi-chain-data/parquet/<chain>/`) DOES hold real block-day
parquet, in three shapes that all appear in the bucket:
    <chain>/<YYYY-MM-DD>/<chain>_<YYYY-MM-DD>[-partNN].parquet
    <chain>/2026/<MM>/<DD>/<HH>/<chain>_<YYYY-MM-DD>.parquet   (hourly spool)
and it is itself partial: measured 2026-12-13, `2026/10/` was empty and
`2026-10-01/` held 0 files. That is why `--source-check` separates "we failed
to load this day" from "no source ever had this day".

USAGE
    python3 scripts/check-day-coverage.py                      # gate; exit 1 on any gap
    python3 scripts/check-day-coverage.py --chain bsc --json
    python3 scripts/check-day-coverage.py --source-check --lake /var/data/b2-mount

EXIT CODES
    0  every chain has all N days and a tip of today-1
    1  a gap: a missing day, or a tip behind today-1
    2  UNKNOWN: the measurement itself failed (creds, network, query error).
       An unreadable truth is never a pass.

Credentials: CH_HOST / CH_USER / CH_PASSWORD (or the CLICKHOUSE_ aliases);
CH_PORT defaults to 8123, the HTTP interface (9000 is the native protocol and
will not answer a plain GET).
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request

DEFAULT_DATABASE = "wallet_memory"
DEFAULT_TABLE = "evm_transfers"
DEFAULT_DAYS = 90
UNKNOWN_EXIT = 2


class CoverageError(RuntimeError):
    """The measurement could not be taken — never treated as a pass."""


def _config() -> dict[str, str]:
    return {
        "host": os.getenv("CH_HOST") or os.getenv("CLICKHOUSE_HOST") or "127.0.0.1",
        "port": os.getenv("CH_PORT") or os.getenv("CLICKHOUSE_PORT") or "8123",
        "user": os.getenv("CH_USER") or os.getenv("CLICKHOUSE_USER") or "default",
        "password": os.getenv("CH_PASSWORD") or os.getenv("CLICKHOUSE_PASSWORD") or "",
        "database": os.getenv("CH_DATABASE") or os.getenv("CLICKHOUSE_DATABASE") or DEFAULT_DATABASE,
    }


def query(cfg: dict[str, str], sql: str) -> list[list[str]]:
    """Run one SQL statement over the ClickHouse HTTP interface."""
    params = urllib.parse.urlencode(
        {"user": cfg["user"], "password": cfg["password"], "database": cfg["database"]}
    )
    url = f"http://{cfg['host']}:{cfg['port']}/?{params}"
    try:
        body = urllib.request.urlopen(url, data=sql.encode(), timeout=180).read().decode()
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode(errors="replace").strip().splitlines()
        raise CoverageError(f"clickhouse rejected the query: {detail[0] if detail else exc}") from exc
    except (urllib.error.URLError, OSError) as exc:
        raise CoverageError(f"clickhouse unreachable at {cfg['host']}:{cfg['port']}: {exc}") from exc
    return [line.split("\t") for line in body.splitlines() if line]


def window(days: int, today: dt.date) -> list[str]:
    """The gate window: `days` days ending yesterday (today is never missing)."""
    end = today - dt.timedelta(days=1)
    start = end - dt.timedelta(days=days - 1)
    return [(start + dt.timedelta(days=i)).isoformat() for i in range(days)]


def loaded_days(cfg: dict[str, str], table: str, day_window: list[str]) -> dict[str, set[str]]:
    """Distinct block_timestamp days per chain inside the window.

    Grouping on `toDate(block_timestamp)` is the entire point: grouping on the
    partition or on `ingested_at` reports arrival, and arrival is what lied.
    """
    sql = (
        f"SELECT chain, toDate(block_timestamp) AS d FROM {cfg['database']}.{table} "
        f"WHERE block_timestamp >= toDate('{day_window[0]}') "
        f"AND block_timestamp < toDate('{day_window[-1]}') + 1 "
        "GROUP BY chain, d FORMAT TSV"
    )
    days: dict[str, set[str]] = {}
    for row in query(cfg, sql):
        if len(row) >= 2:
            days.setdefault(row[0], set()).add(row[1])
    if not days:
        raise CoverageError(f"{table} returned no rows in {day_window[0]}..{day_window[-1]}")
    return days


def lake_days(root: str, chain: str, table: str) -> set[str]:
    """Day directories in the 90-day lake mount (arrival deltas, not block-days)."""
    try:
        names = os.listdir(os.path.join(root, chain, table))
    except OSError:
        return set()
    return {n.removeprefix("date=") for n in names if len(n.removeprefix("date=")) == 10}


def archive_days(chain: str, remote: str) -> set[str]:
    """Block-day parquet dates in the archive bucket, across all three layouts.

    A date counts only when at least one parquet OBJECT exists under it — an
    empty directory is not data (measured: `2026-10-01/` held 0 files).
    """
    try:
        out = subprocess.run(
            ["rclone", "lsf", "-R", "--files-only", f"{remote}:rmi-chain-data/parquet/{chain}/"],
            capture_output=True,
            text=True,
            timeout=300,
            check=False,
        ).stdout
    except (OSError, subprocess.TimeoutExpired):
        return set()
    found: set[str] = set()
    for line in out.splitlines():
        if not line.endswith(".parquet"):
            continue
        parts = line.split("/")
        for i, part in enumerate(parts[:-1]):
            if len(part) == 10 and part[4] == "-" and part[:4] == "2026":
                found.add(part)
                break
            if part == "2026" and i + 2 < len(parts):
                month, day = parts[i + 1], parts[i + 2]
                if len(month) == 2 and len(day) == 2:
                    found.add(f"2026-{month}-{day}")
                    break
    return found


def assess(chain: str, have: set[str], day_window: list[str], sources: set[str] | None) -> dict:
    """One chain's verdict: which days are missing, and whether a source has them."""
    missing = [d for d in day_window if d not in have]
    report: dict = {
        "chain": chain,
        "days_loaded": len([d for d in day_window if d in have]),
        "days_expected": len(day_window),
        "first_day": min(have) if have else None,
        "last_day": max(have) if have else None,
        "missing": missing,
        "missing_count": len(missing),
    }
    if sources is not None:
        report["missing_loadable"] = [d for d in missing if d in sources]
        report["missing_without_source"] = [d for d in missing if d not in sources]
    return report


def _print_table(day_window: list[str], reports: list[dict]) -> None:
    print(f"window {day_window[0]}..{day_window[-1]} ({len(day_window)} days)")
    print(f"{'chain':12}{'loaded':>8}{'expect':>8}{'missing':>9}  {'first_day':11}{'last_day':11}  gap")
    for r in reports:
        gap = f"{r['missing'][0]}..{r['missing'][-1]}" if r["missing"] else "none"
        extra = ""
        if r.get("missing_without_source"):
            extra = f"  no_source={len(r['missing_without_source'])}"
        print(
            f"{r['chain']:12}{r['days_loaded']:8}{r['days_expected']:8}{r['missing_count']:9}  "
            f"{str(r['first_day']):11}{str(r['last_day']):11}  {gap}{extra}"
        )


def main() -> int:
    ap = argparse.ArgumentParser(description="Fail when a served chain misses a day in the window.")
    ap.add_argument("--chain", action="append", default=[], help="limit to these chains (repeatable)")
    ap.add_argument("--days", type=int, default=DEFAULT_DAYS)
    ap.add_argument("--table", default=DEFAULT_TABLE)
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--source-check", action="store_true",
                    help="also ask the lake/archive whether a missing day has any source")
    ap.add_argument("--lake", default="/var/data/b2-mount")
    ap.add_argument("--remote", default="rugmunch-b2")
    args = ap.parse_args()

    try:
        cfg = _config()
        day_window = window(args.days, dt.datetime.now(dt.UTC).date())
        loaded = loaded_days(cfg, args.table, day_window)
    except CoverageError as exc:
        print(f"UNKNOWN: {exc}", file=sys.stderr)
        return UNKNOWN_EXIT

    reports = []
    for chain in (args.chain or sorted(loaded)):
        have = loaded.get(chain, set()) & set(day_window)
        sources = None
        if args.source_check:
            sources = lake_days(args.lake, chain, args.table) | archive_days(chain, args.remote)
        reports.append(assess(chain, have, day_window, sources))

    if args.json:
        print(json.dumps({"window": [day_window[0], day_window[-1]], "chains": reports}, indent=1))
    else:
        _print_table(day_window, reports)

    behind = [r["chain"] for r in reports if not r["last_day"] or r["last_day"] < day_window[-1]]
    short = [r["chain"] for r in reports if r["missing_count"]]
    if behind:
        print(f"FAIL tip behind {day_window[-1]}: {','.join(behind)}", file=sys.stderr)
    if short:
        print(f"FAIL missing days: {','.join(short)}", file=sys.stderr)
    return 1 if (behind or short) else 0


if __name__ == "__main__":
    sys.exit(main())
