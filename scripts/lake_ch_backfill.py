#!/usr/bin/env python3
"""Backfill missing lake days from local ClickHouse via partition-day-export.sh.

CH still holds dex_events, dex_ohlcv_hourly, deployer_events, evm_launches,
token_meta_ref, block_checkpoints ... for part of the 90-day window (measured
2026-12-20: polygon dex_events 09-27..12-14 etc.). For every (chain, table, date)
the lake lacks inside CH's own date range, call the partition-aligned exporter:
    fleet-infra/scripts/parquet/partition-day-export.sh --table T --chain C --date D
which writes rugmunch-b2:rmi-chain-lake-90d/parquet/<chain>/<tbl>/<date>/ + manifest.

Default is a PLAN (queries CH + lists the lake, prints counts). --run executes
exports (threads), skipping anything already present; failures recorded.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

logger = logging.getLogger(__name__)

REPO = Path(__file__).resolve().parents[1]
# fleet-infra's parquet tooling dir: $FLEET_PARQUET_DIR, else the sibling repo
# (no literal server path: this repo is public, the methodology gate rejects it).
PARQ = Path(
    os.environ.get(
        "FLEET_PARQUET_DIR", str(Path(__file__).resolve().parents[2] / "fleet-infra" / "scripts" / "parquet")
    )
)
SPEC = PARQ / "spec.tsv"
REMOTE = os.environ.get("LAKE_PARQUET_REMOTE", "rugmunch-b2:rmi-chain-lake-90d/parquet")
CH = ["docker", "exec", "-i", "rmi-clickhouse", "clickhouse-client", "--query"]


def _rclone(args, timeout=90.0):
    return subprocess.run(["rclone", *args], capture_output=True, text=True, timeout=timeout)


def _lsf_dirs(path):
    p = _rclone(["lsf", "--dirs-only", path.rstrip("/") + "/"])
    return {ln.strip().rstrip("/") for ln in p.stdout.splitlines() if ln.strip()} if p.returncode == 0 else set()


def _spec_row(ln: str) -> tuple[str, str] | None:
    """(table, time_col) for one per-chain spec.tsv line, else None."""
    if not ln.strip() or ln.startswith("#"):
        return None
    cols = ln.split("	")
    if len(cols) >= 5 and cols[3] == "per-chain":
        return cols[0], cols[4]
    return None


def _tables() -> list[tuple[str, str]]:
    """Every per-chain (table, time_col) pair the spec declares."""
    rows = (_spec_row(ln) for ln in SPEC.read_text().splitlines())
    return [r for r in rows if r]


def _ch_dates(table, time_col, date_from, date_to):
    q = (
        f"SELECT chain, toString(toDate({time_col})) d, count() FROM wallet_memory.{table} "
        f"WHERE toDate({time_col}) BETWEEN '{date_from}' AND '{date_to}' GROUP BY chain, d FORMAT TSV"
    )
    try:
        p = subprocess.run(CH + [q], capture_output=True, text=True, timeout=90)
    except subprocess.TimeoutExpired:
        logger.warning("ch_query_timeout", table=table)
        print(f"{table}: CH query timeout", flush=True)
        return {}
    if p.returncode != 0:
        print(f"{table}: CH error {p.stderr[:120]}", flush=True)
        return {}
    res = {}
    for ln in p.stdout.splitlines():
        parts = ln.split("	")
        if len(parts) == 3:
            res.setdefault(parts[0], set()).add(parts[1])
    return res


def _export(chain, table, date):
    cmd = ["bash", str(PARQ / "partition-day-export.sh"), "--table", table, "--chain", chain, "--date", date]
    try:
        # partition-day-export.sh locks $STAGE/.lock.partition; give every worker
        # thread its own STAGE so N exports can run in parallel safely
        # (measured 2026-12-20: one global STAGE => 817 lock collisions).
        import threading

        stage = f"/var/lib/chain-indexer/parquet-delta-cb/{os.getpid()}-{threading.get_ident()}"
        os.makedirs(stage, exist_ok=True)
        p = subprocess.run(
            cmd, capture_output=True, text=True, timeout=1800, env={**os.environ, "REMOTE": REMOTE, "STAGE": stage}
        )
    except subprocess.TimeoutExpired:
        logger.warning("ch_export_timeout", chain=chain, table=table, date=date)
        return f"timeout {chain}/{table}/{date}"
    if p.returncode == 0:
        return None
    tail = (p.stdout + p.stderr).strip().splitlines()[-1:] or ["rc"]
    return f"FAIL {chain}/{table}/{date}: {tail[0][:140]}"


def _csv_set(text: str) -> set[str]:
    """Comma-separated filter text as a set of names (empty text -> empty set)."""
    return {c.strip() for c in text.split(",") if c.strip()}


def _wanted(chain: str, chain_filter: set[str]) -> bool:
    """True when no filter is set or the chain is in it."""
    return not chain_filter or chain in chain_filter


def _select_tables(table_filter: set[str]) -> list[tuple[str, str]]:
    """Spec tables narrowed to the filter (all when the filter is empty)."""
    return [(t, tc) for t, tc in _tables() if not table_filter or t in table_filter]


def _missing_for(chain: str, table: str, ch_dates: set[str], lake_present: dict) -> list[str]:
    """CH dates the lake does not hold yet (the lake listing is memoised)."""
    key = (chain, table)
    if key not in lake_present:
        lake_present[key] = _lsf_dirs(f"{REMOTE}/{chain}/{table}")
    return sorted(d for d in ch_dates if d not in lake_present[key])


def _plan_table(table: str, tcol: str, a: argparse.Namespace, chain_filter: set[str], lake_present: dict) -> list[dict]:
    """Plan entries for one table, across the chains CH holds rows for."""
    per_chain = _ch_dates(table, tcol, a.date_from, a.date_to)
    if not per_chain:
        print(f"{table}: no CH rows in window", flush=True)
        return []
    plan = []
    for chain, ch_dates in sorted(per_chain.items()):
        if not _wanted(chain, chain_filter):
            continue
        missing = _missing_for(chain, table, ch_dates, lake_present)
        if missing:
            plan.append({"chain": chain, "table": table, "dates": missing})
            print(f"{chain}/{table}: CH has {len(ch_dates)} dates, lake missing {len(missing)}", flush=True)
    return plan


def _plan_for(tables: list[tuple[str, str]], a: argparse.Namespace, chain_filter: set[str]) -> list[dict]:
    """The whole plan: one entry per (chain, table) with its missing dates."""
    plan: list[dict] = []
    lake_present: dict[tuple[str, str], set[str]] = {}
    for table, tcol in tables:
        plan.extend(_plan_table(table, tcol, a, chain_filter, lake_present))
    return plan


def _fresh_plan(plan: list[dict]) -> list[dict]:
    """Drop dates that appeared since the plan (legacy reuse / daily delta)."""
    kept = []
    for item in plan:
        present = _lsf_dirs(f"{REMOTE}/{item['chain']}/{item['table']}")
        ds = [d for d in item["dates"] if d not in present]
        if ds:
            kept.append({**item, "dates": ds})
    return kept


def _run_jobs(plan: list[dict], workers: int) -> tuple[int, list[str]]:
    """Run every planned export; returns (job count, failure lines)."""
    jobs = [(x["chain"], x["table"], d) for x in plan for d in x["dates"]]
    fails: list[str] = []
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for r in pool.map(lambda j: _export(*j), jobs):
            if r:
                fails.append(r)
                print(r, flush=True)
    return len(jobs), fails


def _parse(argv: list[str] | None) -> argparse.Namespace:
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="date_from", default="2026-09-21")
    ap.add_argument("--to", dest="date_to", default=(dt.datetime.now(dt.UTC).date() - dt.timedelta(days=1)).isoformat())
    ap.add_argument("--chains", default="")
    ap.add_argument("--tables", default="")
    ap.add_argument("--run", action="store_true")
    ap.add_argument("--jobs", type=int, default=3)
    ap.add_argument("--plan-out", default="/tmp/lake_ch_backfill_plan.json")
    return ap.parse_args(argv)


def main(argv=None) -> int:
    a = _parse(argv)
    chain_filter = _csv_set(a.chains)
    tables = _select_tables(_csv_set(a.tables))
    plan = _plan_for(tables, a, chain_filter)
    total = sum(len(x["dates"]) for x in plan)
    Path(a.plan_out).write_text(json.dumps(plan, indent=1))
    print(f"PLAN total missing table-days={total} -> {a.plan_out}", flush=True)
    if not a.run:
        return 0
    # freshness: drop dates that appeared since the plan (legacy reuse / daily delta)
    plan = _fresh_plan(plan)
    total_jobs, fails = _run_jobs(plan, a.jobs)
    print(f"RUN done: {total_jobs - len(fails)} ok, {len(fails)} failed", flush=True)
    return 1 if fails else 0


if __name__ == "__main__":
    raise SystemExit(main())
