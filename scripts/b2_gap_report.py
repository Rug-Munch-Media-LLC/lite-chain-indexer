#!/usr/bin/env python3
"""B2 gap report — which arrival-days exist in ClickHouse but not in the 90-day lake.

**Two different "day" meanings, and they are not interchangeable.** The delta
exporter (``fleet-infra/scripts/parquet/spec.tsv``) cuts a unit on the table's
monotonic *cursor* — ``ingested_at`` for every append-only table — so a key
``parquet/<chain>/<table>/2026-09-07/`` holds the rows that **arrived** on
2026-09-07, not the rows whose ``block_timestamp`` was that day. A historical
block-day is therefore *reachable* from whichever arrival unit carries it, and
"days of history" can exceed "days of coverage". Reporting the arrival axis is
the only number an exporter can act on; the block axis is reported beside it
because it is the promise the lake makes to a query.

Presence truth is the **bucket listing**, never ``wallet_memory.parquet_export_state``:
that ledger records 6,869 deleted units against 1,011 uploads, so a row saying
"verified" proves a delete happened, not that an object exists.

Usage:
  b2_gap_report.py                     # table + JSON to stdout, rc 1 if any gap
  b2_gap_report.py --json-out /tmp/gap.json
  b2_gap_report.py --table deployer_events --chain polygon
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import subprocess
import sys
from dataclasses import dataclass, field

BUCKET = "rmi-chain-lake-90d/parquet"
CH = ["docker", "exec", "rmi-clickhouse", "clickhouse-client", "--query"]

# table -> (chain column, cursor column). Cursor MUST match spec.tsv: a unit is a
# cursor day, so any other axis reports gaps that cannot be exported.
TABLES: dict[str, tuple[str, str]] = {
    "deployer_events": ("chain", "ingested_at"),
    "dex_events": ("chain", "ingested_at"),
    "evm_transfers": ("chain", "ingested_at"),
    "address_activity": ("chain", "ingested_at"),
    "evm_launches": ("chain", "ingested_at"),
}


@dataclass
class Pair:
    """Coverage for one (chain, table): arrival days on both sides + history depth."""

    chain: str
    table: str
    arrival_ch: dict[str, int] = field(default_factory=dict)
    b2_days: set[str] = field(default_factory=set)
    block_days: int = 0

    @property
    def missing(self) -> list[str]:
        """Arrival days with no object, today excluded (a day in progress is not a gap)."""
        today = dt.datetime.now(dt.UTC).date().isoformat()
        return sorted(d for d in self.arrival_ch if d not in self.b2_days and d != today)

    @property
    def orphan(self) -> list[str]:
        """Bucket days whose arrival rows are already gone (TTL) — export no longer possible."""
        return sorted(d for d in self.b2_days if d not in self.arrival_ch)


def _ch(query: str) -> str:
    out = subprocess.run([*CH, query], capture_output=True, text=True, timeout=600)
    if out.returncode != 0:
        raise SystemExit(f"clickhouse query failed: {out.stderr.strip()[:300]}")
    return out.stdout


def _chains(table: str) -> list[str]:
    rows = _ch(f"SELECT DISTINCT {TABLES[table][0]} FROM wallet_memory.{table} FORMAT TSV")
    return sorted(r.strip() for r in rows.splitlines() if r.strip())


def _source_days(table: str, chain: str) -> dict[str, int]:
    """Arrival-day histogram — the axis the exporter cuts units on."""
    chain_col, cursor = TABLES[table]
    rows = _ch(
        f"SELECT toDate({cursor}) AS d, count() FROM wallet_memory.{table} "
        f"WHERE {chain_col} = '{chain}' GROUP BY d ORDER BY d FORMAT TSV"
    )
    arrival: dict[str, int] = {}
    for line in rows.splitlines():
        parts = line.split("\t")
        if len(parts) == 2:
            arrival[parts[0]] = int(parts[1])
    return arrival


def _history_depth(table: str) -> dict[str, int]:
    """Distinct block days per chain — how much history the source can still answer for.

    Queried once per table (not per pair): a per-group count answers "how many block
    days arrived together", which is not the depth anyone asks about.
    """
    rows = _ch(
        f"SELECT {TABLES[table][0]}, uniqExact(toDate(block_timestamp)) "
        f"FROM wallet_memory.{table} GROUP BY 1 FORMAT TSV"
    )
    return {line.split("\t")[0]: int(line.split("\t")[1]) for line in rows.splitlines() if len(line.split("\t")) == 2}


def _bucket_days(chain: str, table: str, remote: str) -> set[str]:
    """Days holding at least one part-*.parquet."""
    out = subprocess.run(
        ["rclone", "lsf", "--recursive", "--files-only", f"{remote}:{BUCKET}/{chain}/{table}"],
        capture_output=True,
        text=True,
        timeout=180,
    )
    if out.returncode != 0:
        raise SystemExit(f"rclone lsf failed for {chain}/{table}: {out.stderr.strip()[:300]}")
    return {
        line.split("/")[0]
        for line in out.stdout.splitlines()
        if line.split("/")[-1].endswith(".parquet") and len(line.split("/")[0]) == 10
    }


def _pairs(tables: list[str], chains: list[str], remote: str) -> list[Pair]:
    built: list[Pair] = []
    for table in tables:
        depth = _history_depth(table)
        for chain in _chains(table):
            if chains and chain not in chains:
                continue
            arrival = _source_days(table, chain)
            built.append(Pair(chain, table, arrival, _bucket_days(chain, table, remote), depth.get(chain, 0)))
    return built


def _row(p: Pair) -> dict:
    held = len(p.b2_days & set(p.arrival_ch))
    return {
        "chain": p.chain,
        "table": p.table,
        "arrival_ch": len(p.arrival_ch),
        "arrival_b2": held,
        "gap": len(p.missing),
        "orphan": len(p.orphan),
        "block_days": p.block_days,
        "missing": p.missing,
    }


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--remote", default="rugmunch-b2")
    ap.add_argument("--table", action="append")
    ap.add_argument("--chain", action="append", default=[])
    ap.add_argument("--json-out")
    args = ap.parse_args(argv)

    rows = sorted(
        (_row(p) for p in _pairs(args.table or list(TABLES), args.chain, args.remote)),
        key=lambda r: (-r["gap"], r["chain"], r["table"]),
    )
    print(f"{'chain':<12} {'table':<17} {'arr':>4} {'b2':>4} {'gap':>4} {'orph':>4} {'hist':>5}  oldest missing")
    for r in rows:
        head = r["missing"][0] if r["missing"] else "-"
        print(
            f"{r['chain']:<12} {r['table']:<17} {r['arrival_ch']:>4} {r['arrival_b2']:>4} "
            f"{r['gap']:>4} {r['orphan']:>4} {r['block_days']:>5}  {head}"
        )
    print(
        f"\n{len(rows)} pairs · {sum(r['gap'] for r in rows)} arrival-days missing · "
        f"{sum(r['arrival_b2'] for r in rows)} days held of {sum(r['arrival_ch'] for r in rows)}"
    )
    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as fh:
            json.dump({"pairs": rows}, fh, indent=1)
        print(f"json -> {args.json_out}")
    return 1 if any(r["gap"] for r in rows) else 0


if __name__ == "__main__":
    sys.exit(main())
