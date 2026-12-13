#!/usr/bin/env python3
"""Re-derive ONE closed chain-day from the RPC pool, end to end.

For a day that no source ever produced — absent from the B2 lake AND from the
ClickHouse window that would have exported it — there is nothing left to copy
from: the day has to be re-read from chain. This driver does that in the four
steps that already exist as measured pieces, and proves each one:

1. **bounds**   day → block range, by header bisection (`fill.rpc_day_bounds`)
2. **fetch**    logs per chunk from the endpoint pool, parsed by the standard
                parser, every block dated exactly (`fill.rpc_day_fetch`)
3. **publish**  parquet to B2 in the archive layout + manifest, column and
                row-count gated (`fill.rpc_day_publish`)
4. **ingest**   rows into ClickHouse through the existing writer
                (`fill.rpc_day_ingest`)

The proof is the PAIR, not either half: the B2 object AND manifest for the day,
AND ClickHouse rows for that day's block range that all fall on that one date.

Resumability: the fetch cursor is the existing per-(chain, table, day) JSON
(`query.sqd_day_state`). A re-run of a finished day is cheap — the lake object is
skipped by `write_unit` and the ingest is deduped by `tx_log_key`.

Usage:
  rpc-fill-day.py --chain fraxtal --date 2026-11-05
  rpc-fill-day.py --chain bsc --date 2026-11-05 --dry-run
"""

from __future__ import annotations

import argparse
import asyncio
import json
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from lite_indexer.fill.rpc_day_bounds import resolve_bounds  # noqa: E402
from lite_indexer.fill.rpc_day_fetch import FetchConfig, _endpoints, fetch_day  # noqa: E402
from lite_indexer.fill.rpc_day_ingest import ingest_day  # noqa: E402
from lite_indexer.fill.rpc_day_publish import PublishRequest, publish_day  # noqa: E402
from lite_indexer.query.sqd_day_state import DEFAULT_STATE_DIR  # noqa: E402
from lite_indexer.rpc import RpcClient  # noqa: E402

SOURCE = "rpc_backfill"
CH = ["docker", "exec", "rmi-clickhouse", "clickhouse-client"]
REMOTE = "b2-crypt-v2:chain-data/parquet"


def _parse() -> argparse.Namespace:
    ap = argparse.ArgumentParser()
    ap.add_argument("--chain", required=True)
    ap.add_argument("--date", required=True, help="YYYY-MM-DD (UTC)")
    ap.add_argument("--state-dir", default=str(DEFAULT_STATE_DIR))
    ap.add_argument("--chunk-blocks", type=int, default=500)
    ap.add_argument("--concurrency", type=int, default=4)
    ap.add_argument("--dry-run", action="store_true", help="resolve bounds only")
    return ap.parse_args()


def _ch(sql: str) -> str:
    proc = subprocess.run([*CH, "--query", sql], capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise SystemExit(f"clickhouse query failed: {proc.stderr[-300:]}")
    return proc.stdout


def _b2_proof(chain: str, date: str) -> dict[str, object]:
    """Objects present for the day, and the manifest's own row count."""
    day_dir = f"{REMOTE}/{chain}/evm_transfers/{date}"
    listing = subprocess.run(["rclone", "lsf", day_dir], capture_output=True, text=True, check=False)
    names = [n for n in listing.stdout.splitlines() if n.strip()]
    manifest: dict[str, object] = {}
    if "manifest.json" in names:
        proc = subprocess.run(
            ["rclone", "cat", f"{day_dir}/manifest.json"], capture_output=True, text=True, check=False
        )
        if proc.returncode == 0 and proc.stdout.strip():
            manifest = json.loads(proc.stdout)
    return {"objects": names, "manifest": manifest}


def _day_dates(chain: str, first_block: int, last_block: int) -> dict[str, int]:
    """ClickHouse rows in the block range, grouped by the date they CLAIM.

    A unit is only correct when every row lands on the one date the object is
    filed under; a single row on another date is the interpolation defect that
    shipped 3 202 wrong rows on the first fraxtal run.
    """
    sql = (
        "SELECT toString(toDate(block_timestamp)) AS d, count() FROM wallet_memory.evm_transfers "
        f"WHERE chain = '{chain}' AND block_number BETWEEN {first_block} AND {last_block} "
        "GROUP BY d ORDER BY d"
    )
    dates: dict[str, int] = {}
    for line in _ch(sql).splitlines():
        if line.strip():
            day, count = line.split("\t")
            dates[day] = int(count)
    return dates


def main() -> int:
    args = _parse()
    client = RpcClient()
    bounds = asyncio.run(resolve_bounds(client, args.chain, _endpoints(args.chain)[0], args.date))
    first_block, last_block = bounds
    report: dict[str, object] = {
        "chain": args.chain,
        "date": args.date,
        "first_block": first_block,
        "last_block": last_block,
        "block_span": last_block - first_block + 1,
    }
    print(json.dumps(report, indent=1), flush=True)
    if args.dry_run:
        return 0

    with tempfile.TemporaryDirectory(prefix=f"day-{args.chain}-") as tmp:
        stage = Path(tmp) / "rows.ndjson"
        cfg = FetchConfig(
            stage=stage,
            state_dir=Path(args.state_dir),
            chunk_blocks=args.chunk_blocks,
            concurrency=args.concurrency,
        )
        fetched = fetch_day(args.chain, args.date, bounds, cfg)
        report["fetch"] = fetched.to_dict()
        published = publish_day(
            PublishRequest(chain=args.chain, day=args.date, stage=stage, source=SOURCE, remote=REMOTE)
        )
        report["publish"] = published
        report["ingest_handled"] = ingest_day(args.chain, stage, SOURCE)

    report["b2"] = _b2_proof(args.chain, args.date)
    by_date = _day_dates(args.chain, first_block, last_block)
    report["ch_rows_by_date"] = by_date
    print(json.dumps(report, indent=1, default=str), flush=True)

    rows = by_date.get(args.date, 0)
    clean = list(by_date) == [args.date] and rows > 0
    proven = bool(report["b2"]["manifest"]) and clean
    print(
        json.dumps(
            {
                "verdict": "PROVEN" if proven else "FAILED",
                "b2_manifest": bool(report["b2"]["manifest"]),
                "rows_on_date": rows,
                "dates_in_range": sorted(by_date),
            },
            indent=1,
        ),
        flush=True,
    )
    return 0 if proven else 1


if __name__ == "__main__":
    raise SystemExit(main())
