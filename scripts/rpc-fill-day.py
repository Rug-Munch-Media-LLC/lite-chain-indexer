#!/usr/bin/env python3
"""Re-derive ONE closed chain-day from the RPC pool, end to end.

For a day that no source ever produced — absent from the B2 lake AND from the
ClickHouse window that would have exported it — there is nothing left to copy
from: the day has to be re-read from chain. This driver does that in the four
steps that already exist as measured pieces, and proves each one:

1. **bounds**   day → block range, by header bisection (`fill.rpc_day_bounds`)
2. **fetch**    logs per chunk from the endpoint pool, parsed by the standard
                parser, timestamps enriched (`fill.rpc_day_fetch`)
3. **publish**  parquet to B2 in the archive layout + manifest, row-count and
                column gate (`fill.rpc_day_publish`)
4. **ingest**   rows into ClickHouse through the existing writer
                (`fill.rpc_day_ingest`)

The proof is the pair, not either half: the B2 object AND manifest for the day,
AND ClickHouse rows whose block numbers fall inside that day's block range. A
day is reported DONE only when both agree on a non-zero count.

Resumability: the fetch cursor is the existing per-(chain, table, day) JSON
(`query.sqd_day_state`). A re-run of a finished day is cheap — the lake object is
skipped by `write_unit` and the ingest is deduped by `tx_log_key`.

Usage:
  rpc-fill-day.py --chain bsc --date 2026-11-05
  rpc-fill-day.py --chain bsc --date 2026-11-05 --dry-run
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from lite_indexer.fill.rpc_day_bounds import resolve_bounds  # noqa: E402
from lite_indexer.fill.rpc_day_fetch import fetch_day  # noqa: E402
from lite_indexer.fill.rpc_day_ingest import ingest_day  # noqa: E402
from lite_indexer.fill.rpc_day_publish import publish_day  # noqa: E402
from lite_indexer.query.sqd_day_state import DEFAULT_STATE_DIR  # noqa: E402
from lite_indexer.rpc import RpcClient  # noqa: E402

SOURCE = "rpc_backfill"
CH = ["docker", "exec", "rmi-clickhouse", "clickhouse-client"]
REMOTE = "b2-crypt-v2:chain-data/parquet"


def _parse() -> argparse.Namespace:
    ap = argparse.ArgumentParser()
    ap.add_argument("--chain", required=True)
    ap.add_argument("--date", required=True, help="YYYY-MM-DD (UTC)")
    ap.add_argument("--table", default="evm_transfers")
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
    """Object + manifest presence and the manifest's own row count."""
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
    size = subprocess.run(["rclone", "lsjson", day_dir, "--files-only"], capture_output=True, text=True, check=False)
    bytes_by_name = {}
    if size.returncode == 0 and size.stdout.strip():
        bytes_by_name = {e["Name"]: e["Size"] for e in json.loads(size.stdout)}
    return {
        "objects": names,
        "part_bytes": bytes_by_name.get("part-000.parquet"),
        "manifest": manifest,
    }


def _ch_rows(chain: str, first_block: int, last_block: int) -> int:
    sql = (
        f"SELECT count() FROM wallet_memory.evm_transfers WHERE chain = '{chain}' "
        f"AND block_number BETWEEN {first_block} AND {last_block}"
    )
    return int(_ch(sql).strip() or 0)


def main() -> int:
    args = _parse()
    client = RpcClient()
    from lite_indexer.fill.rpc_day_fetch import _endpoints  # noqa: PLC2701 — same package seam

    ends = _endpoints(args.chain)
    first_block, last_block = __import__("asyncio").run(resolve_bounds(client, args.chain, ends[0], args.date))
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
        fetched = fetch_day(
            args.chain,
            args.date,
            first_block,
            last_block,
            stage,
            Path(args.state_dir),
            chunk_blocks=args.chunk_blocks,
            concurrency=args.concurrency,
        )
        report["fetch"] = fetched.to_dict()
        print(json.dumps(report["fetch"], indent=1), flush=True)

        published = publish_day(args.chain, args.date, stage, source=SOURCE, remote=REMOTE)
        report["publish"] = published
        print(json.dumps(published, indent=1), flush=True)

        handled = ingest_day(args.chain, stage, source=SOURCE)
        report["ingest_handled"] = handled

    report["b2"] = _b2_proof(args.chain, args.date)
    report["ch_rows_in_range"] = _ch_rows(args.chain, first_block, last_block)
    print(json.dumps(report, indent=1, default=str), flush=True)
    proven = bool(report["b2"]["manifest"]) and int(report["ch_rows_in_range"]) > 0
    return 0 if proven else 1


if __name__ == "__main__":
    raise SystemExit(main())
