#!/usr/bin/env python3
"""Polymarket → 90-day lake, from the sources that actually permit it (2026-12-05).

SOURCE REALITY, measured:
  * ClickHouse Crypto (`polymarket.*`) is HISTORICAL (orders stop 2026-01-05) and the
    free instance caps EVERY result at 2,000 rows — it is an analytics service, not a
    dump service. It is used here only for SMALL AGGREGATES.
  * CLOB `/trades` requires an API key (401 without one).
  * Gamma API (`gamma-api.polymarket.com/markets|events`) is public and pageable, so
    market metadata snapshots come from there.

Outputs (chain-first, 90-day lifecycle on `biglake/`):
  rugmunch-b2:rmi-chain-data/biglake/polymarket/gamma_markets/snapshot=<day>/data.parquet
  rugmunch-b2:rmi-chain-data/biglake/polymarket/gamma_events/snapshot=<day>/data.parquet
  rugmunch-b2:rmi-chain-data/biglake/polymarket/<agg>/date=<day>/data.parquet   (<=2k rows)
"""

from __future__ import annotations

import argparse
import datetime as dt
import gzip
import json
import sys
import urllib.request
from pathlib import Path

import duckdb

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from lite_indexer.lake.ch_export import export_clickhouse  # noqa: E402
from lite_indexer.lake.probe import remote_bytes  # noqa: E402
from lite_indexer.lake.publish import PublishPorts, publish  # noqa: E402

STAGING = Path("/tmp/polymarket")
GAMMA = "https://gamma-api.polymarket.com"


def _publish(local: str, uri: str) -> int:
    return publish(local, uri, keep_local=False, ports=PublishPorts(remote_bytes=remote_bytes))


def _fetch_pages(kind: str, page_size: int = 500, max_pages: int = 40) -> list[dict]:
    rows: list[dict] = []
    for page in range(max_pages):
        url = f"{GAMMA}/{kind}?limit={page_size}&offset={page * page_size}"
        req = urllib.request.Request(url, headers={"Accept": "application/json", "Accept-Encoding": "gzip"})
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read()
            if resp.headers.get("Content-Encoding") == "gzip" or raw[:2] == bytes([0x1F, 0x8B]):
                raw = gzip.decompress(raw)
            batch = json.loads(raw)
        if not batch:
            break
        rows.extend(batch)
        if len(batch) < page_size:
            break
    return rows


def _snapshot_gamma(kind: str, day: str) -> int:
    rows = _fetch_pages(kind)
    outdir = STAGING / kind / f"snapshot={day}"
    outdir.mkdir(parents=True, exist_ok=True)
    json_path = outdir / "rows.json"
    json_path.write_text(json.dumps(rows))
    out = outdir / "data.parquet"
    con = duckdb.connect()
    con.execute(f"COPY (SELECT * FROM read_json_auto('{json_path}')) TO '{out}' (FORMAT PARQUET)")
    size = _publish(str(out), f"rugmunch-b2:rmi-chain-data/biglake/polymarket/{kind}/snapshot={day}/data.parquet")
    json_path.unlink(missing_ok=True)
    return size


def _aggregate_day(name: str, sql: str, day: str) -> int:
    outdir = STAGING / name / f"date={day}"
    outdir.mkdir(parents=True, exist_ok=True)
    out = outdir / "data.parquet"
    size = export_clickhouse(sql, str(out))
    _publish(str(out), f"rugmunch-b2:rmi-chain-data/biglake/polymarket/{name}/date={day}/data.parquet")
    return size
    return size


AGGREGATES = {
    "orders_filled_daily": (
        "SELECT toDate(timestamp) AS day, count() AS fills, "
        "sum(maker_amount_filled) AS maker_sum, sum(taker_amount_filled) AS taker_sum "
        "FROM polymarket.orders_filled WHERE timestamp >= toDateTime('{day} 00:00:00') "
        "AND timestamp < toDateTime('{day} 00:00:00') + INTERVAL 1 DAY GROUP BY day"
    ),
    "orders_matched_daily": (
        "SELECT toDate(timestamp) AS day, count() AS matches "
        "FROM polymarket.orders_matched WHERE timestamp >= toDateTime('{day} 00:00:00') "
        "AND timestamp < toDateTime('{day} 00:00:00') + INTERVAL 1 DAY GROUP BY day"
    ),
}


def _run_snapshots(args: argparse.Namespace) -> int:
    rc = 0
    for kind in ("markets", "events"):
        uri = f"rugmunch-b2:rmi-chain-data/biglake/polymarket/gamma_{kind}/snapshot={args.snapshot_day}/data.parquet"
        if not args.force and remote_bytes(uri):
            print(f"skip gamma_{kind} {args.snapshot_day}", flush=True)
            continue
        try:
            size = _snapshot_gamma(kind, args.snapshot_day)
            print(f"ok gamma_{kind} {args.snapshot_day} {size} bytes", flush=True)
        except Exception as exc:  # noqa: BLE001
            rc = 1
            print(f"FAIL gamma_{kind}: {exc}", flush=True)
    return rc


def _run_aggregates(args: argparse.Namespace) -> int:
    rc = 0
    day = dt.date.fromisoformat(args.start)
    end = dt.date.fromisoformat(args.end)
    while day <= end:
        for name, tpl in AGGREGATES.items():
            uri = f"rugmunch-b2:rmi-chain-data/biglake/polymarket/{name}/date={day}/data.parquet"
            if not args.force and remote_bytes(uri):
                print(f"skip {name} {day}", flush=True)
                continue
            try:
                size = _aggregate_day(name, tpl.format(day=day.isoformat()), day.isoformat())
                print(f"ok {name} {day} {size} bytes", flush=True)
            except Exception as exc:  # noqa: BLE001
                rc = 1
                print(f"FAIL {name} {day}: {exc}", flush=True)
        day += dt.timedelta(days=1)
    return rc


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=("snapshot", "aggregates", "both"), default="both")
    ap.add_argument("--snapshot-day", default=dt.date.today().isoformat())
    ap.add_argument("--start", default="2026-01-05")
    ap.add_argument("--end", default="2026-01-05")
    ap.add_argument("--force", action="store_true")
    args = ap.parse_args()
    rc = 0
    if args.mode in ("snapshot", "both"):
        rc |= _run_snapshots(args)
    if args.mode in ("aggregates", "both"):
        rc |= _run_aggregates(args)
    return rc


if __name__ == "__main__":
    raise SystemExit(main())
