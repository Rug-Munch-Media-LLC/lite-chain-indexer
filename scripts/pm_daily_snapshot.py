#!/usr/bin/env python3
"""Polymarket daily snapshot — markets/events catalogue to B2, one object per day.

Why snapshots: `orders_*` give history, but the *catalogue* (which markets and
events existed, their question/outcomes/tags) is mutable, so the only honest way
to have 90 days of it is to record it daily from today forward. A backfill beyond
the first run cannot be reconstructed, and pretending otherwise would be a lie in
the archive.

One public function (main). Objects land at
  rmi-chain-data/biglake/polymarket/<markets|events>/date=YYYY-MM-DD/data.jsonl
and are skipped when the object already exists (idempotent daily timer).

Usage:
  python3 scripts/pm_daily_snapshot.py                 # snapshot today
  python3 scripts/pm_daily_snapshot.py --date 2026-12-05 --force
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import subprocess
import sys
import tempfile
import urllib.parse
import urllib.request

GAMMA = "https://gamma-api.polymarket.com"
REMOTE = "rugmunch-b2"
PREFIX = "rmi-chain-data/biglake/polymarket"


def _get(path: str, params: dict) -> list[dict]:
    url = f"{GAMMA}{path}?{urllib.parse.urlencode(params)}"
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as r:
        data = json.loads(r.read())
    return data if isinstance(data, list) else []


def _markets(limit: int) -> list[dict]:
    out, offset = [], 0
    while len(out) < limit:
        page = _get("/markets", {"limit": 500, "offset": offset, "closed": "false"})
        if not page:
            break
        out.extend(page)
        offset += len(page)
    return out[:limit]


def _events(limit: int) -> list[dict]:
    return _get("/events", {"limit": limit, "closed": "false"})


def _exists(remote_path: str) -> bool:
    out = subprocess.run(["rclone", "lsf", f"{REMOTE}:{remote_path}"], capture_output=True, text=True, timeout=60)
    return bool(out.stdout.strip())


def _upload(path: str, remote_path: str) -> int:
    subprocess.run(["rclone", "copyto", path, f"{REMOTE}:{remote_path}"], check=True, timeout=600)
    size = subprocess.run(
        ["rclone", "size", f"{REMOTE}:{remote_path}", "--json"], capture_output=True, text=True, timeout=120
    )
    return int(json.loads(size.stdout or "{}").get("bytes", 0))


def _write(rows: list[dict]) -> str:
    fd, path = tempfile.mkstemp(suffix=".jsonl")
    with os.fdopen(fd, "w") as fh:
        for row in rows:
            fh.write(json.dumps(row) + "\n")
    return path


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--date", default=None, help="YYYY-MM-DD (default: yesterday UTC)")
    ap.add_argument("--markets-limit", type=int, default=5000)
    ap.add_argument("--events-limit", type=int, default=1000)
    ap.add_argument("--force", action="store_true")
    args = ap.parse_args()

    day = args.date or (dt.datetime.now(dt.UTC).date() - dt.timedelta(days=1)).isoformat()
    plan = {"markets": _markets(args.markets_limit), "events": _events(args.events_limit)}
    written = errors = 0
    for name, rows in plan.items():
        remote_path = f"{PREFIX}/{name}/date={day}/data.jsonl"
        if not args.force and _exists(remote_path):
            print(f"{name}: exists, skipped ({remote_path})")
            continue
        path = _write(rows)
        try:
            size = _upload(path, remote_path)
        except Exception as exc:  # noqa: BLE001 - report and continue the other dataset
            errors += 1
            print(f"{name}: upload failed: {exc}", file=sys.stderr)
            continue
        if size <= 0:
            errors += 1
            print(f"{name}: uploaded 0 bytes — refusing to call it done", file=sys.stderr)
            continue
        written += 1
        print(f"{name}: {len(rows)} rows -> {remote_path} ({size} bytes)")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
