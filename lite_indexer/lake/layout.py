"""layout — where one chain table partition lives, on B2 and on local staging.

The lake is organised CHAIN FIRST so every consumer (scanner, rugmunchbot,
rugbrain, DuckDB) can prune by chain before date:

    rugmunch-b2:rmi-chain-data/biglake/<chain>/<table>/date=<YYYY-MM-DD>/data.parquet

`rmi-chain-data` carries the native B2 lifecycle on `biglake/` (hide at 90 days,
delete the next day, cancel unfinished uploads at 7) — the rolling 90-day window
is enforced by B2 itself, never by a cron prune that can miss a night.
"""

from __future__ import annotations

import datetime as dt
import re

REMOTE = "rugmunch-b2"
BUCKET = "rmi-chain-data"
PREFIX = "biglake"
LOCAL_ROOT = "/tmp/biglake"

_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]*$")


def partition_uri(chain: str, table: str, day: str) -> str:
    """Remote URI for one (chain, table, day) partition.

    Raises ValueError on a malformed chain slug, table name or date: a wrong
    partition path silently writes data nobody will ever query.
    """
    if not _SLUG_RE.match(chain):
        raise ValueError(f"bad chain slug: {chain!r}")
    if not _SLUG_RE.match(table):
        raise ValueError(f"bad table slug: {table!r}")
    if not _DATE_RE.match(day):
        raise ValueError(f"bad date: {day!r} (expected YYYY-MM-DD)")
    dt.date.fromisoformat(day)  # rejects 2026-13-40 even when the shape matches
    return f"{REMOTE}:{BUCKET}/{PREFIX}/{chain}/{table}/date={day}/data.parquet"
