"""coverage — which block numbers does the local lake already hold for a chain?

The answer is one Parquet-statistics query per table, and it changes once a day
(the export runs nightly), so it is cached in-process for an hour. A caller that
needs it fresh (a test, a repair) passes ``ttl_s=0``.

Read-only: nothing here writes to the lake or dials a network. An absent mount is
"no coverage", never an exception — the ingest loop must keep running on RPC when
the archive is not there.
"""

from __future__ import annotations

import glob
import os
import time

from lite_indexer.logging import get_logger

logger = get_logger(__name__)

LOCAL_MOUNT = "/var/data/b2-mount"

#: Suite/ops isolation: the lake root is env-overridable (read at CALL time, so
#: a test that sets it before building an indexer never touches a real mount).
#: With the FUSE mount present on the host, a scan of 90 real parquet partitions
#: put test_concurrent_chain_sync in D-state (full suite 2026-12-20).
LAKE_ROOT_ENV = "LITE_INDEXER_LAKE_ROOT"
_CACHE: dict[tuple[str, str, str], tuple[float, tuple[tuple[int, int], ...]]] = {}


def lake_block_intervals(
    chain: str,
    *tables: str,
    root: str | None = None,
    ttl_s: float = 3600.0,
) -> tuple[tuple[int, int], ...]:
    """Inclusive ``(lo, hi)`` block ranges the lake holds for ``chain``.

    Args:
        chain: Chain slug as the lake lays it out.
        *tables: Lake tables to union. The caller passes the tables this chain
            actually writes (``evm_transfers`` for EVM, ``dex_events`` for the
            non-EVM chains) — a table the chain never writes must not be passed,
            or its block numbering (slots) would be confused with block numbers.
        root: Local mount root.
        ttl_s: Cache lifetime; ``0`` forces a fresh scan.

    Returns:
        Merged intervals, ascending. Empty when the mount or the partitions are
        absent, which the caller must treat as "RPC decides".
    """
    root = root or os.environ.get(LAKE_ROOT_ENV, LOCAL_MOUNT)
    key = (root, chain, ",".join(tables))
    now = time.monotonic()
    hit = _cached(key, ttl_s, now)
    if hit is not None:
        return hit
    intervals: list[tuple[int, int]] = []
    for table in tables:
        intervals.extend(_table_intervals(root, chain, table))
    merged = _merge(intervals)
    _CACHE[key] = (now, merged)
    return merged


def _cached(key: tuple[str, str, str], ttl_s: float, now: float) -> tuple[tuple[int, int], ...] | None:
    """The in-process answer for ``key`` while it is fresh, else None."""
    entry = _CACHE.get(key)
    if entry is None or ttl_s <= 0 or now - entry[0] >= ttl_s:
        return None
    return entry[1]


def _table_intervals(root: str, chain: str, table: str) -> list[tuple[int, int]]:
    """Block bounds of one table's partitions; [] when absent or unreadable."""
    files = sorted(glob.glob(f"{root}/{chain}/{table}/*/part-*.parquet"))
    if not files:
        return []
    try:
        return _bounds(files)
    except Exception as exc:  # an unreadable partition is "unknown" (fail open, logged)
        logger.debug("lake_coverage_unreadable", chain=chain, table=table, error=str(exc)[:80])
        return []


def _bounds(files: list[str]) -> list[tuple[int, int]]:
    """Per-file min/max block number, from Parquet statistics when present."""
    import duckdb

    con = duckdb.connect()
    try:
        rows = con.execute(
            f"select min(block_number), max(block_number) from read_parquet({files!r}, union_by_name=true)"
        ).fetchall()
    finally:
        con.close()
    lo, hi = rows[0]
    return [(int(lo), int(hi))] if lo is not None and hi is not None else []


def _merge(intervals: list[tuple[int, int]]) -> tuple[tuple[int, int], ...]:
    ordered = sorted(intervals)
    merged: list[tuple[int, int]] = []
    for lo, hi in ordered:
        if merged and lo <= merged[-1][1] + 1:
            merged[-1] = (merged[-1][0], max(merged[-1][1], hi))
        else:
            merged.append((lo, hi))
    return tuple(merged)


def _reset_cache() -> None:
    """Test seam: drop every cached coverage answer."""
    _CACHE.clear()


__all__ = ["LAKE_ROOT_ENV", "LOCAL_MOUNT", "lake_block_intervals"]
