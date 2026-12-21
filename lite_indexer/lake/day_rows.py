"""day_rows — read one (chain, table, day) partition from the local lake mount.

The lake is the cold side of the 90-day window: one Parquet directory per
(chain, table, day), chain-first so a reader prunes by chain before date. This
module is the LOCAL read path (the B2 mount). The remote path stays in
:mod:`lite_indexer.lake.read`, which returns DuckDB SQL against the S3 endpoint
and never dials anything itself.

Why a local reader at all: a range that the lake already holds does not need a
JSON-RPC round trip. It needs the rows, in the same shape the RPC path writes,
so a replay and a fresh fetch are indistinguishable downstream. Row order is
the partition's own (block_number, log_index) — callers must not assume more.
"""

from __future__ import annotations

import glob
import os
from collections.abc import Sequence
from typing import Any

LOCAL_MOUNT = "/var/data/b2-mount"
LAKE_ROOT_ENV = "LITE_INDEXER_LAKE_ROOT"


def read_day_rows(
    chain: str,
    table: str,
    day: str,
    *,
    root: str | None = None,
    columns: Sequence[str] | None = None,
) -> list[dict[str, Any]]:
    """Rows of one ``(chain, table, day)`` partition, ordered by block then log.

    Args:
        chain: Chain slug as the lake lays it out (``ethereum``, ``bsc`` …).
        table: Lake table name (``evm_transfers``, ``dex_events`` …).
        day: ISO date of the partition.
        root: Local mount root; overridden by tests.
        columns: Optional projection — the heavy payload columns (``input``,
            ``output``, ``raw_payload``) are what a caller usually drops.

    Returns:
        A list of row dicts. An absent partition is an EMPTY list, not an error:
        "the lake does not hold this day" is a normal answer, and the caller
        must fall back to RPC rather than crash.
    """
    root = root or os.environ.get(LAKE_ROOT_ENV, LOCAL_MOUNT)
    import duckdb

    files = sorted(glob.glob(f"{root}/{chain}/{table}/{day}/part-*.parquet"))
    if not files:
        return []
    projection = ", ".join(columns) if columns else "*"
    con = duckdb.connect()
    try:
        cur = con.execute(
            f"select {projection} from read_parquet({files!r}, union_by_name=true) order by block_number, log_index"
        )
        names = [d[0] for d in cur.description]
        return [dict(zip(names, row, strict=True)) for row in cur.fetchall()]
    finally:
        con.close()


__all__ = ["LOCAL_MOUNT", "read_day_rows"]
