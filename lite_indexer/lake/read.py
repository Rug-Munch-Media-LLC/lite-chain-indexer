"""read — the consumer contract for the 90-day lake (scanner, bot, rugbrain).

Hot data (recent days, joins with labels) is ClickHouse. The LAKE is the cold
side of the same window: plain Parquet on B2, chain-first, 90-day lifecycle.
A consumer builds one SQL string here and runs it on DuckDB with the B2 S3
credentials already in ITS environment (read-only key), so no consumer ever
needs rclone or a B2 SDK.

Layout (written by the backfill use case):
    s3://rmi-chain-data/biglake/<chain>/<table>/date=<YYYY-MM-DD>/data.parquet

B2's S3 endpoint is region-scoped (s3.<region>.backblazeb2.com); the caller
sets it with DuckDB's SET s3_endpoint, which is why this module returns SQL
and never dials anything itself.
"""

from __future__ import annotations

from lite_indexer.lake.layout import BUCKET, PREFIX


def lake_sql(chain: str, table: str, dates: list[str], *, columns: str = "*") -> str:
    """One DuckDB SELECT over the requested lake partitions.

    `dates` are explicit YYYY-MM-DD values (the caller decides the window); a
    column list keeps a scan from paying for payload columns it does not use
    (`input`, `output`, `bytecode` are the heavy ones).
    """
    if not dates:
        raise ValueError("lake_sql needs at least one date")
    globs = ",\n  ".join(f"'s3://{BUCKET}/{PREFIX}/{chain}/{table}/date={d}/data.parquet'" for d in dates)
    return f"SELECT {columns}\nFROM read_parquet([\n  {globs}\n], hive_partitioning=false, union_by_name=true)"
