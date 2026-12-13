"""Pin the archive-stream chunk shape: a widened chunk is how the pass died.

Measured 2026-12-13 on the live 196 GiB ``address_activity`` dump: a 7-day chunk
at a 12 GB cap failed with Code 241 at 11.18 GiB (``MEMORY_LIMIT_EXCEEDED``),
while a 1-day chunk at a 4 GB cap completed in 18m45s at 6.6 GiB RSS with 21/21
parts and exact row parity (15,114,559 == ClickHouse).

``split_chunk`` writes one parquet file per ``concat(chain,'_',YYYYMMDD(cursor))``
partition, so the number of simultaneously-open writers is
``chains x CHUNK_DAYS`` — memory scales with OPEN WRITERS, not rows. These tests
make a future "just widen the chunk" or "raise the cap" edit fail loudly here
instead of at 09:30 on a Sunday in production.
"""

from __future__ import annotations

import re
from pathlib import Path

from lite_indexer.storage import archive_stream
from lite_indexer.storage.archive_specs import CURSOR, TableSpec


def _spec() -> TableSpec:
    """The ``address_activity`` closed-day spec the split is written for."""
    return TableSpec(
        table="address_activity",
        kind="address_activity",
        cursor="ingested_at",
        mode=CURSOR,
        chain_column="chain",
        ttl_column="ingested_at",
        ttl_days=0,
        columns=("chain", "ingested_at"),
    )


def _sql_and_argv() -> tuple[str, list[str]]:
    """Render the split for a 1-day window: (query, argv), nothing executed.

    The split renders its SQL and argv through pure helpers, so the shape is
    asserted directly. The previous form replaced ``subprocess.run`` on the
    module — a global patch the antipattern ratchet counts, and one that also
    silenced every other call in the module for the duration of the test.
    """
    spec = _spec()
    sql = archive_stream._split_sql(  # noqa: SLF001 — the render seam under test
        Path("/data/dump.parquet"),
        Path("/data/out"),
        "2026-09-19",
        "2026-09-20",
        spec,
    )
    argv = archive_stream._split_argv(sql)  # noqa: SLF001 — the render seam under test
    return sql, argv


def test_default_chunk_is_one_day() -> None:
    """21 chains x 1 day = 21 open writers. Seven days was 147 and hit Code 241."""
    assert archive_stream.CHUNK_DAYS == 1, (
        "CHUNK_DAYS must stay 1: the split opens one writer per (chain, day) partition and "
        "memory scales with open writers (7 days/147 writers died at 11.18 GiB on 2026-12-13)"
    )


def test_default_split_memory_leaves_headroom_under_the_cgroup_cap() -> None:
    """clickhouse-local SHARES rmi-clickhouse's 16 GiB cgroup with clickhouse-server."""
    assert archive_stream.SPLIT_MEMORY == 4_000_000_000
    assert archive_stream.SPLIT_MEMORY <= 6 * 1024**3, (
        "the previous 12 GB sat against the 16 GiB cgroup cap, so any writer-count "
        "regression became Code 241 instead of a slow query"
    )


def test_split_uses_two_threads_and_bounded_blocks() -> None:
    """Threads multiply the per-writer block, so the split is IO/writer bound at 2."""
    _sql, argv = _sql_and_argv()
    assert argv[argv.index("--max_threads") + 1] == "2"
    assert argv[argv.index("--max_memory_usage") + 1] == str(archive_stream.SPLIT_MEMORY)


def test_split_sql_keeps_partitioning_and_pins_block_sizes() -> None:
    """The window is still split per partition; the block sizes are pinned, not default."""
    sql, _argv = _sql_and_argv()
    assert "PARTITION BY" in sql
    for setting in (
        "max_insert_block_size=32768",
        "max_block_size=32768",
        "output_format_parquet_row_group_size=32768",
        "output_format_parquet_compression_method='zstd'",
        "engine_file_truncate_on_insert=1",
    ):
        assert setting in sql, f"{setting} missing from the split query"


def test_split_window_is_inclusive_lower_exclusive_upper() -> None:
    """A chunk boundary bug is a silent double-count or a silent gap."""
    sql, _argv = _sql_and_argv()
    assert re.search(r">= toDate\('2026-09-19'\)", sql)
    assert re.search(r"< toDate\('2026-09-20'\)", sql)
