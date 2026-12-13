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


def _sql_and_argv(monkeypatch) -> tuple[str, list[str]]:
    """Render the split for a 1-day window and capture (sql, argv) without running it."""
    captured: dict[str, object] = {}

    def fake_run(argv, **_kwargs):
        captured["argv"] = argv
        captured["sql"] = argv[argv.index("--query") + 1]
        return None

    monkeypatch.setattr(archive_stream.subprocess, "run", fake_run)
    spec = TableSpec(
        table="address_activity",
        kind="address_activity",
        cursor="ingested_at",
        mode=CURSOR,
        chain_column="chain",
        ttl_column="ingested_at",
        ttl_days=0,
        columns=("chain", "ingested_at"),
    )
    archive_stream.split_chunk(
        Path("/data/dump.parquet"),
        Path("/data/out"),
        "2026-09-19",
        "2026-09-20",
        spec,
    )
    captured_argv = captured["argv"]
    assert isinstance(captured_argv, list)
    captured_sql = captured["sql"]
    assert isinstance(captured_sql, str)
    return captured_sql, captured_argv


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


def test_split_uses_two_threads_and_bounded_blocks(monkeypatch) -> None:
    """Threads multiply the per-writer block, so the split is IO/writer bound at 2."""
    _sql, argv = _sql_and_argv(monkeypatch)
    assert argv[argv.index("--max_threads") + 1] == "2"
    assert argv[argv.index("--max_memory_usage") + 1] == str(archive_stream.SPLIT_MEMORY)


def test_split_sql_keeps_partitioning_and_pins_block_sizes(monkeypatch) -> None:
    """The window is still split per partition; the block sizes are pinned, not default."""
    sql, _argv = _sql_and_argv(monkeypatch)
    assert "PARTITION BY" in sql
    for setting in (
        "max_insert_block_size=32768",
        "max_block_size=32768",
        "output_format_parquet_row_group_size=32768",
        "output_format_parquet_compression_method='zstd'",
        "engine_file_truncate_on_insert=1",
    ):
        assert setting in sql, f"{setting} missing from the split query"


def test_split_window_is_inclusive_lower_exclusive_upper(monkeypatch) -> None:
    """A chunk boundary bug is a silent double-count or a silent gap."""
    sql, _argv = _sql_and_argv(monkeypatch)
    assert re.search(r">= toDate\('2026-09-19'\)", sql)
    assert re.search(r"< toDate\('2026-09-20'\)", sql)
