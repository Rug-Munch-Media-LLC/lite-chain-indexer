"""Pin dump cleanup: a verified pass deletes its staging dump, a failed one keeps it.

Nothing ever removed ``/data/clickhouse/user_files/archive-stream/address_activity-dump.parquet``
after a successful upload, so ~196 GiB sat on the disk between runs and a later
pass could not even stage its split. The fix must delete ONLY on a verified
complete pass: ``ensure_dump(reuse=True)`` treats a readable dump as the resume
mechanism, so deleting after a kill or a short unit would turn a 21-minute scan
into a full re-scan of a 262 GiB table.

No ClickHouse, DuckDB or rclone here: a synthetic parquet file stands in for the
dump and the chunk runner is stubbed, so both removal branches are exercised
directly.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from lite_indexer.storage import archive_stream
from lite_indexer.storage.archive_specs import CURSOR, TableSpec

pq = pytest.importorskip("pyarrow.parquet")


def _spec() -> TableSpec:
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


def _stage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Path, Path]:
    """Point staging at a temp root, write a real tiny parquet dump, stub the rest."""
    import pyarrow as pa

    root = tmp_path / "archive-stream"
    root.mkdir()
    dump = root / "address_activity-dump.parquet"
    pq.write_table(pa.table({"chain": ["ethereum"], "ingested_at": ["2026-09-19"]}), dump)
    assert dump.stat().st_size > 0
    monkeypatch.setattr(archive_stream, "STAGE_ROOT", root)
    monkeypatch.setattr(archive_stream, "ensure_dump", lambda *_a, **_k: dump)
    monkeypatch.setattr(archive_stream, "own", lambda _p: None)
    return root, dump


def _chunk_ok() -> dict[str, Any]:
    return {
        "units": 1,
        "rows": 1,
        "bytes": 10,
        "late": 0,
        "failed": [],
        "ok": ["ethereum/address_activity/2026-09-19"],
    }


def _expected() -> dict[tuple[str, str], int]:
    return {("ethereum", "2026-09-19"): 1}


def test_complete_pass_removes_dump_and_split_dir(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """After every unit is sealed the staging dump and its split dir are gone."""
    root, dump = _stage(tmp_path, monkeypatch)
    monkeypatch.setattr(archive_stream, "_run_chunk", lambda *_a, **_k: _chunk_ok())

    summary = archive_stream.export_stream(_spec(), _expected(), "2026-09-20")

    assert summary["failed"] == []
    assert summary["units"] == 1
    assert not dump.exists(), "a verified pass must remove the staging dump (196 GiB persisted between runs)"
    assert not (root / "address_activity-units").exists(), "the intermediate split dir goes with the dump"


def test_failed_chunk_keeps_the_dump_to_resume_from(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A short/unverified unit keeps the dump: reuse is the resume mechanism."""
    root, dump = _stage(tmp_path, monkeypatch)
    monkeypatch.setattr(
        archive_stream,
        "_run_chunk",
        lambda *_a, **_k: {**_chunk_ok(), "failed": ["ethereum/2026-09-19: ch=5 parquet=4"]},
    )

    summary = archive_stream.export_stream(_spec(), _expected(), "2026-09-20")

    assert summary["failed"], "the failed unit is reported"
    assert dump.exists(), "deleting the dump after a failure re-scans a 262 GiB table on the next run"
    assert (root / "address_activity-units").exists(), "a failed pass keeps its split dir too"


def test_raised_error_keeps_the_dump(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A split/verify that RAISES (Code 241, OOM kill) must not delete the dump."""
    _root, dump = _stage(tmp_path, monkeypatch)

    def boom(*_args: Any, **_kwargs: Any) -> dict[str, Any]:
        raise RuntimeError("Code: 241. DB::Exception: Memory limit exceeded")

    monkeypatch.setattr(archive_stream, "_run_chunk", boom)

    with pytest.raises(RuntimeError, match="241"):
        archive_stream.export_stream(_spec(), _expected(), "2026-09-20")

    assert dump.exists(), "the finally path must not delete staging when the pass raised"
