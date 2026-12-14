"""Publish one fetched day as a B2 archive unit, in the existing layout.

The unit is written by :func:`lite_indexer.archive.unit_writer.write_unit` — the
repo's only verify-then-upload writer — so the object lands at
``<remote>/<chain>/<table>/<date>/part-000.parquet`` and passes the same row-count
gate as every other unit. This module adds the three things that writer does not
do for a unit that did not come from ClickHouse:

``schema gate``
    The staged NDJSON is checked against the registry spec
    (:data:`lite_indexer.storage.archive_specs.ARCHIVE_TABLES`) BEFORE the upload.
    A parquet whose columns drifted from the registry would pass the row-count
    check and break every reader — the one failure the count gate cannot see.

``manifest.json``
    The sibling manifest the lake readers and ``bootstrap`` already expect, in the
    shape and location ``storage/archive_export.py`` produces, so a day produced
    from RPC is indistinguishable downstream except for ``source``.

``provenance``
    ``source`` names where the rows came from, because a re-derived day and an
    exported day must never be confused by a later reader.
"""

from __future__ import annotations

import hashlib
import json
import subprocess
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from lite_indexer.archive.unit_writer import DEFAULT_REMOTE, UnitSpec, write_unit
from lite_indexer.logging import get_logger
from lite_indexer.storage.archive_specs import ARCHIVE_TABLES

logger = get_logger(__name__)

TABLE = "evm_transfers"


class DayPublishError(RuntimeError):
    """The unit could not be proven correct, so it was not published."""


@dataclass(frozen=True, slots=True)
class PublishRequest:
    """Which day to publish, from which stage, and under what provenance."""

    chain: str
    day: str
    stage: Path
    source: str
    remote: str = DEFAULT_REMOTE


def schema_columns() -> tuple[str, ...]:
    """The archive unit's column order, from the registry (never a local copy)."""
    return tuple(ARCHIVE_TABLES[TABLE].columns)


def _check_schema(stage: Path) -> int:
    """Count rows and assert every row carries exactly the registry columns."""
    expected = schema_columns()
    rows = 0
    with stage.open(encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            keys = tuple(json.loads(line))
            if keys != expected:
                raise DayPublishError(f"schema drift at row {rows}: {keys} != {expected}")
            rows += 1
    return rows


def _staged_rows(stage: Path) -> Any:
    """Row dicts for the writer, one at a time."""
    with stage.open(encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                yield json.loads(line)


def _read_back(key: str) -> bytes:
    proc = subprocess.run(["rclone", "cat", key], capture_output=True, check=False)
    if proc.returncode != 0:
        raise DayPublishError(f"object unreadable after upload: {key}")
    return proc.stdout


def _manifest(spec: UnitSpec, rows: int, payload: bytes, source: str) -> dict[str, Any]:
    """The manifest ``storage/archive_export.py`` writes, plus ``source``."""
    return {
        "v": 1,
        "table": spec.table,
        "chain": spec.chain,
        "date": spec.date,
        "mode": "cursor",
        "cursor": "block_timestamp",
        "rows": rows,
        "bytes": len(payload),
        "md5": hashlib.md5(payload, usedforsecurity=False).hexdigest(),  # noqa: S324 — integrity, not auth
        "part": "part-000.parquet",
        "predicate": f"chain = '{spec.chain}' AND toDate(block_timestamp) = toDate('{spec.date}')",
        "exported_at": datetime.now(UTC).isoformat(),
        "clickhouse_rows": rows,
        "source": source,
    }


def _upload_manifest(manifest: dict[str, Any], req: PublishRequest) -> str:
    key = f"{req.remote}/{req.chain}/{TABLE}/{req.day}/manifest.json"
    with tempfile.TemporaryDirectory(prefix=f"manifest-{req.chain}-") as tmp:
        local = Path(tmp) / "manifest.json"
        local.write_text(json.dumps(manifest, indent=2, sort_keys=True))
        proc = subprocess.run(["rclone", "copyto", str(local), key], capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise DayPublishError(f"manifest upload failed: {proc.stderr[-200:]}")
    return key


def publish_day(req: PublishRequest) -> dict[str, Any]:
    """Publish the staged day and its manifest; return the proof of both.

    Raises:
        DayPublishError: on schema drift, an empty stage, or a failed upload.
        WriteError (from ``write_unit``): on a row-count or size mismatch. A
            mismatch is a corrupt unit, never a warning.
    """
    rows = _check_schema(req.stage)
    if rows == 0:
        raise DayPublishError(f"stage holds no rows for {req.chain} {req.day}")

    spec = UnitSpec(chain=req.chain, table=TABLE, date=req.day, expected_rows=rows)
    result = write_unit(spec, _staged_rows(req.stage), remote=req.remote)

    payload = _read_back(result.key)
    manifest_key = _upload_manifest(_manifest(spec, rows, payload, req.source), req)
    logger.info(
        "rpc_day_published",
        chain=req.chain,
        day=req.day,
        key=result.key,
        rows=rows,
        bytes=result.bytes_written,
    )
    return {
        "key": result.key,
        "manifest_key": manifest_key,
        "rows": result.rows,
        "bytes": result.bytes_written,
        "verified": result.verified,
        "skipped": result.skipped,
    }
