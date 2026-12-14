"""One-pass streaming export for large unpartitioned tables (``address_activity``).

``archive_export.export_unit`` issues one query per (chain, day) unit. On
``address_activity`` (262 GiB, unpartitioned, sorted by address/tx_signature)
that is one full table scan per unit — 21 x N scans of the whole table. This
module makes it ONE scan, split as it streams, in three bounded stages:

1. ``dump_sql`` — a single ``INSERT INTO FUNCTION file(...)`` writes the whole
   closed-day slice to one local parquet file. One reader, one writer, memory
   bounded (the partitioned-write variant held 10.5 GiB across ~824 open
   partition writers and died on this box; a single sink measured 331 MiB).
2. ``split_dump`` — ``clickhouse-local`` reads that file and re-emits one part
   per ``<chain>_<YYYYMMDD>`` partition, one day-range chunk per call so the
   number of simultaneously open partition writers stays small.
3. ``verify_upload`` — every staged part is counted with DuckDB and compared
   to the authoritative ClickHouse count for that closed day; only an equal (or
   larger, recorded as ``late_rows``) part is uploaded, to the same
   deterministic key the per-unit exporter uses.

A part is never uploaded twice (the manifest is the unit's seal) and a short
part aborts that unit instead of shipping a partial object.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import hashlib
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path
from typing import Any

from lite_indexer.storage.archive_export import DB, ch, object_exists, upload
from lite_indexer.storage.archive_specs import TableSpec

STAGE_ROOT = Path("/data/clickhouse/user_files/archive-stream")
CTR_ROOT = "/var/lib/clickhouse/user_files"
CH_LOCAL = ["docker", "exec", "rmi-clickhouse", "clickhouse-local"]
# The split opens ONE parquet writer PER PARTITION: the part id is
# concat(chain,'_',YYYYMMDD(cursor)), so a chunk holds 21 x CHUNK_DAYS writers
# open at once. At 7 days that is 147 writers and the pass died with Code 241
# on 2026-12-13 (11.18 GiB, i.e. the container cap, not just the query setting).
# One day = 21 writers, measured safe at a 4 GiB cap on the 196 GiB live dump.
# Memory scales with OPEN WRITERS, not rows: chunk width is the lever, the cap
# is not. Do not raise this without re-measuring writer count.
CHUNK_DAYS = int(os.environ.get("ARCHIVE_CHUNK_DAYS", "1"))
# clickhouse-local runs inside rmi-clickhouse's 16 GiB cgroup, which it SHARES
# with clickhouse-server. 4 GiB leaves headroom for the server; the previous
# 12 GiB sat on the cap and turned any writer-count regression into Code 241.
SPLIT_MEMORY = int(os.environ.get("ARCHIVE_SPLIT_MEMORY", "4000000000"))


def own(path: Path) -> None:
    """Give a staging path to the clickhouse uid (uid 101) so local writes land."""
    subprocess.run(["chown", "-R", "101:101", str(path)], check=False)


def ctr(path: Path) -> str:
    """Host path -> container path (ClickHouse runs in rmi-clickhouse)."""
    return str(path).replace("/data/clickhouse/user_files", CTR_ROOT)


def dump_sql(spec: TableSpec, dump: Path, cutoff_day: str) -> str:
    """The ONE scan: whole closed-day slice into a single local parquet file."""
    cols = ", ".join(spec.columns)
    return (
        f"INSERT INTO FUNCTION file('{ctr(dump)}', Parquet) SELECT {cols} FROM {DB}.{spec.table} "
        f"WHERE toDate({spec.cursor}) < toDate('{cutoff_day}') "
        f"SETTINGS max_memory_usage=8000000000, max_threads=2, engine_file_truncate_on_insert=1, max_block_size=65536, "
        f"max_insert_block_size=65536, output_format_parquet_row_group_size=65536, "
        f"output_format_parquet_compression_method='zstd'"
    )


def ensure_dump(spec: TableSpec, cutoff_day: str, reuse: bool) -> Path:
    """Create (or reuse) the single-pass dump for this table."""
    dump = STAGE_ROOT / f"{spec.table}-dump.parquet"
    if reuse and dump.exists() and dump.stat().st_size > 0:
        try:
            duckdb_rows(dump)  # readable footer => a completed dump, not a killed one
            return dump
        except subprocess.CalledProcessError:
            pass
    ch(dump_sql(spec, dump, cutoff_day))
    return dump


def _split_sql(dump: Path, out_dir: Path, first_day: str, last_day_exclusive: str, spec: TableSpec) -> str:
    """The split query for one chunk: one part per ``<chain>_<YYYYMMDD>`` partition.

    Pure rendering, no side effects, so the query shape (partitioning, block
    sizes, the half-open window) is assertable without intercepting a
    subprocess and without patching a module global.
    """
    cursor = spec.cursor
    part = f"concat({spec.chain_column or chr(39) + '_global' + chr(39)}, '_', toString(toYYYYMMDD({cursor})))"
    # One writer per (chain, day) partition. The writer count is the memory
    # ceiling, so it is bounded here rather than by the query memory setting.
    return (
        f"INSERT INTO FUNCTION file('{ctr(out_dir)}/{{_partition_id}}/part-000.parquet', Parquet) "
        f"PARTITION BY {part} SELECT * FROM file('{ctr(dump)}', Parquet) "
        f"WHERE toDate({spec.cursor}) >= toDate('{first_day}') AND toDate({spec.cursor}) < toDate('{last_day_exclusive}') "
        f"SETTINGS engine_file_truncate_on_insert=1, "
        f"max_insert_block_size=32768, max_block_size=32768, "
        f"output_format_parquet_row_group_size=32768, "
        f"output_format_parquet_compression_method='zstd'"
    )


def _split_argv(sql: str) -> list[str]:
    """The ``clickhouse-local`` argv (and its memory ceiling) for one split pass."""
    return [*CH_LOCAL, "--max_threads", "2", "--max_memory_usage", str(SPLIT_MEMORY), "--query", sql]


def split_chunk(dump: Path, out_dir: Path, first_day: str, last_day_exclusive: str, spec: TableSpec) -> None:
    """One local pass: every row in [first, last) lands in its own partition part."""
    sql = _split_sql(dump, out_dir, first_day, last_day_exclusive, spec)
    subprocess.run(_split_argv(sql), check=True)


def _drop_chunk(out_dir: Path, days: list[str]) -> None:
    """Remove a chunk's staging dirs after its parts are sealed in B2."""
    for day in days:
        stamp = day.replace("-", "")
        for d in out_dir.glob(f"*_{stamp}"):
            shutil.rmtree(d, ignore_errors=True)


def duckdb_rows(part: Path) -> int:
    """Row count of a staged part, read independently of ClickHouse."""
    sql = f"SELECT count(*) FROM read_parquet('{part}')"
    out = subprocess.run(["duckdb", "-noheader", "-list", "-c", sql], capture_output=True, text=True, check=True)
    return int(out.stdout.strip())


def _manifest(spec: TableSpec, chain: str, day: str, part: dict[str, Any]) -> dict[str, Any]:
    """Build the unit manifest. `part` carries rows/bytes/md5/late_rows."""
    return {
        "v": 1,
        "table": spec.table,
        "chain": chain,
        "date": day,
        "mode": spec.mode,
        "cursor": spec.cursor or None,
        "rows": part["rows"],
        "bytes": part["bytes"],
        "md5": part["md5"],
        "part": "part-000.parquet",
        "predicate": f"{spec.chain_column} = '{chain}' AND toDate({spec.cursor}) = toDate('{day}')",
        "streamed": True,
        "late_rows": part["late_rows"],
        "exported_at": dt.datetime.now(dt.UTC).isoformat(),
    }


def verify_upload(spec: TableSpec, out_dir: Path, expected: dict[tuple[str, str], int]) -> dict[str, Any]:
    """Verify every staged part against ClickHouse, upload the sealed ones."""
    summary: dict[str, Any] = {
        "table": spec.table,
        "units": 0,
        "rows": 0,
        "bytes": 0,
        "late": 0,
        "failed": [],
        "ok": [],
    }
    for part in sorted(out_dir.glob("*/part-000.parquet")):
        chain, stamp = part.parent.name.rsplit("_", 1)
        day = f"{stamp[:4]}-{stamp[4:6]}-{stamp[6:]}"
        want = expected.get((chain, day))
        got = duckdb_rows(part)
        if want is None or got < want:
            summary["failed"].append(f"{chain}/{day}: ch={want} parquet={got}")
            continue
        key_dir = f"{chain}/{spec.table}/{day}"
        if object_exists(f"{key_dir}/manifest.json") or object_exists(f"{key_dir}/part-00000.parquet"):
            summary["units"] += 1
            continue
        digest = hashlib.md5(part.read_bytes(), usedforsecurity=False).hexdigest()  # noqa: S324 — integrity, not auth
        upload(part, f"{key_dir}/part-000.parquet")
        manifest = _manifest(
            spec,
            chain,
            day,
            {"rows": got, "bytes": part.stat().st_size, "md5": digest, "late_rows": got - want},
        )
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as fh:
            json.dump(manifest, fh, indent=2, sort_keys=True)
            local = Path(fh.name)
        upload(local, f"{key_dir}/manifest.json")
        local.unlink()
        summary["units"] += 1
        summary["rows"] += got
        summary["bytes"] += part.stat().st_size
        summary["late"] += got - want
        summary["ok"].append(f"{chain}/{spec.table}/{day} rows={got} bytes={part.stat().st_size}")
    return summary


def _run_chunk(
    dump: Path,
    out_dir: Path,
    chunk: list[str],
    expected: dict[tuple[str, str], int],
    spec: TableSpec,
) -> dict[str, Any]:
    """Split, verify and upload ONE chunk, then free its staging dirs."""
    end = (dt.date.fromisoformat(chunk[-1]) + dt.timedelta(days=1)).isoformat()
    _drop_chunk(out_dir, chunk)  # a re-run starts each chunk clean
    split_chunk(dump, out_dir, chunk[0], end, spec)
    in_chunk = set(chunk)
    part = verify_upload(spec, out_dir, {k: v for k, v in expected.items() if k[1] in in_chunk})
    _drop_chunk(out_dir, chunk)  # parts are sealed in B2; free the disk now
    return part


def _discard_stage(dump: Path, out_dir: Path) -> None:
    """Remove the staging dump and its split dir — only once every unit is sealed."""
    with contextlib.suppress(OSError):
        dump.unlink()
    shutil.rmtree(out_dir, ignore_errors=True)


def export_stream(
    spec: TableSpec, expected: dict[tuple[str, str], int], cutoff_day: str, reuse: bool = True
) -> dict[str, Any]:
    """Dump once, then split -> verify -> upload -> delete ONE chunk at a time.

    The previous form split every day before uploading anything, so the 208 GiB
    dump and every split part had to coexist (416 GiB on a disk with 249 GiB
    free). Per-chunk staging bounds the extra space to one week (~25 GiB).

    The dump and the split dir are removed in a ``finally`` ONLY when every unit
    was verified and sealed, because reuse after a kill is the resume mechanism:
    a failed or interrupted pass keeps its dump so the next run skips the scan
    (a 196 GiB staging file was left behind forever when nothing owned it).
    """
    dump = ensure_dump(spec, cutoff_day, reuse)
    days = sorted({day for _, day in expected})
    out_dir = STAGE_ROOT / f"{spec.table}-units"
    out_dir.mkdir(parents=True, exist_ok=True)
    own(out_dir)
    summary: dict[str, Any] = {
        "table": spec.table,
        "units": 0,
        "rows": 0,
        "bytes": 0,
        "late": 0,
        "failed": [],
        "ok": [],
    }
    chunks = [days[i : i + CHUNK_DAYS] for i in range(0, len(days), CHUNK_DAYS)]
    done = 0
    try:
        for chunk in chunks:
            part = _run_chunk(dump, out_dir, chunk, expected, spec)
            for key in ("units", "rows", "bytes", "late"):
                summary[key] += part[key]
            summary["failed"].extend(part["failed"])
            summary["ok"].extend(part["ok"])
            done += 1
    finally:
        # Verified-complete only. A raised error stops `done` short and a short/failed
        # unit keeps the dump: reuse after a kill IS the resume mechanism, so deleting
        # on failure would turn a 21-minute scan into a full re-scan of the table.
        if done == len(chunks) and not summary["failed"]:
            _discard_stage(dump, out_dir)
    return summary
