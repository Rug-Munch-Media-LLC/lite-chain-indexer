#!/usr/bin/env python3
"""Reuse legacy rmi-chain-data parquet days in the lake (no provider calls).

OLD bucket rugmunch-b2:rmi-chain-data/parquet/<chain>/<date>/ holds per-day
bundles (manifest.json tables -> parquet_files; e.g. polygon 2026-09-25
= 16,789,660 evm_transfers rows / 67 files + dex_events). Covers most of the
pre-November 90-day window at zero portal cost.

For every legacy (chain, date, table) whose lake date dir is absent, copy each
part to <dst>/<chain>/<table>/<date>/part-NNNNN.parquet (rclone B2 server-side
copy) and write a lake-shaped manifest.json. BACKTEST: each copied part's
bytes must equal the source bytes (rclone lsf size) and the part count must
match the manifest; a mismatch marks the day FAILED and does not write the
manifest. Lake-present dates are skipped untouched.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
import re
import subprocess
import tempfile
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

logger = logging.getLogger(__name__)

SRC = os.environ.get("LEGACY_PARQUET_REMOTE", "rugmunch-b2:rmi-chain-data/parquet")
DST = os.environ.get("LAKE_PARQUET_REMOTE", "rugmunch-b2:rmi-chain-lake-90d/parquet")
DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _rclone(args, timeout=120.0):
    return subprocess.run(["rclone", *args], capture_output=True, text=True, timeout=timeout)


def _lsf_dirs(path):
    p = _rclone(["lsf", "--dirs-only", path.rstrip("/") + "/"])
    return [ln.strip().rstrip("/") for ln in p.stdout.splitlines() if ln.strip()] if p.returncode == 0 else []


def _parse_size(ln: str) -> tuple[str, int] | None:
    """(name, bytes) from one `lsf --format ps` line, or None when unparsable."""
    if "|" not in ln:
        return None
    name, size = ln.rsplit("|", 1)
    try:
        return name.strip(), int(size.strip() or 0)
    except ValueError:
        logger.debug("lsf_size_unparsable", line=ln[:80])
        return None


def _file_sizes(path):
    p = _rclone(["lsf", "--files-only", "--format", "ps", "--separator", "|", path.rstrip("/") + "/"])
    out: dict[str, int] = {}
    if p.returncode != 0:
        return out
    for ln in p.stdout.splitlines():
        parsed = _parse_size(ln)
        if parsed is not None:
            out[parsed[0]] = parsed[1]
    return out


def _nested_dates(root: str, year: str) -> set[str]:
    """YYYY-MM-DD dates under the legacy YYYY/MM/DD layout for one year."""
    out: set[str] = set()
    for mm in _lsf_dirs(f"{root}/{year}"):
        if not re.fullmatch(r"\d{2}", mm):
            continue
        out.update(f"{year}-{mm}-{dd}" for dd in _lsf_dirs(f"{root}/{year}/{mm}") if re.fullmatch(r"\d{2}", dd))
    return out


def _src_dates(chain: str) -> set[str]:
    """Every date the legacy day-directory (or YYYY/MM/DD) layout holds."""
    root = f"{SRC}/{chain}"
    dates: set[str] = set()
    for name in _lsf_dirs(root):
        if DATE_RE.match(name):
            dates.add(name)
        elif re.fullmatch(r"\d{4}", name):
            dates |= _nested_dates(root, name)
    return dates


def _cat(path):
    p = _rclone(["cat", path], timeout=120.0)
    return p.stdout if p.returncode == 0 and p.stdout.strip() else None


def _copy_to(src, dst, attempts=3):
    for _ in range(attempts):
        p = _rclone(["copyto", src, dst], timeout=600.0)
        if p.returncode == 0:
            return True
    print(f"COPY-FAIL {src} -> {dst}", flush=True)
    return False


@dataclass(frozen=True)
class DayRef:
    """The (chain, table, date) a lake manifest is written for."""

    chain: str
    table: str
    date: str


@dataclass(frozen=True)
class DayCtx:
    """One legacy day being reused: its source sizes and the lake's present dates."""

    chain: str
    date: str
    src_sizes: dict[str, int]
    present: dict[str, set[str]]
    dry: bool


def _write_manifest(ref: DayRef, rows: int, parts: list[str], total_bytes: int) -> None:
    mf = {
        "chain": ref.chain,
        "table": ref.table,
        "date": ref.date,
        "rows": rows,
        "row_count": rows,
        "verified": True,
        "complete": True,
        "bytes": total_bytes,
        "parts": parts,
        "format": "parquet/zstd",
        "producer": "lake-legacy-reuse/1.0",
        "source": f"legacy:{SRC}/{ref.chain}/{ref.date}",
    }
    with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as fh:
        json.dump(mf, fh)
        tmp = fh.name
    try:
        _copy_to(tmp, f"{DST}/{ref.chain}/{ref.table}/{ref.date}/manifest.json")
    finally:
        Path(tmp).unlink(missing_ok=True)


def _load_day_manifest(chain: str, date: str) -> dict | None:
    """The legacy day manifest, or None when absent/unreadable (printed)."""
    raw = _cat(f"{SRC}/{chain}/{date}/manifest.json")
    if raw is None:
        print(f"  {chain} {date}: no manifest — skipped", flush=True)
        return None
    try:
        return json.loads(raw)
    except ValueError:
        logger.warning("legacy_manifest_unreadable", chain=chain, date=date)
        print(f"  {chain} {date}: unreadable manifest — skipped", flush=True)
        return None


def _copy_parts(chain: str, table: str, date: str, files: list[str]) -> list[tuple[str, str]]:
    """Copy every source part to part-NNNNN; the pairs copied before any failure."""
    parts: list[tuple[str, str]] = []
    for i, fn in enumerate(files):
        dst_name = f"part-{i:05d}.parquet"
        if not _copy_to(f"{SRC}/{chain}/{date}/{fn}", f"{DST}/{chain}/{table}/{date}/{dst_name}"):
            break
        parts.append((fn, dst_name))
    return parts


def _size_mismatches(parts: list[tuple[str, str]], src_sizes: dict, dst_sizes: dict) -> list[tuple]:
    """Copied parts whose destination bytes differ from the source bytes."""
    return [
        (fn, src_sizes.get(fn), dst_sizes.get(dn))
        for fn, dn in parts
        if src_sizes.get(fn) is None or dst_sizes.get(dn) != src_sizes.get(fn)
    ]


def _dry_report(ctx: DayCtx, table: str, files: list[str], rows: int) -> int:
    """Print what a dry run would copy for one table; returns 1 (would-copy)."""
    missing = [f for f in files if f not in ctx.src_sizes]
    print(
        f"  {ctx.chain} {ctx.date} {table}: WOULD copy {len(files)} parts rows={rows} sizes_ok={not missing}",
        flush=True,
    )
    return 1


def _reuse_copied(ctx: DayCtx, table: str, files: list[str], rows: int) -> int:
    """Copy + byte-verify every part of one table, then write the manifest."""
    parts = _copy_parts(ctx.chain, table, ctx.date, files)
    if len(parts) != len(files):
        print(
            f"  {ctx.chain} {ctx.date} {table}: PARTIAL copy {len(parts)}/{len(files)} — manifest NOT written",
            flush=True,
        )
        return 0
    # BACKTEST: every copied part must equal the source bytes
    dst_sizes = _file_sizes(f"{DST}/{ctx.chain}/{table}/{ctx.date}")
    bad = _size_mismatches(parts, ctx.src_sizes, dst_sizes)
    if bad:
        print(f"  {ctx.chain} {ctx.date} {table}: SIZE-MISMATCH {bad[:3]} — manifest NOT written", flush=True)
        return 0
    total = sum(int(ctx.src_sizes[fn]) for fn, _ in parts)
    _write_manifest(DayRef(ctx.chain, table, ctx.date), rows, [dn for _, dn in parts], total)
    print(f"  {ctx.chain} {ctx.date} {table}: copied+verified {len(parts)} parts rows={rows} bytes={total}", flush=True)
    ctx.present.setdefault(table, set()).add(ctx.date)
    return 1


def _files_of(info: dict) -> list[str]:
    """The legacy manifest's parquet file list for one table ([] when absent)."""
    return list(info.get("parquet_files") or [])


def _rows_of(info: dict) -> int:
    """The legacy manifest's row count for one table (0 when absent)."""
    return int(info.get("rows") or 0)


def _reuse_table(ctx: DayCtx, table: str, info: dict) -> int:
    """Reuse one legacy table of one day; 1 when it was copied (or would be)."""
    files = _files_of(info)
    if not files or ctx.date in ctx.present.get(table, set()):
        return 0
    if ctx.dry:
        return _dry_report(ctx, table, files, _rows_of(info))
    return _reuse_copied(ctx, table, files, _rows_of(info))


def _reuse_day(chain: str, date: str, present: dict[str, set[str]], dry: bool) -> int:
    """Reuse every legacy table of one day; returns the table-days reused."""
    man = _load_day_manifest(chain, date)
    if man is None:
        return 0
    ctx = DayCtx(chain=chain, date=date, src_sizes=_file_sizes(f"{SRC}/{chain}/{date}"), present=present, dry=dry)
    return sum(_reuse_table(ctx, table, info) for table, info in (man.get("tables") or {}).items())


def _parse(argv):
    ap = argparse.ArgumentParser()
    ap.add_argument("--from", dest="date_from", default="2026-09-21")
    ap.add_argument("--to", dest="date_to", default="2026-10-25")
    ap.add_argument("--chains", default="")
    ap.add_argument("--dry-run", action="store_true")
    ap.add_argument("--jobs", type=int, default=8)
    return ap.parse_args(argv)


def _chains(a: argparse.Namespace) -> list[str]:
    picked = [c.strip() for c in a.chains.split(",") if c.strip()]
    return picked or _lsf_dirs(SRC)


def _window_dates(chain: str, window: set[str]) -> list[str]:
    """Legacy dates of one chain that fall inside the run window."""
    return sorted(d for d in _src_dates(chain) if d in window)


def _present_map(chain: str) -> dict[str, set[str]]:
    """Lake dates already present per table for this chain."""
    return {t: set(_lsf_dirs(f"{DST}/{chain}/{t}")) for t in _lsf_dirs(f"{DST}/{chain}")}


def _result_of(f) -> int:
    """A day future's count, or 0 when the day errored (printed, not raised)."""
    try:
        return f.result()
    except Exception as exc:
        logger.warning("legacy_day_failed", error=str(exc)[:120])
        print("DAY-ERR", exc, flush=True)
        return 0


def _chain_total(chain: str, window: set[str], a: argparse.Namespace) -> int:
    """Reuse every in-window legacy date of one chain; returns the count."""
    dates = _window_dates(chain, window)
    if not dates:
        print(f"{chain}: no legacy dates in window", flush=True)
        return 0
    present = _present_map(chain)
    print(f"{chain}: legacy dates {len(dates)} in window", flush=True)
    with ThreadPoolExecutor(max_workers=a.jobs) as pool:
        futs = [pool.submit(_reuse_day, chain, d, present, a.dry_run) for d in dates]
        return sum(_result_of(f) for f in futs)


def main(argv=None):
    a = _parse(argv)
    start = dt.date.fromisoformat(a.date_from)
    end = dt.date.fromisoformat(a.date_to)
    window = {(start + dt.timedelta(days=i)).isoformat() for i in range((end - start).days + 1)}
    total = sum(_chain_total(chain, window, a) for chain in _chains(a))
    print(f"TOTAL {'would-copy' if a.dry_run else 'copied'} table-days: {total}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
