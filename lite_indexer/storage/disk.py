"""
Disk space management — free space checks and capacity enforcement.

Provides utilities for checking disk availability before write operations
to prevent disk-full scenarios.
"""

from __future__ import annotations

import asyncio
import os
import shutil
import subprocess
import threading
import time
from collections.abc import Callable
from pathlib import Path

from lite_indexer.config import DATA_DIR, DISK_CAP_BYTES, MIN_FREE_DISK_BYTES
from lite_indexer.logging import get_logger

logger = get_logger(__name__)


def check_disk_space(min_free_bytes: int = MIN_FREE_DISK_BYTES) -> bool:
    """Check if there's enough disk space to continue.

    Returns True if OK, False if dangerously low.
    """
    try:
        # Check the parent of DATA_DIR or /srv/[INTERNAL_DATA_DIR] if DATA_DIR is relative
        check_path = DATA_DIR.parent if DATA_DIR.is_absolute() else Path("/srv/[INTERNAL_DATA_DIR]")
        usage = shutil.disk_usage(check_path)
        free = usage.free
        if free < min_free_bytes:
            logger.error(
                "disk_full",
                free_gb=round(free / 1e9, 2),
                min_gb=round(min_free_bytes / 1e9, 2),
            )
            return False
        return True
    except OSError as exc:
        logger.warning("disk_space_check_failed", error=str(exc)[:80])
        return True  # Fail open


#: {data_dir: (bytes, measured_at)} for check_disk_cap. A disk CAP does not need a
#: per-second exact measurement, and `du -sb` walks the whole tree - see the note in
#: check_disk_cap.
_CAP_CACHE: dict[str, tuple[int, float]] = {}
_CAP_TTL_S = float(os.environ.get("DISK_CAP_TTL_S", "60"))
#: Only one caller may walk the tree at a time. The TTL alone does not bound the
#: number of concurrent walks: `du -sb` over a multi-TB tree can run for minutes
#: while the TTL is 60 s, so every chain slot starts its own walk the moment the
#: cached value goes stale. See the single-flight note in check_disk_cap.
_CAP_LOCK = threading.Lock()


def _measure_cap_bytes(data_dir: Path, exclude_patterns: tuple[str, ...]) -> int | None:
    """Walk ``data_dir`` with ``du -sb``; return total bytes, or None if unmeasurable."""
    cmd = ["/usr/bin/du", "-sb", str(data_dir)]
    for pattern in exclude_patterns:
        cmd += ["--exclude", pattern]
    try:
        result = subprocess.run(
            cmd,
            capture_output=True,
            text=True,
            timeout=300,
            check=False,
        )
    except (subprocess.SubprocessError, FileNotFoundError) as exc:
        logger.warning("disk_quota_probe_failed", error=str(exc)[:80])
        return None
    if result.returncode != 0:
        return None
    try:
        return int(result.stdout.split()[0])
    except (IndexError, ValueError):
        logger.warning("disk_quota_probe_unparsable", output=result.stdout[:80])
        return None


def _fresh_verdict(key: str, cap_bytes: int) -> bool | None:
    """Return the cached verdict while it is fresh, or None when it must be re-measured."""
    cached = _CAP_CACHE.get(key)
    if cached is None or (time.monotonic() - cached[1]) >= _CAP_TTL_S:
        return None
    return cached[0] < cap_bytes


def _statvfs_has_room(data_dir: Path) -> bool:
    """Cheap fallback when the tree cannot be walked: at least 1GB free."""
    try:
        stat = os.statvfs(str(data_dir))
    except (OSError, AttributeError):
        return True  # Fail open
    return stat.f_frsize * stat.f_bavail > 1024**3


def _refresh_verdict(
    key: str,
    data_dir: Path,
    cap_bytes: int,
    exclude_patterns: tuple[str, ...],
    measure: Callable[[Path, tuple[str, ...]], int | None],
) -> bool:
    """Re-measure under the single-flight lock and store the verdict."""
    fresh = _fresh_verdict(key, cap_bytes)
    if fresh is not None:
        return fresh
    total_bytes = measure(data_dir, exclude_patterns)
    if total_bytes is None:
        # MEASURED 2026-12-04: `du -sb` over a multi-TB /data can exceed even the
        # 300 s timeout. A failed probe caches "under cap" for the TTL;
        # check_disk_space (a statvfs) still runs on every call.
        _CAP_CACHE[key] = (0, time.monotonic())
        return _statvfs_has_room(data_dir)
    _CAP_CACHE[key] = (total_bytes, time.monotonic())
    if total_bytes < cap_bytes:
        return True
    logger.error(
        "disk_cap_exceeded",
        usage_gb=round(total_bytes / 1024**3, 2),
        cap_gb=round(cap_bytes / 1024**3, 2),
    )
    return False


def check_disk_cap(
    data_dir: Path = DATA_DIR,
    cap_bytes: int = DISK_CAP_BYTES,
    exclude_patterns: tuple[str, ...] = (),
    measure: Callable[[Path, tuple[str, ...]], int | None] = _measure_cap_bytes,
) -> bool:
    """Check if data directory is under the disk cap.

    Args:
        data_dir: Directory to measure.
        cap_bytes: Maximum allowed bytes.
        exclude_patterns: Glob patterns to exclude from the size
            calculation (passed to ``du --exclude``). Used to omit the
            NDJSON replay buffer (``*.jsonl`` / ``*.jsonl.zst``) when
            ``NDJSON_ENABLED`` is off so the cap only counts the durable
            Parquet/state data.
        measure: Bytes-of-tree probe. Injectable so tests can exercise the
            cache and single-flight behaviour without monkeypatching a module
            global (production always passes the default).

    Returns True if we can write, False if cap exceeded.
    """
    if not data_dir.exists():
        return True

    # TTL CACHE. `du -sb` walks the ENTIRE tree. The sync loop calls this once per
    # cycle PER CHAIN, so with 21 chains it is a continuous full-filesystem scan -
    # MEASURED 2026-11-28: `du -sb /data` at 104% CPU with io PSI spiking to 17%,
    # on a box whose only other load was normal indexing. A disk CAP does not need
    # to be exact every second: a 60 s stale measurement can only let a write
    # through slightly under the cap, which the free-space check catches anyway.
    key = str(data_dir)
    cached_verdict = _fresh_verdict(key, cap_bytes)
    if cached_verdict is not None:
        return cached_verdict

    # SINGLE-FLIGHT. The TTL bounds how OFTEN a walk starts, not how many run at
    # once: a walk over a multi-TB tree outlives a 60 s TTL, so every other chain
    # slot saw a stale cache and started its own walk. MEASURED 2026-12-09 on the
    # 21-chain daemon: 2-5 overlapping `du` processes at all times, ~400% CPU and
    # sustained io PSI. Only the lock holder measures; everyone else uses the last
    # verdict. The acquire is deliberately NON-BLOCKING - a write path must never
    # queue behind a multi-minute filesystem walk.
    if not _CAP_LOCK.acquire(blocking=False):
        stale = _CAP_CACHE.get(key)
        return stale[0] < cap_bytes if stale is not None else True

    try:
        return _refresh_verdict(key, data_dir, cap_bytes, exclude_patterns, measure)
    finally:
        _CAP_LOCK.release()


def check_write_ok(label: str = "", data_dir: Path = DATA_DIR, cap_bytes: int = DISK_CAP_BYTES) -> bool:
    """Combined disk cap + free space check before a write operation."""
    if not check_disk_cap(data_dir, cap_bytes):
        logger.error("write_aborted_disk_cap", label=label)
        return False
    if not check_disk_space():
        logger.error("write_aborted_disk_space", label=label)
        return False
    return True


async def check_disk_cap_async(
    data_dir: Path = DATA_DIR,
    cap_bytes: int = DISK_CAP_BYTES,
    exclude_patterns: tuple[str, ...] = (),
) -> bool:
    """Async ``check_disk_cap`` — runs the ``du`` subprocess in a worker thread.

    The sync ``check_disk_cap`` spawns ``/usr/bin/du -sb`` via
    ``subprocess.run`` which blocks the calling thread for up to the
    10s timeout. Called from the async sync loop on the event loop thread
    that would stall ALL chains (observed: multi-chain daemon freezes while
    one chain's disk check runs). ``asyncio.to_thread`` moves the blocking
    ``du`` off the event loop; the loop keeps serving RPC/state work.

    Returns True if we can write, False if cap exceeded (same semantics as
    the sync version).
    """
    return await asyncio.to_thread(check_disk_cap, data_dir, cap_bytes, exclude_patterns)


async def check_write_ok_async(
    label: str = "",
    data_dir: Path = DATA_DIR,
    cap_bytes: int = DISK_CAP_BYTES,
) -> bool:
    """Async ``check_write_ok`` — disk cap + free space checks off the loop."""
    if not await check_disk_cap_async(data_dir, cap_bytes):
        logger.error("write_aborted_disk_cap", label=label)
        return False
    if not check_disk_space():
        logger.error("write_aborted_disk_space", label=label)
        return False
    return True
