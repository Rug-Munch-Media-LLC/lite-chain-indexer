"""sources — does ANY pickup location hold a missing day, or is it RPC-only work?

This answers the question the coverage number raises: of the days we are
missing, which can be loaded at all? The answer, measured 2026-12-13, is that
most cannot, and it is worth stating plainly because it changes the work.

THE 90-DAY LAKE IS NOT BLOCK-DAY DATA. Its manifest reports
`export_mode: arrival_cursor`, `cursor_col: ingested_at`, and instructs the
retention gate to refuse it for a drop. Polygon's `2026-12-12` partition held
rows whose `block_timestamp` spanned 2026-11-22..2026-12-13. A day-shaped
directory is a delta of what ARRIVED that day, so the lake cannot backfill
history — it is the wrong tool for this job, however much it looks like one.

THE ARCHIVE DOES HOLD block-day parquet, in three shapes that all appear in the
bucket, and is itself partial:

    <chain>/<YYYY-MM-DD>/<chain>_<YYYY-MM-DD>[-partNN].parquet
    <chain>/2026/<MM>/<DD>/<HH>/<chain>_<YYYY-MM-DD>.parquet   (hourly spool)

Measured: `2026/10/` was empty and `2026-10-01/` held 0 files, so an empty
directory is NOT data. A day counts only when at least one parquet OBJECT sits
under it — that distinction is why `archive_days` lists files and not dirs.
"""

from __future__ import annotations

import os
import subprocess

_ARCHIVE = "rmi-chain-data/parquet"
_LIST_TIMEOUT = 300
# Files whose basename starts like a block-day export; anything else (dex,
# launches, address activity) shares the directory and must not count.
_MIN_DATE_LEN = 10


def lake_days(root: str, chain: str, table: str) -> set[str]:
    """Day directories in a mounted lake (both `date=` and bare layouts)."""
    try:
        names = os.listdir(os.path.join(root, chain, table))
    except OSError:
        return set()
    stripped = (name.removeprefix("date=") for name in names)
    return {name for name in stripped if len(name) == _MIN_DATE_LEN}


def _bare_day(parts: list[str]) -> str | None:
    """`<chain>/<YYYY-MM-DD>/...` — the dated directory is the day."""
    for part in parts[:-1]:
        if len(part) == _MIN_DATE_LEN and part[4:5] == "-":
            return part
    return None


def _month_day(month: str, day: str) -> str | None:
    """`2026/09/20` -> `2026-09-20`, only when both components are two digits."""
    if len(month) == 2 and len(day) == 2:
        return f"2026-{month}-{day}"
    return None


def _nested_day(parts: list[str]) -> str | None:
    """`.../2026/<MM>/<DD>/<HH>/...` — the hourly spool layout."""
    for index, part in enumerate(parts[:-1]):
        if part == "2026" and index + 2 < len(parts):
            return _month_day(parts[index + 1], parts[index + 2])
    return None


def _day_from_path(path: str) -> str | None:
    """The block-day a parquet object belongs to, across both archive layouts."""
    parts = path.split("/")
    return _bare_day(parts) or _nested_day(parts)


def archive_days(chain: str, remote: str = "rugmunch-b2") -> set[str]:
    """Block-days that hold at least one parquet object in the archive bucket."""
    try:
        listing = subprocess.run(
            ["rclone", "lsf", "-R", "--files-only", f"{remote}:{_ARCHIVE}/{chain}/"],
            capture_output=True,
            text=True,
            timeout=_LIST_TIMEOUT,
            check=False,
        ).stdout
    except (OSError, subprocess.TimeoutExpired):
        return set()
    found: set[str] = set()
    for line in listing.splitlines():
        if line.endswith(".parquet"):
            day = _day_from_path(line)
            if day:
                found.add(day)
    return found


def source_days(chain: str, table: str, lake_root: str, remote: str = "rugmunch-b2") -> set[str]:
    """Every block-day we could load from, across lake and archive."""
    return lake_days(lake_root, chain, table) | archive_days(chain, remote)
