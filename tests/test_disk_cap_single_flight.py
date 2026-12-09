"""Regression tests for the disk-cap cache and single-flight guard.

The daemon calls ``check_disk_cap`` once per cycle per chain. ``du -sb`` walks the
entire data tree, so an unbounded number of concurrent walks saturates CPU and IO.
MEASURED 2026-12-09 on the 21-chain daemon: 2-5 overlapping ``du`` processes at
all times, ~400% CPU. These tests pin both properties that stop it:

1. a verdict is reused for the TTL (no second walk), and
2. while one caller is measuring, every other caller uses the last verdict
   instead of starting another walk.

The measurement probe is injected through ``check_disk_cap(measure=...)`` so the
tests exercise real behaviour without monkeypatching a module global.
"""

from __future__ import annotations

import threading
import time
from pathlib import Path

import pytest

from lite_indexer.storage import disk


@pytest.fixture(autouse=True)
def _clean_cache() -> None:
    disk._CAP_CACHE.clear()
    assert not disk._CAP_LOCK.locked()


def _counter(value: int | None, calls: list[Path]):
    def measure(data_dir: Path, _exclude: tuple[str, ...]) -> int | None:
        calls.append(data_dir)
        return value

    return measure


def test_verdict_is_cached_within_ttl(tmp_path: Path) -> None:
    calls: list[Path] = []
    measure = _counter(1_000, calls)

    assert disk.check_disk_cap(tmp_path, cap_bytes=10_000, measure=measure) is True
    assert disk.check_disk_cap(tmp_path, cap_bytes=10_000, measure=measure) is True
    assert len(calls) == 1


def test_measure_above_cap_refuses_without_repeating(tmp_path: Path) -> None:
    calls: list[Path] = []
    measure = _counter(20_000, calls)

    assert disk.check_disk_cap(tmp_path, cap_bytes=10_000, measure=measure) is False
    assert disk.check_disk_cap(tmp_path, cap_bytes=10_000, measure=measure) is False
    assert len(calls) == 1


def test_stale_cache_is_remeasured(tmp_path: Path) -> None:
    calls: list[Path] = []
    disk._CAP_CACHE[str(tmp_path)] = (500, time.monotonic() - 3_600)
    measure = _counter(1_000, calls)

    assert disk.check_disk_cap(tmp_path, cap_bytes=10_000, measure=measure) is True
    assert len(calls) == 1


def test_single_flight_stops_a_second_walk(tmp_path: Path) -> None:
    started = threading.Event()
    release = threading.Event()
    calls: list[Path] = []

    def slow_measure(data_dir: Path, _exclude: tuple[str, ...]) -> int:
        calls.append(data_dir)
        started.set()
        release.wait(timeout=10)
        return 1_000

    result: list[bool] = []

    def first() -> None:
        result.append(disk.check_disk_cap(tmp_path, cap_bytes=10_000, measure=slow_measure))

    worker = threading.Thread(target=first, daemon=True)
    worker.start()
    assert started.wait(timeout=10), "the first walk never started"

    # Second caller must NOT start another walk; it takes the last verdict.
    second = disk.check_disk_cap(tmp_path, cap_bytes=10_000, measure=slow_measure)

    release.set()
    worker.join(timeout=10)

    assert second is True
    assert result == [True]
    assert len(calls) == 1, "single-flight failed: a concurrent walk was started"
    assert not disk._CAP_LOCK.locked()


def test_unmeasurable_tree_caches_under_cap(tmp_path: Path) -> None:
    calls: list[Path] = []
    measure = _counter(None, calls)

    # tmp_path lives on a real filesystem with more than the 1GB floor, so the
    # statvfs fallback decides — no injection needed for that half.
    assert disk.check_disk_cap(tmp_path, cap_bytes=10_000, measure=measure) is True
    assert disk.check_disk_cap(tmp_path, cap_bytes=10_000, measure=measure) is True
    assert len(calls) == 1
