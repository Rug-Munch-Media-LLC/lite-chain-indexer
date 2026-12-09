"""Regression tests for the disk-cap cache and single-flight guard.

The daemon calls ``check_disk_cap`` once per cycle per chain. ``du -sb`` walks the
entire data tree, so an unbounded number of concurrent walks saturates CPU and IO.
MEASURED 2026-12-09 on the 21-chain daemon: 2-5 overlapping ``du`` processes at
all times, ~400% CPU. These tests pin both properties that stop it:

1. a verdict is reused for the TTL (no second walk), and
2. while one caller is measuring, every other caller uses the last verdict
   instead of starting another walk.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from lite_indexer.storage import disk


@pytest.fixture(autouse=True)
def _clean_cache() -> None:
    disk._CAP_CACHE.clear()
    assert not disk._CAP_LOCK.locked()


def test_verdict_is_cached_within_ttl(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    calls: list[Path] = []

    def fake_measure(data_dir: Path, exclude_patterns: tuple[str, ...]) -> int:
        calls.append(data_dir)
        return 1_000

    monkeypatch.setattr(disk, "_measure_cap_bytes", fake_measure)

    assert disk.check_disk_cap(tmp_path, cap_bytes=10_000) is True
    assert disk.check_disk_cap(tmp_path, cap_bytes=10_000) is True
    assert len(calls) == 1


def test_measure_above_cap_refuses_without_repeating(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(disk, "_measure_cap_bytes", lambda _d, _e: 20_000)

    assert disk.check_disk_cap(tmp_path, cap_bytes=10_000) is False
    assert disk.check_disk_cap(tmp_path, cap_bytes=10_000) is False


def test_single_flight_uses_last_verdict_while_a_walk_is_running(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setattr(disk, "_CAP_TTL_S", 0.0)
    disk._CAP_CACHE[str(tmp_path)] = (5_000, -1.0)

    def fail_measure(_d: Path, _e: tuple[str, ...]) -> int:
        raise AssertionError("a second walk must not start while one is in flight")

    monkeypatch.setattr(disk, "_measure_cap_bytes", fail_measure)

    assert disk._CAP_LOCK.acquire(blocking=False)
    try:
        assert disk.check_disk_cap(tmp_path, cap_bytes=10_000) is True
    finally:
        disk._CAP_LOCK.release()


def test_single_flight_without_a_previous_verdict_fails_open(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(disk, "_CAP_TTL_S", 0.0)
    disk._CAP_CACHE.clear()

    def fail_measure(_d: Path, _e: tuple[str, ...]) -> int:
        raise AssertionError("a second walk must not start while one is in flight")

    monkeypatch.setattr(disk, "_measure_cap_bytes", fail_measure)

    assert disk._CAP_LOCK.acquire(blocking=False)
    try:
        assert disk.check_disk_cap(tmp_path, cap_bytes=10_000) is True
    finally:
        disk._CAP_LOCK.release()


def test_unmeasurable_tree_caches_under_cap(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    calls: list[Path] = []

    def none_measure(data_dir: Path, _e: tuple[str, ...]) -> None:
        calls.append(data_dir)
        return None

    monkeypatch.setattr(disk, "_measure_cap_bytes", none_measure)
    monkeypatch.setattr(disk.os, "statvfs", lambda _p: type("S", (), {"f_frsize": 1, "f_bavail": 10**12})())

    assert disk.check_disk_cap(tmp_path, cap_bytes=10_000) is True
    assert disk.check_disk_cap(tmp_path, cap_bytes=10_000) is True
    assert len(calls) == 1


def test_lock_is_released_after_measurement(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setattr(disk, "_measure_cap_bytes", lambda _d, _e: 1_000)

    assert disk.check_disk_cap(tmp_path, cap_bytes=10_000) is True
    assert not disk._CAP_LOCK.locked()

    # And the lock is still usable for the next real measurement.
    acquired = disk._CAP_LOCK.acquire(blocking=False)
    assert acquired
    disk._CAP_LOCK.release()
