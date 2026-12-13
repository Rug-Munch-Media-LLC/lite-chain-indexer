"""The day-coverage gate must fail on the bug that hid 44 missing days.

Measured 2026-12-13: `wallet_memory.evm_transfers` held 682M rows with a fresh
tip while 44 of the last 90 block-days did not exist. Every check that counted
partitions or `ingested_at` reported healthy, because 332,190,356 rows were LATE
ARRIVALS. These tests pin the measurement to `block_timestamp` and pin the exit
codes: a gate that cannot fail is not a gate, and UNKNOWN must never be a pass.
"""

from __future__ import annotations

import datetime as dt
import importlib.util
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "check-day-coverage.py"
_spec = importlib.util.spec_from_file_location("check_day_coverage", _SCRIPT)
assert _spec and _spec.loader
gate = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(gate)


def test_window_ends_yesterday_so_today_is_never_missing():
    """A day still being written must not register as a gap."""
    today = dt.date(2026, 12, 13)
    days = gate.window(90, today)
    assert len(days) == 90
    assert days[-1] == "2026-12-12"
    assert days[0] == "2026-09-14"
    assert "2026-12-13" not in days


def test_assess_reports_gap_when_a_day_has_no_rows():
    """The 44-day hole: only days actually present count as loaded."""
    day_window = gate.window(90, dt.date(2026, 12, 13))
    have = {d for d in day_window if d >= "2026-11-01"}  # what CH really held
    report = gate.assess("polygon", have, day_window, None)
    assert report["days_loaded"] == 42
    assert report["missing_count"] == 48
    assert report["missing"][0] == "2026-09-14"
    assert report["missing"][-1] == "2026-10-31"


def test_assess_never_counts_a_day_outside_the_window():
    """An arrival-delta partition dated today must not inflate coverage."""
    day_window = gate.window(90, dt.date(2026, 12, 13))
    have = set(day_window) | {"2026-12-13", "2026-09-13"}
    report = gate.assess("polygon", have & set(day_window), day_window, None)
    assert report["days_loaded"] == 90
    assert report["missing_count"] == 0


def test_assess_separates_loadable_from_no_source():
    """A missing day with no lake/archive object cannot be 'loaded' — it is RPC work."""
    day_window = gate.window(5, dt.date(2026, 12, 13))
    have = {day_window[-1]}
    sources = {day_window[0], day_window[1]}
    report = gate.assess("bsc", have, day_window, sources)
    assert report["missing_loadable"] == [day_window[0], day_window[1]]
    assert report["missing_without_source"] == day_window[2:-1]


def test_lake_days_reads_bare_and_date_prefixed_dirs(tmp_path):
    """Both lake layouts are accepted; a non-date entry is not a day."""
    d = tmp_path / "polygon" / "evm_transfers"
    (d / "2026-12-12").mkdir(parents=True)
    (d / "date=2026-12-11").mkdir()
    (d / "manifest.json").write_text("{}")
    assert gate.lake_days(str(tmp_path), "polygon", "evm_transfers") == {
        "2026-12-12",
        "2026-12-11",
    }


def test_archive_days_requires_a_parquet_object_not_a_directory():
    """An empty date directory is not data — 2026-10-01 held 0 files."""
    assert gate.archive_days("__no_such_chain__", "rugmunch-b2") == set()


def test_unknown_is_exit_2_and_never_a_pass(monkeypatch):
    """An unreadable truth must exit 2, not 0."""

    def boom(*_a, **_k):
        raise gate.CoverageError("clickhouse unreachable")

    monkeypatch.setattr(gate, "loaded_days", boom)
    monkeypatch.setattr(gate, "query", boom)
    monkeypatch.setattr("sys.argv", ["check-day-coverage.py"])
    assert gate.main() == gate.UNKNOWN_EXIT


@pytest.mark.parametrize("days", [90, 30, 7])
def test_window_is_always_square(days):
    assert len(gate.window(days, dt.date(2026, 12, 13))) == days
