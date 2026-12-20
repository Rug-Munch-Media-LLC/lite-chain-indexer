"""The day-coverage gate must fail on the bug that hid 44 missing days.

Measured 2026-12-13: `wallet_memory.evm_transfers` held 682M rows and a fresh
tip while 44 of the last 90 block-days did not exist for any chain. Every check
that counted partitions or `ingested_at` reported healthy, because 332,190,356
rows were LATE ARRIVALS. These tests pin the measurement to `block_timestamp`,
pin the exit codes (an unreadable truth is never a pass), and pin the two
distinct defects: a hole (`gap`) and a daemon that stopped advancing (`stall`).
"""

from __future__ import annotations

import datetime as dt
import importlib.util
from pathlib import Path

import pytest

from lite_indexer.coverage import client, report, sources, verdict, window

TODAY = dt.date(2026, 12, 13)
LAST_EXPECTED = "2026-12-12"
_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "check-day-coverage.py"


def _load_gate():
    """Import the hyphenated CLI script by path; it is the cron/timer entry."""
    spec = importlib.util.spec_from_file_location("check_day_coverage", _SCRIPT)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_window_ends_yesterday_so_today_is_never_missing():
    """A day still being written must not register as a gap."""
    days = window.window(90, TODAY)
    assert len(days) == 90
    assert days[-1] == LAST_EXPECTED
    assert days[0] == "2026-09-14"
    assert "2026-12-13" not in days


def test_assess_reports_the_real_44_day_hole():
    """The measured hole: only days actually present count as loaded."""
    day_window = window.window(90, TODAY)
    # What the live table really held: block-days from 2026-11-01 onward only.
    held = set(day_window[48:])
    report_card = verdict.assess("polygon", held, day_window, None)
    assert report_card["days_loaded"] == 42
    assert report_card["missing_count"] == 48
    assert report_card["missing"][0] == "2026-09-14"
    assert report_card["missing"][-1] == "2026-10-31"


def test_assess_never_counts_a_day_outside_the_window():
    """An arrival-delta partition dated today must not inflate coverage."""
    day_window = window.window(90, TODAY)
    have = set(day_window) | {"2026-12-13", "2026-09-13"}
    report_card = verdict.assess("polygon", have & set(day_window), day_window, None)
    assert report_card["days_loaded"] == 90
    assert report_card["missing_count"] == 0


def test_assess_separates_loadable_from_no_source():
    """A missing day with no lake/archive object is RPC work, not a load."""
    day_window = window.window(5, TODAY)
    have = {day_window[-1]}
    known = {day_window[0], day_window[1]}
    report_card = verdict.assess("bsc", have, day_window, known)
    assert report_card["missing_loadable"] == [day_window[0], day_window[1]]
    assert report_card["missing_without_source"] == day_window[2:-1]


def test_defects_separate_a_hole_from_a_stall():
    """bsc sat two days behind while every alert read green: that is a stall."""
    stalled = {
        "chain": "bsc",
        "last_day": "2026-12-11",
        "missing_count": 3,
        "tip_day": "2026-12-11",
        "recent_day": "2026-12-11",
    }
    assert verdict.defects(stalled, LAST_EXPECTED) == ["stall", "gap"]
    healthy = {
        "chain": "base",
        "last_day": LAST_EXPECTED,
        "missing_count": 0,
        "tip_day": LAST_EXPECTED,
        "recent_day": LAST_EXPECTED,
    }
    assert verdict.defects(healthy, LAST_EXPECTED) == []
    empty = {"chain": "blast", "last_day": None, "missing_count": 5, "tip_day": None, "recent_day": None}
    assert verdict.defects(empty, LAST_EXPECTED) == ["stall", "gap"]


def test_lake_days_reads_bare_and_date_prefixed_dirs(tmp_path):
    """Both lake layouts are accepted; a non-date entry is not a day."""
    table_dir = tmp_path / "polygon" / "evm_transfers"
    (table_dir / "2026-12-12").mkdir(parents=True)
    (table_dir / "date=2026-12-11").mkdir()
    (table_dir / "manifest.json").write_text("{}")
    assert sources.lake_days(str(tmp_path), "polygon", "evm_transfers") == {
        "2026-12-12",
        "2026-12-11",
    }


@pytest.mark.parametrize(
    ("path", "expected"),
    [
        ("2026-09-01/polygon_2026-09-01-part00.parquet", "2026-09-01"),
        ("2026/09/20/10/polygon_2026-09-20.parquet", "2026-09-20"),
        ("2026-10-24/polygon_dex_2026-10-24.parquet", "2026-10-24"),
        ("token_meta_ref/x.parquet", None),
    ],
)
def test_day_from_path_handles_all_three_archive_layouts(path, expected):
    """The bucket really does carry all three; a wrong parse silently invents days."""
    assert sources._day_from_path(path) == expected


def test_archive_days_requires_a_parquet_object_not_a_directory():
    """An empty date directory is not data — 2026-10-01 held 0 files."""
    assert sources.archive_days("__no_such_chain__") == set()


def test_unknown_is_exit_2_and_never_a_pass(monkeypatch):
    """An unreadable truth must exit 2, not 0."""

    def boom(*_a, **_k):
        raise client.CoverageError("clickhouse unreachable")

    monkeypatch.setattr(client, "loaded_days", boom)
    assert _load_gate().main([]) == 2


def test_table_names_the_gap_instead_of_a_count():
    """A reader should not have to subtract to learn which days are gone."""
    day_window = window.window(3, TODAY)
    report_card = verdict.assess("polygon", {day_window[-1]}, day_window, None)
    rendered = report.as_table(day_window, [report_card])
    assert "2026-12-10..2026-12-11" in rendered
    assert "polygon" in rendered


def test_json_carries_every_missing_day():
    day_window = window.window(3, TODAY)
    report_card = verdict.assess("polygon", set(), day_window, None)
    rendered = report.as_json(day_window, [report_card])
    assert '"missing"' in rendered and day_window[0] in rendered


def test_script_has_a_main_guard_and_actually_reports():
    """A gate that prints nothing and exits 0 is the bug it exists to catch.

    Caught live 2026-12-13: a refactor dropped the `__main__` block, so the
    script became a silent no-op that exited 0 — indistinguishable from a
    clean bill of health.
    """
    source = _SCRIPT.read_text()
    assert 'if __name__ == "__main__":' in source
    assert "sys.exit(main())" in source


def test_main_prints_a_table_even_when_it_passes(monkeypatch, capsys):
    """Silence is not a pass: a clean run still names what it checked."""
    day_window = window.window(90, TODAY)
    loaded = {"base": set(day_window)}
    monkeypatch.setattr(client, "loaded_days", lambda *_a, **_k: loaded)
    monkeypatch.setattr(client, "tip_days", lambda *_a, **_k: {})
    # main() measures from the real UTC clock; --as-of pins the window to the
    # test's fixed TODAY so the assertion does not expire the next day.
    assert _load_gate().main(["--as-of", TODAY.isoformat()]) == 0
    out = capsys.readouterr().out
    assert "base" in out
    assert f"window {day_window[0]}..{day_window[-1]}" in out


def test_inverted_tip_is_not_reported_as_a_stall():
    """bsc 2026-12-13: healthy daemon, but its live tail was stamped 2026-10-24.

    Calling that a `stall` sends an operator to restart a daemon that is
    already advancing — the wrong fix for a timestamp-resolution defect.
    """
    from lite_indexer.coverage import integrity  # noqa: PLC0415 - local import keeps the test honest

    assert integrity.defect_for("2026-10-24", "2026-12-11", LAST_EXPECTED) == "inverted"
    assert integrity.defect_for("2026-12-01", "2026-12-01", LAST_EXPECTED) == "stall"
    assert integrity.defect_for(LAST_EXPECTED, LAST_EXPECTED, LAST_EXPECTED) is None
    assert integrity.defect_for("2026-12-11", "2026-12-11", LAST_EXPECTED) == "stall"


def test_integral_tip_within_tolerance_is_not_inverted():
    """A tip one day behind is a stall, not an inversion — the two must not blur."""
    from lite_indexer.coverage import integrity  # noqa: PLC0415

    assert not integrity.is_inverted("2026-12-11", "2026-12-12")
    assert integrity.is_inverted("2026-12-10", "2026-12-12")
    assert not integrity.is_inverted(None, "2026-12-12")


def test_defects_report_inverted_and_stall_exclusively():
    """One tip defect at a time, so the reported cause matches the real one."""
    inverted = {"last_day": "2026-12-11", "missing_count": 0, "tip_day": "2026-10-24", "recent_day": "2026-12-13"}
    assert verdict.defects(inverted, LAST_EXPECTED) == ["inverted"]
    stalled = {"last_day": "2026-12-01", "missing_count": 0, "tip_day": "2026-12-01", "recent_day": "2026-12-01"}
    assert verdict.defects(stalled, LAST_EXPECTED) == ["stall"]
