"""The chain-coverage gate must FAIL, and must never pass on an unreadable store.

The gate exists because the freshness gauges are liveness signals: a chain can
be writing rows right now and still have a month-long hole behind it. Measured
2026-12-13 (``docs/CHAIN-COVERAGE.md``): all 21 configured chains were live by
ingest age, and 20 of 21 were missing days inside the window.

These tests pin the three outcomes and, critically, prove the gate is **not
vacuously green** — a fixture with a known hole exits 1.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

_SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "check_chain_coverage.py"
_spec = importlib.util.spec_from_file_location("check_chain_coverage", _SCRIPT)
mod = importlib.util.module_from_spec(_spec)
assert _spec.loader is not None
_spec.loader.exec_module(mod)

check_chain_coverage = mod.check_chain_coverage


def _rows(chain: str, days_present: int, rows_24h: int, newest: str = "2026-12-13 11:00:00"):
    return [chain, str(days_present), str(rows_24h), newest]


class TestFailsOnAGap:
    def test_missing_day_fails(self) -> None:
        """A chain with 89 of 90 days present is a real gap, not 'almost fine'."""
        q = lambda _sql: [_rows("ethereum", 89, 1000)]  # noqa: E731
        assert check_chain_coverage(days=90, chains=("ethereum",), query_fn=q) == 1

    def test_no_recent_rows_fails_even_when_history_is_complete(self) -> None:
        """Complete history, silent for a day -> still a failure."""
        q = lambda _sql: [_rows("base", 90, 0)]  # noqa: E731
        assert check_chain_coverage(days=90, chains=("base",), query_fn=q) == 1

    def test_chain_absent_from_clickhouse_fails(self) -> None:
        q = lambda _sql: []  # noqa: E731
        assert check_chain_coverage(days=90, chains=("blast",), query_fn=q) == 1


class TestPassesOnlyWhenComplete:
    def test_complete_and_current_passes(self) -> None:
        q = lambda _sql: [_rows("polygon", 90, 318_471)]  # noqa: E731
        assert check_chain_coverage(days=90, chains=("polygon",), query_fn=q) == 0

    def test_extra_clickhouse_chains_are_noted_not_failed(self) -> None:
        q = lambda _sql: [_rows("polygon", 90, 5), _rows("solana", 90, 5)]  # noqa: E731
        assert check_chain_coverage(days=90, chains=("polygon",), query_fn=q) == 0


class TestUnknownIsNeverAPass:
    def test_unreadable_clickhouse_exits_two(self) -> None:
        def boom(_sql: str):
            raise RuntimeError("Authentication failed")

        assert check_chain_coverage(days=90, chains=("ethereum",), query_fn=boom) == 2

    def test_exit_two_is_distinct_from_pass(self) -> None:
        assert (
            check_chain_coverage(
                days=90, chains=("ethereum",), query_fn=lambda _s: (_ for _ in ()).throw(RuntimeError("x"))
            )
            != 0
        )


class TestMeasuredProductionShape:
    def test_todays_measured_failures_reproduce(self) -> None:
        """The 2026-12-13 reading: 20 of 21 chains gapped -> the gate fails."""
        measured = {
            "avalanche": (42 - 31, 678),
            "bsc": (42 - 30, 0),
            "blast": (42 - 27, 0),
            "polygon": (42, 318_471),
            "ethereum": (42, 1_151_449),
        }
        rows = [_rows(c, p, r) for c, (p, r) in measured.items()]
        assert check_chain_coverage(days=90, chains=tuple(measured), query_fn=lambda _s: rows) == 1
