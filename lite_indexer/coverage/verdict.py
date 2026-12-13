"""verdict — one chain's coverage answer, and whether it is a failure.

A missing day and a tip one day behind are different defects (a hole versus a
stall) and are reported separately, because the fixes are different: a hole is
a backfill, a stall is a daemon that stopped advancing. Collapsing them into
one "incomplete" flag is how `bsc` sat two days behind while every alert read
green.
"""

from __future__ import annotations


def assess(chain: str, have: set[str], day_window: list[str], sources: set[str] | None) -> dict:
    """Loaded/missing days for one chain, plus loadability when sources are known."""
    missing = [day for day in day_window if day not in have]
    report = {
        "chain": chain,
        "days_loaded": len(day_window) - len(missing),
        "days_expected": len(day_window),
        "first_day": min(have) if have else None,
        "last_day": max(have) if have else None,
        "missing": missing,
        "missing_count": len(missing),
    }
    if sources is not None:
        report["missing_loadable"] = [day for day in missing if day in sources]
        report["missing_without_source"] = [day for day in missing if day not in sources]
    return report


def defects(report: dict, last_expected: str) -> list[str]:
    """Named defects for one chain: `stall` (tip behind) and `gap` (missing day)."""
    found = []
    if not report["last_day"] or report["last_day"] < last_expected:
        found.append("stall")
    if report["missing_count"]:
        found.append("gap")
    return found
