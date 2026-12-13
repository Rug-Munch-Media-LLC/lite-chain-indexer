"""verdict — one chain's coverage answer, and whether it is a failure.

A missing day and a tip one day behind are different defects (a hole versus a
stall) and are reported separately, because the fixes are different: a hole is
a backfill, a stall is a daemon that stopped advancing. Collapsing them into
one "incomplete" flag is how `bsc` sat two days behind while every alert read
green.
"""

from __future__ import annotations

from lite_indexer.coverage import integrity


def _bounds(have: set[str]) -> tuple[str | None, str | None]:
    """First and last day held, or a pair of Nones for a chain with nothing."""
    if not have:
        return None, None
    return min(have), max(have)


def _loadability(missing: list[str], sources: set[str] | None) -> dict:
    """Which missing days a lake/archive object could supply, when we asked."""
    if sources is None:
        return {}
    return {
        "missing_loadable": [day for day in missing if day in sources],
        "missing_without_source": [day for day in missing if day not in sources],
    }


def assess(
    chain: str,
    have: set[str],
    day_window: list[str],
    sources: set[str] | None = None,
    tip: dict[str, str] | None = None,
) -> dict:
    """Loaded/missing days for one chain, plus loadability and tip integrity."""
    missing = [day for day in day_window if day not in have]
    first_day, last_day = _bounds(have)
    report = {
        "chain": chain,
        "days_loaded": len(day_window) - len(missing),
        "days_expected": len(day_window),
        "first_day": first_day,
        "last_day": last_day,
        "missing": missing,
        "missing_count": len(missing),
    }
    report.update(_loadability(missing, sources))
    report.update(tip or {"tip_day": last_day, "recent_day": last_day})
    return report


def defects(report: dict, last_expected: str) -> list[str]:
    """Named defects for one chain: `inverted`, `stall`, and/or `gap`.

    `inverted` and `stall` are mutually exclusive: a mis-stamped tip is not a
    stopped walker, and reporting both would send an operator to restart a
    healthy daemon.
    """
    found = []
    tip_defect = integrity.defect_for(report.get("tip_day"), report.get("recent_day"), last_expected)
    if tip_defect:
        found.append(tip_defect)
    if report["missing_count"]:
        found.append("gap")
    return found
