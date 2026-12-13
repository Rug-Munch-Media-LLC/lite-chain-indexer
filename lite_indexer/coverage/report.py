"""report — render coverage verdicts for a human and for a timer.

Two shapes only: a table a person reads, and JSON a unit consumes. The table
leads with the defect that matters (a gap is named by its first and last
missing day, not by a count) so the reader does not have to subtract.
"""

from __future__ import annotations

import json


def as_json(day_window: list[str], reports: list[dict]) -> str:
    """Machine-readable form, including every missing day."""
    return json.dumps(
        {"window": [day_window[0], day_window[-1]], "chains": reports},
        indent=1,
    )


def as_table(day_window: list[str], reports: list[dict]) -> str:
    """One line per chain: loaded, expected, and the gap it is hiding."""
    lines = [
        f"window {day_window[0]}..{day_window[-1]} ({len(day_window)} days)",
        f"{'chain':12}{'loaded':>8}{'expect':>8}{'missing':>9}  {'first':11}{'last':11}  gap",
    ]
    for report in reports:
        missing = report["missing"]
        gap = f"{missing[0]}..{missing[-1]}" if missing else "none"
        extra = ""
        if report.get("missing_without_source"):
            extra = f"  no_source={len(report['missing_without_source'])}"
        lines.append(
            f"{report['chain']:12}{report['days_loaded']:8}{report['days_expected']:8}"
            f"{report['missing_count']:9}  {str(report['first_day']):11}"
            f"{str(report['last_day']):11}  {gap}{extra}"
        )
    return "\n".join(lines)
