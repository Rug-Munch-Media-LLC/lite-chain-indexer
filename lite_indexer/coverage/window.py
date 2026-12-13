"""window — the day range a coverage gate judges, ending yesterday.

Today is excluded on purpose: the current day is still being written, and a
day that is legitimately incomplete must never register as a gap. That single
choice is why this gate reports a real hole instead of a daily false alarm.
"""

from __future__ import annotations

import datetime as dt


def window(days: int, today: dt.date) -> list[str]:
    """`days` ISO dates ending yesterday, oldest first."""
    end = today - dt.timedelta(days=1)
    start = end - dt.timedelta(days=days - 1)
    return [(start + dt.timedelta(days=i)).isoformat() for i in range(days)]
