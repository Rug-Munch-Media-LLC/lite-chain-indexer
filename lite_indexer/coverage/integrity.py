"""integrity — is the tip's timestamp monotonic in block number?

WHY THIS IS SEPARATE FROM `stall`
--------------------------------
Measured 2026-12-13, bsc: the daemon was healthy and moving (highwater block
129,551,191, written 13:08Z that day) and ClickHouse held that exact block with
`ingested_at` 13:07Z. By every liveness signal bsc was fine.

Its MAX `toDate(block_timestamp)` was nevertheless 2026-12-11, so the coverage
gate called it `stall`. The cause was not a stall: the live tail — 106,794 rows
at blocks 129,550,582..129,551,191, ingested that same morning — carried
`block_timestamp` **2026-10-24**. Older blocks in the same table carried
2026-12-13. The timestamp was INVERTED against block number.

That distinction decides the fix. A stall means "restart / unstick the walker";
inversion means "the block→timestamp resolution is wrong and the tip is
mis-stamped". Reporting the first when the second is true sends an operator to
restart a healthy daemon, so the gate must be able to tell them apart.
"""

from __future__ import annotations

# A tip stamped this far before the chain's own recent history is not a lag;
# it is a wrong timestamp. One day is generous enough to avoid firing on a
# chain whose newest blocks are legitimately sparse.
INVERSION_TOLERANCE_DAYS = 1


def is_inverted(tip_day: str | None, recent_day: str | None) -> bool:
    """True when the newest block's day is materially older than recent data.

    `tip_day` is `toDate(block_timestamp)` of the highest block_number.
    `recent_day` is the newest `toDate(block_timestamp)` in the chain at all.
    A tip older than recent data inverts the one ordering that must hold:
    a higher block number cannot have happened earlier than a lower one.
    """
    if not tip_day or not recent_day:
        return False
    return tip_day < _shift_days(recent_day, -INVERSION_TOLERANCE_DAYS)


def _shift_days(day: str, delta: int) -> str:
    """`day` shifted by `delta` days, kept as an ISO date string."""
    import datetime as dt

    return (dt.date.fromisoformat(day) + dt.timedelta(days=delta)).isoformat()


def defect_for(tip_day: str | None, recent_day: str | None, last_expected: str) -> str | None:
    """Name the tip defect: `inverted` when mis-stamped, else `stall`, else None."""
    if is_inverted(tip_day, recent_day):
        return "inverted"
    if not tip_day or tip_day < last_expected:
        return "stall"
    return None
