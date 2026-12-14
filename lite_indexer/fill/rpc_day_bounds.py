"""Day → block range over the RPC pool, by bisection on headers.

Block timestamps are monotone on every EVM chain we index, so the first block at
or after an instant is ``~log2(head)`` header reads. Batched where the pool
allows it because a free endpoint rate-limits per REQUEST, not per element.

A unit must cover the UTC day EXACTLY: rows from outside the date silently
corrupt every query over the range and ``write_unit`` cannot catch it (it compares
counts only), so both bounds are derived from the chain rather than assumed.
"""

from __future__ import annotations

import datetime as dt

from lite_indexer.logging import get_logger

logger = get_logger(__name__)

SECONDS_PER_DAY = 86_400


class DayBoundsError(RuntimeError):
    """The day's block range could not be resolved from the chain."""


def day_window(day: str) -> tuple[int, int]:
    """Epoch seconds for ``[00:00:00Z, 24:00:00Z)`` of a ``YYYY-MM-DD`` day."""
    start = dt.datetime.fromisoformat(day).replace(tzinfo=dt.UTC)
    epoch = int(start.timestamp())
    return epoch, epoch + SECONDS_PER_DAY


async def _ts_of(client, endpoint: str, chain: str, number: int) -> int:
    block = await client.eth_get_block_by_number(endpoint, number)
    if not block or block.get("timestamp") is None:
        raise DayBoundsError(f"header {number} unavailable on {chain}")
    raw = block["timestamp"]
    return int(raw, 16) if isinstance(raw, str) else int(raw)


async def resolve_bounds(client, chain: str, endpoint: str, day: str) -> tuple[int, int]:
    """(first_block, last_block) covering the UTC day."""
    head = await client.eth_block_number(endpoint)
    if not head:
        raise DayBoundsError(f"no head from {endpoint} for {chain}")
    start, end = day_window(day)

    async def first_at_or_after(target: int) -> int:
        lo, hi = 1, head
        while lo < hi:
            mid = (lo + hi) // 2
            if await _ts_of(client, endpoint, chain, mid) < target:
                lo = mid + 1
            else:
                hi = mid
        return lo

    first = await first_at_or_after(start)
    last = await first_at_or_after(end) - 1
    if last < first:
        raise DayBoundsError(f"empty block range for {chain} {day}")
    logger.info("rpc_day_bounds", chain=chain, day=day, first_block=first, last_block=last)
    return first, last
