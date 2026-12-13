"""Exact block timestamps for the blocks of ONE day, batched over the pool.

WHY NOT ``fetch_block_timestamps``
    That helper is built for the live sync cycle, where a timestamp is
    enrichment for rows that already have a durable home: it samples at most 64
    anchors, INTERPOLATES the rest with the chain's average block time, and
    returns whatever it has when its deadline expires. Measured on fraxtal
    2026-11-05 with that helper: 3 202 of 44 760 archived rows landed on the
    wrong UTC date (3 085 on the ingest day, because an empty timestamp falls
    back to ``now`` in the ClickHouse writer; 117 on the following day from
    extrapolation). An archive unit is keyed by date, so an interpolated
    timestamp is not a rounding error — it moves rows out of the day the object
    is filed under.

    So this module fetches EVERY distinct block that has rows, batched
    (``RPC_BATCH_MAX`` per POST, the pool's own batching), and FAILS the day
    when a block cannot be resolved. A day that cannot state its timestamps is a
    day that must not be published.
"""

from __future__ import annotations

from lite_indexer.logging import get_logger

logger = get_logger(__name__)

#: Header reads per process, bounded so a very large day does not hold every
#: block in memory as a dict of ints. A bsc day is ~192k blocks, which is fine;
#: the bound exists so a future hourly caller cannot grow it without noticing.
MAX_BLOCKS_PER_DAY = 500_000


class TimestampError(RuntimeError):
    """A block's timestamp could not be established, so the day is incomplete."""


async def _batch(client, endpoint: str, blocks: list[int]) -> dict[int, int]:
    calls = [("eth_getBlockByNumber", [hex(b), False]) for b in blocks]
    results = await client.call_batch(endpoint, calls, fallback=True)
    found: dict[int, int] = {}
    for block, response in zip(blocks, results, strict=False):
        if not response or response.get("error"):
            continue
        result = response.get("result") or {}
        raw = result.get("timestamp")
        if raw is None:
            continue
        found[block] = int(raw, 16) if isinstance(raw, str) else int(raw)
    return found


async def exact_timestamps(client, endpoints: list[str], blocks: set[int], chain: str) -> dict[int, int]:
    """Epoch seconds for every block in ``blocks``; raises on any gap."""
    if not blocks:
        return {}
    if len(blocks) > MAX_BLOCKS_PER_DAY:
        raise TimestampError(f"{chain}: {len(blocks)} blocks exceeds the per-day bound")
    ordered = sorted(blocks)
    found: dict[int, int] = {}
    for endpoint in endpoints:
        missing = [b for b in ordered if b not in found]
        if not missing:
            break
        found.update(await _batch(client, endpoint, missing))
    missing = [b for b in ordered if b not in found]
    if missing:
        raise TimestampError(f"{chain}: {len(missing)} block timestamps unresolved (first {missing[0]})")
    return found


def check_within_day(stamps: dict[int, int], day_start: int, day_end: int, chain: str) -> None:
    """Every timestamp must fall inside the day the unit is filed under.

    This is the check that would have caught the interpolated 2026-11-06 rows
    before the upload: the boundary is already derived from the chain, so a
    timestamp outside it means the timestamp is wrong, not the boundary.
    """
    bad = [(b, ts) for b, ts in stamps.items() if not (day_start <= ts < day_end)]
    if bad:
        block, ts = bad[0]
        raise TimestampError(f"{chain}: {len(bad)} block timestamps outside the day (block {block} ts {ts})")
