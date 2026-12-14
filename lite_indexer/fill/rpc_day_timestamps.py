"""Exact block timestamps for the blocks of ONE day, batched over the pool.

WHY NOT ``fetch_block_timestamps``
    That helper serves the live sync cycle, where a timestamp is enrichment for
    rows that already have a durable home: it samples at most 64 anchors,
    INTERPOLATES the rest with the chain's average block time, and returns
    whatever it has at its deadline. Measured on fraxtal 2026-11-05 with it:
    3 202 of 44 760 archived rows landed on the wrong UTC date (3 085 on the
    ingest day, because an empty timestamp falls back to ``now`` in the
    ClickHouse writer; 117 on the next day from extrapolation). An archive unit
    is keyed by date, so an interpolated timestamp does not round — it moves rows
    out of the day the object is filed under.

    So this module fetches EVERY distinct block that has rows, batched
    (``RPC_BATCH_MAX`` per POST, the pool's own batching), and FAILS the day when
    a block cannot be resolved. A day that cannot state its timestamps is a day
    that must not be published.
"""

from __future__ import annotations

from dataclasses import dataclass

from lite_indexer.logging import get_logger

logger = get_logger(__name__)

#: Header reads are bounded so a future hourly caller cannot grow this without
#: noticing. A bsc day is ~192k blocks, comfortably inside it.
MAX_BLOCKS_PER_DAY = 500_000


class TimestampError(RuntimeError):
    """A block's timestamp could not be established, so the day is incomplete."""


@dataclass(frozen=True, slots=True)
class DayWindow:
    """The UTC day a unit is filed under, plus the chain it came from."""

    chain: str
    start: int
    end: int

    def check(self, stamps: dict[int, int]) -> None:
        """Every timestamp must fall inside this day, or the day is not publishable.

        This is the check that catches interpolated rows BEFORE the upload: the
        boundary already came from the chain, so a timestamp outside it means the
        TIMESTAMP is wrong, not the boundary.
        """
        bad = [(b, ts) for b, ts in stamps.items() if not (self.start <= ts < self.end)]
        if bad:
            block, ts = bad[0]
            raise TimestampError(f"{self.chain}: {len(bad)} block timestamps outside the day (block {block} ts {ts})")


def _parse_stamp(response: dict | None) -> int | None:
    """One JSON-RPC response → epoch seconds, or None when it carries no header."""
    if not response or response.get("error"):
        return None
    return _to_epoch((response.get("result") or {}).get("timestamp"))


def _to_epoch(raw: object) -> int | None:
    """A JSON-RPC timestamp (hex string or int) as epoch seconds."""
    if raw is None:
        return None
    return int(raw, 16) if isinstance(raw, str) else int(raw)  # type: ignore[arg-type]


def _collect(blocks: list[int], results: list[dict | None]) -> dict[int, int]:
    """Zip requested blocks with their responses, keeping the resolved ones."""
    found: dict[int, int] = {}
    for block, response in zip(blocks, results, strict=False):
        stamp = _parse_stamp(response)
        if stamp is not None:
            found[block] = stamp
    return found


async def _batch(client, endpoint: str, blocks: list[int]) -> dict[int, int]:
    calls = [("eth_getBlockByNumber", [hex(b), False]) for b in blocks]
    return _collect(blocks, await client.call_batch(endpoint, calls, fallback=True))


async def _resolve(client, endpoints: list[str], ordered: list[int]) -> dict[int, int]:
    """Walk the pool until every block has a timestamp, or the list is spent."""
    found: dict[int, int] = {}
    for endpoint in endpoints:
        missing = [b for b in ordered if b not in found]
        if not missing:
            return found
        found.update(await _batch(client, endpoint, missing))
    return found


async def exact_timestamps(client, endpoints: list[str], blocks: set[int], chain: str) -> dict[int, int]:
    """Epoch seconds for every block in ``blocks``; raises on any gap."""
    if not blocks:
        return {}
    if len(blocks) > MAX_BLOCKS_PER_DAY:
        raise TimestampError(f"{chain}: {len(blocks)} blocks exceeds the per-day bound")
    ordered = sorted(blocks)
    found = await _resolve(client, endpoints, ordered)
    missing = [b for b in ordered if b not in found]
    if missing:
        raise TimestampError(f"{chain}: {len(missing)} block timestamps unresolved (first {missing[0]})")
    return found
