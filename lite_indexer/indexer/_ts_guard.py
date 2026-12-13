"""Unresolved-timestamp guard for the sync cycle.

MEASURED DEFECT (2026-12-13): the timestamp-enrichment phase used to fall back
to ``datetime.now(UTC)`` for any block whose anchor could not be resolved. The
phase itself is bounded (sampled anchors, a 20 s deadline, interpolation), so a
busy backfill window routinely resolved ZERO anchors — and every row for that
range was then written with the INGEST clock as its ``block_timestamp``. Because
ingest time is monotonic, those rows sorted *newer* than the correctly-resolved
tip, which is what made ``max(block_timestamp)`` disagree with
``argMax(block_timestamp, block_number)``:

    bsc      18,883,882 / 19,170,155 rows (98.51%) fallback-only
    polygon 106,300,228 / 384,487,468 rows (27.65%) fallback-only

A fabricated timestamp is silently wrong data, so it is no longer written: an
unresolved block now RAISES :class:`UnresolvedBlockTimestampError`, and the cycle
aborts BEFORE the ClickHouse insert. Because the sync loop only advances state
after a successful insert, the range is retried next cycle instead of being
persisted wrong.

This module owns exactly one responsibility — deciding whether an enriched
batch is safe to persist — so the guard is testable without a cycle.
"""

from __future__ import annotations

from typing import Any

from lite_indexer.logging import get_logger

logger = get_logger(__name__)


class UnresolvedBlockTimestampError(RuntimeError):
    """A block's timestamp could not be resolved from its header.

    Raised instead of substituting wall-clock time. The caller must abort the
    batch so the range is retried, never write a fabricated timestamp.
    """

    def __init__(self, chain: str, blocks: list[int], total: int) -> None:
        self.chain = chain
        self.blocks = blocks
        self.total = total
        self.missing = len(blocks)
        preview = ", ".join(str(b) for b in blocks[:10])
        super().__init__(
            f"{chain}: {self.missing}/{total} block(s) have no resolvable timestamp "
            f"({preview}{', …' if self.missing > 10 else ''}); refusing to write "
            f"wall-clock time as block_timestamp"
        )


def missing_timestamp_blocks(events: list[dict[str, Any]]) -> list[int]:
    """Block numbers in ``events`` that carry no usable ``blockTimestamp``.

    An event is complete when ``blockTimestamp`` is a non-empty string; the
    reorg sentinel and rows without a ``blockNumber`` are not timestamp-bearing
    and are ignored (the sentinel is filtered before enrichment).

    Args:
        events: Enriched transfer/swap/deployer events.

    Returns:
        Sorted, de-duplicated block numbers still needing a timestamp.
    """
    missing: set[int] = set()
    for event in events:
        block = _unresolved_block(event)
        if block is not None:
            missing.add(block)
    return sorted(missing)


def _unresolved_block(event: Any) -> int | None:
    """The block number of one event when it still needs a timestamp."""
    if not isinstance(event, dict) or event.get("blockTimestamp"):
        return None
    try:
        return int(event["blockNumber"])
    except (KeyError, TypeError, ValueError):
        return None


def assert_timestamps_resolved(chain: str, events: list[dict[str, Any]]) -> None:
    """Fail loudly when any event still lacks a real block timestamp.

    Called after enrichment, before the ClickHouse insert. A no-op when the
    pipeline did its job; otherwise it raises, the cycle aborts without
    advancing state, and the range is retried.

    Args:
        chain: Chain name, for the error and the log line.
        events: Events about to be persisted.

    Raises:
        UnresolvedBlockTimestampError: when at least one block is unresolved.
    """
    missing = missing_timestamp_blocks(events)
    if not missing:
        return
    logger.error(
        "block_timestamp_unresolved",
        chain=chain,
        missing_blocks=len(missing),
        events=len(events),
        first_blocks=missing[:10],
    )
    raise UnresolvedBlockTimestampError(chain, missing, len(events))


__all__ = [
    "UnresolvedBlockTimestampError",
    "assert_timestamps_resolved",
    "missing_timestamp_blocks",
]
