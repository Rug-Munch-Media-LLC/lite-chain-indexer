"""Sync-cycle gate: abort a range whose block timestamps did not resolve.

Split out of ``_sync_loop._sync_range_body`` (2026-12-13) because that body is
already at its complexity ceiling and a one-line guard pushed it over. Keeping
the abort decision here also makes it testable without a cycle.

WHY THE RANGE MUST ABORT
    Until 2026-12-13 the enrichment substituted ``datetime.now(UTC)`` for any
    block whose header it could not read, and the cycle persisted that. Ingest
    time is monotonic, so those rows sorted NEWER than the correctly-resolved
    tip: bsc ended up with 18,883,882 of 19,170,155 rows (98.5%) carrying the
    ingest clock, polygon 106,300,228 of 384,487,468 (27.7%). Diagnosis:
    ``docs/TIMESTAMP-INVERSION.md``.

    A range that cannot be timestamped is therefore not "slightly off", it is
    wrong data. Aborting costs a retry on the next cycle (state is saved only
    after a successful insert, so nothing is lost); writing it costs a silent
    corruption nobody notices for weeks.
"""

from __future__ import annotations

import time
from typing import Any

from lite_indexer.indexer._ts_guard import (
    UnresolvedBlockTimestampError,
    assert_timestamps_resolved,
)
from lite_indexer.logging import get_logger

logger = get_logger(__name__)


def abort_if_unresolved(host: Any, events: list[dict[str, Any]], ctx: tuple[int, int, float]) -> dict[str, Any] | None:
    """Abort the current range when any event lacks a real block timestamp.

    Args:
        host: The indexer (``chain`` and ``summary`` are read from it).
        events: Timestamp-bearing events about to be persisted.
        ctx: ``(from_block, to_block, start_time)`` for the log line and
            ``duration_seconds``. Bundled because a fifth positional param
            crosses the module's param ceiling.

    Returns:
        ``summary`` when the range must abort, ``None`` when it may proceed.
    """
    from_block, to_block, start_time = ctx
    try:
        assert_timestamps_resolved(host.chain, events)
    except UnresolvedBlockTimestampError as exc:
        logger.error(
            "sync_aborted_unresolved_timestamp",
            chain=host.chain,
            from_block=from_block,
            to_block=to_block,
            missing_blocks=exc.missing,
            events=len(events),
        )
        host.summary["status"] = "timestamp_unresolved"
        host.summary["missing_timestamp_blocks"] = exc.missing
        host.summary["duration_seconds"] = time.monotonic() - start_time
        return host.summary
    return None


__all__ = ["abort_if_unresolved"]
