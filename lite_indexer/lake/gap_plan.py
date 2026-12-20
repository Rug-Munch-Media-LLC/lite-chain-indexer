"""gap_plan — spend RPC budget only on blocks the lake cannot already answer.

WHY THIS EXISTS (2026-12-14)
The lake is a per-(chain, day) Parquet store of rows that are ALREADY indexed.
It is not a JSON-RPC endpoint: it cannot produce a block that nobody has
indexed yet. What it *can* do is tell the ingest loop, before the pool is
touched, that a sub-range of the pending window is already archived — so that
sub-range must not be fetched again. A chain that is stalled or backfilling
therefore stops burning its cooled pool on rows the box already owns.

The plan is pure interval arithmetic over two inputs the caller reads cheaply:
the lake's block coverage (one Parquet metadata scan per table) and the
ClickHouse high-water mark. Nothing here dials a network.

HONEST LIMIT — the lake can only skip blocks that are *behind* the archive
frontier. New blocks are not in the lake by construction, so a chain at the tip
gets no saving from this module; it gets correctness (no retry of archived
ranges) and it gets its budget back on every re-fetch, reorg re-scan and stale
state resume.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class LakePlan:
    """What to fetch over RPC, what the lake already answers, and the saving."""

    rpc_ranges: tuple[tuple[int, int], ...]
    lake_ranges: tuple[tuple[int, int], ...]
    pending_blocks: int
    rpc_blocks: int

    @property
    def skipped_blocks(self) -> int:
        """Blocks the lake answered, i.e. RPC requests not issued."""
        return self.pending_blocks - self.rpc_blocks

    @property
    def fully_served(self) -> bool:
        """True when the lake answers the whole window (no RPC needed)."""
        return not self.rpc_ranges


def _normalise(intervals: Iterable[Sequence[int]]) -> list[tuple[int, int]]:
    """Merge overlapping/adjacent inclusive intervals, sorted ascending."""
    ordered = sorted((int(lo), int(hi)) for lo, hi in intervals if int(hi) >= int(lo))
    merged: list[tuple[int, int]] = []
    for lo, hi in ordered:
        if merged and lo <= merged[-1][1] + 1:
            merged[-1] = (merged[-1][0], max(merged[-1][1], hi))
        else:
            merged.append((lo, hi))
    return merged


def _covered(window: tuple[int, int], servable: list[tuple[int, int]]) -> list[tuple[int, int]]:
    """Sub-intervals of ``window`` that ``servable`` answers."""
    lo, hi = window
    return [(max(lo, s_lo), min(hi, s_hi)) for s_lo, s_hi in servable if s_hi >= lo and s_lo <= hi]


def _absorb(cursor: int, s_lo: int, s_hi: int, hi: int) -> tuple[int, list[tuple[int, int]]]:
    """Advance ``cursor`` across one servable interval; return (cursor, holes)."""
    holes: list[tuple[int, int]] = []
    if s_hi < cursor or s_lo > hi:
        return cursor, holes
    if s_lo > cursor:
        holes.append((cursor, min(s_lo - 1, hi)))
    return max(cursor, s_hi + 1), holes


def _missing(window: tuple[int, int], servable: list[tuple[int, int]]) -> list[tuple[int, int]]:
    """Sub-intervals of ``window`` that ``servable`` does NOT answer."""
    lo, hi = window
    gaps: list[tuple[int, int]] = []
    cursor = lo
    for s_lo, s_hi in servable:
        cursor, holes = _absorb(cursor, s_lo, s_hi, hi)
        gaps.extend(holes)
        if cursor > hi:
            break
    if cursor <= hi:
        gaps.append((cursor, hi))
    return gaps


def plan_lake_gaps(
    from_block: int,
    to_block: int,
    *,
    lake_intervals: Iterable[Sequence[int]] = (),
    indexed_max: int | None = None,
) -> LakePlan:
    """Split a pending block window into lake-served and RPC-required parts.

    Args:
        from_block: First block the chain still owes (inclusive).
        to_block: Last block of this cycle's window (inclusive).
        lake_intervals: Inclusive ``(lo, hi)`` block ranges the lake holds rows
            for. Rows past ``indexed_max`` are ignored: the lake can only skip a
            block whose rows are ALSO already in ClickHouse, otherwise skipping
            would lose data.
        indexed_max: Highest block already written to ClickHouse, or ``None``
            when unknown — in which case nothing is served from the lake and the
            plan is the whole window over RPC (fail closed, never lose a block).

    Returns:
        A :class:`LakePlan`. ``rpc_ranges`` is the ONLY thing the pool may be
        asked to fetch; ``lake_ranges`` are already answered.
    """
    if to_block < from_block:
        raise ValueError(f"inverted range: {from_block} > {to_block}")
    window = (int(from_block), int(to_block))
    pending_blocks = window[1] - window[0] + 1

    servable: list[tuple[int, int]] = []
    if indexed_max is not None:
        cap = min(int(indexed_max), window[1])
        servable = _normalise(_covered(window, _normalise(lake_intervals)))
        servable = _normalise([(lo, min(hi, cap)) for lo, hi in servable if lo <= cap])

    rpc_ranges = tuple(_missing(window, servable))
    lake_ranges = tuple(servable)
    rpc_blocks = sum(hi - lo + 1 for lo, hi in rpc_ranges)
    return LakePlan(
        rpc_ranges=rpc_ranges,
        lake_ranges=lake_ranges,
        pending_blocks=pending_blocks,
        rpc_blocks=rpc_blocks,
    )


__all__ = ["LakePlan", "plan_lake_gaps"]
