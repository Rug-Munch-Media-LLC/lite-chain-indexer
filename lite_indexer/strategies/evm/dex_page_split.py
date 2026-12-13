"""Bisect a capped ``eth_getLogs`` page for the EVM dex legs.

THE DEFECT THIS REMOVES (measured 2026-12-13, avalanche)
--------------------------------------------------------
Range ``99096655-99096664`` (10 blocks) failed 258 times as
``dex_getlogs_truncated`` + 34 ``dex_fetch_total_failure`` + 31
``sync_slice_timeout`` with ``slices_done=0``: every endpoint answered the
range with a page whose tail was missing (a provider result cap), the decoder
rejected the page as silently truncated, the leg reported ``failed_legs=2``,
and the whole range failed closed — so the cursor never moved and the same
ten blocks were retried forever.

Truncation is a RANGE problem, not an endpoint fault: the provider is healthy
and told the truth, it just capped the result list. The fix is the one
``rpc/range_split`` already proves for provider range errors — split the range
at the midpoint and fetch both halves IN THIS CYCLE — applied to the
truncation signal instead of the error message.

Safety is unchanged. A half that cannot be recovered returns ``None`` and the
caller still fails closed: the watermark never advances past blocks that were
never queried. The only difference is that a recoverable range now recovers
instead of looping.

Termination: :func:`is_truncated_log_response` cannot fire below
``TAIL_SLACK_BLOCKS + 2`` blocks (the slack absorbs a quiet tail, and for a
short span the range start is itself within the slack), so every recursion
reaches an unsplittable-or-clean leaf in a bounded number of levels, and
:func:`can_split` caps the depth regardless.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any, Literal

from lite_indexer.logging import get_logger
from lite_indexer.rpc.range_split import can_split, split_bounds

logger = get_logger(__name__)

#: What one page attempt produced for its range.
#:
#: ``ok``        — a complete page (possibly empty: a quiet range is a real
#:                 answer and must not be retried).
#: ``truncated`` — HTTP 200 with the range tail missing: the RANGE must be
#:                 split, this is not an endpoint failure. The optional block
#:                 is the highest block the provider actually returned, so the
#:                 remainder can resume exactly there.
#: ``failed``    — the pool could not serve the range (down, 429, malformed).
PageStatus = Literal["ok", "truncated", "failed"]

#: One page attempt: ``(from_block, to_block) -> (status, events, cap_block)``.
#: ``cap_block`` is the last block present in a truncated page (``None`` when
#: the attempt failed or the cap point is unknown).
PageOutcome = tuple[PageStatus, list[dict[str, Any]] | None, int | None]
FetchPage = Callable[[int, int], Awaitable[PageOutcome]]


def _merge_pages(left: list[dict[str, Any]], right: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Concatenate two adjacent half-pages, deduping the dex row identity.

    The halves query disjoint block ranges, so a duplicate only appears if a
    provider repeated a log across the boundary; the identity key is the same
    one ``dex_handler`` merges on, so a duplicate can never reach storage.
    """
    seen: set[str] = set()
    merged: list[dict[str, Any]] = []
    for event in [*left, *right]:
        key = f"{event.get('transactionHash')}:{event.get('logIndex')}"
        if key in seen:
            continue
        seen.add(key)
        merged.append(event)
    return merged


def _split_point(
    from_block: int,
    to_block: int,
    cap_block: int | None,
    depth: int,
) -> tuple[tuple[int, int], tuple[int, int]] | None:
    """Where to cut a capped range: at the cap when known, else at the midpoint.

    Cutting at ``cap_block`` keeps the blocks the provider already returned in
    the left half (they are real, they were paid for) and asks for exactly the
    missing tail on the right, which is what makes the recursion terminate
    fast even when a provider caps at a handful of logs. The midpoint is the
    fallback when the cap point cannot be read.
    """
    if not can_split(from_block, to_block, depth):
        return None
    if cap_block is not None and from_block <= cap_block < to_block:
        return (from_block, cap_block), (cap_block + 1, to_block)
    return split_bounds(from_block, to_block)


async def _fetch_both_halves(
    fetch_page: FetchPage,
    bounds: tuple[tuple[int, int], tuple[int, int]],
    depth: int,
) -> list[dict[str, Any]] | None:
    """Fetch both halves of a split range, failing closed on either half."""
    (left_from, left_to), (right_from, right_to) = bounds
    left = await fetch_page_splitting_on_truncation(fetch_page, left_from, left_to, depth=depth + 1)
    if left is None:
        return None
    right = await fetch_page_splitting_on_truncation(fetch_page, right_from, right_to, depth=depth + 1)
    if right is None:
        return None
    return _merge_pages(left, right)


async def fetch_page_splitting_on_truncation(
    fetch_page: FetchPage,
    from_block: int,
    to_block: int,
    *,
    depth: int = 0,
) -> list[dict[str, Any]] | None:
    """Fetch one range, bisecting it while the provider keeps capping the page.

    Args:
        fetch_page: Async callback that attempts the range over the endpoint
            rotation and reports :data:`PageStatus`.
        from_block: Inclusive range start.
        to_block: Inclusive range end.
        depth: Recursion depth (bounded by ``GETLOGS_SPLIT_MAX_DEPTH``).

    Returns:
        The merged events for the whole range (``[]`` for a genuinely quiet
        range), or ``None`` when a half cannot be served — the caller must
        then fail the chunk closed rather than advance the watermark.
    """
    status, page, cap_block = await fetch_page(from_block, to_block)
    if status != "truncated":
        # ``ok`` is a complete page (a quiet range is a real answer, not a
        # retry); anything else is a pool failure and must fail closed.
        return (page or []) if status == "ok" else None

    bounds = _split_point(from_block, to_block, cap_block, depth)
    if bounds is None:
        # A capped page we cannot split: fail closed. Every block would
        # otherwise be recorded as "no swaps" by a watermark that advanced.
        logger.warning(
            "dex_truncation_unsplittable",
            from_block=from_block,
            to_block=to_block,
            cap_block=cap_block,
            depth=depth,
        )
        return None

    logger.warning(
        "dex_truncation_split",
        from_block=from_block,
        to_block=to_block,
        depth=depth,
        left=bounds[0],
        right=bounds[1],
    )
    return await _fetch_both_halves(fetch_page, bounds, depth)


__all__ = ["FetchPage", "PageStatus", "fetch_page_splitting_on_truncation"]
