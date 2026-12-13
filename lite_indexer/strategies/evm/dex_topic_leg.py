"""One eth_getLogs leg over the endpoint list (split from ``dex_topic``).

Split out 2026-10-25 (structure canon: one primary function per module).
Holds the per-leg endpoint rotation, the hard per-attempt deadline and the
per-endpoint error taxonomy; ``fetch_topic`` keeps the chunk fan-out.

Rotation matters: every leg used to start on the SAME best endpoint, so six
legs collided on one provider account and a dead "best" endpoint made all
six pay its connect penalty (measured 2026-10-24: 3.06 s of real work
presented as 30.1 s). Offsetting the start per leg costs a dead endpoint at
most one leg.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any

import httpx

from lite_indexer.config import RPC_TIMEOUT
from lite_indexer.dex.log_context import LogDecodeContext
from lite_indexer.logging import get_logger
from lite_indexer.metrics import incr as _metrics_incr
from lite_indexer.rpc import (
    apply_endpoint_backoff,
    ban_endpoint,
    get_best_endpoint,
    handle_rate_limit,
    record_endpoint_failure,
)
from lite_indexer.strategies.evm._getlogs_body import build_getlogs_body
from lite_indexer.strategies.evm.dex_leg_route import (
    DEX_LEG_CONNECT_TIMEOUT_S,
    leg_start_index,
)
from lite_indexer.strategies.evm.dex_page_split import PageOutcome, PageStatus, fetch_page_splitting_on_truncation
from lite_indexer.strategies.evm.topic_decode import decode_topic_page

logger = get_logger(__name__)

#: Hard deadline per endpoint attempt (incident 2026-08-24): a trickling
#: getLogs body defeated httpx's per-read timeout and wedged the ethereum dex
#: pipeline for ~20h inside ``resp.text`` streaming. ``wait_for`` makes the
#: ENTIRE attempt — connect + headers + full body read — bounded.
ATTEMPT_DEADLINE_S = RPC_TIMEOUT * 2 + 10


@dataclass(frozen=True)
class LegContext:
    """Everything one dex leg needs that is constant across its chunks."""

    topic: str
    label: str
    chain: str
    endpoints: tuple[str, ...]
    client: httpx.AsyncClient
    pair_cache: Any


def _read_response_text(response: httpx.Response) -> str:
    """Read ``response.text`` off-thread, bounded by the caller's deadline."""
    return response.text


def leg_endpoint_order(endpoints: tuple[str, ...] | list[str], label: str) -> list[str]:
    """Endpoints in the order this leg should try them (per-leg start offset)."""
    ordered = list(endpoints)
    best_idx = ordered.index(get_best_endpoint(ordered))
    start_idx = (best_idx + leg_start_index(label, len(ordered))) % len(ordered)
    return ordered[start_idx:] + ordered[:start_idx]


async def _read_body(response: httpx.Response) -> str:
    """Body read under the same hard deadline as the request."""
    return await asyncio.wait_for(asyncio.to_thread(_read_response_text, response), timeout=ATTEMPT_DEADLINE_S)


def _record_truncation(url: str) -> None:
    """Count a capped page WITHOUT penalising the endpoint.

    The endpoint answered correctly for a narrower range, so it must stay in
    rotation: a failure here is what drove every endpoint into cooldown and
    turned one wide range into a permanent leg failure (avalanche,
    2026-12-13). The counter is the only record — the caller bisects.
    """
    _metrics_incr("dex_getlogs_truncated_pages")
    logger.debug("dex_getlogs_truncated_endpoint_kept", endpoint=url[:50])


def _fail(url: str) -> tuple[PageStatus, list[dict[str, Any]] | None, int | None]:
    """Record an endpoint failure and report the leg-failure outcome."""
    record_endpoint_failure(url)
    return "failed", None, None


def _decode_ok_response(
    body_text: str,
    page_ctx: LogDecodeContext,
    label: str,
    url: str,
) -> tuple[PageStatus, list[dict[str, Any]] | None, int | None]:
    """Turn a 200 body into a page outcome without blaming the endpoint for a cap."""
    decoded = decode_topic_page(body_text, page_ctx, label, url)
    if decoded.status == "ok":
        return "ok", decoded.events, None
    if decoded.status == "truncated":
        # A result cap, not an endpoint fault: the caller bisects the range.
        # Recording a failure here would rotate the whole pool and then fail
        # the leg, which is the avalanche loop.
        _record_truncation(url)
        return "truncated", None, decoded.cap_block
    return _fail(url)


async def attempt_endpoint(
    ctx: LegContext,
    url: str,
    body: dict[str, Any],
    page_ctx: LogDecodeContext,
) -> tuple[PageStatus, list[dict[str, Any]] | None, int | None]:
    """One endpoint attempt → ``(status, events, cap_block)``.

    ``ok`` accepts the page, ``truncated`` means the endpoint is healthy but
    capped this range (split it, do not blame the endpoint), ``failed`` means
    the next endpoint should be tried.
    """
    await apply_endpoint_backoff(url)
    try:
        resp = await asyncio.wait_for(
            ctx.client.post(
                url,
                json=body,
                timeout=httpx.Timeout(RPC_TIMEOUT, connect=DEX_LEG_CONNECT_TIMEOUT_S),
            ),
            timeout=ATTEMPT_DEADLINE_S,
        )
        if resp.status_code == 429:
            await handle_rate_limit(url)
            return "failed", None, None
        if resp.status_code != 200:
            return _fail(url)
        return _decode_ok_response(await _read_body(resp), page_ctx, ctx.label, url)
    except TimeoutError:
        # Hard deadline blown: wedged/slow-loris endpoint. Ban it so no other
        # chunk task lands here again this cycle.
        ban_endpoint(url, reason="wedged_response_deadline")
        logger.warning("dex_fetch_wedged_endpoint_banned", endpoint=url[:60], deadline_s=ATTEMPT_DEADLINE_S)
        return "failed", None, None
    except (httpx.HTTPError, ConnectionError, OSError, ValueError, KeyError, TypeError) as exc:
        logger.warning("dex_fetch_unexpected", chain=ctx.chain, endpoint=url[:50], error=str(exc)[:80])
        return _fail(url)


async def fetch_range(
    ctx: LegContext,
    range_start: int,
    range_end: int,
) -> list[dict[str, Any]] | None:
    """Fetch one block range, bisecting it when the provider caps the page.

    Returns the events for the whole range, or ``None`` when the range cannot
    be served — ``None`` (not ``[]``) so "the pool is down" stays
    distinguishable from "this range has no swaps", and the caller keeps
    failing closed.

    A truncated page used to be counted as TOTAL leg failure (2026-12-13:
    avalanche range 99096655-99096664, 258 ``dex_getlogs_truncated``, 34
    ``dex_fetch_total_failure``, 31 ``sync_slice_timeout``, ``slices_done=0``
    — the same ten blocks retried forever). The page is a cap on the RANGE,
    so the range is split in-line; only a half that exhausts its depth and
    the whole endpoint rotation fails.
    """

    async def _fetch_page(page_start: int, page_end: int) -> PageOutcome:
        return await _fetch_range_once(ctx, page_start, page_end)

    return await fetch_page_splitting_on_truncation(_fetch_page, range_start, range_end)


def _farthest_cap(seen: int | None, cap_block: int | None) -> int | None:
    """Keep the FARTHEST cap seen: the tightest provable tail to resume from."""
    if cap_block is None:
        return seen
    return max(cap_block, seen) if seen is not None else cap_block


async def _rotate_endpoints(
    ctx: LegContext,
    body: dict[str, Any],
    page_ctx: LogDecodeContext,
) -> tuple[list[dict[str, Any]] | None, int | None]:
    """Try endpoints in order until one serves the range whole.

    Returns ``(page, capped_at)``: ``page`` is the first complete answer, else
    ``None``; ``capped_at`` is the farthest cap any endpoint reported.
    """
    capped_at: int | None = None
    for url in leg_endpoint_order(ctx.endpoints, ctx.label):
        status, page, cap_block = await attempt_endpoint(ctx, url, body, page_ctx)
        if status == "ok":
            # This endpoint covers the range tail, so it served the range in
            # full; all endpoints serve identical chain data. Stopping here is
            # what removes the old 5x RPC cost over the whole endpoint set.
            return page, capped_at
        if status == "truncated":
            # Per-endpoint result caps differ, so a capped page is not final:
            # keep rotating and let a wider endpoint serve the range whole.
            capped_at = _farthest_cap(capped_at, cap_block)
    return None, capped_at


async def _fetch_range_once(
    ctx: LegContext,
    range_start: int,
    range_end: int,
) -> PageOutcome:
    """One endpoint-rotation pass over one block range, no splitting."""
    body = build_getlogs_body(ctx.topic, range_start, range_end)
    page_ctx = LogDecodeContext(
        chain=ctx.chain,
        from_block=range_start,
        to_block=range_end,
        topic=ctx.topic,
        pair_tokens=ctx.pair_cache.all,
    )
    page, capped_at = await _rotate_endpoints(ctx, body, page_ctx)
    if page is not None:
        return "ok", page, None
    # No endpoint served the range in full. If any of them capped it, this is a
    # range-width problem the caller can bisect — NOT a leg failure.
    return ("truncated", None, capped_at) if capped_at is not None else ("failed", None, None)
