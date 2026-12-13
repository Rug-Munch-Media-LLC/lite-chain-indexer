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
        if resp.status_code == 200:
            decoded = decode_topic_page(await _read_body(resp), page_ctx, ctx.label, url)
            if decoded.status == "ok":
                return "ok", decoded.events, None
            if decoded.status == "truncated":
                # A result cap, not an endpoint fault: the caller bisects the
                # range. Recording a failure here would rotate the whole pool
                # and then fail the leg, which is the avalanche loop.
                _record_truncation(url)
                return "truncated", None, decoded.cap_block
            record_endpoint_failure(url)
            return "failed", None, None
        if resp.status_code == 429:
            await handle_rate_limit(url)
            return "failed", None, None
        record_endpoint_failure(url)
        return "failed", None, None
    except TimeoutError:
        # Hard deadline blown: wedged/slow-loris endpoint. Ban it so no other
        # chunk task lands here again this cycle.
        ban_endpoint(url, reason="wedged_response_deadline")
        logger.warning("dex_fetch_wedged_endpoint_banned", endpoint=url[:60], deadline_s=ATTEMPT_DEADLINE_S)
        return "failed", None, None
    except (httpx.TimeoutException, httpx.ConnectError, httpx.ReadError, httpx.WriteError):
        record_endpoint_failure(url)
        return "failed", None, None
    except (httpx.RemoteProtocolError, httpx.LocalProtocolError):
        record_endpoint_failure(url)
        return "failed", None, None
    except (httpx.HTTPError, ConnectionError, OSError, ValueError, KeyError, TypeError) as exc:
        logger.warning("dex_fetch_unexpected", chain=ctx.chain, endpoint=url[:50], error=str(exc)[:80])
        record_endpoint_failure(url)
        return "failed", None, None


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
    best_result: list[dict[str, Any]] | None = None
    capped_at: int | None = None
    for url in leg_endpoint_order(ctx.endpoints, ctx.label):
        status, page, cap_block = await attempt_endpoint(ctx, url, body, page_ctx)
        if status == "failed":
            continue
        if status == "truncated":
            # Per-endpoint result caps differ, so a capped page is not final:
            # keep rotating and let a wider endpoint serve the range in full.
            # ``capped_at`` keeps the FARTHEST cap seen, which is the tightest
            # provable tail the splitter can resume from.
            capped_at = cap_block if cap_block is None else max(cap_block, capped_at or cap_block)
            continue
        # The response covers the range tail, so this endpoint served the range
        # in full; all endpoints serve identical chain data. The old guard
        # ``len(parsed) == len(logs)`` was unreachable because the decoder
        # filters non-Swap logs, so every chunk queried ALL endpoints
        # (5x RPC cost, 5x latency on busy chains).
        best_result = page
        break
    if best_result is not None:
        return "ok", best_result, None
    # No endpoint served the range in full. If any of them capped it, this is a
    # range-width problem the caller can bisect — NOT a leg failure.
    return ("truncated", None, capped_at) if capped_at is not None else ("failed", None, None)
