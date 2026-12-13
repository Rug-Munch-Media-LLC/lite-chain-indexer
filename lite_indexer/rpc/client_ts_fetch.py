"""Timestamp-phase fetchers — batched + individual anchor resolution.

Split out of :mod:`lite_indexer.rpc.client_timestamps` (2026-09-22) so
the phase stays under the per-file size ratchet. Patchable
collaborators are resolved through the ``lite_indexer.rpc.client``
facade module at call time.

RESILIENCE (2026-12-13): the batched POST used ``fallback=False``, so ONE
failed array POST returned ``None`` for EVERY anchor in the chunk and the
whole phase resolved nothing. That zero-anchor outcome is what let the
enrichment write wall-clock time as ``block_timestamp`` (see
``docs/TIMESTAMP-INVERSION.md``). A failed chunk is now retried per element
(``fallback=True``) and, if that also fails, halved and retried, so a single
bad element or a provider that rejects arrays still costs at most one round
of calls and never zeroes the batch silently.
"""

from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

import httpx

import lite_indexer.rpc.client as _facade
from lite_indexer.config import GET_LOGS_SEMAPHORE_LIMIT
from lite_indexer.logging import get_logger
from lite_indexer.metrics import incr as metrics_incr

logger = get_logger(__name__)

#: Bisection levels. The anchor list is already capped at
#: ``_TS_SAMPLE_MAX_FETCHES`` (64), so 6 levels reaches a single block.
_MAX_SPLIT_DEPTH = 6


@dataclass(slots=True)
class _TsState:
    """Shared state for one timestamp phase (keeps helpers ≤5 params)."""

    chain: str
    bloom_cache: Any
    timestamps: dict[int, str] = field(default_factory=dict)


async def _ts_record_block(state: _TsState, block_num: int, block: Any) -> str | None:
    """Parse a header's timestamp, warm bloom + the timestamp LRU."""
    if not (block and "timestamp" in block):
        return None
    try:
        ts_int = int(block["timestamp"], 16)
    except (ValueError, TypeError):
        return None
    if state.bloom_cache is not None and block.get("logsBloom"):
        with contextlib.suppress(Exception):
            await state.bloom_cache.set(state.chain, block_num, str(block["logsBloom"]))
    ts = datetime.fromtimestamp(ts_int, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    _facade._ts_cache_put(state.chain, block_num, ts)
    return ts


async def _ts_absorb(
    state: _TsState,
    fetch_list: list[int],
    responses: list[dict[str, Any] | None],
) -> int:
    """Record the resolved slots of one response list; returns the count."""
    resolved = 0
    for block_num, resp in zip(fetch_list, responses, strict=False):
        block = resp.get("result") if isinstance(resp, dict) and "result" in resp else resp
        ts = await _ts_record_block(state, block_num, block)
        if ts is not None:
            state.timestamps[block_num] = ts
            resolved += 1
    return resolved


async def _ts_fetch_chunk(
    client: Any,
    endpoint: str,
    fetch_list: list[int],
    state: _TsState,
    *,
    depth: int = 0,
) -> None:
    """Resolve one anchor list, degrading instead of zeroing.

    Order of attempts, cheapest first:

    1. ONE ``call_batch`` with ``fallback=False``. The client already splits
       internally by ``RPC_BATCH_MAX``, so a failed sub-chunk only zeroes its
       own slots — never the whole list.
    2. Retry only the UNRESOLVED subset with ``fallback=True`` so the client
       re-issues those elements individually.
    3. If the provider answered (some slots came back) but a few elements
       still failed, bisect that subset so one un-answerable block cannot
       take its neighbours down. A provider that answered NOTHING at all is
       not bisected: that would be a per-block call storm, and the phase
       deadline exists for exactly that case.
    """
    if not fetch_list:
        return

    calls = [("eth_getBlockByNumber", [hex(bn), False]) for bn in fetch_list]
    responses: list[dict[str, Any] | None] = []
    answered = False
    with contextlib.suppress(Exception):
        responses = await client.call_batch(endpoint, calls, fallback=False)
        answered = True
    resolved = await _ts_absorb(state, fetch_list, responses)
    if resolved >= len(fetch_list):
        return

    metrics_incr("timestamp_anchor_chunk_unresolved")
    logger.warning(
        "timestamp_anchor_chunk_unresolved",
        chain=state.chain,
        anchors=len(fetch_list),
        unresolved=len(fetch_list) - resolved,
        retry="per_element",
    )

    # 2. Per-element retry of only what is still missing.
    retry_list = [bn for bn in fetch_list if bn not in state.timestamps]
    retry: list[dict[str, Any] | None] = []
    with contextlib.suppress(Exception):
        retry = await client.call_batch(
            endpoint,
            [("eth_getBlockByNumber", [hex(bn), False]) for bn in retry_list],
            fallback=True,
        )
        answered = True
    await _ts_absorb(state, retry_list, retry)
    outstanding = [bn for bn in retry_list if bn not in state.timestamps]
    if not outstanding:
        return

    metrics_incr("timestamp_anchor_chunk_failed")
    # 3. Bisect only when the endpoint proved it answers, and never deeper
    # than log2(_TS_SAMPLE_MAX_FETCHES) levels.
    if not answered or depth >= _MAX_SPLIT_DEPTH or len(outstanding) <= 1:
        logger.warning(
            "timestamp_anchor_dropped",
            chain=state.chain,
            blocks=outstanding[:20],
            count=len(outstanding),
        )
        return
    mid = len(outstanding) // 2
    await _ts_fetch_chunk(client, endpoint, outstanding[:mid], state, depth=depth + 1)
    await _ts_fetch_chunk(client, endpoint, outstanding[mid:], state, depth=depth + 1)


async def _ts_fetch_batched(
    client: Any,
    endpoint: str,
    fetch_list: list[int],
    state: _TsState,
) -> None:
    """Resolve anchors via ``call_batch``, degrading per chunk.

    The whole sampled anchor list is handed to :func:`_ts_fetch_chunk` in one
    go: ``call_batch`` splits it internally by ``RPC_BATCH_MAX`` and keeps the
    per-element fallback OFF for the first attempt, so a healthy batch costs
    the minimum number of POSTs while a failure is escalated rather than
    silently zeroing every anchor (the 2026-12-13 inversion).
    """
    if not callable(getattr(client, "call_batch", None)):
        await _ts_fetch_individual(client, endpoint, fetch_list, state)
        return
    await _ts_fetch_chunk(client, endpoint, fetch_list, state)


async def _ts_fetch_individual(
    client: Any,
    endpoint: str,
    fetch_list: list[int],
    state: _TsState,
) -> None:
    """No batch support (lightweight test double / non-batch client):
    bounded concurrency, still under the phase deadline."""
    semaphore = asyncio.Semaphore(GET_LOGS_SEMAPHORE_LIMIT)

    async def _get_ts(block_num: int) -> tuple[int, str | None]:
        async with semaphore:
            try:
                block = await client.eth_get_block_by_number(endpoint, block_num)
            except (
                httpx.HTTPError,
                ConnectionError,
                OSError,
                TimeoutError,
                ValueError,
                KeyError,
                TypeError,
            ) as exc:
                logger.warning("block_ts_fetch_failed", block=block_num, error=str(exc)[:80])
                return block_num, None
            return block_num, await _ts_record_block(state, block_num, block)

    results = await asyncio.gather(*(_get_ts(bn) for bn in fetch_list), return_exceptions=True)
    for res in results:
        if isinstance(res, tuple) and res[1] is not None:
            state.timestamps[res[0]] = res[1]


__all__ = ["_TsState", "_ts_fetch_batched"]
