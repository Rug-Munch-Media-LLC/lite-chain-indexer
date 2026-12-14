"""Fetch one UTC day of ERC-20 transfers from the RPC pool into an NDJSON stage.

This is a JOIN, not a reimplementation: the endpoint pool and its circuit
breakers (:mod:`lite_indexer.rpc`), the in-call range splitter
(:mod:`lite_indexer.rpc.client_logs`), the transfer parser
(:func:`lite_indexer.dex.transfers.parse_transfer_logs`) and the pool's batching
are the existing, measured pieces. What this module adds is the day loop: iterate
the day's block range in chunks, fetch several at once, flush rows as they arrive,
and persist the resume cursor after each chunk.

WHY ROWS ARE FLUSHED PER CHUNK
    A busy bsc day is millions of rows. Holding them to build a parquet would put
    the day in memory; the archive writer already stages through NDJSON for
    exactly this reason, so the day is appended chunk by chunk and memory stays
    flat.

WHY AN EXHAUSTED CHUNK IS AN ERROR, NOT AN EMPTY RESULT
    ``None`` from ``get_logs`` means the endpoint REFUSED (rate limit, 403, a
    result cap it would not split). Reading that as "no logs" produces a unit that
    looks complete and silently omits rows — the failure the archive exists to
    prevent.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from lite_indexer.chains.endpoints import GET_LOGS_ENDPOINTS
from lite_indexer.config import TRANSFER_EVENT_TOPIC
from lite_indexer.dex.transfers import parse_transfer_logs
from lite_indexer.fill.rpc_day_bounds import day_window
from lite_indexer.fill.rpc_day_timestamps import DayWindow, exact_timestamps
from lite_indexer.logging import get_logger
from lite_indexer.query.sqd_day_state import WindowState, save_state
from lite_indexer.rpc import RpcClient
from lite_indexer.rpc.pool import get_best_endpoint

logger = get_logger(__name__)


class DayFetchError(RuntimeError):
    """A chunk could not be fetched from any endpoint, so the day is incomplete."""


@dataclass(frozen=True, slots=True)
class FetchConfig:
    """How hard to push the pool, and where the day's progress lives."""

    stage: Path
    state_dir: Path
    chunk_blocks: int = 500
    concurrency: int = 4
    attempts: int = 3


@dataclass(frozen=True, slots=True)
class DayFetch:
    """What one day costs to fetch, and what proves it finished."""

    chain: str
    day: str
    first_block: int
    last_block: int
    chunks: int
    rows: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "chain": self.chain,
            "day": self.day,
            "first_block": self.first_block,
            "last_block": self.last_block,
            "chunks": self.chunks,
            "rows": self.rows,
        }


@dataclass
class _Progress:
    """Everything one run mutates, so no helper needs six loose arguments."""

    chain: str
    window: DayWindow
    endpoints: list[str]
    ingested_at: str
    rows: int = 0
    chunks_done: int = 0
    pending_blocks: set[int] = field(default_factory=set)


def _endpoints(chain: str) -> list[str]:
    pool = list(GET_LOGS_ENDPOINTS.get(chain) or [])
    if not pool:
        raise DayFetchError(f"no eth_getLogs endpoint known for chain {chain}")
    best = get_best_endpoint(pool)
    return [best, *(ep for ep in pool if ep != best)]


def _spans(first: int, last: int, width: int) -> list[tuple[int, int]]:
    spans: list[tuple[int, int]] = []
    cur = first
    while cur <= last:
        end = min(cur + width - 1, last)
        spans.append((cur, end))
        cur = end + 1
    return spans


async def _chunk_logs(
    client: RpcClient, chain: str, endpoints: list[str], span: tuple[int, int], attempts: int
) -> list[dict[str, Any]]:
    """Raw logs for one span, trying the pool in order; a refusal is never empty."""
    from_block, to_block = span
    for attempt in range(1, attempts + 1):
        for endpoint in endpoints:
            logs = await client.get_logs(endpoint, from_block, to_block, TRANSFER_EVENT_TOPIC, chain=chain)
            if logs is not None:
                return logs
        logger.warning(
            "rpc_day_chunk_attempt_failed",
            chain=chain,
            from_block=from_block,
            to_block=to_block,
            attempt=attempt,
            endpoints=len(endpoints),
        )
    raise DayFetchError(f"chunk {from_block}-{to_block} refused by every endpoint")


def _iso(epoch: int) -> str:
    """Epoch seconds → the ISO-8601 form both the archive and the writer parse."""
    return datetime.fromtimestamp(epoch, UTC).isoformat()


def _archive_rows(
    events: Iterable[dict[str, Any]], chain: str, ts_by_block: dict[int, str], ingested_at: str
) -> list[dict[str, Any]]:
    """Parsed events → archive rows.

    ``block_timestamp`` is mandatory in spirit: an empty value falls back to
    ``now()`` in the ClickHouse writer, which would file historical rows under
    today's partition, so the caller resolves every block first.
    """
    rows: list[dict[str, Any]] = []
    for event in events:
        block = int(event["blockNumber"])
        rows.append(
            {
                "chain": chain,
                "block_number": block,
                "tx_hash": event["txHash"],
                "from_address": event["from"],
                "to_address": event["to"],
                "token_address": event["tokenAddress"],
                "value": str(event["value"]),
                "block_timestamp": ts_by_block.get(block, ""),
                "log_index": int(event["logIndex"]),
                "ingested_at": ingested_at,
            }
        )
    return rows


def _append(path: Path, rows: list[dict[str, Any]]) -> None:
    with path.open("a", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, default=str))
            fh.write("\n")


async def _emit(
    client: RpcClient, span: tuple[int, int], logs: list[dict[str, Any]], cfg: FetchConfig, progress: _Progress
) -> None:
    """Parse one chunk, date it exactly, append it, advance the cursor."""
    events = parse_transfer_logs(logs, progress.chain, span[0], span[1])
    blocks = {int(ev["blockNumber"]) for ev in events}
    stamps = await exact_timestamps(client, progress.endpoints, blocks, progress.chain) if blocks else {}
    progress.window.check(stamps)
    rows = _archive_rows(events, progress.chain, {b: _iso(ts) for b, ts in stamps.items()}, progress.ingested_at)
    _append(cfg.stage, rows)
    progress.rows += len(rows)
    progress.chunks_done += 1
    progress.pending_blocks.add(span[1] + 1)


async def fetch_day_async(
    client: RpcClient, chain: str, day: str, bounds: tuple[int, int], cfg: FetchConfig
) -> DayFetch:
    """Drive every chunk of the day on the CALLER's event loop.

    A caller that has already resolved bounds must use this, not :func:`fetch_day`:
    the pool keeps httpx clients bound to the loop that first used them, so a
    second ``asyncio.run`` inside one process reuses a client on a closed loop and
    dies mid-fetch (measured 2026-12-13, "Event loop is closed" after the bounds
    step had already succeeded).
    """
    first_block, last_block = bounds
    endpoints = _endpoints(chain)
    state = WindowState(chain=chain, table="evm_transfers", day=day, next_block=first_block, last_block=last_block)
    started = day_window(day)
    progress = _Progress(
        chain=chain,
        window=DayWindow(chain=chain, start=started[0], end=started[1]),
        endpoints=endpoints,
        ingested_at=datetime.now(UTC).isoformat(),
    )
    spans = _spans(first_block, last_block, cfg.chunk_blocks)
    sem = asyncio.Semaphore(cfg.concurrency)

    async def one(span: tuple[int, int]) -> tuple[tuple[int, int], list[dict[str, Any]]]:
        async with sem:
            return span, await _chunk_logs(client, chain, endpoints, span, cfg.attempts)

    for done, coro in enumerate(asyncio.as_completed([one(s) for s in spans]), start=1):
        span, logs = await coro
        await _emit(client, span, logs, cfg, progress)
        state.next_block = max(progress.pending_blocks)
        save_state(cfg.state_dir, state)
        if done % 20 == 0 or done == len(spans):
            logger.info(
                "rpc_day_progress",
                chain=chain,
                day=day,
                chunks_done=done,
                chunks_total=len(spans),
                rows=progress.rows,
            )
    state.rows_so_far = progress.rows
    state.complete = True
    save_state(cfg.state_dir, state)
    return DayFetch(chain, day, first_block, last_block, len(spans), progress.rows)


def fetch_day(chain: str, day: str, bounds: tuple[int, int], cfg: FetchConfig) -> DayFetch:
    """Fetch the day's transfers into ``cfg.stage`` and mark its cursor done.

    A convenience wrapper that OWNS its event loop. A caller that has already run
    an async step in this process must call :func:`fetch_day_async` instead.

    Raises:
        DayFetchError: when any chunk is refused by every endpoint. A partially
            fetched day must not be published.
        TimestampError: when a block cannot be dated exactly, or dates outside
            the day the unit will be filed under.
    """
    cfg.stage.parent.mkdir(parents=True, exist_ok=True)
    cfg.stage.unlink(missing_ok=True)
    return asyncio.run(fetch_day_async(RpcClient(), chain, day, bounds, cfg))
