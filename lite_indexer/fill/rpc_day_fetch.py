"""Fetch one UTC day of ERC-20 transfers from the RPC pool into an NDJSON stage.

This is a JOIN, not a reimplementation: the endpoint pool and its circuit
breakers (:mod:`lite_indexer.rpc`), the in-call range splitter
(:mod:`lite_indexer.rpc.client_logs`), the transfer parser
(:func:`lite_indexer.dex.transfers.parse_transfer_logs`) and the timestamp
enricher (:func:`lite_indexer.rpc.fetch_block_timestamps`) are the existing,
measured pieces. What this module adds is the day loop: iterate the day's block
range in chunks, fetch several chunks at once, flush rows as they arrive, and
persist the resume cursor after each chunk.

WHY ROWS ARE FLUSHED PER CHUNK
    A busy bsc day is millions of rows. Holding them to build a parquet would put
    the day in memory; the archive writer already stages through NDJSON for
    exactly this reason, so the day is appended to that file chunk by chunk and
    memory stays flat.

WHY AN EXHAUSTED CHUNK IS AN ERROR, NOT AN EMPTY RESULT
    ``None`` from ``get_logs`` means the endpoint REFUSED (rate limit, 403, a
    result cap it would not split). Treating that as "no logs" produces a unit
    that looks complete and silently omits rows — the failure mode the whole
    archive exists to prevent.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from lite_indexer.chains.endpoints import GET_LOGS_ENDPOINTS
from lite_indexer.config import TRANSFER_EVENT_TOPIC
from lite_indexer.dex.transfers import parse_transfer_logs
from lite_indexer.fill.rpc_day_bounds import day_window
from lite_indexer.fill.rpc_day_timestamps import check_within_day, exact_timestamps
from lite_indexer.logging import get_logger
from lite_indexer.query.sqd_day_state import WindowState, save_state
from lite_indexer.rpc import RpcClient
from lite_indexer.rpc.pool import get_best_endpoint

logger = get_logger(__name__)

#: Blocks per request the run STARTS at. Several bsc providers cap a topic-only
#: range far lower; ``get_logs`` splits in-call when one says so, so this is a
#: starting width and not a promise.
DEFAULT_CHUNK_BLOCKS = 500

#: Chunks in flight at once. The pool is rate-limited per endpoint and shared
#: with the live indexer, so this is a politeness bound.
DEFAULT_CONCURRENCY = 4

#: Full passes over the endpoint list per chunk before the day is abandoned.
DEFAULT_CHUNK_ATTEMPTS = 3


class DayFetchError(RuntimeError):
    """A chunk could not be fetched from any endpoint, so the day is incomplete."""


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
    client: RpcClient,
    chain: str,
    endpoints: list[str],
    span: tuple[int, int],
    attempts: int,
) -> list[dict[str, Any]]:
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


def _archive_rows(
    events: Iterable[dict[str, Any]], chain: str, ts_by_block: dict[int, str], ingested_at: str
) -> list[dict[str, Any]]:
    """Parsed events → archive rows, in the registry column order.

    ``block_timestamp`` comes from the enricher, never from ``now()``: an empty
    timestamp falls back to the ingest instant in the ClickHouse writer, which
    would file historical rows under today's partition.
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


def _iso(epoch: int) -> str:
    """Epoch seconds → the ISO-8601 form the archive and writer both parse."""
    from datetime import UTC, datetime

    return datetime.fromtimestamp(epoch, UTC).isoformat()


def _append(path: Path, rows: list[dict[str, Any]]) -> None:
    with path.open("a", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, default=str))
            fh.write("\n")


async def _run(
    chain: str,
    day: str,
    first_block: int,
    last_block: int,
    stage: Path,
    state_dir: Path,
    chunk_blocks: int,
    concurrency: int,
    attempts: int,
) -> DayFetch:
    from datetime import UTC, datetime

    client = RpcClient()
    endpoints = _endpoints(chain)
    state = WindowState(
        chain=chain,
        table="evm_transfers",
        day=day,
        next_block=first_block,
        last_block=last_block,
    )
    ingested_at = datetime.now(UTC).isoformat()
    day_start, day_end = day_window(day)
    spans = _spans(first_block, last_block, chunk_blocks)
    sem = asyncio.Semaphore(concurrency)
    total = 0

    async def one(span: tuple[int, int]) -> tuple[tuple[int, int], list[dict[str, Any]]]:
        async with sem:
            return span, await _chunk_logs(client, chain, endpoints, span, attempts)

    pending = [one(span) for span in spans]
    for done, coro in enumerate(asyncio.as_completed(pending), start=1):
        span, logs = await coro
        events = parse_transfer_logs(logs, chain, span[0], span[1])
        blocks = {int(ev["blockNumber"]) for ev in events}
        # Exact, not sampled: an interpolated timestamp moves rows out of the day
        # this unit is filed under (measured: 3 202/44 760 on fraxtal 2026-11-05).
        stamps = await exact_timestamps(client, endpoints, blocks, chain) if blocks else {}
        check_within_day(stamps, day_start, day_end, chain)
        ts_map = {b: _iso(ts) for b, ts in stamps.items()}
        rows = _archive_rows(events, chain, ts_map, ingested_at)
        _append(stage, rows)
        total += len(rows)
        state.next_block = span[1] + 1
        save_state(state_dir, state)
        if done % 20 == 0 or done == len(spans):
            logger.info(
                "rpc_day_progress",
                chain=chain,
                day=day,
                chunks_done=done,
                chunks_total=len(spans),
                rows=total,
            )
    state.rows_so_far = total
    state.complete = True
    save_state(state_dir, state)
    return DayFetch(chain, day, first_block, last_block, len(spans), total)


def fetch_day(
    chain: str,
    day: str,
    first_block: int,
    last_block: int,
    stage: Path,
    state_dir: Path,
    *,
    chunk_blocks: int = DEFAULT_CHUNK_BLOCKS,
    concurrency: int = DEFAULT_CONCURRENCY,
    attempts: int = DEFAULT_CHUNK_ATTEMPTS,
) -> DayFetch:
    """Fetch the day's transfers into ``stage`` (NDJSON) and mark its cursor done.

    Raises:
        DayFetchError: when any chunk is refused by every endpoint. The caller
            must not publish a partially fetched day.
    """
    stage.parent.mkdir(parents=True, exist_ok=True)
    stage.unlink(missing_ok=True)
    return asyncio.run(
        _run(
            chain,
            day,
            first_block,
            last_block,
            stage,
            state_dir,
            chunk_blocks,
            concurrency,
            attempts,
        )
    )
