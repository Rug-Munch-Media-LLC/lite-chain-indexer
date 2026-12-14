"""Tests for the block-timestamp phase (rpc/client.fetch_block_timestamps).

Root-cause regression suite (2026-09-14): the sync loop issued one
``eth_getBlockByNumber`` per block for timestamps, the 429s tripped
``all_endpoints_down`` and the cycle hung before the ClickHouse insert.

Contracts:

* a 500-block range issues a bounded SAMPLE of batched calls (not 500),
  with batching's per-element fallback disabled on the FIRST attempt
* cached block->timestamp results are never re-fetched (immutable)
* a slow/429-ing provider hits the phase deadline and the phase returns
  instead of blocking the cycle
* interpolation fills every unresolved block from the anchors
* ``_enrich_timestamps`` raises ``UnresolvedBlockTimestampError`` on failure —
  it never invents wall-clock time (the 2026-12-13 bsc/polygon inversion), and
  the caller aborts the range instead of persisting it

Hermetic — no network, no disk.
"""

from __future__ import annotations

import asyncio
import time
from typing import Any

import pytest

from lite_indexer.indexer._rpc_fetch import RpcFetchMixin
from lite_indexer.indexer._ts_guard import UnresolvedBlockTimestampError
from lite_indexer.rpc import client as rc
from lite_indexer.rpc.client import fetch_block_timestamps

BASE_TS = 1_700_000_000
BLOCK_TIME = 12


def _ts_for(block: int) -> int:
    return BASE_TS + block * BLOCK_TIME


class _FakeTsClient:
    """Test double exposing only ``call_batch`` (the sync-path contract)."""

    def __init__(
        self,
        *,
        resolved: set[int] | None = None,
        sleep: float = 0.0,
        raises: bool = False,
    ) -> None:
        self.resolved = resolved
        self.sleep = sleep
        self.raises = raises
        self.batch_calls: list[list[tuple[str, list[Any] | None]]] = []
        self.fallbacks: list[bool] = []

    async def call_batch(
        self,
        endpoint: str,
        calls: list[tuple[str, list[Any] | None]],
        *,
        fallback: bool = True,
        timeout: float = 0.0,
    ) -> list[dict[str, Any] | None]:
        self.batch_calls.append(list(calls))
        self.fallbacks.append(fallback)
        if self.sleep:
            await asyncio.sleep(self.sleep)
        if self.raises:
            raise RuntimeError("429 rate limited")
        out: list[dict[str, Any] | None] = []
        for _method, params in calls:
            block = int(str(params[0]), 16)
            if self.resolved is None or block in self.resolved:
                out.append({"result": {"timestamp": hex(_ts_for(block))}})
            else:
                out.append(None)
        return out


@pytest.fixture(autouse=True)
def _hermetic(monkeypatch: pytest.MonkeyPatch):
    rc.clear_timestamp_cache()
    monkeypatch.setattr(rc, "get_best_endpoint", lambda endpoints: endpoints[0])
    yield
    rc.clear_timestamp_cache()


async def test_500_block_range_uses_batched_sample_not_per_block() -> None:
    """Before: 500 calls. After: <= _TS_SAMPLE_MAX_FETCHES anchors, ONE batch call."""
    client = _FakeTsClient()
    blocks = set(range(118_990_983, 118_991_483))  # 500 blocks

    timestamps = await fetch_block_timestamps(client, ["https://ts.example"], blocks, chain="bsc")

    assert len(client.batch_calls) == 1, "one call_batch invocation, not one per block"
    fetched = sum(len(c) for c in client.batch_calls)
    assert fetched <= rc._TS_SAMPLE_MAX_FETCHES
    assert fetched < len(blocks), "must sample, not fetch every block"
    assert client.fallbacks == [False], "per-element fallback must be OFF on the first attempt"
    assert len(timestamps) == len(blocks), "interpolation must cover the sampled-away blocks"


async def test_timestamp_cache_avoids_refetch() -> None:
    client = _FakeTsClient()
    blocks = set(range(5000, 5010))

    first = await fetch_block_timestamps(client, ["https://ts.example"], blocks, chain="bsc")
    calls_after_first = len(client.batch_calls)
    second = await fetch_block_timestamps(client, ["https://ts.example"], blocks, chain="bsc")

    assert calls_after_first == 1
    assert len(client.batch_calls) == calls_after_first, "second call must be cache-only"
    assert second == first


async def test_slow_provider_hits_deadline_and_does_not_hang() -> None:
    client = _FakeTsClient(sleep=5.0)
    blocks = set(range(100, 200))

    started = time.monotonic()
    timestamps = await fetch_block_timestamps(client, ["https://ts.example"], blocks, chain="bsc", deadline_s=0.05)
    elapsed = time.monotonic() - started

    assert elapsed < 1.0, "deadline must bound the phase"
    assert timestamps == {}, "no anchors resolved → nothing to interpolate from"


async def test_total_batch_failure_retries_once_then_returns() -> None:
    """A provider that answers nothing must not storm: 2 attempts, no bisection.

    The 2026-12-13 inversion came from treating this case as "no data" and
    writing wall-clock time. It is now two bounded attempts (array, then
    per-element) and zero anchors, which the caller turns into an abort.
    """
    client = _FakeTsClient(raises=True)
    blocks = set(range(100, 200))

    started = time.monotonic()
    timestamps = await fetch_block_timestamps(client, ["https://ts.example"], blocks, chain="bsc")
    elapsed = time.monotonic() - started

    assert elapsed < 1.0
    assert len(client.batch_calls) == 2, "array attempt, then one per-element retry"
    assert client.fallbacks == [False, True]
    assert timestamps == {}, "no anchors resolved → the caller must abort, never fabricate"


async def test_partial_anchor_failure_is_retried_per_element() -> None:
    """One un-answerable anchor must not zero its neighbours (the 98%-row bug)."""
    resolved = set(range(100, 200)) - {150}
    client = _FakeTsClient(resolved=resolved)
    blocks = set(range(100, 200))

    timestamps = await fetch_block_timestamps(client, ["https://ts.example"], blocks, chain="bsc")

    assert client.fallbacks[0] is False, "first attempt stays a single batch"
    assert set(timestamps) == blocks, "every block is covered"

    # The one un-answerable anchor is INTERPOLATED from its real neighbours,
    # which is legitimate (it is bounded by two real headers). What must never
    # happen is a wall-clock value: that is what put 2026-12-11 on bsc block
    # 120030267 whose real time is 2026-09-05.
    neighbours = sorted(timestamps[bn] for bn in (100, 199))
    assert neighbours[0] <= timestamps[150] <= neighbours[1], (
        f"interpolated value {timestamps[150]} must sit inside the real anchor "
        f"range {neighbours}, not carry wall-clock time"
    )


async def test_interpolation_fills_unfetched_blocks_between_anchors() -> None:
    # Only every 4th block resolves; the rest must be interpolated between
    # real anchors (not dropped).
    resolved = set(range(1000, 1201, 4)) | {1000, 1200}
    client = _FakeTsClient(resolved=resolved)
    blocks = set(range(1000, 1201))

    timestamps = await fetch_block_timestamps(client, ["https://ts.example"], blocks, chain="ethereum")

    assert set(timestamps) == blocks
    # Monotonic and between the surrounding anchor timestamps.
    ordered = sorted(timestamps.items())
    assert all(a[1] <= b[1] for a, b in zip(ordered, ordered[1:], strict=False))
    assert timestamps[1001] >= timestamps[1000]


# ── _enrich_timestamps must never block or abort the cycle ──────────────


class _StubIndexer(RpcFetchMixin):
    def __init__(self, fetcher):
        self.chain = "bsc"
        self._chain_type = "evm"
        self._fetcher = fetcher

    async def fetch_block_timestamps(self, block_numbers):  # type: ignore[override]
        return await self._fetcher(block_numbers)


async def test_enrich_timestamps_never_fabricates_a_timestamp(monkeypatch: pytest.MonkeyPatch) -> None:
    """A failed anchor resolution must RAISE, leaving the event UNTIMESTAMPED.

    Regression for the bsc/polygon inversion (docs/TIMESTAMP-INVERSION.md):
    the enrichment used to write ``datetime.now(UTC)`` here, which is how
    18,883,882 bsc rows and 106,300,228 polygon rows ended up carrying ingest
    time instead of block time. Post-#52 the seam raises, so the caller aborts
    the range instead of persisting a fabricated timestamp.
    """

    async def _boom(_blocks):
        raise RuntimeError("all endpoints down")

    stub = _StubIndexer(_boom)
    events = [{"blockNumber": 10}, {"blockNumber": 11}]

    with pytest.raises(UnresolvedBlockTimestampError) as excinfo:
        await stub._enrich_timestamps(events)

    assert excinfo.value.chain == "bsc"
    assert excinfo.value.blocks == [10, 11], "every unresolved block is named"
    assert excinfo.value.missing == 2
    assert all("blockTimestamp" not in e for e in events), "must NOT invent wall-clock time"


async def test_enrich_timestamps_timeout_leaves_events_unresolved(monkeypatch: pytest.MonkeyPatch) -> None:
    """A deadline-bounded phase resolves nothing → the seam raises, no row written."""
    from lite_indexer.indexer import _rpc_fetch

    monkeypatch.setattr(_rpc_fetch, "TIMESTAMP_PHASE_DEADLINE_S", 0.05)

    async def _slow(_blocks):
        await asyncio.sleep(5)
        return {}

    stub = _StubIndexer(_slow)
    events = [{"blockNumber": 10}, {"blockNumber": 11}]

    started = time.monotonic()
    with pytest.raises(UnresolvedBlockTimestampError) as excinfo:
        await stub._enrich_timestamps(events)
    elapsed = time.monotonic() - started

    assert elapsed < 1.0, "enrichment deadline must bound the phase"
    assert excinfo.value.blocks == [10, 11], "a timeout must not fabricate a timestamp"
    assert all("blockTimestamp" not in e for e in events), "no row may carry a fabricated time"
