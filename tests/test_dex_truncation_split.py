"""The avalanche truncation loop, replayed (regression, 2026-12-13).

MEASURED BEFORE THIS FIX
------------------------
Chain avalanche, range ``99096655-99096664`` (ten blocks):

* 258 ``dex_getlogs_truncated`` — a provider capped the result list and the
  page was correctly rejected as silently incomplete.
* 34 ``dex_fetch_total_failure`` with ``failed_legs=2`` yet
  ``v2_failed=false`` and ``v3_failed=false`` — the two SWAP legs were fine;
  the failure signal came from the four LP legs, and the log made it read as
  "everything failed".
* 31 ``sync_slice_timeout`` with ``slices_done=0`` — the slice never advanced,
  so the same ten blocks were retried every cycle, forever.

ROOT CAUSE
----------
``decode_topic_page`` returned ``None`` for a truncated page and
``fetch_topic`` turned ``None`` into "total leg failure". Truncation is a
property of the RANGE (the provider caps how many logs it returns), not of the
endpoint and not of the leg — so a range the provider can serve in two halves
was reported as permanently unservable.

WHAT THESE TESTS PIN
--------------------
1. A capped page splits the range in-line and the SAME range then succeeds.
2. No block is duplicated or skipped across the split.
3. A genuinely down pool still fails closed (``None``), and the watermark can
   never advance over an unqueried block.
4. The endpoint is NOT penalised for a cap (that is what emptied the pool).
5. ``decode_topic_page`` reports the cap point so the split is exact.
"""

from __future__ import annotations

from typing import Any

from lite_indexer.dex.log_context import LogDecodeContext
from lite_indexer.rpc.routing.seams import set_circuit_breaker
from lite_indexer.strategies.evm import dex_topic_leg
from lite_indexer.strategies.evm.dex_page_split import fetch_page_splitting_on_truncation
from lite_indexer.strategies.evm.topic_decode import decode_topic_page

#: The exact avalanche range from the incident.
FROM_BLOCK = 99_096_655
TO_BLOCK = 99_096_664

#: What every endpoint capped at during the incident: a page that stops well
#: short of the range end (the tail is what the provider withheld).
CAP_BLOCKS = 4


def _event(block: int, log_index: int = 0) -> dict[str, Any]:
    return {"blockNumber": block, "logIndex": log_index, "transactionHash": f"0x{block:064x}"}


def _capped_provider(cap: int) -> Any:
    """A provider that returns at most ``cap`` logs per call, tail dropped."""
    calls: list[tuple[int, int]] = []

    async def fetch_page(start: int, end: int) -> Any:
        calls.append((start, end))
        span = end - start + 1
        if span > cap:
            # Capped: the page stops ``cap`` blocks into the range.
            return "truncated", None, start + cap - 1
        return "ok", [_event(block) for block in range(start, end + 1)], None

    fetch_page.calls = calls  # type: ignore[attr-defined]
    return fetch_page


class TestCappedRangeRecovers:
    async def test_same_avalanche_range_now_succeeds(self) -> None:
        """The range that failed 31 slices in a row must return EVERY block."""
        fetch_page = _capped_provider(CAP_BLOCKS)
        events = await fetch_page_splitting_on_truncation(fetch_page, FROM_BLOCK, TO_BLOCK)

        assert events is not None, "a splittable capped range must not fail closed"
        blocks = sorted(event["blockNumber"] for event in events)
        assert blocks == list(range(FROM_BLOCK, TO_BLOCK + 1)), "no block may be skipped or duplicated"
        assert len(fetch_page.calls) > 1, "the range must have been bisected, not retried whole"
        # Every call asked for a range the provider can actually serve.
        assert all(end - start + 1 <= CAP_BLOCKS * 2 for start, end in fetch_page.calls[1:])

    async def test_split_resumes_at_the_cap_not_the_midpoint(self) -> None:
        """The right half starts at cap+1, so already-returned blocks are kept."""
        fetch_page = _capped_provider(CAP_BLOCKS)
        await fetch_page_splitting_on_truncation(fetch_page, FROM_BLOCK, FROM_BLOCK + 9)

        first_start, first_end = fetch_page.calls[0]
        assert (first_start, first_end) == (FROM_BLOCK, FROM_BLOCK + 9)
        assert (FROM_BLOCK, FROM_BLOCK + CAP_BLOCKS - 1) in fetch_page.calls
        assert (FROM_BLOCK + CAP_BLOCKS, FROM_BLOCK + 9) in fetch_page.calls

    async def test_deep_cap_still_terminates(self) -> None:
        """A provider that caps at ONE log per call must still converge."""
        fetch_page = _capped_provider(1)
        events = await fetch_page_splitting_on_truncation(fetch_page, 0, 5)

        assert events is not None
        assert [event["blockNumber"] for event in events] == [0, 1, 2, 3, 4, 5]


class TestStillFailsClosed:
    async def test_pool_down_returns_none(self) -> None:
        """A failed page is not truncation: the caller must keep failing closed."""

        async def fetch_page(start: int, end: int) -> Any:
            return "failed", None, None

        assert await fetch_page_splitting_on_truncation(fetch_page, FROM_BLOCK, TO_BLOCK) is None

    async def test_failed_half_fails_the_whole_range(self) -> None:
        """A half that cannot be served must never yield partial data."""
        calls = 0

        async def fetch_page(start: int, end: int) -> Any:
            nonlocal calls
            calls += 1
            if calls == 1:
                return "truncated", None, start + 1
            if calls == 2:
                return "ok", [_event(start)], None
            return "failed", None, None

        assert await fetch_page_splitting_on_truncation(fetch_page, FROM_BLOCK, TO_BLOCK) is None


class TestDecodeReportsTheCapPoint:
    def test_truncated_page_carries_the_last_present_block(self) -> None:
        """The splitter's resume point comes from the decoder, not a guess."""
        logs = [{"blockNumber": hex(FROM_BLOCK + i), "logIndex": "0x0"} for i in range(CAP_BLOCKS)]
        ctx = LogDecodeContext(
            chain="avalanche", from_block=FROM_BLOCK, to_block=TO_BLOCK, topic="0x01", pair_tokens={}
        )

        page = decode_topic_page(_json(logs), ctx, "lp_v2_mint", "http://rpc.invalid")

        assert page.status == "truncated"
        assert page.events is None
        assert page.cap_block == FROM_BLOCK + CAP_BLOCKS - 1

    def test_complete_page_is_accepted_and_carries_no_cap(self) -> None:
        logs = [{"blockNumber": hex(FROM_BLOCK + i), "logIndex": "0x0"} for i in range(TO_BLOCK - FROM_BLOCK + 1)]
        ctx = LogDecodeContext(
            chain="avalanche", from_block=FROM_BLOCK, to_block=TO_BLOCK, topic="0x01", pair_tokens={}
        )

        page = decode_topic_page(_json(logs), ctx, "v2", "http://rpc.invalid")

        assert page.status == "ok"
        assert page.cap_block is None
        assert page.events is not None


class _RecordingBreaker:
    """Circuit breaker that records what the pool told it, without tripping."""

    def __init__(self) -> None:
        self.failures: list[str] = []

    def record_failure(self, endpoint: str) -> None:
        """Capture a failure verdict (the pool's penalty signal)."""
        self.failures.append(endpoint)

    def record_success(self, endpoint: str) -> None:
        """A cap is not a success either; nothing to record."""

    def is_open(self, endpoint: str) -> bool:
        """Never open, so ordering stays deterministic."""
        return False

    def allow(self, endpoint: str) -> bool:
        """Always allow the attempt."""
        return True


class TestEndpointIsNotBlamedForACap:
    async def test_truncation_does_not_record_an_endpoint_failure(self) -> None:
        """A cap is a range property: penalising the endpoint emptied the pool.

        The provider really answers — a genuine 200 body whose tail is missing
        — so the real decoder, the real truncation predicate and the real
        failure path all run. Only the circuit breaker is injected, through the
        supported seam, to observe what the pool decided.
        """
        breaker = _RecordingBreaker()
        set_circuit_breaker(breaker)
        try:
            ctx = _leg_context()
            outcome = await dex_topic_leg._fetch_range_once(ctx, FROM_BLOCK, TO_BLOCK)
        finally:
            set_circuit_breaker(None)

        assert outcome[0] == "truncated", "a capped page must be reported as a range problem"
        assert outcome[2] == FROM_BLOCK + CAP_BLOCKS - 1, "the cap point is what the split resumes from"
        assert breaker.failures == [], "the endpoint answered correctly for a narrower range; do not penalise it"


def _leg_context() -> Any:
    from lite_indexer.strategies.evm.dex_topic_leg import LegContext

    class _Cache:
        all: dict[str, tuple[str, str]] = {}

    return LegContext(
        topic="0x01",
        label="v2",
        chain="avalanche",
        endpoints=("http://capped.invalid",),
        client=_StubClient(),
        pair_cache=_Cache(),
    )


class _StubClient:
    """An httpx-shaped client whose posts never leave the process.

    Returns the incident's answer verbatim: HTTP 200 with the range tail
    missing, which is a cap the decoder must reject without blaming the
    endpoint.
    """

    async def post(self, url: str, json: dict[str, Any], **_: Any) -> Any:
        """Accept the real call shape (json=, timeout=) and answer capped."""
        return _CappedResponse()


class _CappedResponse:
    """HTTP 200 whose result stops at the provider's cap."""

    status_code = 200

    @property
    def text(self) -> str:
        """The incident's body: the first ``CAP_BLOCKS`` logs, tail withheld."""
        return _json([_event(FROM_BLOCK + i) for i in range(CAP_BLOCKS)])


def _json(logs: list[dict[str, Any]]) -> str:
    import json

    return json.dumps({"jsonrpc": "2.0", "id": 1, "result": logs})
