"""Tests for per-account (provider) rate caps (rpc/provider_caps.py).

Covers the account-level limiter that sits ADDITIVELY on top of the
per-endpoint throttle:

* concurrency cap — at most N in-flight per provider (queue, never drop)
* requests/sec cap — rolling-window pacing per provider
* provider-level Retry-After — a 429 on one endpoint backs off the ACCOUNT
* provider id grouping — every endpoint of a provider shares one budget
* TIP-class traffic is unaffected by provider backoff of another provider

Hermetic — no network, no disk.

TIME IS INJECTED, NOT MEASURED. The two Retry-After cases used to arm a real
sub-50 ms window and then assert that a wall-clock reading of the subsequent
``await`` exceeded a floor:

    limiter.record_response("alchemy", 429, {"Retry-After": "0.05"})
    started = time.perf_counter()
    await limiter.acquire("alchemy")
    assert time.perf_counter() - started >= 0.04

That asserts the interval between two statements is under 10 ms — true on an
idle host, false on a ``pytest-xdist -n 8`` worker, where a scheduler slice
between the two statements consumes part of the window and the remaining sleep
shrinks below the floor. Reproduced 1 failure in 10 runs under ``-n 8`` on
pristine main. The limiter was CORRECT; the test asked the OS for a deadline it
cannot guarantee.

The limiter therefore takes a ``clock`` seam (default ``time.time``, production
callers unchanged) and these cases drive a ``FakeClock`` and assert the EXACT
wait requested — ``slept == [0.05]`` rather than ``elapsed >= 0.04``. A longer
sleep would not have fixed this; it would only have lowered the failure rate.
"""

from __future__ import annotations

import asyncio

import pytest

from lite_indexer.rpc.ledger import key_id_for_endpoint
from lite_indexer.rpc.provider_caps import (
    PROVIDER_LIMITER,
    ProviderRateLimiter,
    account_key_for_endpoint,
    provider_slot,
    record_provider_response,
)


@pytest.fixture(autouse=True)
def _clean_provider_limiter():
    PROVIDER_LIMITER.reset()
    yield
    PROVIDER_LIMITER.reset()


class FakeClock:
    """Controllable clock — a fixed instant, never a wall-clock reading."""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now


@pytest.fixture
def recorded_sleeps(monkeypatch):
    """Capture requested ``asyncio.sleep`` durations instead of sleeping.

    ``ProviderRateLimiter.acquire`` paces via ``asyncio.sleep(wait)``, so the
    wait it ASKS for is the property under test. Recording it keeps the case
    deterministic: no wall clock is read, so no scheduler slice can move it.
    """
    slept: list[float] = []

    async def _sleep(delay: float) -> None:
        slept.append(delay)

    monkeypatch.setattr(asyncio, "sleep", _sleep)
    return slept


class TestConcurrencyCap:
    @pytest.mark.asyncio
    async def test_concurrency_cap_enforced(self):
        limiter = ProviderRateLimiter(rps=0.0, max_concurrency=2)
        active = 0
        peak = 0

        async def worker() -> None:
            nonlocal active, peak
            await limiter.acquire("alchemy")
            active += 1
            peak = max(peak, active)
            await asyncio.sleep(0.02)
            active -= 1
            limiter.release("alchemy")

        await asyncio.gather(*(worker() for _ in range(6)))
        assert peak == 2  # never more than the provider cap in flight
        assert limiter.state_for("alchemy")["in_flight"] == 0

    @pytest.mark.asyncio
    async def test_acquire_queues_not_drops(self):
        limiter = ProviderRateLimiter(rps=0.0, max_concurrency=1)
        order: list[str] = []

        async def worker(tag: str) -> None:
            await limiter.acquire("p")
            order.append(f"start-{tag}")
            await asyncio.sleep(0.01)
            order.append(f"end-{tag}")
            limiter.release("p")

        await asyncio.gather(worker("a"), worker("b"), worker("c"))
        # Every call ran (none dropped), serialized by the concurrency cap.
        assert len(order) == 6
        assert order[1] == "end-a"

    def test_zero_cap_means_unlimited(self):
        limiter = ProviderRateLimiter(rps=0.0, max_concurrency=0)
        sem = limiter._semaphore("p")  # noqa: SLF001 — cap wiring under test
        assert sem._value >= 1_000_000  # noqa: SLF001


class TestRpsCap:
    def test_rolling_window_pacing(self):
        limiter = ProviderRateLimiter(rps=10.0, max_concurrency=0)
        limiter.mark_sent("infura", now=1000.0)
        wait = limiter.wait_seconds_for("infura", now=1000.05)
        assert 0.045 <= wait <= 0.055
        # Window elapsed → no wait.
        assert limiter.wait_seconds_for("infura", now=1000.2) == 0.0

    def test_pacing_is_bounded_by_max_wait(self):
        limiter = ProviderRateLimiter(rps=0.1, max_concurrency=0, max_wait=1.0)
        limiter.mark_sent("slow", now=0.0)
        assert limiter.wait_seconds_for("slow", now=0.5) == 1.0


class TestProviderRetryAfter:
    def test_retry_after_arms_account_backoff(self):
        limiter = ProviderRateLimiter(rps=0.0, max_concurrency=0)
        limiter.record_response("alchemy", 429, {"Retry-After": "30"}, now=1000.0)
        state = limiter.state_for("alchemy", now=1000.1)
        assert state["in_backoff"] is True
        wait = limiter.wait_seconds_for("alchemy", now=1000.1)
        assert 29.5 <= wait <= 30.0

    def test_429_without_retry_after_exponential(self):
        limiter = ProviderRateLimiter(rps=0.0, max_concurrency=0)
        limiter.record_response("alchemy", 429, {}, now=1000.0)
        assert limiter.wait_seconds_for("alchemy", now=1000.0) >= 2.0

    def test_200_closes_streak(self):
        limiter = ProviderRateLimiter(rps=0.0, max_concurrency=0)
        limiter.record_response("alchemy", 429, {}, now=1000.0)
        limiter.record_response("alchemy", 200, {}, now=1001.0)
        assert limiter.state_for("alchemy")["rate_limit_hits"] == 0

    @pytest.mark.asyncio
    async def test_acquire_honors_provider_backoff(self, recorded_sleeps):
        clock = FakeClock()
        limiter = ProviderRateLimiter(rps=0.0, max_concurrency=4, clock=clock)
        limiter.record_response("alchemy", 429, {"Retry-After": "0.05"})
        await limiter.acquire("alchemy")
        limiter.release("alchemy")
        # EXACT ask, not "at least 40 ms of wall clock". The account backoff is
        # armed at clock=1000.0 until 1000.05, so the pacing sleep is exactly
        # that window — asserted to the requested value, not raced.
        assert recorded_sleeps == [pytest.approx(0.05, abs=1e-9)]


class TestProviderGrouping:
    def test_record_response_groups_by_account_key(self):
        # Two distinct Alchemy URLs with the SAME key share one backoff window.
        eth = "https://eth-mainnet.g.alchemy.com/v2/key1"
        polygon = "https://polygon-mainnet.g.alchemy.com/v2/key1"
        record_provider_response(eth, 429, {"Retry-After": "25"})
        state = PROVIDER_LIMITER.state_for(account_key_for_endpoint(eth))
        assert state["in_backoff"] is True
        # A call on another Alchemy URL with the same key is also gated.
        assert PROVIDER_LIMITER.wait_seconds_for(account_key_for_endpoint(polygon)) > 20.0
        # A different provider is untouched.
        assert PROVIDER_LIMITER.allow("infura") is True


class TestPerKeyAccounts:
    """Two API keys on the same host are INDEPENDENT accounts."""

    _K1 = "a" * 24
    _K2 = "b" * 24
    URL_KEY1_ETH = f"https://eth-mainnet.g.alchemy.com/v2/{_K1}"
    URL_KEY2_ETH = f"https://eth-mainnet.g.alchemy.com/v2/{_K2}"
    URL_KEY1_POLYGON = f"https://polygon-mainnet.g.alchemy.com/v2/{_K1}"

    def test_account_key_is_provider_plus_key(self):
        k1 = account_key_for_endpoint(self.URL_KEY1_ETH)
        k2 = account_key_for_endpoint(self.URL_KEY2_ETH)
        assert k1 != k2
        # Account id is the registrable domain (generic, no provider list).
        assert k1.startswith("alchemy.com:")
        # Same key on another chain is the SAME account.
        assert account_key_for_endpoint(self.URL_KEY1_POLYGON) == k1
        # Key-less providers group by their registrable domain.
        assert account_key_for_endpoint("https://rpc.fantom.network") == "fantom.network"

    def test_two_keys_get_independent_backoff(self):
        record_provider_response(self.URL_KEY1_ETH, 429, {"Retry-After": "25"})
        assert PROVIDER_LIMITER.wait_seconds_for(account_key_for_endpoint(self.URL_KEY1_ETH)) > 20.0
        # Key 2 is a separate account — not gated by key 1's ban.
        assert PROVIDER_LIMITER.wait_seconds_for(account_key_for_endpoint(self.URL_KEY2_ETH)) == 0.0

    def test_two_keys_get_independent_rps_counters(self):
        limiter = ProviderRateLimiter(rps=10.0, max_concurrency=0)
        k1 = account_key_for_endpoint(self.URL_KEY1_ETH)
        k2 = account_key_for_endpoint(self.URL_KEY2_ETH)
        limiter.mark_sent(k1, now=1000.0)
        assert limiter.wait_seconds_for(k1, now=1000.05) > 0.0
        assert limiter.wait_seconds_for(k2, now=1000.05) == 0.0

    @pytest.mark.asyncio
    async def test_two_keys_get_independent_concurrency_slots(self):
        limiter = ProviderRateLimiter(rps=0.0, max_concurrency=1)
        k1 = account_key_for_endpoint(self.URL_KEY1_ETH)
        k2 = account_key_for_endpoint(self.URL_KEY2_ETH)
        await limiter.acquire_slot(k1)  # hold key 1's only slot
        await asyncio.wait_for(limiter.acquire_slot(k2), timeout=0.5)  # key 2 still free
        limiter.release_slot(k2)
        limiter.release_slot(k1)

    def test_key_id_is_hashed_not_raw_secret(self):
        secret = "supersecret" + "x" * 12  # long enough to be detected as a key
        kid = key_id_for_endpoint(f"https://eth-mainnet.g.alchemy.com/v2/{secret}")
        assert kid
        assert secret not in kid
        assert len(kid) == 16

    @pytest.mark.asyncio
    async def test_provider_slot_uses_global_limiter(self, recorded_sleeps, monkeypatch):
        # The module-level limiter is the object under test here, so it gets the
        # fake clock too — the point is that provider_slot() routes through it.
        clock = FakeClock()
        monkeypatch.setattr(PROVIDER_LIMITER, "_clock", clock)
        PROVIDER_LIMITER.record_response("helius", 429, {"Retry-After": "0.03"})
        async with provider_slot("helius"):
            pass
        # provider_slot() must pace on the account's 30 ms window: an exact
        # requested duration proves the global limiter is in the path, where a
        # wall-clock floor only proved the machine was slow enough.
        assert recorded_sleeps == [pytest.approx(0.03, abs=1e-9)]
