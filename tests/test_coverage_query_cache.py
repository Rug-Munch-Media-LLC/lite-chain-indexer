"""Coverage tests for ``lite_indexer.query.cache`` positive/negative TTLs.

Hermetic — pure in-memory cache, no network. Complements the existing
``test_query_router.py`` cache tests by pinning the positive/negative
write-through contract: positives never expire, negatives expire on the
negative TTL, and eviction prefers the soonest-expiring entry.

TIME IS INJECTED, NOT SLEPT. Every TTL case here drives the cache's
monotonic ``clock`` seam, so an expiry is asserted at an exact instant
instead of racing the scheduler. The previous form
(``negative_ttl=0.01`` then ``assert get(...) == "not-found"``) asserted
that the interval between two statements was under 10 ms — true on an
idle host, false on a ``pytest-xdist -n 8`` worker, which is how it went
red in CI:

    FAILED tests/test_coverage_query_cache.py::test_negative_entry_expires_on_negative_ttl
    AssertionError: assert None == 'not-found'
    E  where None = get(('k',))
    E  where get = <QueryCache entries=0 hits=0 misses=1>.get

The cache was correct; the test asked the OS for a deadline it cannot
guarantee. A longer sleep would not fix that, it would only lower the
failure rate.
"""

from __future__ import annotations

from lite_indexer.query.cache import NEGATIVE_RESULT_TTL, QueryCache


class FakeClock:
    """Controllable monotonic clock — advance() moves time, nothing sleeps."""

    def __init__(self, start: float = 1000.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def test_positive_entry_never_expires() -> None:
    clock = FakeClock()
    cache = QueryCache(ttl=0.01, clock=clock)
    cache.set_positive(("k",), "v")
    clock.advance(1e6)
    assert cache.get(("k",)) == "v"


def test_negative_entry_expires_on_negative_ttl() -> None:
    """A negative entry is live inside its TTL and gone after it — exactly.

    Driven by the injected clock, so the boundary is deterministic: 1 s
    before expiry the entry is served, at expiry it is not.
    """
    clock = FakeClock()
    cache = QueryCache(ttl=3600, negative_ttl=10.0, clock=clock)
    cache.set_negative(("k",), "not-found")
    clock.advance(9.999)
    assert cache.get(("k",)) == "not-found"
    clock.advance(0.001)  # exactly at the TTL boundary -> expired
    assert cache.get(("k",)) is None


def test_negative_ttl_default_is_300_seconds() -> None:
    assert NEGATIVE_RESULT_TTL == 300.0


def test_plain_set_uses_configured_ttl() -> None:
    clock = FakeClock()
    cache = QueryCache(ttl=10.0, clock=clock)
    cache.set(("k",), "v")
    clock.advance(10.0)
    assert cache.get(("k",)) is None


def test_explicit_ttl_overrides_configured_ttl() -> None:
    clock = FakeClock()
    cache = QueryCache(ttl=10.0, clock=clock)
    cache.set(("k",), "v", ttl=3600)
    clock.advance(10.0)  # past the configured TTL, well inside the explicit one
    assert cache.get(("k",)) == "v"


def test_eviction_prefers_soonest_expiring_entry() -> None:
    clock = FakeClock()
    cache = QueryCache(ttl=3600, max_entries=2, clock=clock)
    cache.set_positive(("never",), "immutable")
    cache.set(("soon",), "expiring", ttl=10.0)
    cache.set(("new",), "fresh")
    # The expiring entry is evicted first; the never-expiring one survives.
    assert cache.get(("never",)) == "immutable"
    assert cache.get(("new",)) == "fresh"


def test_clear_drops_every_entry() -> None:
    cache = QueryCache()
    cache.set(("a",), 1)
    cache.set_positive(("b",), 2)
    cache.clear()
    assert len(cache) == 0


def test_stats_reports_entries() -> None:
    cache = QueryCache()
    cache.set(("a",), 1)
    stats = cache.stats()
    assert stats["entries"] == 1
    assert "hits" in stats and "misses" in stats


def test_expired_entry_is_removed_lazily_on_read() -> None:
    clock = FakeClock()
    cache = QueryCache(ttl=10.0, clock=clock)
    cache.set(("k",), "v")
    clock.advance(10.0)
    assert cache.get(("k",)) is None
    assert len(cache) == 0
