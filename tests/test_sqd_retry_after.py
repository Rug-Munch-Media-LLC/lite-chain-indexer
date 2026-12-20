"""Contract test: a 529/429 Retry-After header is honored as the wait floor."""

from __future__ import annotations

import lite_indexer.query.sqd_source as sqd_source_mod
from lite_indexer.query.sqd_source import SQDSource


def test_retry_after_header_is_honored() -> None:
    sleeps: list[float] = []
    original_sleep = sqd_source_mod.time.sleep
    sqd_source_mod.time.sleep = lambda s: sleeps.append(s)
    try:
        calls = {"n": 0}

        def fake(method, url, payload, timeout):
            calls["n"] += 1
            if calls["n"] == 1:
                src._last_retry_after = 7.0
                return 529, '{"error":{"type":"rate_limit_error","code":"overloaded"}}'
            src._last_retry_after = None
            return 200, '{"number": 42}'

        src = SQDSource(min_interval=0, retry_backoffs=(1.0, 1.0), transport=fake)
        assert src.head("polygon-mainnet") == 42
        assert calls["n"] == 2
        assert sleeps == [7.0]
    finally:
        sqd_source_mod.time.sleep = original_sleep
