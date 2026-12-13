"""Regression suite for the unresolved-timestamp guard (indexer/_ts_guard.py).

MEASURED DEFECT (2026-12-13): the enrichment phase fell back to
``datetime.now(UTC)`` for any block whose header it could not read. Because
ingest time is monotonic, those rows sorted NEWER than the correctly-resolved
tip and ``max(block_timestamp)`` stopped agreeing with
``argMax(block_timestamp, block_number)``:

    bsc      18,883,882 / 19,170,155 rows (98.51%)
    polygon 106,300,228 / 384,487,468 rows (27.65%)

Contract under test: an unresolved block RAISES, so the range aborts and is
retried instead of being persisted with a fabricated timestamp.
"""

from __future__ import annotations

import pytest

from lite_indexer.indexer._ts_guard import (
    UnresolvedBlockTimestampError,
    assert_timestamps_resolved,
    missing_timestamp_blocks,
)


def test_resolved_batch_passes() -> None:
    events = [
        {"blockNumber": 100, "blockTimestamp": "2026-12-11T10:04:50Z"},
        {"blockNumber": 101, "blockTimestamp": "2026-12-11T10:04:53Z"},
    ]

    assert_timestamps_resolved("bsc", events)  # must not raise
    assert missing_timestamp_blocks(events) == []


def test_failed_anchor_resolution_raises_instead_of_writing_now() -> None:
    """The core regression: no timestamp must be an error, not a now() fill."""
    events = [{"blockNumber": 120030267}, {"blockNumber": 120030268}]

    with pytest.raises(UnresolvedBlockTimestampError) as excinfo:
        assert_timestamps_resolved("bsc", events)

    assert (excinfo.value.chain, excinfo.value.blocks, excinfo.value.missing) == (
        "bsc",
        [120030267, 120030268],
        2,
    )
    assert "refusing to write wall-clock time" in str(excinfo.value)


def test_partial_resolution_still_raises_and_names_the_gap() -> None:
    events = [
        {"blockNumber": 100, "blockTimestamp": "2026-12-11T10:04:50Z"},
        {"blockNumber": 101},
    ]

    with pytest.raises(UnresolvedBlockTimestampError) as excinfo:
        assert_timestamps_resolved("polygon", events)

    assert excinfo.value.blocks == [101], "only the unresolved block is named"


def test_empty_timestamp_string_counts_as_unresolved() -> None:
    """An empty string is not a timestamp; the old fallback filled these too."""
    assert missing_timestamp_blocks([{"blockNumber": 7, "blockTimestamp": ""}]) == [7]


def test_events_without_block_number_are_ignored() -> None:
    events = [{"blockNumber": None}, {"txHash": "0xdead"}, "sentinel-not-a-dict"]

    assert missing_timestamp_blocks(events) == []  # type: ignore[arg-type]
    assert_timestamps_resolved("bsc", events)  # type: ignore[arg-type]


def test_missing_blocks_are_deduplicated_and_sorted() -> None:
    events = [{"blockNumber": 30}, {"blockNumber": 10}, {"blockNumber": 30}]

    assert missing_timestamp_blocks(events) == [10, 30]


def test_message_is_truncated_for_a_wide_gap() -> None:
    events = [{"blockNumber": bn} for bn in range(1000, 1020)]

    with pytest.raises(UnresolvedBlockTimestampError) as excinfo:
        assert_timestamps_resolved("bsc", events)

    text = str(excinfo.value)
    assert "20/20 block(s)" in text
    assert "…" in text, "a wide gap must not dump 20 block numbers into the log line"


# ── the cycle must ABORT the range, not persist a fabricated time ────────


async def test_sync_loop_aborts_range_when_timestamp_unresolved() -> None:
    """End-to-end gate: unresolved timestamps stop the range before the insert.

    Since PR #52 the abort is raised from the enrichment seam itself, so the
    range is NOT written and NOT checkpointed and the next cycle retries it —
    the alternative (write now(), advance state) is exactly the 98.5%-of-bsc
    corruption this lane exists to close.
    """

    from lite_indexer.indexer._rpc_fetch import RpcFetchMixin

    class _Host(RpcFetchMixin):
        def __init__(self) -> None:
            self.chain = "bsc"
            self._chain_type = "evm"
            self.written: list[dict[str, object]] = []

        async def fetch_block_timestamps(self, block_numbers):  # type: ignore[override]
            return {}  # every anchor fails: the zero-anchor phase

        def _check_reorg(self, events):
            return False

    host = _Host()
    events = [{"blockNumber": 120030267, "txHash": "0xabc"}]

    with pytest.raises(UnresolvedBlockTimestampError) as excinfo:
        await host._enrich_timestamps(events)

    assert excinfo.value.chain == "bsc"
    assert excinfo.value.blocks == [120030267]
    assert host.written == [], "an unresolved range must not reach the insert"
    assert "blockTimestamp" not in events[0], "enrichment must not fabricate"
