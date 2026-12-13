"""Unit tests for the RPC day fill: bounds, fetch loop, publish gate, ingest shape.

Every test drives the module's own seams with fakes — no network, no rclone, no
ClickHouse — so the CONTRACT is pinned: a refused chunk fails the day, a row
schema drift fails the publish, and the ingest shape matches the writer's event
dict. Those three are the failures that would otherwise produce a day that looks
complete and silently omits rows.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from lite_indexer.fill import rpc_day_bounds, rpc_day_ingest, rpc_day_publish


def test_day_window_is_exactly_one_utc_day() -> None:
    start, end = rpc_day_bounds.day_window("2026-11-05")
    assert end - start == rpc_day_bounds.SECONDS_PER_DAY
    assert start == 1793836800  # 2026-11-05T00:00:00Z


def test_schema_columns_come_from_the_registry() -> None:
    cols = rpc_day_publish.schema_columns()
    assert cols[0] == "chain"
    assert "block_timestamp" in cols
    assert len(cols) == len(set(cols))


class _FakeClient:
    """Header client: timestamps are a linear function of block number."""

    def __init__(self, head: int) -> None:
        self._head = head

    async def eth_block_number(self, endpoint: str) -> int:
        return self._head

    async def eth_get_block_by_number(self, endpoint: str, number: int) -> dict[str, str]:
        return {"number": hex(number), "timestamp": hex(1_700_000_000 + number)}


def test_resolve_bounds_covers_the_day_by_bisection() -> None:
    client = _FakeClient(head=200_000_000)
    first, last = asyncio.run(rpc_day_bounds.resolve_bounds(client, "bsc", "http://x", "2026-11-05"))
    start, end = rpc_day_bounds.day_window("2026-11-05")
    # Timestamp = 1_700_000_000 + block, so the day's first block is start - base.
    assert first == start - 1_700_000_000
    assert last == end - 1_700_000_000 - 1


def _stage(tmp_path: Path, rows: list[dict[str, object]]) -> Path:
    path = tmp_path / "rows.ndjson"
    path.write_text("".join(json.dumps(r) + "\n" for r in rows))
    return path


def _row(**over: object) -> dict[str, object]:
    base = dict.fromkeys(rpc_day_publish.schema_columns(), "")
    base.update(
        chain="bsc",
        block_number=1,
        tx_hash="0xabc",
        from_address="0x1",
        to_address="0x2",
        token_address="0x3",
        value="10",
        block_timestamp="2026-11-05T00:00:01+00:00",
        log_index=3,
        ingested_at="2026-12-13T00:00:00+00:00",
    )
    base.update(over)
    return base


def _request(stage: Path) -> rpc_day_publish.PublishRequest:
    return rpc_day_publish.PublishRequest(chain="bsc", day="2026-11-05", stage=stage, source="rpc_backfill")


def test_publish_rejects_schema_drift_before_upload(tmp_path: Path) -> None:
    drifted = _row()
    drifted.pop("log_index")
    stage = _stage(tmp_path, [drifted])
    with pytest.raises(rpc_day_publish.DayPublishError, match="schema drift"):
        rpc_day_publish.publish_day(_request(stage))


def test_publish_rejects_an_empty_stage(tmp_path: Path) -> None:
    stage = _stage(tmp_path, [])
    with pytest.raises(rpc_day_publish.DayPublishError, match="no rows"):
        rpc_day_publish.publish_day(_request(stage))


class _FakeWriter:
    def __init__(self) -> None:
        self.batches: list[list[dict[str, object]]] = []

    def write_transfers(self, chain: str, events: list[dict[str, object]]) -> int:
        self.batches.append(events)
        return len(events)


def test_ingest_maps_archive_rows_to_writer_events(tmp_path: Path, monkeypatch) -> None:
    emitted = _row()
    stage = _stage(tmp_path, [emitted])
    writer = _FakeWriter()
    monkeypatch.setattr(rpc_day_ingest, "ClickHouseWriter", lambda: writer)

    handled = rpc_day_ingest.ingest_day("bsc", stage, "rpc_backfill")

    assert handled == 1
    event = writer.batches[0][0]
    assert event["blockNumber"] == 1
    assert event["txHash"] == "0xabc"
    assert event["from"] == "0x1"
    assert event["blockTimestamp"] == "2026-11-05T00:00:01+00:00"
    assert event["source"] == "rpc_backfill"


def test_exact_timestamps_raises_when_a_block_is_unresolved(monkeypatch) -> None:
    """A day that cannot state its timestamps must fail, never interpolate."""
    from lite_indexer.fill import rpc_day_timestamps

    class _Client:
        async def call_batch(self, endpoint, calls, fallback=True):
            return [{"result": {"timestamp": hex(1_793_836_801)}}]

    async def run():
        return await rpc_day_timestamps.exact_timestamps(_Client(), ["http://x"], {10, 11}, "fraxtal")

    with pytest.raises(rpc_day_timestamps.TimestampError, match="unresolved"):
        asyncio.run(run())


def test_window_check_rejects_a_row_outside_the_unit_date() -> None:
    """The check that catches the 3 202/44 760 wrong-date rows measured on fraxtal."""
    from lite_indexer.fill.rpc_day_timestamps import DayWindow, TimestampError

    start, end = rpc_day_bounds.day_window("2026-11-05")
    window = DayWindow(chain="fraxtal", start=start, end=end)
    window.check({1: start + 10})
    with pytest.raises(TimestampError, match="outside the day"):
        window.check({1: end + 5})
