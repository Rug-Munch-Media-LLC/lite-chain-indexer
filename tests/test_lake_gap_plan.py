"""Tests for the lake gap planner — no network, no Parquet, pure intervals."""

from __future__ import annotations

import pytest

from lite_indexer.lake.gap_plan import LakePlan, plan_lake_gaps


def test_whole_window_already_lake_and_indexed_skips_every_block() -> None:
    plan = plan_lake_gaps(100, 199, lake_intervals=[(0, 10_000)], indexed_max=500)
    assert plan.rpc_ranges == ()
    assert plan.lake_ranges == ((100, 199),)
    assert plan.skipped_blocks == 100
    assert plan.fully_served is True


def test_partial_coverage_returns_only_the_missing_sub_range() -> None:
    plan = plan_lake_gaps(100, 199, lake_intervals=[(120, 160)], indexed_max=500)
    assert plan.rpc_ranges == ((100, 119), (161, 199))
    assert plan.lake_ranges == ((120, 160),)
    assert plan.rpc_blocks == 20 + 39
    assert plan.skipped_blocks == 41


def test_unknown_clickhouse_high_water_fails_closed() -> None:
    plan = plan_lake_gaps(100, 199, lake_intervals=[(0, 10_000)], indexed_max=None)
    assert plan.rpc_ranges == ((100, 199),)
    assert plan.lake_ranges == ()
    assert plan.skipped_blocks == 0


def test_lake_rows_past_indexed_max_are_not_skipped() -> None:
    # Lake covers everything, CH only holds to 150: blocks 151-199 must still
    # be fetched, otherwise the skip would silently lose 49 blocks.
    plan = plan_lake_gaps(100, 199, lake_intervals=[(0, 10_000)], indexed_max=150)
    assert plan.lake_ranges == ((100, 150),)
    assert plan.rpc_ranges == ((151, 199),)


def test_window_below_lake_and_ch_is_untouched() -> None:
    plan = plan_lake_gaps(500, 509, lake_intervals=[(100, 200)], indexed_max=150)
    assert plan.rpc_ranges == ((500, 509),)
    assert plan.skipped_blocks == 0


def test_adjacent_intervals_merge() -> None:
    plan = plan_lake_gaps(0, 99, lake_intervals=[(0, 49), (50, 99)], indexed_max=99)
    assert plan.lake_ranges == ((0, 99),)
    assert plan.fully_served is True


def test_inverted_range_is_rejected() -> None:
    with pytest.raises(ValueError, match="inverted"):
        plan_lake_gaps(200, 100)


def test_single_block_window() -> None:
    plan = plan_lake_gaps(7, 7, lake_intervals=[(7, 7)], indexed_max=7)
    assert plan.fully_served is True
    assert plan.pending_blocks == 1


def test_plan_is_frozen() -> None:
    plan = LakePlan(rpc_ranges=(), lake_ranges=(), pending_blocks=0, rpc_blocks=0)
    with pytest.raises(AttributeError):
        plan.__setattr__("rpc_blocks", 1)
