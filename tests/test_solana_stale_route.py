"""A narrow window far behind head must not use the signature walk."""

from lite_indexer.strategies.solana.models import SIG_WINDOW_MAX_SLOTS
from lite_indexer.strategies.solana.strategy.transfers import transfer_route


def test_wide_window_uses_blockwise() -> None:
    assert transfer_route(SIG_WINDOW_MAX_SLOTS + 1, 1_000_000, 1_000_000) == "blockwise"


def test_stale_narrow_window_uses_blockwise() -> None:
    # 9-slot window, 26.29M slots behind head: the measured failure.
    assert transfer_route(9, 480_190_249, 453_895_999) == "blockwise"


def test_fresh_narrow_window_uses_signature() -> None:
    assert transfer_route(9, 500, 495) == "signature"


def test_unknown_head_keeps_signature() -> None:
    assert transfer_route(9, None, 495) == "signature"
