"""Solana transfers source — CryptoHouse (free) with a BtcSource-compatible shape.

WHY
  ``btc_backfill`` is the template: a reader with ``available() / validate_dates()
  / count_query() / iter_rows()`` plus a thin ``*_backfill`` CLI that hands a
  LAZY iterator to the verified writer.

  Solana has the same need and the same shape. CryptoHouse serves
  ``solana.token_transfers`` free with no quota (measured 317,271,195 rows for
  2026-09-15 alone), and its columns map cleanly onto our ``solana_transfers``.

WHY NOT solana_spl_balance_changes
  CryptoHouse has NO balance-delta table. Its ``token_transfers`` is
  transfer-shaped (source -> destination, value); ``solana_spl_balance_changes``
  is balance-shaped (pre_amount, post_amount, delta). Mapping one onto the other
  would FABRICATE deltas the source never recorded. That table can only come from
  the live indexer or BigQuery. This module fills ``solana_transfers`` only, and
  says so.

MAPPED COLUMNS (token_transfers -> solana_transfers)
    block_slot      -> slot
    block_timestamp -> block_timestamp
    tx_signature    -> signature
    source          -> from_address
    destination     -> to_address
    value           -> amount
    mint            -> mint
    decimals        -> decimals
    transfer_type   -> transfer_type
    chain           -> 'solana' (constant)

DELIBERATE LOSS (declared, not hidden)
    instruction_path, program_id -- absent from the source. Left empty.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from typing import Any

from lite_indexer.logging import get_logger
from lite_indexer.query.cryptohouse_source import CryptoHouseSource

logger = get_logger(__name__)

#: Logical table -> CryptoHouse table.
TABLE_MAP: dict[str, str] = {
    "solana_transfers": "token_transfers",
    "solana_blocks": "blocks",
    "solana_transactions": "transactions",
}

#: Column mapping applied to every row before it reaches the writer.
_COLUMN_MAP: dict[str, str] = {
    "block_slot": "slot",
    "tx_signature": "signature",
    "source": "from_address",
    "destination": "to_address",
    "value": "amount",
}

DEFAULT_REMOTE = "b2-chainlake:rmi-chain-lake-90d/parquet"


class SolanaTransfersSource:
    """Reader over CryptoHouse solana tables, BtcSource-shaped.

    Args:
        source: Optional inner source (tests inject a fake).
        batch_size: Rows per ``iter_rows`` yield.
    """

    def __init__(self, *, source: Any | None = None, batch_size: int = 50_000) -> None:
        self._src = source if source is not None else CryptoHouseSource()
        self._batch_size = batch_size

    def available(self) -> bool:
        """True when the inner source can serve reads."""
        return bool(self._src.available())

    def connection(self) -> Any:
        """ClickHouse connection, for the shared ``count_rows`` helper.

        ``btc_backfill.count_rows`` calls ``src.connection().execute(sql,
        params).fetchone()``. CryptoHouseClient.execute() takes only ``sql``, so
        this returns a thin adapter with the 2-arg shape rather than leaking the
        difference into the shared helper.
        """
        client = self._src._get_client()

        class _Adapter:
            def execute(self, sql: str, params: Any = None) -> Any:  # noqa: N805
                result = client.execute(sql, fmt="json")
                rows = result.rows or []

                class _Cur:
                    def fetchone(self) -> Any:  # noqa: N805
                        # btc_backfill.count_rows does `row[0]`, so this must be
                        # a SEQUENCE, never a bare scalar.
                        if not rows:
                            return None
                        first = rows[0]
                        if isinstance(first, dict):
                            return (list(first.values())[0],)
                        return (first,)

                return _Cur()

        return _Adapter()

    @staticmethod
    def validate_dates(dates: Sequence[str] | None) -> list[str] | None:
        """Pass through validated ``YYYY-MM-DD`` dates; ``None`` when unset."""
        if not dates:
            return None
        import datetime as _dt

        out: list[str] = []
        for d in dates:
            _dt.date.fromisoformat(d)  # raises on a malformed date
            out.append(d)
        return out

    def count_query(self, table: str, date: str) -> tuple[str, list[object]]:
        """SQL + params that count one day partition.

            The date is inlined (validated ISO) rather than bound: the shared
            ``count_rows`` helper calls ``connection().execute(sql, params)`` and the
            CryptoHouse client sends the SQL body verbatim, so a ``%(name)s``
        placeholder would reach the server unsubstituted.
        """
        if table not in TABLE_MAP:
            raise ValueError(f"unsupported solana unit table: {table!r}")
        import datetime as _dt

        _dt.date.fromisoformat(date)  # raises on a malformed date
        return (
            "SELECT count() AS n FROM solana."
            + TABLE_MAP[table]
            + " WHERE block_timestamp >= toDateTime64('"
            + date
            + " 00:00:00', 9)"
            + " AND block_timestamp <  toDateTime64('"
            + date
            + " 23:59:59.999', 9)",
            [],
        )

    def _map(self, row: dict[str, Any]) -> dict[str, Any]:
        """Rename source columns onto our warehouse shape."""
        out: dict[str, Any] = {}
        for k, v in row.items():
            out[_COLUMN_MAP.get(k, k)] = v
        out.setdefault("chain", "solana")
        out.setdefault("instruction_path", [])
        out.setdefault("program_id", "")
        return out

    def iter_rows(self, table: str, date: str, *, batch_size: int | None = None) -> Iterator[dict[str, Any]]:
        """Yield mapped rows for one day, lazily.

        The writer consumes this once; a list would put a whole day in memory.
        """
        if table not in TABLE_MAP:
            raise ValueError(f"unsupported solana unit table: {table!r}")
        # Page through the partition; the inner source is partition-bounded.
        limit = batch_size or self._batch_size
        offset = 0
        while True:
            sql = (
                "SELECT * FROM solana."
                + TABLE_MAP[table]
                + " WHERE block_timestamp >= toDateTime64('"
                + date
                + " 00:00:00', 9)"
                + " AND block_timestamp <  toDateTime64('"
                + date
                + " 23:59:59.999', 9)"
                + " ORDER BY block_slot, tx_signature LIMIT "
                + str(limit)
                + " OFFSET "
                + str(offset)
            )
            client = self._src._get_client()
            result = client.execute(sql, fmt="json")
            rows = result.rows or []
            if not rows:
                return
            for r in rows:
                yield self._map(r)
            if len(rows) < limit:
                return
            offset += limit
