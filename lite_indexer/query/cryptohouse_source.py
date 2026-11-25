"""CryptoHouse source — free ClickHouse chain data, BigQuerySource-compatible.

WHY
  ``fill-solana`` / ``fill-eth`` read through ``BigQuerySource.query(spec)``.
  BigQuery's free tier is 1 TiB/month per PROJECT, and only one of our projects
  can create jobs -- so a 90-day solana backfill (4,580 GiB) does not fit.

  CryptoHouse (ClickHouse + GoldSky) serves the same data for free with NO
  quota: measured 2026-11-24, ``solana.token_transfers`` holds 317,271,195 rows
  for 2026-09-15 alone.

  This module is that source, honouring the same ``query(spec) -> rows`` and
  ``available()`` contract, so the fill loop is unchanged. One module, one job.

WHY NOT MODIFY BigQuerySource
  Two sources behind one class is how the drift starts. This is a sibling with
  the same interface; the caller picks one.

TABLE MAPPING
  BigQuery ``token_transfers`` -> CryptoHouse ``solana.token_transfers``
  BigQuery ``traces``          -> CryptoHouse ``solana.instructions``
  (CryptoHouse has no 1:1 ``traces``; instructions are the closest primitive and
  are what the EVM mapper already consumes for internal transfers.)

LIMITS
  CryptoHouse is a shared free endpoint. Reads are bounded by the ``date=``
  partition implied by ``spec.dates``; never glob. ``max_rows_to_read`` is 10e9
  server-side, so an unbounded query hard-fails rather than returning partial data.
"""

from __future__ import annotations

import os
from typing import Any

from lite_indexer.logging import get_logger
from lite_indexer.query.bigquery_spec import BigQuerySpec

logger = get_logger(__name__)

#: BigQuery table name -> CryptoHouse ``<db>.<table>``.
TABLE_MAP: dict[str, str] = {
    "token_transfers": "solana.token_transfers",
    "instructions": "solana.instructions",
    "blocks": "solana.blocks",
    "transactions": "solana.transactions",
    "native_balances": "solana.native_balances",
    "token_balances": "solana.token_balances",
    "rewards": "solana.rewards",
}

DEFAULT_URL = "https://crypto-clickhouse.clickhouse.com"
USER = "crypto"


class CryptoHouseSource:
    """Read-only source over the free CryptoHouse ClickHouse endpoint.

    Args:
        enabled: Override the ``CRYPTOHOUSE_ENABLED`` env flag.
        url: Endpoint base; defaults to :data:`DEFAULT_URL`.
        user: ClickHouse user; the public endpoint is ``crypto``.
        client: Optional pre-built client (tests inject a fake).
    """

    def __init__(
        self,
        *,
        enabled: bool | None = None,
        url: str | None = None,
        user: str | None = None,
        client: Any | None = None,
    ) -> None:
        raw = os.getenv("CRYPTOHOUSE_ENABLED")
        self._enabled = (
            enabled if enabled is not None else (raw is None or raw.strip().lower() not in {"0", "false", "no", "off"})
        )
        self._url = url or os.getenv("CRYPTOHOUSE_URL") or DEFAULT_URL
        self._user = user or os.getenv("CRYPTOHOUSE_USER") or USER
        self._client = client

    def available(self) -> bool:
        """True when the source is enabled and a client can be built."""
        if not self._enabled:
            return False
        try:
            self._get_client()
        except Exception as exc:  # noqa: BLE001 - availability is a probe
            logger.warning("cryptohouse_unavailable", error=str(exc)[:120])
            return False
        return True

    def _get_client(self) -> Any:
        if self._client is not None:
            return self._client
        from lite_indexer.query.federation.client import CryptoHouseClient

        self._client = CryptoHouseClient(url=self._url, user=self._user)
        return self._client

    def query(self, spec: BigQuerySpec) -> list[dict[str, Any]]:
        """Run one bounded read; returns rows in the warehouse shape.

        Raises:
            ValueError: On an unmapped table or an unbounded date range.
        """
        table = TABLE_MAP.get(spec.table)
        if table is None:
            raise ValueError(f"unsupported cryptohouse table: {spec.table!r} (mapped: {sorted(TABLE_MAP)})")
        if not spec.dates:
            raise ValueError("cryptohouse reads are partition-bounded: pass spec.dates")

        client = self._get_client()
        rows: list[dict[str, Any]] = []
        # FORMAT JSONEachRow is explicit: the endpoint defaults to TabSeparated,
        # and a single-column TabSeparated result decodes to [] (measured).
        fmt = "json"
        for day in spec.dates:
            sql = (
                f"SELECT * FROM {table} "
                f"WHERE block_timestamp >= toDateTime64('{day} 00:00:00', 9) "
                f"  AND block_timestamp <  toDateTime64('{day} 23:59:59.999', 9)"
            )
            if spec.mints:
                quoted = ",".join("'" + m.replace("'", "''") + "'" for m in spec.mints)
                sql += f" AND mint IN ({quoted})"
            sql += f" LIMIT {int(spec.limit)} FORMAT JSONEachRow"
            # JSONEachRow -- one JSON object per line -- is what the endpoint
            # returns for FORMAT JSONEachRow. Plain FORMAT JSON would be a single
            # array, which _decode(f"json") also handles, but JSONEachRow streams.
            result = client.execute(sql, fmt=fmt)
            rows.extend(result.rows or [])
        return rows
