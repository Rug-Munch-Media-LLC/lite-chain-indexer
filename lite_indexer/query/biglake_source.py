"""BigLakeSource — on-demand Ethereum history from the AWS Open Data lake.

The fourth tier of the "no-full-indexing-needed" architecture: reads the
free, daily-refreshed ``aws-public-blockchain`` Parquet archive in place
(anonymous S3, no credentials required) via DuckDB. Complements
ClickHouse (hot) and the B2 cold store for ranges that were never indexed
locally — including traces, which are expensive to self-index.

Coverage (v1): ``ethereum`` only.

* ``token_transfers`` → ``evm_transfers`` row shape
* ``traces``          → ``internal_transfers`` row shape

``btc/`` is mapped separately by :mod:`lite_indexer.query.btc_source`
(UTXO shape — see :mod:`lite_indexer.query.btc_rowmap` for the lossy parts).

Scope: reads are bounded by ``date=`` partitions. Pass explicit
``dates`` (``["2026-09-12", ...]``) for exact days, or rely on
``BIGLAKE_SCOPE`` (defaults to the current month, e.g. ``2026-09-*``).
Never glob ``date=*`` — full-history listing is slow.

CLI:

    python -m lite_indexer.query.biglake_source transfers 0xADDR --dates 2026-09-10 2026-09-12
    python -m lite_indexer.query.biglake_source transfers 0xADDR --traces
    python -m lite_indexer.query.biglake_source backfill --table token_transfers --dates 2026-09-12 [--to-b2]

Env:
    BIGLAKE_ENABLED   set to 0/false to disable entirely (default enabled)
    BIGLAKE_SCOPE     month glob for default reads (default: current month)
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from typing import Any

from lite_indexer.logging import get_logger
from lite_indexer.query.biglake_read import build_lake_query, lake_filters, probe_truncated
from lite_indexer.query.lake_limits import reject_oversize_limit
from lite_indexer.query.lake_row_utils import _norm_addr, _num_str  # re-exported for tests

logger = get_logger(__name__)

_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _env_flag(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() not in {"0", "false", "no", "off"}


class BigLakeSource:
    """DuckDB-backed reader over the AWS public blockchain dataset.

    Args:
        enabled: Override ``BIGLAKE_ENABLED`` (default enabled).
        scope: Month glob for reads without explicit ``dates``
            (``"2026-09-*"``); defaults to ``BIGLAKE_SCOPE`` or the
            current month.
        connect: Optional zero-arg callable returning a DuckDB-like
            connection (used by tests to avoid the network).
    """

    S3_BASE = "s3://aws-public-blockchain/v1.0/eth"
    TABLE_MAP: dict[str, str] = {
        "evm_transfers": "token_transfers",
        "internal_transfers": "traces",
        # Factory launches (PoolCreated / TokenCreated / initialize) live in logs;
        # a token created BY a factory has no CREATE trace of its own, so the log
        # is the only place the launch (and its tx sender) can be recovered.
        "evm_logs": "logs",
    }

    def __init__(
        self,
        *,
        enabled: bool | None = None,
        scope: str | None = None,
        connect: Callable[[], Any] | None = None,
        router: Any | None = None,
    ) -> None:
        self._enabled = _env_flag("BIGLAKE_ENABLED", True) if enabled is None else enabled
        self._scope = scope or os.getenv("BIGLAKE_SCOPE") or f"{datetime.now(UTC):%Y-%m}-*"
        self._connect_impl = connect
        self._con: Any | None = None
        self._duckdb_missing = False
        self._router_impl = router
        self._router_obj: Any | None = None

    def _router(self) -> Any:
        """Injected router (tests) or a lazily-built default LakeProviderRouter."""
        if self._router_impl is not None:
            return self._router_impl
        if self._router_obj is None:
            from lite_indexer.lakes.router import LakeProviderRouter

            self._router_obj = LakeProviderRouter()
        return self._router_obj

    # ── Availability ─────────────────────────────────────────────────

    def available(self) -> bool:
        """True when the tier can serve queries (enabled + DuckDB importable)."""
        if not self._enabled or self._duckdb_missing:
            return False
        if self._connect_impl is not None:
            return True
        try:
            import duckdb  # noqa: F401  # pylint: disable=import-outside-toplevel,unused-import
        except ImportError:
            self._duckdb_missing = True
            logger.warning("biglake_disabled", reason="duckdb_missing")
            return False
        return True

    def connection(self) -> Any:
        """Public accessor for the DuckDB connection (CLI/backfill use)."""
        return self._connection()

    def _connection(self) -> Any:
        if self._con is None:
            if self._connect_impl is not None:
                self._con = self._connect_impl()
            else:
                import duckdb  # pylint: disable=import-outside-toplevel

                con = duckdb.connect()
                con.execute("INSTALL httpfs; LOAD httpfs;")
                con.execute("SET enable_progress_bar = false;")
                con.execute("SET s3_region = 'us-east-2';")
                con.execute(
                    "CREATE OR REPLACE SECRET s3_anon "
                    "(TYPE S3, PROVIDER config, REGION 'us-east-2', KEY_ID '', SECRET '')"
                )
                self._con = con
        return self._con

    # ── Querying ─────────────────────────────────────────────────────

    @staticmethod
    def _validate_dates(dates: Sequence[str] | None) -> list[str] | None:
        if not dates:
            return None
        for d in dates:
            if not _DATE_RE.match(str(d)):
                raise ValueError(f"invalid date for biglake query: {d!r} (expected YYYY-MM-DD)")
        return [str(d) for d in dates]

    def _paths(self, biglake_table: str, dates: Sequence[str] | None) -> list[str]:
        if dates:
            return [f"{self.S3_BASE}/{biglake_table}/date={d}/*.parquet" for d in dates]
        return [f"{self.S3_BASE}/{biglake_table}/date={self._scope}/*.parquet"]

    def query(
        self,
        table: str,
        chain: str = "ethereum",
        *,
        from_block: int | None = None,
        to_block: int | None = None,
        address: str | None = None,
        dates: Sequence[str] | None = None,
        limit: int = 100,
    ) -> tuple[list[dict[str, Any]], bool]:
        """Read rows from the lake in the warehouse row shape.

        Args:
            table: Logical table name (``evm_transfers`` or
                ``internal_transfers``).
            chain: Only ``ethereum`` is supported (v1).
            from_block/to_block: Inclusive ``block_number`` bounds.
            address: Match ``from_address OR to_address`` (case-insensitive).
            dates: Exact ``YYYY-MM-DD`` partitions; defaults to the scope month.
            limit: Row cap (1..1000).

        Returns:
            ``(rows, truncated)`` normalized to the warehouse column shape.
            ``truncated`` is True when the read hit the page ceiling and
            older rows definitely exist. Empty rows when the tier is
            disabled, the chain/table is unsupported, or the read fails.

        Raises:
            ValueError: When ``limit`` exceeds :data:`LAKE_MAX_ROWS`.
        """
        if chain != "ethereum" or table not in self.TABLE_MAP:
            return [], False
        if not self.available():
            return [], False
        page = reject_oversize_limit(limit)
        dates = self._validate_dates(dates)
        biglake_table = self.TABLE_MAP[table]
        sql, params = build_lake_query(
            self._paths(biglake_table, dates),
            from_block=from_block,
            to_block=to_block,
            address=address,
            limit=page,
        )

        from lite_indexer.query.biglake_rotation import read_with_rotation

        filters = lake_filters(
            address=address,
            from_block=from_block,
            to_block=to_block,
            dates=dates,
            limit=page,
        )
        rows = read_with_rotation(self, (sql, params), table, biglake_table, filters)
        return probe_truncated(rows, page, table)

    def _read_raw(self, sql: str, params: list[Any]) -> tuple[list[str], list[tuple[Any, ...]]]:
        """Execute the lake SQL and return (columns, raw rows)."""
        con = self._connection()
        cur = con.execute(sql, params)
        cols = [d[0] for d in cur.description]
        return cols, cur.fetchall()

    # ── Row mapping ──────────────────────────────────────────────────

    def _map_row(self, table: str, raw: dict[str, Any]) -> dict[str, Any]:
        now = datetime.now(UTC)
        if table == "evm_transfers":
            return {
                "chain": "ethereum",
                "block_number": int(raw.get("block_number") or 0),
                "tx_hash": raw.get("transaction_hash") or "",
                "from_address": _norm_addr(raw.get("from_address")),
                "to_address": _norm_addr(raw.get("to_address")),
                "token_address": _norm_addr(raw.get("token_address")),
                "value": _num_str(raw.get("value")),
                "block_timestamp": raw.get("block_timestamp"),
                "log_index": int(raw.get("log_index") or 0),
                "ingested_at": now,
            }
        trace_address = raw.get("trace_address")
        if isinstance(trace_address, (list, tuple)):
            trace_str = ".".join(str(x) for x in trace_address)
        else:
            trace_str = "" if trace_address is None else str(trace_address)
        input_data = raw.get("input") or ""
        error = raw.get("error")
        return {
            "chain": "ethereum",
            "block_number": int(raw.get("block_number") or 0),
            "block_timestamp": raw.get("block_timestamp"),
            "tx_hash": raw.get("transaction_hash") or "",
            "trace_address": trace_str,
            "from_address": _norm_addr(raw.get("from_address")),
            "to_address": _norm_addr(raw.get("to_address")),
            "value_wei": _num_str(raw.get("value")),
            "call_type": raw.get("call_type") or "",
            "gas_used": int(raw.get("gas_used") or 0),
            "error": "" if not error else str(error)[:200],
            "input_method_id": input_data[:10] if isinstance(input_data, str) and input_data.startswith("0x") else "",
            "ingested_at": now,
        }


# ── CLI ──────────────────────────────────────────────────────────────


def _cmd_transfers(args: argparse.Namespace) -> int:
    src = BigLakeSource()
    if not src.available():
        print("biglake unavailable (duckdb missing or BIGLAKE_ENABLED=0)", file=sys.stderr)  # noqa: T201
        return 1
    out: dict[str, Any] = {}
    truncated: dict[str, bool] = {}
    for logical in ("evm_transfers", "internal_transfers"):
        if logical == "internal_transfers" and not args.traces:
            continue
        rows, cut = src.query(logical, address=args.address, dates=args.dates, limit=args.limit)
        out[logical] = rows
        truncated[logical] = cut
    print(json.dumps({"rows": out, "truncated": truncated}, default=str, indent=2))  # noqa: T201
    return 0


def _stage_partition(src: Any, table: str, day: str) -> tuple[str, str]:
    """(sql, local_path) for one date partition — module level, so the gate can
    measure it and the lake use case gets a plain callable port."""
    outdir = f"/tmp/biglake/eth/{table}/date={day}"
    os.makedirs(outdir, exist_ok=True)
    outfile = f"{outdir}/data.parquet"
    sql = (
        f"COPY (SELECT * FROM read_parquet('{src.S3_BASE}/{table}/"  # nosemgrep: constants + validated dates
        f"date={day}/*.parquet', hive_partitioning=true, union_by_name=true)) "
        f"TO '{outfile}' (FORMAT PARQUET)"
    )
    return sql, outfile


def _publish_partition(to_b2: bool, local: str, uri: str, keep_local: bool) -> int:
    """Upload+verify+torch when mirroring; size-only when running local."""
    from lite_indexer.lake.probe import remote_bytes
    from lite_indexer.lake.publish import PublishPorts
    from lite_indexer.lake.publish import publish as publish_partition

    if not to_b2:
        return os.path.getsize(local)
    return publish_partition(local, uri, keep_local=keep_local, ports=PublishPorts(remote_bytes=remote_bytes))


def _lake_ports(src: Any, table: str, min_free_gb: float, *, to_b2: bool) -> Any:
    """Bind the lake use case to the AWS eth adapter (DuckDB over public S3).

    The adapter owns the source shape; the lake owns skip/space/export/publish and
    the verified local torch. Nothing here re-implements either policy.
    """
    from functools import partial

    from lite_indexer.lake.backfill import BackfillPorts
    from lite_indexer.lake.export import export_partition
    from lite_indexer.lake.probe import remote_bytes
    from lite_indexer.lake.space import ensure_free_space

    con = src.connection()
    con.execute("SET memory_limit='3GB'")
    con.execute("SET threads=2")
    con.execute("SET preserve_insertion_order=false")
    con.execute("SET temp_directory='/tmp/duckdb_spill'")

    return BackfillPorts(
        stage=partial(_stage_partition, src, table),
        export=lambda sql, path: export_partition(con, sql, path),
        publish=partial(_publish_partition, to_b2),
        remote_bytes=remote_bytes,
        ensure_space=partial(ensure_free_space, "/tmp", min_free_gb),
    )


def _cmd_backfill(args: argparse.Namespace) -> int:
    """Export full date partitions to the 90-day lake; B2 is the archive.

    Target prefix: ``rugmunch-b2:rmi-chain-data/biglake/eth/<table>/date=<d>/data.parquet``.
    Skip-existing, free-space guard, verified upload and the local torch all live
    in ``lite_indexer.lake`` (one use case, one test suite).
    """
    from lite_indexer.lake.backfill import BackfillSpec, backfill_dates

    src = BigLakeSource()
    if not src.available():
        print("biglake unavailable", file=sys.stderr)  # noqa: T201
        return 1
    tables = [t.strip() for t in args.table.split(",") if t.strip()]
    dates = BigLakeSource._validate_dates(args.dates) or []
    if not dates:
        print("--dates is required (YYYY-MM-DD ...)", file=sys.stderr)  # noqa: T201
        return 2
    rc = 0
    for table in tables:
        biglake_table = BigLakeSource.TABLE_MAP.get(table)
        if biglake_table is None and table in BigLakeSource.TABLE_MAP.values():
            biglake_table = table
        if not biglake_table:
            print(f"skip unsupported table: {table}", file=sys.stderr)  # noqa: T201
            rc = 2
            continue
        spec = BackfillSpec(
            chain="ethereum",
            table=biglake_table,
            dates=tuple(dates),
            keep_local=args.keep_local,
            min_free_gb=args.min_free_gb,
            force=args.force or not args.skip_existing,
        )
        rc |= backfill_dates(spec, _lake_ports(src, biglake_table, args.min_free_gb, to_b2=args.to_b2))
    return rc


def _silence_console_logs() -> None:
    """CLI stdout must stay machine-parseable; logs go to stderr (loguru off)."""
    try:
        from loguru import logger as _loguru

        _loguru.remove()
    except ImportError:
        pass


def _cli() -> int:
    _silence_console_logs()
    parser = argparse.ArgumentParser(prog="biglake_source", description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_tr = sub.add_parser("transfers", help="wallet token transfers (+ optional traces) from the lake")
    p_tr.add_argument("address")
    p_tr.add_argument("--dates", nargs="*", default=None, help="YYYY-MM-DD partitions (default: scope month)")
    p_tr.add_argument("--limit", type=int, default=100)
    p_tr.add_argument("--traces", action="store_true", help="also query internal_transfers (traces)")
    p_tr.set_defaults(fn=_cmd_transfers)

    p_bf = sub.add_parser("backfill", help="export partitions to Parquet (+ optional B2 mirror)")
    p_bf.add_argument(
        "--table",
        default="token_transfers",
        help="evm_transfers|internal_transfers (raw: token_transfers|traces), comma-separated",
    )
    p_bf.add_argument("--dates", nargs="*", required=True)
    p_bf.add_argument(
        "--to-b2", action="store_true", help="mirror to rugmunch-b2:rmi-chain-data/biglake/... (90-day lifecycle)"
    )
    p_bf.add_argument(
        "--keep-local",
        action="store_true",
        help="keep the local staging parquet after a successful upload (default: delete it)",
    )
    p_bf.add_argument(
        "--skip-existing",
        action="store_true",
        default=True,
        help="skip a date whose object already exists in B2 (default on)",
    )
    p_bf.add_argument("--force", action="store_true", help="re-export even when B2 already has the date")
    p_bf.add_argument(
        "--min-free-gb",
        type=float,
        default=40.0,
        help="refuse to start an export when /tmp has less than this (default 40)",
    )
    p_bf.set_defaults(fn=_cmd_backfill)

    args = parser.parse_args()
    return int(args.fn(args))


if __name__ == "__main__":
    raise SystemExit(_cli())
