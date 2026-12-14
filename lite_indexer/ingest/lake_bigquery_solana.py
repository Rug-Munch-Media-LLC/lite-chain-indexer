"""Fill ClickHouse solana history from the GCP BigLake public dataset.

Doctrine: free RPC first → freemium fallback → BigLake to fill gaps. Reads
``bigquery-public-data.crypto_solana_mainnet_us`` via
:class:`~lite_indexer.query.bigquery_source.BigQuerySource` (DAY partitions,
never a full-table scan) and writes through the SAME ClickHouse writer the
live solana indexer uses (``SyncMixin.write_clickhouse`` →
``wallet_memory.solana_spl_balance_changes``).

``max_rows`` hard-stops the run; ``dry_run`` counts only. One bad partition
is logged and skipped; a CH outage aborts (fail closed). The table is a
plain ``MergeTree`` — re-fills append duplicates, so covered dates are
skipped unless ``force`` is set.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from lite_indexer.ingest.lake_fill_common import (
    _estimated_scan_gib,
    _existing_day_count,
    build_writer,
    parse_since,
    read_full_day,
    rest_transport,
    row_ts,
    to_writer_event,
)
from lite_indexer.logging import get_logger
from lite_indexer.query.bigquery_common import BigQueryQuotaError
from lite_indexer.query.bigquery_source import BigQuerySource
from lite_indexer.query.bigquery_spec import BigQuerySpec
from lite_indexer.storage.clickhouse import ClickHouseUnavailable

logger = get_logger(__name__)

_PAGE_ROWS = 50_000  # per-BQ-read page size (solana SQL clamp is 50k)
FILLABLE_TABLES: tuple[str, ...] = ("token_transfers",)  # only tables with a CH writer


@dataclass
class SolanaBigQueryFillRequest:
    """One BigLake fill run: dates, tables, batching and volume guards."""

    dates: list[str]
    tables: tuple[str, ...] = ("token_transfers",)
    dry_run: bool = False
    batch_rows: int = 5000
    #: 0 = no cap. Was 200_000, which truncated every fill to ~6% of a day and
    #: still reported success (the 200k-stub-day bug).
    max_rows: int = 0
    mints: tuple[str, ...] = ()
    force: bool = False
    # Scan-budget guard: a day-partition read scans the whole partition
    # (~tens of GiB). Refuse runs whose ESTIMATED scan exceeds the budget
    # unless force_budget is set — the free quota is 1 TiB/month.
    max_scan_gib: float = 60.0
    force_budget: bool = False
    since_ts: str | None = None  # surgical resume: drop rows older than this ISO ts
    until_ts: str | None = None  # surgical hole-fill: drop rows newer than this ISO ts
    # OFFSET paging re-scans the whole partition per page (2026-09-22 quota
    # burn: 5 pages x 49.5 GiB). Until the one-job REST result-paging runner
    # lands, fills are bounded to a single page per day on purpose.
    max_pages_per_day: int = 1


class BackfillTruncatedError(RuntimeError):
    """Raised when a fill stopped because it hit ``max_rows``.

    Distinct from a plain error so the CLI can say TRUNCATED and exit non-zero.
    Before this existed the fill logged a warning and returned normally, which is
    how every day ended up as a ~200k-row stub while the run reported success.
    """


@dataclass
class _FillCtx:
    """Per-run context: source, writers, request (keeps arities small)."""

    src: BigQuerySource
    writer: Any
    ch: Any
    req: SolanaBigQueryFillRequest
    since_dt: Any = None
    until_dt: Any = None
    #: Set when the run stopped because it hit ``max_rows``. The caller turns
    #: this into a non-zero exit so a truncation can never look like success.
    truncated_at: str | None = None


def _read_pages(ctx: _FillCtx, table: str, day: str, *, sink: Any | None) -> int:
    """Stream one (date, table) partition; ``sink=None`` counts only (dry run)."""
    if rest_transport():
        return read_full_day(ctx, table, day, sink)
    total = 0
    batch: list[dict[str, Any]] = []
    offset = 0
    pages = 0
    while True:
        pages += 1
        if pages > ctx.req.max_pages_per_day:
            logger.warning("bigquery_fill_page_cap", day=day, pages=pages - 1)
            break
        rows = ctx.src.query(
            BigQuerySpec(
                table,
                chain="solana",
                dates=[day],
                limit=_PAGE_ROWS,
                mints=list(ctx.req.mints) or None,
                offset=offset or None,
                since_ts=ctx.req.since_ts,
                until_ts=ctx.req.until_ts,
            )
        )
        if not rows:
            break
        if ctx.since_dt is not None:
            rows = [r for r in rows if row_ts(r) >= ctx.since_dt]
        if ctx.until_dt is not None:
            rows = [r for r in rows if row_ts(r) <= ctx.until_dt]
        total += len(rows)
        if sink is not None:
            batch.extend(to_writer_event(r) for r in rows)
            while len(batch) >= ctx.req.batch_rows:
                sink.write_clickhouse(batch[: ctx.req.batch_rows], ctx.ch)
                batch = batch[ctx.req.batch_rows :]
        offset += len(rows)
        if len(rows) < _PAGE_ROWS:
            break
    if sink is not None and batch:
        sink.write_clickhouse(batch, ctx.ch)
    return total


def _validate_fill(req: SolanaBigQueryFillRequest) -> None:
    """Reject a request that would overrun the scan budget or name a bad table."""
    est_gib = _estimated_scan_gib(len(req.dates), len(req.tables))
    if est_gib > req.max_scan_gib and not req.force_budget:
        raise ValueError(
            f"estimated scan {est_gib:.0f} GiB exceeds --max-scan-gib {req.max_scan_gib:.0f} "
            f"(a day-partition read scans the whole partition; free quota = 1 TiB/month). "
            f"Lower the date range, or pass --force-budget to override."
        )
    bad = [t for t in req.tables if t not in FILLABLE_TABLES]
    if bad:
        raise ValueError(f"unsupported solana fill table(s): {bad} (fillable: {FILLABLE_TABLES})")


def _write_one(ctx: _FillCtx, day: str, table: str, req: SolanaBigQueryFillRequest) -> int:
    """Write one (day, table), or 0 when the day is empty. Raises on a hard error."""
    try:
        return _read_pages(ctx, table, day, sink=None) if req.dry_run else _guarded_write(ctx, table, day)
    except ClickHouseUnavailable:
        logger.error("bigquery_fill_aborted_clickhouse_unavailable", date=day, table=table)
        raise
    except BigQueryQuotaError:
        logger.error("bigquery_fill_aborted_quota", date=day, table=table)
        raise
    except Exception as exc:  # noqa: BLE001 - one bad date must not abort the run
        logger.warning("bigquery_fill_partition_failed", date=day, table=table, error=str(exc)[:120])
        return 0


def backfill_solana_from_bigquery(
    req: SolanaBigQueryFillRequest,
    *,
    source: BigQuerySource | None = None,
    ch_writer: Any | None = None,
) -> dict[str, int]:
    """Fill ``req`` from BigLake into ClickHouse; returns ``{key: rows}``.

    Rotates accounts per partition: a quota rejection marks that project
    exhausted and the same partition is retried on the next one.
    """
    _validate_fill(req)
    src = source or BigQuerySource()
    if not src.available():
        logger.warning("bigquery_fill_unavailable")
        return {}
    wh = ch_writer if ch_writer is not None else _default_ch_writer()
    ctx = _FillCtx(
        src=src,
        writer=build_writer(),
        ch=wh,
        req=req,
        since_dt=parse_since(req.since_ts),
        until_dt=parse_since(req.until_ts),
    )

    counts: dict[str, int] = {}
    written_total = 0
    for day in req.dates:
        for table in req.tables:
            key = f"solana/{day}/{table}"
            if req.max_rows > 0 and written_total >= req.max_rows:
                # 2026-11-23: a truncation used to log a WARNING and return
                # normally, so the caller saw success. That is how every solana
                # day ended up holding ~200k rows (the old default cap) while
                # the run reported ok. Name the truncation and let the caller
                # fail.
                logger.warning(
                    "bigquery_fill_max_rows_reached",
                    max_rows=req.max_rows,
                    truncated_at=day,
                    written_total=written_total,
                )
                ctx.truncated_at = day
                # 2026-11-23: a truncation must be LOUD. Returning counts here
                # is the 200k-stub bug: the caller saw success having written a
                # fraction of the window. Raise so the CLI exits non-zero.
                raise BackfillTruncatedError(
                    f"fill stopped at --max-rows={req.max_rows} while processing "
                    f"{day}; the remaining dates were NOT written"
                )
            total = _write_one(ctx, day, table, req)
            counts[key] = total
            written_total += total
            logger.info(
                "bigquery_fill_progress",
                date=day,
                table=table,
                rows=total,
                dry_run=req.dry_run,
                total=written_total,
            )
    return counts


def _guarded_write(ctx: _FillCtx, table: str, day: str) -> int:
    """Write one partition, skipping days ClickHouse already covers."""
    client = ctx.ch.client()
    if client is None:
        raise ClickHouseUnavailable("ClickHouse unreachable (chain=solana)")
    existing = _existing_day_count(client, day)
    if existing and not ctx.req.force:
        logger.warning("bigquery_fill_day_already_present", date=day, rows=existing)
        return 0
    return _read_pages(ctx, table, day, sink=ctx.writer)


def _default_ch_writer() -> Any:
    """Build the real ClickHouseWriter (same client the indexer uses)."""
    from lite_indexer.storage.clickhouse import ClickHouseWriter

    return ClickHouseWriter()
