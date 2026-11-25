"""solana_transfers_backfill — publish one or more days to the B2 lake.

Mirrors ``btc_backfill``: a thin CLI over a lazy reader and the verified writer.
Rows are streamed, never listed, so a 317M-row day does not enter memory.

usage:
  python3 -m lite_indexer.query.solana_transfers_backfill \
      --dates 2026-08-25 2026-08-26 --table solana_transfers \
      [--remote b2-chainlake:rmi-chain-lake-90d/parquet] [--dry-run]

WHY THIS EXISTS
  The 90-day solana backfill had no entry point that used the free CryptoHouse
  tier. BigQuery's 1 TiB/month cannot hold 4,580 GiB, and the old path silently
    truncated at 200k rows. This writes real days and fails loudly.

EXIT CODES
  0  every requested day published (or skipped as already present)
  1  the source is unavailable
  2  a day failed (named); remaining days still attempted
"""

from __future__ import annotations

import argparse
import sys

from lite_indexer.archive import UnitResult, WriteError
from lite_indexer.ingest.lake_bigquery_solana import BackfillTruncatedError
from lite_indexer.logging import get_logger
from lite_indexer.query.solana_transfers_source import (
    DEFAULT_REMOTE,
    TABLE_MAP,
    SolanaTransfersSource,
)

logger = get_logger(__name__)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="solana_transfers_backfill", description=__doc__)
    ap.add_argument("--dates", nargs="+", required=True, help="YYYY-MM-DD partitions")
    ap.add_argument("--table", default="solana_transfers", choices=sorted(TABLE_MAP))
    ap.add_argument("--remote", default=DEFAULT_REMOTE, help="archive root")
    ap.add_argument("--dry-run", action="store_true", help="count rows, publish nothing")
    ap.add_argument("--no-skip", action="store_true", help="re-upload even if present")
    args = ap.parse_args(argv)

    src = SolanaTransfersSource()
    if not src.available():
        print("solana source unavailable (CryptoHouse unreachable)", file=sys.stderr)  # noqa: T201
        return 1

    from lite_indexer.query.btc_backfill import plan_day

    rc = 0
    for date in src.validate_dates(args.dates) or []:
        try:
            if args.dry_run:
                plan = plan_day(src, args.table, date)
                print(f"{args.table} {date}: {plan.expected_rows} rows (dry run)")  # noqa: T201
                continue
            # write_day from btc_backfill is table-agnostic: it takes a source
            # with count_query/iter_rows, which this source provides.
            from lite_indexer.query.btc_backfill import write_day

            result: UnitResult = write_day(
                src,
                args.table,
                date,
                remote=args.remote,
                skip_if_present=not args.no_skip,
                table_map=TABLE_MAP,
            )
            print(f"{args.table} {date}: {result.rows} rows -> {result.key}")  # noqa: T201
        except BackfillTruncatedError as exc:
            print(f"TRUNCATED {args.table} {date}: {exc}", file=sys.stderr)  # noqa: T201
            rc = 2
        except (WriteError, ValueError) as exc:
            print(f"FAILED {args.table} {date}: {exc}", file=sys.stderr)  # noqa: T201
            rc = 2
    return rc


if __name__ == "__main__":
    sys.exit(main())
