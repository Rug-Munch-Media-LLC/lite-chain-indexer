#!/usr/bin/env python3
"""check-day-coverage — fail when a served chain misses a block-day in the window.

THE BUG THIS GATE EXISTS TO CATCH (measured 2026-12-13)
-------------------------------------------------------
`wallet_memory.evm_transfers` looked healthy by every surface metric and was
not. It held 682M rows and a fresh tip, while **44 of the last 90 days did not
exist for any chain**: every chain's `block_timestamp` range STARTED on
2026-11-01 (bsc 2026-10-24). 332,190,356 rows carried a `block_timestamp`
before 2026-11-16 but an `ingested_at` on or after it — LATE ARRIVALS.

Coverage is therefore measured on `toDate(block_timestamp)` — when the block
happened — and never on partition date or `ingested_at`, which report arrival.
A partition counter said "46 days present"; the truth was 46 of 90.

USAGE
    python3 scripts/check-day-coverage.py                     # gate: exit 1 on any gap
    python3 scripts/check-day-coverage.py --chain bsc --json
    python3 scripts/check-day-coverage.py --source-check      # also: is a gap loadable?

EXIT CODES
    0  every judged chain holds all N days and a tip of yesterday
    1  a defect: a missing day (`gap`) or a tip behind yesterday (`stall`)
    2  UNKNOWN — the measurement itself failed (credentials, network, query).
       An unreadable truth is never a pass, which is why this is not 0.

Credentials: CH_HOST / CH_USER / CH_PASSWORD (or the CLICKHOUSE_ aliases).
CH_PORT defaults to 8123, the HTTP interface; 9000 is the native protocol and
will not answer a plain GET.
"""

from __future__ import annotations

import argparse
import datetime as dt
import sys

from lite_indexer.coverage import client, report, sources, verdict, window

UNKNOWN_EXIT = 2


def _parse(argv: list[str] | None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description="Fail when a served chain misses a block-day.")
    ap.add_argument("--chain", action="append", default=[], help="limit to these chains (repeatable)")
    ap.add_argument("--days", type=int, default=90)
    ap.add_argument("--table", default="evm_transfers")
    ap.add_argument("--json", action="store_true")
    ap.add_argument("--source-check", action="store_true", help="also report whether a gap is loadable")
    ap.add_argument("--lake", default="/var/data/b2-mount")
    ap.add_argument("--remote", default="rugmunch-b2")
    return ap.parse_args(argv)


def _judge(chain: str, args: argparse.Namespace, loaded: dict[str, set[str]], day_window: list[str]) -> dict:
    have = loaded.get(chain, set()) & set(day_window)
    found = sources.source_days(chain, args.table, args.lake, args.remote) if args.source_check else None
    return verdict.assess(chain, have, day_window, found)


def _emit(args: argparse.Namespace, day_window: list[str], reports: list[dict]) -> None:
    print(report.as_json(day_window, reports) if args.json else report.as_table(day_window, reports))


def _failed(reports: list[dict], last_expected: str, defect: str) -> list[str]:
    return [r["chain"] for r in reports if defect in verdict.defects(r, last_expected)]


def _gate(reports: list[dict], last_expected: str) -> int:
    """1 when any chain has a named defect, 0 when every chain is whole."""
    stalled = _failed(reports, last_expected, "stall")
    gapped = _failed(reports, last_expected, "gap")
    if stalled:
        print(f"FAIL stall (tip behind {last_expected}): {','.join(stalled)}", file=sys.stderr)
    if gapped:
        print(f"FAIL gap (missing block-days): {','.join(gapped)}", file=sys.stderr)
    return 1 if (stalled or gapped) else 0


def main(argv: list[str] | None = None) -> int:
    args = _parse(argv)
    day_window = window.window(args.days, dt.datetime.now(dt.UTC).date())
    try:
        loaded = client.loaded_days(args.table, day_window)
    except client.CoverageError as exc:
        print(f"UNKNOWN: {exc}", file=sys.stderr)
        return UNKNOWN_EXIT
    reports = [_judge(chain, args, loaded, day_window) for chain in (args.chain or sorted(loaded))]
    _emit(args, day_window, reports)
    return _gate(reports, day_window[-1])


if __name__ == "__main__":
    sys.exit(main())
