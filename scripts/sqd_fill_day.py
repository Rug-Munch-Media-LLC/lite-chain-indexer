#!/usr/bin/env python3
"""SQD day pull — drive the resumable windowed pull to completion, one sitting at a time.

The machinery already exists and is measured: `sqd_day_state` owns the day's
cursor (atomic JSON), `sqd_sitting.run_sitting` fetches one window, stops below
the provider's ~61k-row shed point, appends a part and persists the cursor, and
`sqd_parts` assembles the day only when every window is fetched.

What was missing is the loop that makes a day finish across sittings. This is it:
open the day (resume if a cursor exists), sit up to N times, report what is left.
Exit 0 only when the day is complete; a non-zero exit is the signal a timer or a
supervisor should sit again — never a silent partial day.

Usage:
  python3 scripts/sqd_fill_day.py --chain celo --table transfers --date 2026-09-06 \
      --max-sittings 3 --rows-per-sitting 50000
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
from pathlib import Path

from lite_indexer.query.sqd_daily import open_day, run_sitting
from lite_indexer.query.sqd_day_state import DEFAULT_STATE_DIR
from lite_indexer.query.sqd_sitting import SitConfig


def _parse() -> argparse.Namespace:
    ap = argparse.ArgumentParser()
    ap.add_argument("--chain", required=True)
    ap.add_argument("--table", default="transfers")
    ap.add_argument("--date", required=True, help="YYYY-MM-DD (UTC)")
    ap.add_argument("--max-sittings", type=int, default=4)
    ap.add_argument("--rows-per-sitting", type=int, default=50_000)
    ap.add_argument("--block-batch", type=int, default=200)
    ap.add_argument("--sleep-s", type=float, default=0.55)
    ap.add_argument("--state-dir", default=str(DEFAULT_STATE_DIR))
    ap.add_argument("--part-dir", default=None)
    return ap.parse_args()


def _cfg(args: argparse.Namespace) -> SitConfig:
    part_dir = Path(args.part_dir) if args.part_dir else Path(args.state_dir) / "parts"
    return SitConfig(
        state_dir=Path(args.state_dir),
        part_dir=part_dir,
        rows_per_sitting=args.rows_per_sitting,
        block_batch=args.block_batch,
        sleep_s=args.sleep_s,
    )


def main() -> int:
    args = _parse()
    day = dt.date.fromisoformat(args.date)
    state = open_day(args.chain, args.table, day, state_dir=Path(args.state_dir))
    cfg = _cfg(args)
    for _ in range(max(1, args.max_sittings)):
        if state.complete:
            break
        state = run_sitting(state, cfg)
    print(
        json.dumps(
            {
                "chain": state.chain,
                "table": state.table,
                "day": state.day,
                "sittings": state.sittings,
                "next_block": state.next_block,
                "last_block": state.last_block,
                "blocks_remaining": state.remaining_blocks,
                "complete": state.complete,
            },
            indent=1,
        )
    )
    return 0 if state.complete else 1


if __name__ == "__main__":
    sys.exit(main())
