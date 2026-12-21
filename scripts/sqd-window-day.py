"""Run one SQD day as a sequence of sittings, then publish. Operator command.

WHY A SCRIPT AND NOT A FLAG
    `publish_day` fetches a whole day in one pass, which the portal refuses
    (measured: sheds at ~61k rows). This driver does the sitting loop and is the
    only supported way to materialise a real chain-day. It stays out of the
    CLI's default path on purpose: an operator should choose windowing
    explicitly, not get it silently.

USAGE
    python3 scripts/sqd-window-day.py --chain polygon --table evm_transfers \\
        --day 2026-11-16 --sit-seconds 100

    Repeat the SAME invocation after a cool-down to resume: the cursor file
    records progress and only fetches what is still owed.
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from lite_indexer.archive import UnitSpec, write_unit  # noqa: E402
from lite_indexer.query.sqd_daily import (  # noqa: E402
    DEFAULT_ROWS_PER_SITTING,
    DEFAULT_STATE_DIR,
    assemble_parts,
    build_sit_config,
    clear_parts,
    open_day,
    run_sitting,
)


def _parse(argv: list[str] | None) -> argparse.Namespace:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--chain", required=True)
    ap.add_argument("--table", default="internal_transfers")
    ap.add_argument("--day", required=True, help="YYYY-MM-DD (UTC)")
    ap.add_argument("--remote", default="rugmunch-b2:rmi-chain-lake-90d/parquet")
    ap.add_argument("--rows-per-sitting", type=int, default=DEFAULT_ROWS_PER_SITTING)
    ap.add_argument("--sit-seconds", type=float, default=0.0, help="wall-clock cap for one sitting; 0 = rows cap only")
    ap.add_argument("--state-dir", type=Path, default=DEFAULT_STATE_DIR)
    ap.add_argument("--part-dir", type=Path, default=None)
    ap.add_argument("--max-sittings", type=int, default=1, help="sittings to run now; resume with the same command")
    ap.add_argument("--publish", action="store_true", help="publish once the day is complete and verified")
    ap.add_argument(
        "--dry-run",
        action="store_true",
        help="report the day window and state without fetching or uploading",
    )
    return ap.parse_args(argv)


def _print_dry(a: argparse.Namespace, state: object) -> None:
    """Report what the source actually offers for this day; fetch nothing."""
    print(f"chain      : {a.chain}")
    print(f"table      : {a.table}")
    print(f"day        : {a.day} (UTC)")
    print(f"block window: {state.next_block} .. {state.last_block} ({state.remaining_blocks} remaining)")
    print(f"state      : complete={state.complete} rows_so_far={state.rows_so_far} sittings={state.sittings}")
    print(f"remote     : {a.remote}")
    print("dry run: nothing fetched, nothing uploaded")


def _one_sitting(state: object, cfg: object, n: int) -> tuple[object, float]:
    """Run one sitting and report it; returns the state and its wall time."""
    started = time.monotonic()
    state = run_sitting(state, cfg)
    took = time.monotonic() - started
    print(
        f"sitting {n + 1}: rows={state.rows_so_far} "
        f"next={state.next_block} remaining={state.remaining_blocks} "
        f"complete={state.complete} {took:.1f}s"
    )
    return state, took


def _should_stop(a: argparse.Namespace, state: object, took: float) -> bool:
    """Stop the sitting loop on a complete day or when the sitting used its cap."""
    return bool(state.complete) or (bool(a.sit_seconds) and took >= a.sit_seconds)


def _cooldown() -> None:
    """Pause between sittings (the ceiling is volume-based, not per-request)."""
    # Measured 2026-12-20: a 50k-row sitting fetches in ~2s while the fixed
    # 30s sleep was 94% of wall time -> env-tunable (default 30; 529s handled
    # by Retry-After inside SQDSource).
    cooldown = float(os.environ.get("SQD_SIT_COOLDOWN", "30"))
    if cooldown > 0:
        time.sleep(cooldown)


def _sit_until_done(a: argparse.Namespace, state: object, cfg: object) -> object:
    """Run up to max-sittings sittings, cooling between them."""
    if state.complete:
        print(f"day already complete: {state.rows_so_far} rows in {state.sittings} sittings")
        return state
    for n in range(max(1, a.max_sittings)):
        state, took = _one_sitting(state, cfg, n)
        if _should_stop(a, state, took):
            break
        _cooldown()
    return state


def _publish(a: argparse.Namespace, part_dir: Path) -> None:
    """Assemble, verify, upload the day and clear the local parts.

    Zero rows is a failure, never a unit: a completed state whose parts were
    lost (measured 2026-12-20: state rows=4,031,819, parts dir empty) must not
    publish an empty parquet over the day. Exits 1 on that refusal so main()
    keeps its branch count (quality-gate max_ccn 5).
    """
    rows = assemble_parts(part_dir)
    if not rows:
        print(f"REFUSING to publish {a.chain}/{a.table}/{a.day}: state is complete but the parts hold 0 rows")
        raise SystemExit(1)
    spec = UnitSpec(chain=a.chain, table=a.table, date=a.day, expected_rows=len(rows))
    result = write_unit(spec, rows, remote=a.remote)
    removed = clear_parts(part_dir)
    print(f"published rows={result.rows} bytes={result.bytes_written} key={result.key} parts_cleared={removed}")


def main(argv: list[str] | None = None) -> int:
    a = _parse(argv)
    day = dt.date.fromisoformat(a.day)
    part_dir = a.part_dir or (a.state_dir / "parts" / f"{a.chain}__{a.table}__{a.day}")
    state = open_day(a.chain, a.table, day, state_dir=a.state_dir)
    if a.dry_run:
        _print_dry(a, state)
        return 0
    cfg = build_sit_config(
        state_dir=a.state_dir,
        part_dir=part_dir,
        rows_per_sitting=a.rows_per_sitting,
    )
    state = _sit_until_done(a, state, cfg)
    if not state.complete:
        print("NOT complete — re-run the same command to resume")
        return 2
    if not a.publish:
        print("complete; pass --publish to upload")
        return 0
    _publish(a, part_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
