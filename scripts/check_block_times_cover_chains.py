#!/usr/bin/env python3
"""Fail if any supported chain lacks an explicit CHAIN_BLOCK_TIMES entry.

Why this gate exists
--------------------
A missing entry silently falls through to DEFAULT_BLOCK_TIME (12.0s). On a 2s
chain that over-estimates the 90-day block count by 6x; on a 0.25s chain by
48x. The consequence is not a crash -- it is a *wrong window*, which reads as a
plausible-looking "chain is N blocks behind" and sends a backfill after a target
that does not correspond to 90 days.

Measured 2026-11-23: five chains (blast, fraxtal, metis, hyperliquid,
robinhood) were missing from lite_indexer/config/chains.py, and a second private
copy in lite_indexer/health.py had them. Two sources, already drifted.

This gate makes the omission impossible rather than merely unlikely.

Exit 0 = every supported chain has an explicit entry.
Exit 1 = at least one does not (names them).
"""

from __future__ import annotations

import sys

sys.path.insert(0, ".")

from lite_indexer.config import CHAIN_BLOCK_TIMES, DEFAULT_BLOCK_TIME  # noqa: E402
from lite_indexer.strategies import SUPPORTED_CHAINS  # noqa: E402


def main() -> int:
    missing = sorted(c for c in SUPPORTED_CHAINS if c not in CHAIN_BLOCK_TIMES)
    if missing:
        print(
            f"FAIL: {len(missing)} supported chain(s) have no CHAIN_BLOCK_TIMES entry; "
            f"they fall through to DEFAULT_BLOCK_TIME={DEFAULT_BLOCK_TIME}s",
            file=sys.stderr,
        )
        for c in missing:
            print(f"  {c}", file=sys.stderr)
        print(
            "\nAdd the real block time to lite_indexer/config/chains.py "
            "(measure across CONSECUTIVE block numbers, not span/blocks -- a sparse "
            "sample makes every average wrong).",
            file=sys.stderr,
        )
        return 1

    # A second copy of this table anywhere is how the two drifted apart.
    import pathlib

    root = pathlib.Path("lite_indexer")
    dupes = []
    for p in root.rglob("*.py"):
        if p.name == "chains.py":
            continue
        try:
            txt = p.read_text()
        except OSError:
            continue
        if "_CHAIN_BLOCK_TIMES = CHAIN_BLOCK_TIMES" in txt:
            continue  # the sanctioned re-export
        if '"ethereum": 12.0' in txt and "BLOCK_TIMES" in txt:
            dupes.append(str(p))

    if dupes:
        print(
            "FAIL: CHAIN_BLOCK_TIMES is duplicated (a private copy will drift):",
            file=sys.stderr,
        )
        for d in dupes:
            print(f"  {d}", file=sys.stderr)
        return 1

    print(f"OK: {len(SUPPORTED_CHAINS)} chains, all with explicit block times; no duplicate table")
    return 0


if __name__ == "__main__":
    sys.exit(main())
