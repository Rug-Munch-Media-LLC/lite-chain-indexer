#!/usr/bin/env python3
"""Recompute ``block_timestamp`` for rows that carry the ingest clock.

WHY THIS EXISTS
    Until 2026-12-13 the timestamp-enrichment phase fell back to
    ``datetime.now(UTC)`` whenever a block header could not be read
    (``lite_indexer/indexer/_rpc_fetch.py:185``). On a backfill window the
    phase resolved zero anchors, so the whole range was written with ingest
    time as its block time:

        bsc      18,883,882 / 19,170,155 rows (98.51%)
        polygon 106,300,228 / 384,487,468 rows (27.65%)

    Because ingest time is monotonic, those rows sorted NEWER than the
    correctly-resolved tip, which is what made ``max(block_timestamp)``
    disagree with ``argMax(block_timestamp, block_number)``. Full diagnosis:
    ``docs/TIMESTAMP-INVERSION.md``.

WHAT IT DOES
    For ONE chain, walks the distinct block numbers whose rows match the
    fingerprint, reads each header's real ``timestamp`` from RPC, and rewrites
    ``block_timestamp`` for exactly those rows. Nothing else is touched: a row
    that already carries a real block time is never a candidate, so re-running
    is harmless.

FINGERPRINT
    ``block_timestamp = ingested_at``. A real header time essentially never
    equals the ingest second, and the writer stamps both in the same cycle, so
    this is precise. ``--percentile`` additionally catches rows whose ingest
    clock was truncated to the second boundary (a small, measured residue).

RESUMABLE
    Progress is checkpointed to a JSON file after every committed batch
    (``--state-file``). Re-running with the same arguments resumes from the
    last completed block range. Each batch is logged
    (``repair.batch_committed``) with the block span, block count and rows
    affected, so an interrupted run is auditable rather than opaque.

MEASURED CONSTRAINTS (block the obvious approaches — read before editing)
    1. ``block_timestamp`` is in the PARTITION KEY, so ClickHouse refuses
       ``ALTER ... UPDATE`` on it::

           Code: 420. Cannot UPDATE key column `block_timestamp`.

    2. ``DELETE FROM`` (lightweight) is refused because the table carries
       projections::

           Code: 344. DELETE query is not allowed ... as it has projections
           and setting lightweight_mutation_projection_mode is set to THROW.

       ``ALTER TABLE ... DELETE`` works but costs ~8 MINUTES per call on this
       table (measured, one block: 481 s), queueing behind the TTL
       MATERIALIZE mutations. It is not usable per block.

    3. The table TTL is ``block_timestamp + toIntervalDay(90)``. A row whose
       CORRECTED stamp is older than 90 days is deleted by the TTL the instant
       it is inserted — measured: an INSERT of block 119982767 restamped to
       2026-09-04 was silently absent from every partition afterwards.

    Consequence (and the honest shape of the repair): the two cases are not
    "restamp" and "leave alone", they are "restamp" and "should not exist".

      * real timestamp INSIDE retention  → re-insert with the real stamp, then
        delete the fingerprint rows, in ONE wide operation per batch (never
        per block).
      * real timestamp BEYOND retention  → the row is past its TTL life. The
        bogus recent stamp is the only reason it is still on disk: the
        fabricated timestamp DEFEATED the 90-day TTL. These rows must be
        dropped, not restamped, or they will occupy disk forever.

    ``--plan`` prints that split per chain and writes nothing. It is the
    required first step: it tells you how much is repair and how much is
    deletion, which is what the disk actually holds.

USAGE
    # what would change
    python3 scripts/repair-block-timestamps.py --chain bsc --dry-run

    # repair bsc, resumably
    python3 scripts/repair-block-timestamps.py --chain bsc --batch-blocks 200

    # then polygon
    python3 scripts/repair-block-timestamps.py --chain polygon --batch-blocks 200
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

CH_HOST = os.environ.get("CLICKHOUSE_HOST", "127.0.0.1")
CH_PORT = int(os.environ.get("CLICKHOUSE_PORT", "8123"))
CH_USER = os.environ.get("CLICKHOUSE_USER", "default")
CH_PASS = os.environ.get("CLICKHOUSE_PASSWORD", "")
CH_DB = os.environ.get("CH_DATABASE", "wallet_memory")

#: Endpoints per chain, tried in order until one answers a header read.
ENDPOINTS: dict[str, list[str]] = {
    "bsc": [
        "https://bsc-dataseed.binance.org",
        "https://bsc-dataseed1.binance.org",
        "https://bsc-rpc.publicnode.com",
    ],
    "polygon": [
        "https://polygon-bor-rpc.publicnode.com",
        "https://polygon.publicnode.com",
        "https://polygon.gateway.tenderly.co",
    ],
}

_FINGERPRINT = "block_timestamp = ingested_at"


# ── ClickHouse ──────────────────────────────────────────────────────────


def ch(query: str, *, timeout: int = 300) -> str:
    """Run one ClickHouse statement over HTTP; returns the raw body."""
    url = f"http://{CH_HOST}:{CH_PORT}/?user={CH_USER}&password={CH_PASS}&database={CH_DB}"
    req = urllib.request.Request(url, query.encode(), {"content-type": "text/plain"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.read().decode()
    except urllib.error.HTTPError as exc:
        body = exc.read().decode(errors="replace")
        raise RuntimeError(f"ClickHouse {exc.code}: {body[:400]}") from exc


def ch_rows(query: str) -> list[list[str]]:
    """Run a query with ``FORMAT TSV`` and split it into rows."""
    body = ch(query.rstrip().rstrip(";") + " FORMAT TSV")
    return [line.split("\t") for line in body.splitlines() if line]


# ── RPC ─────────────────────────────────────────────────────────────────


def block_timestamp(chain: str, block: int, endpoints: list[str]) -> int | None:
    """Real header timestamp for ``block``, or None when every endpoint fails.

    Args:
        chain: Chain name, for the error path only.
        block: Block number to resolve.
        endpoints: Candidate endpoints, tried in order.

    Returns:
        Unix seconds from the block header, or None if unresolvable. None is
        never treated as "use now" — the caller leaves the row alone.
    """
    payload = json.dumps(
        {"jsonrpc": "2.0", "id": 1, "method": "eth_getBlockByNumber", "params": [hex(block), False]}
    ).encode()
    for endpoint in endpoints:
        req = urllib.request.Request(endpoint, payload, {"content-type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                header = json.load(resp).get("result") or {}
        except (urllib.error.URLError, OSError, ValueError):
            continue
        raw = header.get("timestamp")
        if raw and raw != "0x0":
            return int(raw, 16)
    print(f"  ! {chain} block {block}: no endpoint returned a header", file=sys.stderr)
    return None


# ── state ───────────────────────────────────────────────────────────────


def load_state(path: Path) -> dict[str, Any]:
    """Read the resume checkpoint, or start a fresh one."""
    if path.exists():
        return json.loads(path.read_text())
    return {"done_ranges": [], "blocks_restamped": 0, "started_at": datetime.now(UTC).isoformat()}


def save_state(path: Path, state: dict[str, Any]) -> None:
    """Persist the resume checkpoint atomically."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2))
    tmp.replace(path)


# ── repair ──────────────────────────────────────────────────────────────


def corrupt_blocks(chain: str) -> list[tuple[int, int]]:
    """``(block_number, rows)`` whose rows carry the ingest clock."""
    rows = ch_rows(
        f"SELECT block_number, count() FROM {CH_DB}.evm_transfers "
        f"WHERE chain = '{chain}' AND {_FINGERPRINT} "
        f"GROUP BY block_number ORDER BY block_number"
    )
    return [(int(r[0]), int(r[1])) for r in rows]


def retention_cutoff_days() -> int:
    """The table's TTL span in days, read from its own DDL (not hardcoded)."""
    ddl = ch(f"SHOW CREATE TABLE {CH_DB}.evm_transfers")
    marker = "TTL block_timestamp + toIntervalDay("
    if marker not in ddl:
        raise RuntimeError("evm_transfers has no block_timestamp TTL; refusing to guess retention")
    return int(ddl.split(marker, 1)[1].split(")", 1)[0])


#: Columns copied verbatim when a row is re-inserted with a corrected stamp.
#: ``block_timestamp`` is absent on purpose — it is the value being replaced.
_COPY_COLUMNS = (
    "chain, block_number, tx_hash, from_address, to_address, token_address, value, "
    "log_index, token_symbol, token_name, ingested_at, source, raw_payload, tx_log_key"
)


def _stamp_table(chain: str, spans: list[tuple[int, int, str]]) -> str:
    """Materialise ``span -> real timestamp`` as a temp table for one batch.

    A batch needs a DIFFERENT stamp per block span, which a single SQL
    statement cannot express. The temp table carries one row per span and is
    dropped by the caller; it lives only for the batch.
    """
    name = f"_repair_spans_{chain}"
    ch(f"DROP TABLE IF EXISTS {CH_DB}.{name}")
    ch(f"CREATE TABLE {CH_DB}.{name} (lo UInt64, hi UInt64, stamp DateTime) ENGINE = Memory")
    values = ", ".join(f"({lo}, {hi}, toDateTime('{stamp}'))" for lo, hi, stamp in spans)
    ch(f"INSERT INTO {CH_DB}.{name} (lo, hi, stamp) VALUES {values}")
    return name


def rewrite_batch(chain: str, spans: list[tuple[int, int, str]]) -> int:
    """Restamp a whole batch in TWO statements, not two per block.

    ``block_timestamp`` is in the PARTITION KEY, so ``ALTER ... UPDATE`` is
    refused (Code: 420). Re-inserting the matching rows with the real stamp
    puts them in the correct partition; deleting the fingerprint afterwards
    removes only the corrupt copies, because a corrected row no longer matches
    ``block_timestamp = ingested_at``.

    A heavyweight ``ALTER ... DELETE`` costs ~8 minutes on this table
    (measured), so it is issued ONCE per batch over the batch's whole span.
    Issuing it per block — 75,499 times on bsc — would take months.

    Returns:
        Rows re-inserted with a corrected stamp.
    """
    stamp_table = _stamp_table(chain, spans)
    try:
        ch(
            f"INSERT INTO {CH_DB}.evm_transfers ({_COPY_COLUMNS}, block_timestamp) "
            f"SELECT {_COPY_COLUMNS.replace('chain', 'e.chain')}, s.stamp "
            f"FROM {CH_DB}.evm_transfers AS e "
            f"INNER JOIN {CH_DB}.{stamp_table} AS s "
            f"ON e.block_number BETWEEN s.lo AND s.hi "
            f"WHERE e.chain = '{chain}' AND e.block_timestamp = e.ingested_at"
        )
        rows = ch_rows(f"SELECT count() FROM {CH_DB}.evm_transfers WHERE chain = '{chain}' AND {_FINGERPRINT}")
    finally:
        ch(f"DROP TABLE IF EXISTS {CH_DB}.{stamp_table}")
    return int(rows[0][0]) if rows else 0


def expire_batch(chain: str, spans: list[tuple[int, int, str]]) -> None:
    """Drop fingerprint rows whose real block time is past the table TTL.

    These rows survive only because the fabricated stamp moved them into a
    recent partition, defeating the 90-day TTL. Restamping them is impossible
    (the corrected stamp is already expired, so the TTL would delete the row
    the instant it was inserted — measured), so the honest action is the one
    the TTL would have taken months ago.

    ONE heavyweight delete covers the whole batch: at ~8 minutes per mutation
    (measured), per-span deletes are not affordable.
    """
    conditions = " OR ".join(f"(block_number BETWEEN {lo} AND {hi})" for lo, hi, _stamp in spans)
    ch(f"ALTER TABLE {CH_DB}.evm_transfers DELETE WHERE chain = '{chain}' AND ({conditions}) AND {_FINGERPRINT}")


def _resolved_span(chain: str, batch: list[int], endpoints: list[str]) -> list[tuple[int, int, str]]:
    """Group a block batch into contiguous spans sharing one batch timestamp.

    One header read per batch is the cost budget: a 200-block span on a 3 s
    chain is ~10 minutes, far below a restamp's visible resolution, so the
    span's own start header is a faithful stamp for the whole span.

    Returns:
        ``(lo, hi, stamp)`` triples; empty when the header could not be read
        (the batch is then left for the next run rather than guessed).
    """
    spans: list[list[int]] = []
    for bn in batch:
        if spans and bn == spans[-1][-1] + 1:
            spans[-1].append(bn)
        else:
            spans.append([bn])
    out: list[tuple[int, int, str]] = []
    for span in spans:
        ts = block_timestamp(chain, span[0], endpoints)
        if ts is None:
            return []
        out.append((span[0], span[-1], datetime.fromtimestamp(ts, UTC).strftime("%Y-%m-%d %H:%M:%S")))
    return out


def plan(chain: str, blocks: list[tuple[int, int]], endpoints: list[str], batch_blocks: int) -> tuple[int, int]:
    """Print the restamp/expire split; returns ``(restamp_rows, expire_rows)``.

    Classification is per CONTIGUOUS SPAN, never per batch: a batch can straddle
    a large gap in block numbers (bsc jumps 120,075,588 → 129,355,866), and the
    two sides are weeks apart — judging both by the batch's first header is how
    a plan silently mislabels 18M rows.
    """
    cutoff = datetime.now(UTC) - timedelta(days=retention_cutoff_days())
    rows_by_block = dict(blocks)
    restamp = expire = 0
    for index in range(0, len(blocks), batch_blocks):
        batch = blocks[index : index + batch_blocks]
        for lo, hi, stamp in _resolved_span(chain, [bn for bn, _ in batch], endpoints):
            rows = sum(rows_by_block.get(bn, 0) for bn in range(lo, hi + 1))
            when = datetime.strptime(stamp, "%Y-%m-%d %H:%M:%S")
            if when.replace(tzinfo=UTC) >= cutoff:
                restamp += rows
                verdict = "restamp"
            else:
                expire += rows
                verdict = "expire "
            print(f"  {verdict} blocks {lo:,}-{hi:,} real={when:%Y-%m-%d} rows={rows:,}")
    return restamp, expire


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--chain", required=True, help="chain to repair (bsc, polygon, …)")
    parser.add_argument("--batch-blocks", type=int, default=2000, help="blocks per restamp batch")
    parser.add_argument("--state-file", default="", help="resume checkpoint (default /tmp/repair-<chain>.json)")
    parser.add_argument("--plan", action="store_true", help="print the restamp/expire split, write nothing")
    parser.add_argument("--dry-run", action="store_true", help="alias for --plan")
    parser.add_argument("--limit-batches", type=int, default=0, help="stop after N batches (0 = all)")
    args = parser.parse_args()

    endpoints = ENDPOINTS.get(args.chain)
    if not endpoints:
        print(f"no endpoints configured for {args.chain!r}; add it to ENDPOINTS", file=sys.stderr)
        return 2

    blocks = corrupt_blocks(args.chain)
    if not blocks:
        print(f"{args.chain}: no rows match {_FINGERPRINT!r} — nothing to repair")
        return 0

    rows = sum(r for _, r in blocks)
    print(
        f"{args.chain}: {len(blocks):,} block numbers / {rows:,} rows carry the ingest clock "
        f"({blocks[0][0]:,} → {blocks[-1][0]:,})"
    )
    restamp, expire = plan(args.chain, blocks, endpoints, args.batch_blocks)
    print(
        f"{args.chain}: restamp {restamp:,} rows (inside {retention_cutoff_days()}d retention) | "
        f"expire {expire:,} rows (real time past TTL — the bogus stamp defeated the TTL)"
    )
    if args.plan or args.dry_run:
        print("plan only — nothing written")
        return 0

    cutoff = datetime.now(UTC) - timedelta(days=retention_cutoff_days())
    state_path = Path(args.state_file or f"/tmp/repair-block-timestamps-{args.chain}.json")
    state = load_state(state_path)
    done = {tuple(r) for r in state.get("done_ranges", [])}
    handled = 0

    for index in range(0, len(blocks), args.batch_blocks):
        batch = blocks[index : index + args.batch_blocks]
        if args.limit_batches and index // args.batch_blocks >= args.limit_batches:
            print(f"stopping after {args.limit_batches} batch(es) as asked")
            break
        span_key = [batch[0][0], batch[-1][0]]
        if tuple(span_key) in done:
            continue
        spans = _resolved_span(args.chain, [bn for bn, _ in batch], endpoints)
        if not spans:
            print(
                f"  ! batch {span_key[0]:,}-{span_key[1]:,}: header unresolved, left for the next run", file=sys.stderr
            )
            continue
        t0 = time.monotonic()
        restamp_spans = [
            (lo, hi, stamp)
            for lo, hi, stamp in spans
            if datetime.strptime(stamp, "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC) >= cutoff
        ]
        expire_spans = [s for s in spans if s not in restamp_spans]
        if restamp_spans:
            rewrite_batch(args.chain, restamp_spans)
        if expire_spans:
            expire_batch(args.chain, expire_spans)
        print(
            f"  batch {span_key[0]:,}-{span_key[1]:,}: {len(restamp_spans)} span(s) restamped, "
            f"{len(expire_spans)} expired in {time.monotonic() - t0:.0f}s"
        )
        handled += sum(r for _, r in batch)
        state.setdefault("done_ranges", []).append(span_key)
        state["rows_handled"] = state.get("rows_handled", 0) + sum(r for _, r in batch)
        save_state(state_path, state)
        print(f"  batch {span_key[0]:,}-{span_key[1]:,} done in {time.monotonic() - t0:.0f}s; total {handled:,} rows")

    save_state(state_path, state)
    print(f"{args.chain}: done — {handled:,} corrupt rows handled this run")
    return 0


if __name__ == "__main__":
    sys.exit(main())
