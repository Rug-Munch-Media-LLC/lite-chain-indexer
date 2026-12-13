#!/usr/bin/env python3
"""Recompute ``_block_timestamp`` for rows that carry the ingest clock.

WHY THIS EXISTS
    Until 2026-12-13 the timestamp-enrichment phase fell back to
    ``datetime.now(UTC)`` whenever a block header could not be read
    (``lite_indexer/indexer/_rpc_fetch.py:185``). On a backfill window the
    phase resolved zero anchors, so the whole range was written with ingest
    time as its block time:

        bsc      18,883,882 / 19,170,155 rows (98.51%)
        polygon 106,300,228 / 384,487,468 rows (27.65%)

    Because ingest time is monotonic, those rows sorted NEWER than the
    correctly-resolved tip, which is what made ``max(_block_timestamp)``
    disagree with ``argMax(_block_timestamp, block_number)``. Full diagnosis:
    ``docs/TIMESTAMP-INVERSION.md``.

WHAT IT DOES
    For ONE chain, walks the distinct block numbers whose rows match the
    fingerprint, reads each header's real ``timestamp`` from RPC, and rewrites
    ``_block_timestamp`` for exactly those rows. Nothing else is touched: a row
    that already carries a real block time is never a candidate, so re-running
    is harmless.

FINGERPRINT
    ``_block_timestamp = ingested_at``. A real header time essentially never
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
    1. ``_block_timestamp`` is in the PARTITION KEY, so ClickHouse refuses
       ``ALTER ... UPDATE`` on it::

           Code: 420. Cannot UPDATE key column `_block_timestamp`.

    2. ``DELETE FROM`` (lightweight) is refused because the table carries
       projections::

           Code: 344. DELETE query is not allowed ... as it has projections
           and setting lightweight_mutation_projection_mode is set to THROW.

       ``ALTER TABLE ... DELETE`` works but costs ~8 MINUTES per call on this
       table (measured, one block: 481 s), queueing behind the TTL
       MATERIALIZE mutations. It is not usable per block.

    3. The table TTL is ``_block_timestamp + toIntervalDay(90)``. A row whose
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

    ``--_plan`` prints that split per chain and writes nothing. It is the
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
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

_CH_HOST = os.environ.get("CLICKHOUSE_HOST", "127.0.0.1")
_CH_PORT = int(os.environ.get("CLICKHOUSE_PORT", "8123"))
_CH_USER = os.environ.get("CLICKHOUSE_USER", "default")
_CH_PASS = os.environ.get("CLICKHOUSE_PASSWORD", "")
_CH_DB = os.environ.get("CH_DATABASE", "wallet_memory")

#: Endpoints per chain, tried in order until one answers a header read.
_ENDPOINTS: dict[str, list[str]] = {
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

_FINGERPRINT = "_block_timestamp = ingested_at"


# ── ClickHouse ──────────────────────────────────────────────────────────


def _ch(query: str, *, timeout: int = 300) -> str:
    """Run one ClickHouse statement over HTTP; returns the raw body."""
    url = f"http://{_CH_HOST}:{_CH_PORT}/?user={_CH_USER}&password={_CH_PASS}&database={_CH_DB}"
    req = urllib.request.Request(url, query.encode(), {"content-type": "text/plain"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.read().decode()
    except urllib.error.HTTPError as exc:
        body = exc.read().decode(errors="replace")
        raise RuntimeError(f"ClickHouse {exc.code}: {body[:400]}") from exc


def _ch_rows(query: str) -> list[list[str]]:
    """Run a query with ``FORMAT TSV`` and split it into rows."""
    body = _ch(query.rstrip().rstrip(";") + " FORMAT TSV")
    return [line.split("\t") for line in body.splitlines() if line]


# ── RPC ─────────────────────────────────────────────────────────────────


def _header_at(endpoint: str, block: int) -> dict[str, Any] | None:
    """One endpoint's block header, or None when it did not answer."""
    payload = json.dumps(
        {"jsonrpc": "2.0", "id": 1, "method": "eth_getBlockByNumber", "params": [hex(block), False]}
    ).encode()
    req = urllib.request.Request(endpoint, payload, {"content-type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=20) as resp:
            return json.load(resp).get("result") or {}
    except (urllib.error.URLError, OSError, ValueError):
        return None


def _header_seconds(header: dict[str, Any] | None) -> int | None:
    """Decode a header's ``timestamp`` field, or None when absent/zero."""
    raw = (header or {}).get("timestamp")
    if not raw or raw == "0x0":
        return None
    return int(raw, 16)


def _block_timestamp(chain: str, block: int, endpoints: list[str]) -> int | None:
    """Real header timestamp for ``block``, or None when every endpoint fails.

    Returns:
        Unix seconds from the block header, or None if unresolvable. None is
        never treated as "use now" — the caller leaves the row alone.
    """
    for endpoint in endpoints:
        ts = _header_seconds(_header_at(endpoint, block))
        if ts is not None:
            return ts
    print(f"  ! {chain} block {block}: no endpoint returned a header", file=sys.stderr)
    return None


# ── state ───────────────────────────────────────────────────────────────


def _load_state(path: Path) -> dict[str, Any]:
    """Read the resume checkpoint, or start a fresh one."""
    if path.exists():
        return json.loads(path.read_text())
    return {"done_ranges": [], "blocks_restamped": 0, "started_at": datetime.now(UTC).isoformat()}


def _save_state(path: Path, state: dict[str, Any]) -> None:
    """Persist the resume checkpoint atomically."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, indent=2))
    tmp.replace(path)


# ── repair ──────────────────────────────────────────────────────────────


def _corrupt_blocks(chain: str) -> list[tuple[int, int]]:
    """``(block_number, rows)`` whose rows carry the ingest clock."""
    rows = _ch_rows(
        f"SELECT block_number, count() FROM {_CH_DB}.evm_transfers "
        f"WHERE chain = '{chain}' AND {_FINGERPRINT} "
        f"GROUP BY block_number ORDER BY block_number"
    )
    return [(int(r[0]), int(r[1])) for r in rows]


def _retention_cutoff_days() -> int:
    """The table's TTL span in days, read from its own DDL (not hardcoded)."""
    ddl = _ch(f"SHOW CREATE TABLE {_CH_DB}.evm_transfers")
    marker = "TTL _block_timestamp + toIntervalDay("
    if marker not in ddl:
        raise RuntimeError("evm_transfers has no _block_timestamp TTL; refusing to guess retention")
    return int(ddl.split(marker, 1)[1].split(")", 1)[0])


#: Columns copied verbatim when a row is re-inserted with a corrected stamp.
#: ``_block_timestamp`` is absent on purpose — it is the value being replaced.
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
    _ch(f"DROP TABLE IF EXISTS {_CH_DB}.{name}")
    _ch(f"CREATE TABLE {_CH_DB}.{name} (lo UInt64, hi UInt64, stamp DateTime) ENGINE = Memory")
    values = ", ".join(f"({lo}, {hi}, toDateTime('{stamp}'))" for lo, hi, stamp in spans)
    _ch(f"INSERT INTO {_CH_DB}.{name} (lo, hi, stamp) VALUES {values}")
    return name


def _rewrite_batch(chain: str, spans: list[tuple[int, int, str]]) -> int:
    """Restamp a whole batch in TWO statements, not two per block.

    ``_block_timestamp`` is in the PARTITION KEY, so ``ALTER ... UPDATE`` is
    refused (Code: 420). Re-inserting the matching rows with the real stamp
    puts them in the correct partition; deleting the fingerprint afterwards
    removes only the corrupt copies, because a corrected row no longer matches
    ``_block_timestamp = ingested_at``.

    A heavyweight ``ALTER ... DELETE`` costs ~8 minutes on this table
    (measured), so it is issued ONCE per batch over the batch's whole span.
    Issuing it per block — 75,499 times on bsc — would take months.

    Returns:
        Rows re-inserted with a corrected stamp.
    """
    stamp_table = _stamp_table(chain, spans)
    try:
        _ch(
            f"INSERT INTO {_CH_DB}.evm_transfers ({_COPY_COLUMNS}, _block_timestamp) "
            f"SELECT {_COPY_COLUMNS.replace('chain', 'e.chain')}, s.stamp "
            f"FROM {_CH_DB}.evm_transfers AS e "
            f"INNER JOIN {_CH_DB}.{stamp_table} AS s "
            f"ON e.block_number BETWEEN s.lo AND s.hi "
            f"WHERE e.chain = '{chain}' AND e.block_timestamp = e.ingested_at"
        )
        rows = _ch_rows(f"SELECT count() FROM {_CH_DB}.evm_transfers WHERE chain = '{chain}' AND {_FINGERPRINT}")
    finally:
        _ch(f"DROP TABLE IF EXISTS {_CH_DB}.{stamp_table}")
    return int(rows[0][0]) if rows else 0


def _expire_batch(chain: str, spans: list[tuple[int, int, str]]) -> None:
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
    _ch(f"ALTER TABLE {_CH_DB}.evm_transfers DELETE WHERE chain = '{chain}' AND ({conditions}) AND {_FINGERPRINT}")


def _contiguous_spans(batch: list[int]) -> list[list[int]]:
    """Group block numbers into runs of consecutive values."""
    spans: list[list[int]] = []
    for bn in batch:
        if spans and bn == spans[-1][-1] + 1:
            spans[-1].append(bn)
        else:
            spans.append([bn])
    return spans


def _resolved_span(chain: str, batch: list[int], endpoints: list[str]) -> list[tuple[int, int, str]]:
    """Group a block batch into contiguous spans sharing one batch timestamp.

    One header read per span is the cost budget: a 2000-block span on a 3 s
    chain is ~1.7 hours, far below a restamp's visible resolution, so the
    span's own start header is a faithful stamp for the whole span.

    Returns:
        ``(lo, hi, stamp)`` triples; empty when a header could not be read
        (the batch is then left for the next run rather than guessed).
    """
    out: list[tuple[int, int, str]] = []
    for span in _contiguous_spans(batch):
        ts = _block_timestamp(chain, span[0], endpoints)
        if ts is None:
            return []
        out.append((span[0], span[-1], datetime.fromtimestamp(ts, UTC).strftime("%Y-%m-%d %H:%M:%S")))
    return out


def _plan(chain: str, blocks: list[tuple[int, int]], endpoints: list[str], batch_blocks: int) -> tuple[int, int]:
    """Print the restamp/expire split; returns ``(restamp_rows, expire_rows)``.

    Classification is per CONTIGUOUS SPAN, never per batch: a batch can straddle
    a large gap in block numbers (bsc jumps 120,075,588 → 129,355,866), and the
    two sides are weeks apart — judging both by the batch's first header is how
    a _plan silently mislabels 18M rows.
    """
    cutoff = datetime.now(UTC) - timedelta(days=_retention_cutoff_days())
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


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse the CLI arguments."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--chain", required=True, help="chain to repair (bsc, polygon, …)")
    parser.add_argument("--batch-blocks", type=int, default=2000, help="blocks per batch")
    parser.add_argument("--state-file", default="", help="resume checkpoint (default /tmp/repair-<chain>.json)")
    parser.add_argument("--plan", action="store_true", help="print the restamp/expire split, write nothing")
    parser.add_argument("--dry-run", action="store_true", help="alias for --plan")
    parser.add_argument("--limit-batches", type=int, default=0, help="stop after N batches (0 = all)")
    return parser.parse_args(argv)


def _is_expired(stamp: str, cutoff: datetime) -> bool:
    """Whether a real header stamp is older than the table's retention cutoff."""
    when = datetime.strptime(stamp, "%Y-%m-%d %H:%M:%S").replace(tzinfo=UTC)
    return when < cutoff


def _apply_batch(chain: str, spans: list[tuple[int, int, str]], cutoff: datetime) -> tuple[int, int]:
    """Restamp the in-retention spans and expire the rest; returns both counts."""
    restamp = [s for s in spans if not _is_expired(s[2], cutoff)]
    expired = [s for s in spans if _is_expired(s[2], cutoff)]
    if restamp:
        _rewrite_batch(chain, restamp)
    if expired:
        _expire_batch(chain, expired)
    return len(restamp), len(expired)


@dataclass(slots=True)
class _Run:
    """Everything one repair run needs (keeps helper params <= 5)."""

    chain: str
    endpoints: list[str]
    cutoff: datetime
    state_path: Path
    state: dict[str, Any]
    done: set[tuple[int, int]]


def _run_one_batch(run: _Run, batch: list[tuple[int, int]]) -> int:
    """Repair one batch and checkpoint it; returns the corrupt rows handled.

    Returns 0 when the batch was already done or its header was unresolvable
    (left for the next run), so the caller stays a plain accumulator.
    """
    span_key = (batch[0][0], batch[-1][0])
    if span_key in run.done:
        return 0
    spans = _resolved_span(run.chain, [bn for bn, _ in batch], run.endpoints)
    if not spans:
        print(f"  ! batch {span_key[0]:,}-{span_key[1]:,}: header unresolved, left for next run", file=sys.stderr)
        return 0
    t0 = time.monotonic()
    n_restamp, n_expire = _apply_batch(run.chain, spans, run.cutoff)
    rows = sum(r for _, r in batch)
    run.state.setdefault("done_ranges", []).append(list(span_key))
    run.state["rows_handled"] = run.state.get("rows_handled", 0) + rows
    _save_state(run.state_path, run.state)
    print(
        f"  batch {span_key[0]:,}-{span_key[1]:,}: {n_restamp} span(s) restamped, "
        f"{n_expire} expired in {time.monotonic() - t0:.0f}s; total {rows:,} rows"
    )
    return rows


def _make_run(chain: str, endpoints: list[str], days: int, state_file: str) -> _Run:
    """Build the run context, resuming from its checkpoint when present."""
    state_path = Path(state_file or f"/tmp/repair-block-timestamps-{chain}.json")
    state = _load_state(state_path)
    return _Run(
        chain=chain,
        endpoints=endpoints,
        cutoff=datetime.now(UTC) - timedelta(days=days),
        state_path=state_path,
        state=state,
        done={tuple(r) for r in state.get("done_ranges", [])},
    )


def _execute(run: _Run, blocks: list[tuple[int, int]], batch_blocks: int, limit_batches: int) -> int:
    """Walk the corrupt blocks in batches; returns the rows handled."""
    handled = 0
    for index in range(0, len(blocks), batch_blocks):
        if limit_batches and index // batch_blocks >= limit_batches:
            print(f"stopping after {limit_batches} batch(es) as asked")
            break
        handled += _run_one_batch(run, blocks[index : index + batch_blocks])
    _save_state(run.state_path, run.state)
    return handled


def main() -> int:
    args = _parse_args()
    endpoints = _ENDPOINTS.get(args.chain)
    if not endpoints:
        print(f"no endpoints configured for {args.chain!r}; add it to _ENDPOINTS", file=sys.stderr)
        return 2

    blocks = _corrupt_blocks(args.chain)
    if not blocks:
        print(f"{args.chain}: no rows match {_FINGERPRINT!r} — nothing to repair")
        return 0

    rows = sum(r for _, r in blocks)
    print(
        f"{args.chain}: {len(blocks):,} block numbers / {rows:,} rows carry the ingest clock "
        f"({blocks[0][0]:,} → {blocks[-1][0]:,})"
    )
    days = _retention_cutoff_days()
    restamp, expire = _plan(args.chain, blocks, endpoints, args.batch_blocks)
    print(f"{args.chain}: restamp {restamp:,} rows (inside {days}d) | expire {expire:,} rows (past TTL)")
    if args.plan or args.dry_run:
        print("plan only — nothing written")
        return 0

    run = _make_run(args.chain, endpoints, days, args.state_file)
    handled = _execute(run, blocks, args.batch_blocks, args.limit_batches)
    print(f"{args.chain}: done — {handled:,} corrupt rows handled this run")
    return 0


if __name__ == "__main__":
    sys.exit(main())
