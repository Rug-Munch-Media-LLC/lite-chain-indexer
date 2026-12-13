"""Ingest one staged day's rows into ClickHouse through the existing writer.

The writer (:meth:`lite_indexer.storage.clickhouse.ClickHouseWriter.write_transfers`)
already owns the parts that make a replay safe: in-batch dedup on
``(block_number, tx_hash, log_index)``, the ClickHouse existence check that makes
a re-fetch idempotent, the ``tx_log_key`` column that lets ReplacingMergeTree
collapse a duplicate at merge time, and a fail-CLOSED policy on an outage. This
module supplies only the shape translation: the archive's column names to the
writer's event dicts.

Nothing here issues SQL against ``evm_transfers`` for writes — a second insert
path would be a second place the dedup key can drift.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from lite_indexer.logging import get_logger
from lite_indexer.storage.clickhouse import ClickHouseWriter

logger = get_logger(__name__)

#: Events per writer call. The writer holds a batch in memory and checks its
#: dedup keys in one windowed query, so this is a memory/round-trip trade: large
#: enough that the dedup query is amortised, small enough that a bsc day does not
#: sit in RAM.
BATCH_EVENTS = 20_000


def _event(row: dict[str, Any], source: str) -> dict[str, Any]:
    """Archive row → the writer's event dict (its only public ingest shape)."""
    return {
        "type": "transfer",
        "chain": row["chain"],
        "blockNumber": int(row["block_number"]),
        "blockTimestamp": row["block_timestamp"],
        "txHash": row["tx_hash"],
        "logIndex": int(row["log_index"]),
        "from": row["from_address"],
        "to": row["to_address"],
        "tokenAddress": row["token_address"],
        "value": str(row["value"]),
        "source": source,
    }


def _batches(stage: Path, source: str) -> Iterator[list[dict[str, Any]]]:
    batch: list[dict[str, Any]] = []
    with stage.open(encoding="utf-8") as fh:
        for line in fh:
            if not line.strip():
                continue
            batch.append(_event(json.loads(line), source))
            if len(batch) >= BATCH_EVENTS:
                yield batch
                batch = []
    if batch:
        yield batch


def ingest_day(chain: str, stage: Path, *, source: str) -> int:
    """Write every staged row; return the rows ClickHouse accepted.

    Returns the count the writer reports HANDLED — inserted rows plus rows that
    were already durable. A re-run therefore reports the day as handled while
    inserting nothing, which is the behaviour the sync loop's data-loss guard
    depends on.
    """
    writer = ClickHouseWriter()
    handled = 0
    for batch in _batches(stage, source):
        handled += writer.write_transfers(chain, batch)
    logger.info("rpc_day_ingested", chain=chain, rows=handled)
    return handled
