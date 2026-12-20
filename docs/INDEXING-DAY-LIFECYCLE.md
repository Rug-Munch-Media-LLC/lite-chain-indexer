---
title: "INDEXING-DAY-LIFECYCLE — the single indexing methodology"
type: explanation
status: canonical
owner: Rug Munch Media LLC Engineering
last_updated: 2026-12-20
---

# Indexing by day — the cutover policy

This is the **one** indexing methodology for chain data. It replaces the old
order of operations ("index everything into ClickHouse on the server, then upload
each day to B2, then delete the day on the server"). From 2026-12-20 a day is a
**unit that moves through a fixed lifecycle**, and every step has a proof.

Detail lives in the companion docs and is not restated here:

- `LAKE-90D-ARCHITECTURE.md` — the four planes, paths, rollout state
- `RPC-DAY-FILL.md` — re-deriving a chain-day from RPCs when no source produced it
- `SQD-BIGLAKE-B2.md` — which source is which (SQD / BigLake / B2 are never interchangeable)
- `CLICKHOUSE_RETENTION.md` — hot window classes and the archive-before-drop rule
- `B2-PERMANENCE.md` — bucket layout, no rclone-crypt for chain data

## 1 · The policy in one line

> **Upload the day, index the day, prove the day, delete the day — in that order,
> once, with a proof at every gate; the RPC pools rotate so indexing never stops;
> if a pool is down the chain's lake provider catches the day up.**

## 2 · The old path vs the cutover

| | old (replaced) | cutover (this policy) |
|---|---|---|
| order | index → CH → export day → B2 → delete CH day | **lake day exists → index the day → prove → drop the CH day** |
| truth | ClickHouse was primary; B2 the backup | **B2 lake is the authoritative day**; ClickHouse is a rolling hot window |
| deletion | delete after upload, verified by the uploader | delete only when `lake_coverage` proves the day in B2 (`lake_evict.py --drop`) |
| export | host cron script (root copy) + systemd unit (repo copy) — **drifted** | one job, **dockerized**: `docker exec rmi-lite-indexer lite-indexer export-parquet …` |
| catch-up | ad-hoc `lake-backfill` runs | per-chain lake provider is the defined fallback for that chain |

## 3 · The day lifecycle (states and gates)

```
  LAKE        a day exists for <chain> in B2 (provider upload, or rpc-fill-day)
   │  gate: manifest + byte count (archive unit_writer verify-then-upload)
   ▼
  INDEXED     lite-indexer has the day's rows in ClickHouse (RPC pools, or fill from lake)
   │  gate: attestations/<chain>-<from>-<to>.json + row counts; day-dated by block_timestamp
   ▼
  PROVEN      the day is complete and contiguous: `scripts/lake_coverage.py --chain <c>` passes
   │  gate: coverage proof for every day of the partition
   ▼
  EVICTED     the ClickHouse day/partition is dropped (`scripts/lake_evict.py --drop`)
   │
   ▼
  EXPIRED     B2 lifecycle hides at 90 days, deletes at +1 (bucket policy)
```

Rules that make the lifecycle safe:

1. **Nothing unproven is deleted.** A partition missing any B2-proven day stays
   `KEPT_UNPROVEN` and the evict run exits non-zero.
2. **A day is dated by the chain, not the ingest clock** (the `RPC-DAY-FILL`
   defect): `block_timestamp` decides the date; a unit whose rows drifted to
   another date must fail, not count itself correct.
3. **Archive-before-drop.** TTL/eviction never outruns the archive; a stalled
   publisher pauses deletion, never drops data.
4. **One writer per table.** No second fetcher, parser, writer or insert SQL —
   reuse `fill/*`, `archive/unit_writer`, `storage/clickhouse`.

## 4 · RPC rotation — indexing never stops

- Every RPC account (free + freemium) is in the pool; the per-domain rps and
  `eth_getLogs` caps come from the private overlay (documented in
  `RPC-PROVIDER-MATRIX.md`, `RPC-POOL-CAPACITY.md`, `RPC-PROVIDER-AUDIT.md`,
  `RPC-PROVIDER-HEALTH.md`), never hard-coded per key.
- Rotation is capability-aware: an endpoint that cannot serve a range is skipped
  for that range (measured pool, not guesses). A rate-limited provider cools and
  returns; it is not removed forever.
- **Fallback** is per chain and explicit: if the live pools cannot advance a
  chain, the chain's lake provider fills the gap (BigQuery/Sonarx/SQD per
  `SQD-BIGLAKE-B2.md` and `LAKE-90D-ARCHITECTURE.md` §4), and the day re-enters
  the lifecycle at INDEXED.
- The fill path never touches RPC pools; the live path never reads a lake
  provider — a provider outage degrades one plane, never both.

## 5 · One home for the jobs (no drift)

- The lite-indexer image carries the CLI (`export-parquet`, `integrity-check`,
  `fill-eth`, `sqd-fill`, `lake-backfill`, `fill-solana`). Scheduled work is
  **`docker exec rmi-lite-indexer lite-indexer …`** from a systemd timer — one
  version, the image built from this repo.
- **No host-side copy** of the export script, no host `python -m lite_indexer`,
  no per-host cron line. A host script is drift by definition: the copy that
  ran on Talos (`/root/scripts/lite-indexer-parquet-daily.sh`) had diverged from
  the repo copy by ~315 lines.
- Timers, in dependency order: export (hourly/day) → coverage (daily, fails) →
  evict (daily, proven-only). One timer per job; delete duplicates.

## 6 · Backtest (run before claiming a change to the lifecycle)

```bash
# the day is complete and contiguous in B2 (fails on a missing day)
python3 scripts/lake_coverage.py --chain <chain>

# the evict decision, dry-run first: what would be dropped is proven
python3 scripts/lake_evict.py --chain <chain> --table <table>

# one day end-to-end from RPCs when no lake day exists
python3 scripts/rpc-fill-day.py --chain <chain> --date YYYY-MM-DD --dry-run
python3 scripts/rpc-fill-day.py --chain <chain> --date YYYY-MM-DD
```

A change to this methodology lands with: the coverage gate passing on the
touched chain, the evict dry-run listing only proven days, and this document
updated in the same commit.

## 7 · B2-first access and the go-switch gate

The destination is **B2-first for all wallet on-chain data** — the server is a
cache, never the source of truth, and the consumer apps (rugmunchbot,
rugscanner) read through the lake (B2 Parquet / `lite_indexer/lake/read.py`)
for **live data as well as history**. Nothing should require the server to
hold a full copy of chain state.

The live indexer is behind a **go switch** until the lake can carry the reads:

1. **90-day backfill first.** Every chain reaches 90/90 contiguous days in the
   lake (`scripts/lake_coverage.py --chain <c>` passes) before the live daemon
   is turned back on.
2. **Fill comes from the lake providers**, not from server-resident
   ingestion: BigQuery (`fill-eth`, `fill-solana`), sonarx (`lake-backfill`),
   SQD (`sqd-fill`), per `SQD-BIGLAKE-B2.md` and `LAKE-90D-ARCHITECTURE.md` §4;
   missing days come from RPCs via `rpc-fill-day.py` — the chain is the last
   resort, not the first.
3. **Consumers read B2 even when data is fresh.** A read that would go to
   ClickHouse instead resolves via the lake reader when the day is proven in
   B2; ClickHouse is only a short hot window, and its deletion never leaves a
   hole because the lake day is already there.
4. **Server clutter stays out of the path.** Where an MCP/RAG artifact can be
   stored in B2 and read from there, it is: upload on write, read from B2 (the
   daily backups remain for the things that cannot move off-server yet).
5. **The go switch** is an explicit, recorded step (who turned the daemon back
   on, on which date, with the coverage proof for every chain attached). Until
   then the daemon is stopped — a server that is not needed to serve reads
   should not burn CPU indexing them.

