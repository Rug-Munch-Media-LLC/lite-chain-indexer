---
title: "LAKE-90D-ARCHITECTURE — the rolling 90-day lake, end to end"
type: explanation
status: canonical
owner: Rug Munch Media LLC Engineering
last_updated: 2026-12-05
---

# The rolling 90-day lake — complete design

One product: **90 days of chain data per chain, hot on the server for the recent
window, cold and provable in B2 for the full window, queryable from both.**
Every component below exists today unless a line says ADD; the status table is
measured, not aspirational.

The indexing methodology that moves a day through this design is canonical in
[`INDEXING-DAY-LIFECYCLE.md`](INDEXING-DAY-LIFECYCLE.md) — lake day → index →
prove → drop, once, with a proof at every gate.

## 1 · The four planes

```
 providers                server (Talos)                       B2 (authoritative archive)
┌──────────────┐   ┌──────────────────────────────┐   ┌──────────────────────────────────┐
│ public RPCs  │──▶│ ClickHouse hot window        │──▶│ rmi-chain-data/biglake/<chain>/  │
│ sonarx lake  │   │ default.<tables> per chain   │   │   <table>/date=YYYY-MM-DD/       │
│ SQD portal   │   │ (rolling, evictable)         │   │   data.parquet                  │
│ BigQuery pub │   └──────────────────────────────┘   │ + parquet/<chain>/ (legacy)      │
└──────────────┘                                      │ + rmi-chain-lake-90d/parquet/    │
         ▲                                            └──────────────────────────────────┘
         │  live queries (query / lake.read)                     ▲
         └────────────── covered by: hot window (recent) ────────┘ (older, via DuckDB over B2)
```

- **Live plane** — the indexer (`lite-indexer --daemon/--backfill`) writes ClickHouse
  from rotating RPC pools (per-domain rps + getLogs caps, overlay-configured).
- **Lake plane** — one publisher per source family writes daily Parquet partitions
  to B2 and **proves the byte count** before anything local is released.
- **Query plane** — recent data from ClickHouse; older data through
  `lite_indexer/lake/read.py` / `biglake_source` (DuckDB over B2). One API, two
  tiers, no silent gap: `lake_coverage.py` fails when a day is missing.
- **Delivery plane** — CI/CD gates and the release of lite-chain-indexer itself
  (§7), governed by `standards/fleet/AI-FORWARD-STACK-2026.md`.

## 2 · Paths and owners (the whole map, no second source)

| thing | path | owner |
|---|---|---|
| hot tables | ClickHouse `default.*` (`traces` monthly-partitioned; per-chain tables) | indexer |
| ETH lake (90d) | `rmi-chain-data/biglake/ethereum/{token_transfers,traces}/date=…` | `biglake_source backfill --to-b2` |
| generic lake (90d) | `rmi-chain-data/biglake/<chain>/<table>/date=…` | same publisher, per-chain adapter (ADD: base/arb/bsc/polygon/solana) |
| dataset lake | `rmi-chain-lake-90d/parquet/<chain>/<dataset>/<date>/` | lake runners (deployer_events, evm_launches, …) |
| legacy daily | `rmi-chain-data/parquet/<chain>/<date>/` | frozen 2026-10-24; retire after parity |
| coverage gate | `scripts/lake_coverage.py` | fails under target, per chain/dataset/day |
| eviction gate | `scripts/lake_evict.py` | drops a CH partition only when B2 proves every day |
| retention | B2 lifecycle 90d hide → +1d delete on `parquet/ biglake/ jsonl/ snapshots/ archive/` | bucket policy |
| ops status | `b2-retention-status.service`, `archive-export.service` | systemd |

## 3 · The day lifecycle (exactly once, in this order)

1. **Index** the day (RPC pools) or **fill** it from a lake provider
   (`fill-eth` → BigQuery; `lake-backfill` → sonarx; `sqd-fill` → SQD portal;
   `fill-solana` → BigQuery Solana).
2. **Verify locally**: row counts + attestations (`attestations/<chain>-<from>-<to>.json`).
3. **Export** the day to Parquet (`biglake_source backfill --dates D`).
4. **Publish** to B2 with byte-count verification (`lake.publish.publish`).
5. **Release the local copy**: staging parquet torched by the publisher
   (`--keep-local` off), and the ClickHouse partition released by
   `lake_evict.py --drop` once the whole partition is older than
   `--local-keep-days` (default 14) **and** every day in it is proven in B2.
6. **B2 lifecycle** deletes the object on day 90 (+1). Nothing older than 90 days
   exists anywhere; nothing newer than 14 days exists only on the server.

## 4 · Provider rotation and cost guards

| chain | fill source | command | guard |
|---|---|---|---|
| ethereum | BigQuery public `crypto_ethereum` | `fill-eth --tables token_transfers,traces` | 1.1 GiB/day measured; `--max-scan-gib` + 1 TiB/month free tier; `BIGQUERY_PROJECT_ID` required (billing) |
| base, arbitrum | AWS sonarx lake (`biglake`) | `lake-backfill --chain base` | dry-run counts first (base 2026-09-06 = 12.47 M transfers) |
| bsc, polygon, others | SQD portal | `sqd-fill --chain … --from-block … --to-block …` | exact-range only, no scan cost |
| solana | GCP BigLake `crypto_solana_mainnet_us` | `fill-solana` | scan guard as ETH |
| all | live RPC pools | indexer | per-domain rps/getLogs caps from the private overlay |

Rotation rule: the fill path never touches RPC pools, and the live path never
reads a lake provider. A provider outage degrades one plane, never both.

## 5 · Rollout state (measured 2026-12-05) and the order

| chain | biglake 90d | live CH | next action |
|---|---|---|---|
| **ethereum** | **DONE — 90/90 days, contiguous, both `token_transfers` and `traces`** (2026-09-06 … 12-04) | fill running (BigQuery → CH) | keep the daily loop; eviction armed |
| base | 0/90 | fill started (sonarx; 12.47 M transfers for one day) | complete a single day end-to-end, then loop 90 |
| arbitrum | 0/90 | — | same as base |
| bsc, polygon | 0/90 | — | SQD range fill |
| solana | 0/90 | — | BigQuery `fill-solana` |
| others (23 dirs exist) | 0/90 | — | after the five above |

Order is deliberate: one chain is proven end-to-end (ETH), the next is proven
per-day (base), then each new chain repeats the same six steps of §3 with its own
adapter. A chain is "done" only when `lake_coverage`-style proof shows 90/90
contiguous days **and** the B2 lifecycle is confirmed on its prefix.

## 6 · The server-hosted (live) half

- **Hot window**: `--local-keep-days 14` (default in `lake_evict.py`). Recent
  data stays in ClickHouse for live queries and dashboards; everything older is
  served from B2 through the query plane.
- **Disk is bounded by construction**: publish (verified) → evict (proven) →
  lifecycle (90d). The server never holds a rolling archive, and the archive is
  never the only copy while the server still needs it.
- **Monthly partition reality**: `default.traces` is partitioned `toYYYYMM`.
  Eviction granularity is therefore a month; a month with any hot day stays whole
  and the script reports `KEPT_HOT`. Per-day tables evict per day. This is why
  the script reads `partition_key` instead of assuming.
- **Unproven never deletes**: if a single day of a partition is absent from B2,
  the partition is `KEPT_UNPROVEN` and the run exits 1.

## 7 · CI/CD for this repository (governed, not bespoke)

- Gates come from `standards` per `fleet/AI-FORWARD-STACK-2026.md`: ruff, mypy
  budget, **complexipy on the diff**, **import-linter** module contracts,
  pytest, **diff-cover ≥ 80 % on changed lines**, semgrep, gitleaks,
  osv-scanner, **actionlint + zizmor** on the workflows. Line-count ratchets are
  advisory; **public functions per module is the structural gate** (1).
- One reusable workflow (`standards/ci/gates.yml`) is called by a thin, SHA-pinned
  caller; no vendored gate copies (the antipattern/structure scripts in this repo
  are legacy and get deleted as the caller migration lands).
- Delivery of the lake jobs themselves is **systemd timers + scripts in this
  repo**, never `/tmp`: publish (daily), coverage (daily, fails), evict (daily,
  proven-only), retention status (existing service).

## 8 · Runbook — the commands that do the work

```bash
# one day, Ethereum, from BigQuery into ClickHouse (free estimate first)
lite-indexer fill-eth --from-date 2026-09-06 --to-date 2026-09-06 \
  --tables token_transfers --estimate
GOOGLE_APPLICATION_CREDENTIALS=$GOOGLE_APPLICATION_CREDENTIALS \
BIGQUERY_PROJECT_ID=<billing-project> \
  lite-indexer fill-eth --from-date 2026-09-06 --to-date 2026-09-06 \
  --tables token_transfers

# publish a day to B2 (idempotent; torches local staging on success)
python -m lite_indexer.query.biglake_source backfill \
  --table token_transfers --dates 2026-09-06 --to-b2

# prove coverage, then release local space (dry-run first)
python3 scripts/lake_coverage.py --chain ethereum
python3 scripts/lake_evict.py --chain ethereum --table traces
python3 scripts/lake_evict.py --chain ethereum --table traces --drop
```

