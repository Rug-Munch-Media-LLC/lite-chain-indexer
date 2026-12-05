# The Chain Data System — what we are building and why

**Status:** canonical · **owner:** Rug Munch Media LLC Engineering · **updated:** 2026-11-16
**Audience:** any agent or engineer who touches chain ingestion, tracing, rugbrain, or the scanner.

Read this before changing anything in `lite-chain-indexer`, the BigLake/`query/` legs, or the
ClickHouse chain schemas. It records **intent**, because the code shows what exists and
nothing shows why.

---

## 1. The one-sentence goal

> Hold **no** chain history ourselves long-term: every supported chain's 90-day window
> lives permanently on B2, filled from the free public lakes and then rolled one day at a
> time. Local storage is live/hot only for scan access and is evicted once the day is
> proven on B2 — and we are never unable to answer a trace because a provider quota ran out.

Everything below is in service of that sentence.

---

## 2. The two-resource model (the thing most people get wrong)

There are **two separate resource classes**. They have different auth, different quotas,
different direction, and conflating them is the origin of most confusion here.

| | **RPC providers** | **Lake providers** |
|---|---|---|
| direction | write (into ClickHouse) | read only |
| job | fetch *fresh* blocks as they arrive | fill *historical* holes |
| auth | mostly keyless/freemium, some keys | 3 anonymous S3, 1 SQD key, 4 GCP service accounts |
| quota | per-endpoint rps + daily, enforced with bans/cooldowns | per-provider rps/daily/bytes, rotating |
| failure mode | provider bans us / rate-limits us | dataset does not cover the chain/window |
| lives in | `lite_indexer/rpc/` (76 modules) | `lite_indexer/lakes/` + `lite_indexer/query/` |

**RPC is the tap that keeps us current. Lakes are the hose that fills the past.**
A backfill that uses RPC is a backfill we paid for. A backfill that uses the lake is free.

---

## 3. The lake inventory — FILL sources (live, 2026-12-05)

This supersedes the earlier "5 providers" table, which undercounted by collapsing
multi-account providers into one rung each. Read from `lite_indexer/lakes/registry.py`
plus the deployed lite-indexer env file (key NAMES only, never values):

| source | kind | accounts | serves | limits |
|---|---|---|---|---|
| `bigquery` (GCP) | bigquery | **4 service-account projects** (`BIGQUERY_ACCOUNTS`) | eth transactions/token_transfers/blocks/contracts/logs, solana, plus 20 `crypto_*` public datasets | 1 rps / 1000 req / 1 TiB **per account** → ~4000 req/day |
| `aws-public-blockchain` | S3 anonymous | 1 | eth `token_transfers`, `traces` | 10 rps |
| `aws sonarx` ("Sonar") | S3 anonymous | 1 | base + arbitrum **full sets** (approvals, blocks, logs, receipts, traces, transactions, transfers, transactions_failed) | 10 rps |
| `goldsky` | subgraph/edge | **2 accounts** (`GOLDSKY_API_KEY` + `_2`, `GOLDSKY_EDGE_API_KEY` + `_2`) | per-chain subgraph datasets | per-account quota |
| `envio` / HyperSync | http | `ENVIO_API_TOKEN` + `ENVIO_RPC_TOKEN` | per-chain history, RPC-grade | free tier |
| `indexed.xyz` | clickhouse+goldsky | access/secret keys | free public ClickHouse service | keyless meter |
| `sqd` (Subsquid) | http/api | `SQD_API_KEY` | full-history EVM internals/traces | 2 rps, 5000/day |
| our ClickHouse | local | — | hot/live ingest for scan access | local disk only |
| B2 `rmi-chain-data` | object store | — | **the product: the 90-day rolling window** | permanent |

**RPC is a different resource class and a much larger estate** — `lite_indexer/rpc/`
carries the tap providers (ALCHEMY, ANKR, BLOCKPI ×14 chains, BLOCKVISION, CHAINLOV,
CHAINSTACK, DRPC, DWELLIR ×6 Hyperliquid, GETBLOCK, HELIUS, INFURA, LIQUIFY, MORALIS,
NODEREAL, NOWNODES, ONERPC, ONFINALITY, QUICKNODE, ROUTEMESH, SPECTRUM,
TENDERLY, THIRDWEB, TRONGRID, UNIBLOCK, W3NODE, WEBSHARE, RPC_PROXY). RPC keeps us
current; the lakes above fill the past. A backfill that uses RPC is a backfill we paid for.

---

## 3b. The fill gate — 90 days on B2 for ALL chains BEFORE daily indexing

Operator directive 2026-12-05, in order:

1. **Phase 1 — fill.** Every supported chain (`strategies.SUPPORTED_CHAINS`, 21 today)
   reaches **90/90 days on B2** at `biglake/<chain>/<dataset>/<day>/`, filled from the
   rotated lake sources above and normalised into the **canonical `archive_specs`
   schema** — the same tables LCI writes (`evm_transfers`, `internal_transfers`,
   `dex_events`; eth `token_transfers`, `traces`). Backfill and live ingest must be the
   same shape or the handover is a re-ingest.
2. **Phase 2 — rolling.** Only when every chain is 90/90, LCI runs daily: **add one day,
   remove one day**, so the 90-day window lives **permanently on B2**. Local ClickHouse
   holds live/hot only and is evicted once the day is proven in B2 (`lake-evict`;
   `KEPT_PRE_ARCHIVE` protects pre-archive days).
3. **The gate of record** is `lake-coverage --days 90 --target 90`: it exits 1 on any
   missing chain/dataset/day, and `lake-coverage.timer` (05:20) runs it daily with
   `OnFailure=alert-webhook.service`.

**Measured 2026-12-05 (B2 day directories present):**

| chain | evm_transfers | internal_transfers | dex_events | status |
|---|---|---|---|---|
| ethereum | `token_transfers` 90/90 · `traces` 90/90 | — | — | **DONE — the reference** |
| arbitrum | 32 | 5 | 15 | fill needed |
| polygon | 35 | — | 50 | fill needed |
| base | 25 | 27 | 14 | fill needed |
| bsc | 11 | — | 9 | fill needed |
| the other 16 supported chains | 0 | 0 | 0 | not started |

**Rotation rules for the fill:** per `(chain, dataset, day)` pick by capability, free
first — anonymous AWS / sonarx → Goldsky (×2) → BigQuery (×4 projects) → indexed.xyz →
SQD → Envio — bounded to 3 attempts per day with fallthrough, and record the winning
source in the day ledger so a re-fill is deterministic. **One chain at a time:** the
I/O gate fails above PSI-io 20 (measured 29.26 on 2026-12-05 with parallel exports).

### 3c. Chain × lake-provider matrix (evidence: the code maps + DATA-SOURCE-MATRIX.md)

**Serial inside a provider; parallel across providers.** Two chains from two providers
have different quotas — they may run at once. Two chains from the same provider share
one quota — they queue.

| chain | sonarx (AWS) | SQD portal | BigQuery | AWS public | HyperSync/Envio | other |
|---|---|---|---|---|---|---|
| ethereum | — | ✅ | ✅ `crypto_ethereum` | ✅ | ✅ (1) | — |
| base | ✅ full set | ✅ | — | — | ✅ (8453) | — |
| arbitrum | ✅ full set | ✅ | — | — | ✅ (42161) | — |
| polygon | — | ✅ | ✅ `crypto_polygon` | — | ✅ (137) | — |
| bsc | — | — | — | — | ✅ (56) | Goldsky edge ×2 |
| avalanche | — | ✅ | — | — | ✅ (43114) | — |
| optimism | — | ✅ | — | — | ✅ (10) | — |
| gnosis | — | ✅ | — | — | ✅ (100) | — |
| celo | — | ✅ | — | — | ✅ (42220) | — |
| zksync | — | ✅ | — | — | ✅ (324) | — |
| scroll | — | ✅ | — | — | ✅ (534352) | — |
| linea | — | ✅ | — | — | ✅ (59144) | — |
| mantle | — | ✅ | — | — | ✅ (5000) | — |
| metis | — | ✅ **only lake** | — | — | — | — |
| fantom | — | — | — | — | ✅ (250) | — |
| blast | — | — | — | — | ✅ (81457) | — |
| fraxtal | — | — | — | — | ✅ (252) | — |
| hyperliquid | — | — | — | — | ✅ (999) | DWELLIR RPC ×6 |
| robinhood | — | — | — | — | ✅ (**4663**, wired 2026-12-05) | — |
| solana | — | ✅ own decoder | ✅ `crypto_solana_mainnet_us` | — | — | — |
| tron | — | ✅ own decoder | — | — | ✅ (728126428) | — |

No supported chain is source-less in code after the robinhood wiring. `metis` has exactly
one lake (SQD), so its fill must not compete with another SQD chain for quota.

---

## 4. The cascade — order is the design

`QueryRouter._route_query` tries, in order:

```
ClickHouse  →  cold/B2 (parquet)  →  biglake/S3  →  envio  →  indexed.xyz  →  sqd  →  RPC
   free            free                 free          free        free         free    PAID
```

Each rung is free until the last. A rung is only skipped when it provably cannot help.

### 4a. Two switches, deliberately separate

- `ON_DEMAND_RPC_ENABLED` — the **paid** RPC leg.
- `LAKE_READ_ENABLED` — every **free** leg.

These were once the same switch, so an operator cutting RPC spend **silently lost every free
historical read**. That is fixed (`leg_gates.py`): you can now disable paid spend and keep all
free history. Both resolve `True` at runtime, and `env_flag()` defaults ON unless the value is
exactly `"0"` — so an unset variable never silently disables a leg.

### 4b. A partial gap is still a gap (fixed 2026-11-16)

`should_try_lake` used to return `False` the moment **any** row was present — reading "not
empty" as "done". That is the commonest backfill shape: ClickHouse holds 6 days of an 84-day
range, so the range is neither empty nor complete. The old rule sent the entire remainder to
the **paid** RPC leg while the free lake held exactly that history.

Now the caller's `limit` defines "enough": fewer rows than requested is a gap the lake may
fill. With no stated appetite, the previous contract is preserved so no other caller changes.

---

## 5. The daily cycle (what "operational" looks like)

1. **RPC leg** ingests new blocks continuously, rotating endpoints so no single provider is
   hammered: per-endpoint budgets (`rps=5`, `daily=5000`, preemptive at 80%), capability
   probing, ban/cooldown state, 3-endpoint consensus check for correctness.
2. **Archive** writes hour-partitioned parquet to B2:
   `b2-crypt-v2:chain-data/parquet/<chain>/<YYYY>/<MM>/<DD>/<HH>/`.
   Hour granularity, not day, because *"the day-granularity archive could not keep up with a
   chain that writes ~1M rows/hour"*. An hour is considered written only when its parquet row
   count equals ClickHouse `count()` for that hour — never a partial upload.
3. **Retention** — ClickHouse TTLs drop hot partitions once the archive exists.
   The invariant is explicit in `config/storage.py`: **a TTL must never outrun the archive
   pipeline.** `check-retention-drift.sh` diffs live TTLs against `RETENTION_POLICY` and fails
   on drift (currently 10/10 matching).
4. **Beyond the window** — anything older than hot retention is served from the lake cascade,
   so a caller asking for a 2-year-old transaction still gets an answer.

### Retention windows today

| table | days | anchor |
|---|---|---|
| `evm_transfers` | 30 | block_timestamp |
| `dex_events`, `internal_transfers`, `solana_transfers` | 90 | block_timestamp |
| `scam_addresses`, `wallet_labels`, `deployer_history` | 180 | first_seen / loaded / deployed |
| `evm_launches`, `solana_launches`, `tron_launches` | 365 | block_timestamp |

`evm_transfers` at 30 days is **below** the 90-day product target — flagged, not yet changed.

---

## 6. Why this exists: the intelligence layer

The data is not the product. It feeds three consumers:

- **rugbrain** — entity labels, scam/rug signals, wallet behaviour.
- **the scanner** — token safety, holder structure, deployer history.
- **tracing** — wallet/transaction lineage that answers "where did this come from".

**Entity labelling compounds.** Every trace we serve and every launch we index is another
labelled edge. The label set only grows, and it grows for free as a side effect of data we
were passing through anyway. That is the moat: commercial-grade tracing built on
data we already hold, at ~zero marginal cost.

Two rules follow, and they are not negotiable:

1. **Never pay for data we can get free.** RPC for new blocks, lakes for old ones.
2. **Never let a quota make us unable to answer.** If we do not hold it, a lake does.

---

## 7. Operating rules (learned the hard way)

- **The indexer being "up" is not the same as the indexer ingesting.** On 2026-11-16 only the
  NATS sidecar was running; the indexer itself was down and ClickHouse had been frozen at
  2026-10-23 for **24 days** while 18 chains reported gaps. Check `max(block_timestamp)`, not
  `docker ps`.
- **A backfill queue file that has not been written is not a progressing backfill.** Compare
  file mtime and the newest ingested block before believing progress.
- **Provenance columns must name the real writer.** `source DEFAULT 'subsquid'` survived the
  Subsquid retirement and lied about where rows came from; it is now `lite_indexer`. Every live
  row already carried the real value, so this was a documentation bug with a security smell.
- **One name per provider.** A duplicate bucket or a second config for the same job is drift,
  and drift is what makes "is it running?" unanswerable.

---

## 8. Current state (2026-11-16), honestly

| item | state |
|---|---|
| Indexer running | **yes** — restarted this day; ingesting live (verified newest block 18:16) |
| Backfill queues | loaded and moving again (bsc 237, solana 256, arbitrum 67 pending ranges) |
| Hot data per chain | **~6 days** (2026-10-17 → 10-24), not 90 — the 84-day gap is the open work |
| Retention | armed, 10/10 tables match policy |
| Lake providers | 5 registered, all legs enabled, 4 GCP projects rotating |
| Lake-for-partial-gap | fixed this day (see §4b) |
| Duplicate bucket | `rmi-chain-lake-90d` referenced **nowhere** in code; `rmi-chain-data` is the live one — **unverified, do not delete without checking contents** |

**The open task** is the 84 missing days. It is free if it runs through the lakes and expensive
if it falls through to RPC — which is exactly why §4b was fixed first.
