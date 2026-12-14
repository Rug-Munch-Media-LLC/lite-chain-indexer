# BACKFILL-PER-CHAIN.md — the 90-day verdict for each chain

**Status:** decision · owner: Rug Munch Media LLC Engineering · measured 2026-12-14
**Question answered:** for every chain, is a 90-day archive obtainable from a source we
already hold, and what exactly is missing — depth, throughput, or a run?

All three numbers per chain are **measured**, not inferred:

| column | how it was measured | command |
|---|---|---|
| days in ClickHouse | `uniqExact(toDate(block_timestamp))` per chain, max across the three tables | `docker exec -i rmi-clickhouse clickhouse-client --query "SELECT chain, uniqExact(toDate(block_timestamp)) FROM wallet_memory.<t> GROUP BY chain"` |
| days in B2 | date-prefix count under `rmi-chain-lake-90d/parquet/<chain>/<table>/`, window 2026-09-15..2026-12-13 | `rclone lsf --dirs-only rugmunch-b2:rmi-chain-lake-90d/parquet/<chain>/<table>/` |
| achievable from source | source-adapter chain maps in `lite_indexer/query/{sqd,envio,btc,bigquery}_source.py` | read, not assumed |

---

## Three corrections to the brief (evidence first)

1. **BTC is not ABSENT.** The path exists in this repo and is tested:
   `lite_indexer/query/btc_source.py` reads `s3://aws-public-blockchain/v1.0/btc`
   (day-partitioned parquet, genesis→today) via DuckDB `httpfs`, and
   `lite_indexer/query/btc_backfill.py` publishes each day through
   `archive.write_unit` with existence + row-count verification. The B2 prefix
   `rmi-chain-lake-90d/parquet/btc/` **exists and is empty** — zero datasets. BTC is
   therefore *an export run nobody has started*, not a chain with no path.

2. **`lake_coverage.py` prints present days, not gaps.** `scripts/lake_coverage.py:74`
   is `"days": len(have)` and `:91` sets the flag `GAP` only when `days < target`. So
   the line `GAP dex_events 25d 2026-11-16..2026-12-13` means **25 days present**,
   spanning that range — not 25 missing. Verified independently: polygon/dex_events
   has exactly 25 B2 dirs, 2026-11-16..2026-12-13. Every figure in the B2 column
   below is that `days` value, confirmed by direct `rclone lsf`.

3. **`/var_data` does not exist on this host.** `df -h /var_data` → "No such file or
   directory". The only writable large volume is `/` on `/dev/vda3`: **2.0 T, 219 G
   free, 90 % used**. Batch sizing below is derived from 219 G, not from 88 %/14.6 %.

**Consequence:** the archive is not source-starved on 21 of 22 chains. It is
*export-starved*. B2 holds 14–28 days per table while ClickHouse holds 42–93 and the
sources reach genesis.

---

## The table — 21 chains + BTC

CH = best table depth today · B2 = best table depth in B2 · Achievable = days the
held source can serve for that chain's tables · ETA = days of live ingest to reach 90
(NEAR only) · Cost = marginal $ to close the gap (compute/requests separate).

| # | Chain | CH days | B2 days | Achievable | Bucket | Path to 90 | Cost |
|---|---|---:|---:|---:|---|---|---|
| 1 | polygon | 93 | 28 | ≥90 | **READY** | CH→B2 export (deployer 28 in B2 already) | $0 |
| 2 | celo | 86 | 27 | ≥90 | **NEAR** (4 d) | wait, then SQD | $0 |
| 3 | fantom | 85 | 27 | ≥90 | **NEAR** (5 d) | wait, then SQD/Envio | $0 |
| 4 | scroll | 77 | 26 | ≥90 | **NEAR** (13 d) | wait, then SQD | $0 |
| 5 | ethereum | 74 | 28 | ≥90 | **NEAR** (16 d) | wait, then SQD/AWS/BQ | $0 |
| 6 | gnosis | 65 | 27 | ≥90 | **NEAR** (25 d) | wait, then SQD | $0 |
| 7 | metis | 62 | 28 | ≥90 | **NEAR** (28 d) | SQD metis-mainnet (start_block 0) | $0 |
| 8 | zksync | 61 | 26 | ≥90 | **NEAR** (29 d) | wait, then SQD | $0 |
| 9 | optimism | 57 | 27 | ≥90 logs / **no traces** | **SHORT** | Envio/SQD logs; deployer needs new source (`NO_TRACES`) | $0 |
| 10 | solana | 52 | 15 | ≥90 | **SHORT** | BigQuery `crypto_solana_mainnet_us` + SQD solana | $0–6.25/TiB |
| 11 | bsc | 50 | 17 | ≥90 | **SHORT** | Envio bsc (56) + NodeReal archive already held | $0 |
| 12 | linea | 47 | 21 | ≥90 | **SHORT** | SQD linea-mainnet | $0 |
| 13 | blast | 45 | 14 | ≥90 | **SHORT** | Envio blast (81457) | $0 |
| 14 | mantle | 45 | 22 | ≥90 logs / **no traces** | **SHORT** | SQD logs; deployer `NO_TRACES` | $0 |
| 15 | base | 44 | 27 | ≥90 | **SHORT** | SQD/AWS/Envio (traces OK on Envio) | $0 |
| 16 | tron | 42 | 26 | ≥90 | **SHORT** | Envio tron (728126428) + Chainstack Tron key held | $0 |
| 17 | fraxtal | 38 | 23 | ≥90 | **SHORT** | Envio fraxtal (252) | $0 |
| 18 | avalanche | 30 | 19 | ≥90 | **SHORT** | SQD avalanche-mainnet | $0 |
| 19 | arbitrum | 28 | 26 | ≥90 | **SHORT** | SQD arbitrum-one | $0 |
| 20 | hyperliquid | 26 | 27 | ≥90 | **SHORT** | Envio hyperliquid (999) | $0 |
| 21 | robinhood | 12 | 16 | **unknown** | **SHORT (hard)** | no SQD/Envio/AWS/BQ entry — needs a provider | TBD |
| 22 | **BTC** | 0 | **0** | ≥90 (genesis) | **READY** (no run yet) | `btc_backfill.py` → AWS `btc/` | $0 |

### Bucket counts

| Bucket | Count | Chains |
|---|---:|---|
| **READY** | **2** | polygon, BTC |
| **NEAR** | **7** | celo(4), fantom(5), scroll(13), ethereum(16), gnosis(25), metis(28), zksync(29) |
| **SHORT** | **13** | optimism, solana, bsc, linea, blast, mantle, base, tron, fraxtal, avalanche, arbitrum, hyperliquid, robinhood |
| **ABSENT** | **0** | — (BTC was the only candidate; the path exists in code) |

`robinhood` is the only chain with no source at all. It is SHORT-hard, not ABSENT:
the chain is young and its B2 depth (16) already exceeds its CH depth (12), which
means the live writer reaches further back than the warehouse does — worth probing
before buying anything.

---

## The overlap — what can seed what, for free

This is the part that changes the plan, so it is stated as findings:

1. **ClickHouse is itself a legal export source for 42–93 days.** `evm_transfers`
   began 2026-11-01 and holds 44 days across 21 chains; `dex_events` reaches 86 (celo)
   and 77 (scroll); `deployer_events` reaches 93 (polygon). A CH→B2 export closes the
   B2 gap to CH depth with **zero source requests**. Every chain's first batch should
   be this, not a network call.

2. **`evm_transfers` and `dex_events` are the same fetch.** Both are ERC-20/swap
   `logs`; one log-range pass yields both, plus `evm_launches`. They must never be
   fetched in two passes — that would double the only real cost (requests).

3. **A deep `dex_events` regenerates two B2 datasets for free.** `dex_ohlcv_hourly` is
   an aggregation of `dex_events`, and `evm_launches` is DEX pair-creation detection
   (`lite_indexer/strategies/evm/launch.py`). Neither needs a source once `dex_events`
   is deep. celo/fantom/scroll/gnosis/metis/zksync already hold 61–86 days of
   `dex_events`, so their OHLCV and launch gaps (which `lake_coverage` reports as 3–25
   present) are *recomputable locally today*.

4. **`deployer_events` is the one table that cannot be cross-seeded.** It needs
   `traces`; SQD serves traces on 11 of 14 chains (`sqd_tables.py:NO_TRACES` =
   celo, mantle, optimism) and Envio serves traces on only `{ethereum, base}`
   (`envio_source.py:TRACES_CHAINS`). For celo/mantle/optimism the deployer path is a
   paid archive RPC, and it is the *lowest-value* row in the fleet — 367 k rows total
   across all chains. Deprioritise, do not block on it.

5. **`address_activity`, `block_checkpoints`, `token_meta_ref`** derive from blocks and
   metadata, not from logs; they are cheap and should ride the same day unit.

---

## Cost, with the arithmetic

**Storage (measured bytes, not estimates).** From `system.parts`:

```
evm_transfers   147.27 GiB / 688.8M rows / 44 days  ->  3.35 GiB/day   ->  301 GiB / 90 d
dex_events        1.96 GiB /  12.6M rows / 90 days  ->  22  MiB/day   ->    2 GiB / 90 d
deployer_events 20.59 MiB / 367 k rows              ->  ~0.02 GiB     ->  0.03 GiB / 90 d
                                                     TOTAL 90 d  ~= 303 GiB = 0.296 TB
```

B2 at $6/TB-month → **0.296 × $6 = $1.78 / month**. Egress is free up to 3× stored, so
reads stay free. Storage is not the cost; it is noise.

**Requests — Envio HyperSync path (log-filtered, the cheap one).** Free tier ≈100 rpm
sustained, 50 000 logs/request cap (`envio_source.py`). 90-day transfer rows
`= 688.8M/44 × 90 = 1.409B` → `1.409B / 50k = 28 180 requests` → at 100 rpm
**≈ 4.7 hours**. Adding `dex_events` (12.6M rows → 252 requests) changes nothing.
**The entire log-derived archive is ~5 hours of requests on the free tier.**

**Requests — SQD block paging (the expensive one, traces only).** 200 blocks/request,
2 req/s (`sqd_sitting.py:DEFAULT_BLOCK_BATCH=200`, portal ≈20 req/10 s):
measured blocks/day across the 19 EVM chains sum to **1,069,397**; ×90 = 96.3M blocks;
`96.3M / 200 = 481 000 requests`; at 2 req/s = **66.8 h** single-stream. Measured
`HTTP 529` at batch 3 on ERC-20 log requests (`sqd_sitting.py:13`) means real throughput
is 2–3× worse → **~130–200 h**. This is why SQD is reserved for traces, never for logs.

**Paid archive RPC (only for celo/mantle/optimism deployer).** We already hold:
`rmi/api-keys/nodereal_api_key`, `alchemy_key_2`, `alchemy_key_3`,
`blockpi_eth_archive_key`, `infura_api_key`, `blockvision_bsc_key`,
`chainstack_tron_key`, `envio/hypersync-rpc-token`, `rmi/gcp/dune_api_key`.
Alchemy free = 300M CU/month and `eth_getLogs` ≈75 CU → ~4M requests/month, which
covers the 481 k above with headroom. **Marginal $ = 0** at this volume.

**BigQuery (solana).** Free tier 1 TiB scanned/month. A 90-day
`crypto_solana_mainnet_us.token_transfers` scan with `block_timestamp` pruning is
sub-TiB by design; if it is not, the overage is **$6.25/TiB**.

**AWS Open Data (BTC).** Anonymous, free egress. 90 days × ~0.5 GB/day ≈ **45 GB**, $0.

**Total cost to close every gap: ≈ $1.78/month storage, $0–6.25 one-off for solana.**
The real price is wall-clock: ~5 h of Envio requests plus ~67 h of SQD trace paging
that we should mostly not spend.

---

## Ordered execution plan

Disk budget: `/` has **219 G free**. Every unit streams through a
`TemporaryDirectory` and is deleted on exit, so peak local footprint is **one unit**.
Largest single unit is polygon `evm_transfers` at 8.8 M rows/day ≈ 1.9 GiB/day. A
batch of **≤10 concurrent units** peaks ≈19 GiB — 8.7 % of free space. Never run a
whole chain to disk; never exceed 10 concurrent units.

**Stage 0 — free seeds, no network (do first, closes the most days for $0).**
1. Export CH→B2 for every chain/table where CH > B2, in batches of 10 units.
   Closes: celo 86, fantom 85, scroll 77, ethereum 74, gnosis 65, metis 62, zksync 61,
   polygon 93, optimism/solana/etc. to their CH depth.
2. Recompute `dex_ohlcv_hourly` + `evm_launches` from the now-deep `dex_events`.
3. BTC first run: `python -m lite_indexer.query.btc_backfill --dates <d>` for 90 days,
   one day per unit.
   *Acceptance:* `python3 scripts/lake_coverage.py --days 90` shows B2 days == CH days
   for every stage-0 chain; `rclone check` on one unit per chain.

**Stage 1 — Envio log backfill for the 13 SHORT chains (the cheap network work).**
One pass per (chain, day) producing `evm_transfers` + `dex_events` together.
Order by rows/day descending so the expensive chains start first: polygon, arbitrum,
base, bsc, celo, hyperliquid, robinhood, avalanche, optimism, blast, fraxtal, mantle,
gnosis, zksync, fantom, scroll, ethereum, linea, metis.
Respect `ENVIO_RPC_MIN_INTERVAL=0.5`. Batch 10 units.
*Acceptance:* `python3 scripts/lake_coverage.py --chain <c> --days 90 --target 90`
exits 0; DuckDB parity `SELECT count(*) FROM read_parquet('.../<chain>/<table>/*/*.parquet')`
equals the sum of `write_unit` verified counts.

**Stage 2 — SQD traces, only where a deployer/launch product actually needs it.**
chains: arbitrum, base, polygon, avalanche, gnosis, zksync, scroll, linea, metis,
ethereum, fantom (the 11 with traces). Batch 4 units (this is the 67 h stage).
*Acceptance:* `deployer_events` B2 days ≥ 90 for those chains only; celo/mantle/optimism
explicitly excluded and named as a known gap.

**Stage 3 — solana + the three no-trace chains.**
solana via BigQuery `crypto_solana_mainnet_us` (record TiB scanned from the job stats
before running the rest — the cost gate). celo/mantle/optimism deployer via Alchemy
archive (`alchemy_key_2`), or accept the gap.
*Acceptance:* solana B2 ≥ 90 on `dex_events` and `evm_transfers`; scanned TiB logged.

**Stage 4 — robinhood probe, then decide.**
Probe whether a public source exists at all. If not, it is the one chain that needs
money; do not spend it before the other 21 are at 90.

**Golden acceptance, all chains:**
```
python3 scripts/lake_coverage.py --days 90 --target 90   # must exit 0
python3 scripts/check_chain_coverage.py                  # repo gate
```

---

## Where this stops

Measured and decided here: the three numbers per chain, the buckets, the overlap, the
plan, the cost arithmetic. **Not** done here: no export was run and no backfill was
started — this document is the verdict, and the daemon was deliberately not touched.
