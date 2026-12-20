# BEYOND-90D-SOURCE-MATRIX.md — which free source answers a >90-day query, per chain

> Measured 2026-12-13 (live probes, not docs-derived). Answers one question: for a
> chain query older than the rolling 90-day lake, which source can serve it, what
> exactly is the object or table, and what does it cost.
>
> Scope: the >90d plane only. The 90-day window itself is covered by our ClickHouse
> `wallet_memory` + B2 lake (`rmi-chain-data/biglake/<chain>/<table>/date=YYYY-MM-DD/`) —
> see `LAKE-90D-ARCHITECTURE.md` and `LAKE-ACCESS.md`.

## Verdicts

- **AVAILABLE** — free source, queryable today, no paid provider needed.
- **NOT-PUBLIC** — no free public dataset covers >90d for this chain.
- **NEEDS-PROVIDER** — a commercial provider (HyperSync paid, SQD, Dune) must supply it.

## Chain source matrix

| Chain | Source for >90d | Table / prefix | Coverage floor | Ceiling | Cost | Verdict |
|---|---|---|---|---|---|---|
| ethereum | BigQuery public dataset | `bigquery-public-data.crypto_ethereum.{logs,token_transfers,traces,blocks,transactions}` | genesis (2015) | current day (refreshed daily) | free tier: 1 TiB scan / month (bills past that via billing acct) | AVAILABLE |
| ethereum | AWS Open Data parquet | `s3://aws-public-blockchain/v1.0/eth/{token_transfers,traces,logs,blocks,transactions}/date=YYYY-MM-DD/` | genesis (2015) | current day (daily refresh) | free (anonymous S3) | AVAILABLE |
| bsc | none free | BigQuery crypto_bsc / crypto_binance do not exist; AWS has no bnb prefix | — | — | — | NEEDS-PROVIDER |
| polygon | BigQuery `crypto_polygon` | `bigquery-public-data.crypto_polygon.*` | genesis | STALE: frozen 2024-09-01 | free tier | AVAILABLE (caveat: stale) |
| arbitrum | AWS Open Data parquet | `s3://aws-public-blockchain/v1.0/arbitrum/...` | genesis | current day | free | AVAILABLE |
| base | AWS Open Data parquet | `s3://aws-public-blockchain/v1.0/base/...` | genesis | current day | free | AVAILABLE |
| optimism | — | — | — | — | — | NOT-PUBLIC |
| avalanche | — | — | — | — | — | NOT-PUBLIC |
| solana | BigQuery `crypto_solana_mainnet_us` | `bigquery-public-data.crypto_solana_mainnet_us.{blocks,transactions,token_transfers,instructions}` | genesis | current day | free tier | AVAILABLE |
| bitcoin | AWS Open Data parquet | `s3://aws-public-blockchain/v1.0/btc/{transactions,blocks,...}/date=YYYY-MM-DD/` | genesis | current day | free | AVAILABLE |
| tron | — | — | — | — | — | NEEDS-PROVIDER |
| metis | — | — | — | — | — | NOT-PUBLIC |

## Rejected on measurement (do not re-probe)

- **CryptoHouse** (clickhouse crypto public endpoint): 0 rows returned;
  `MAX(block_timestamp)` = 2026-04-30 → stale beyond 90d relevance. Not a source.
- **BigQuery `crypto_bsc`** / **`crypto_binance`**: datasets DO NOT EXIST.
  `bq ls bigquery-public-data` has no BSC entry. Any BSC >90d need = paid provider.
- **AWS public bucket** carries only `btc/` and `eth/` prefixes (plus `bsv/` historical
  snapshots that are not maintained for our chains) → not a general multi-chain floor.

## Reader (updated)

`scripts/biglake_query.py` is the single entry (done) that resolves chain+window to the best
available >90d source and returns rows, or raises `NotCoveredError` naming the chain and
window when no source covers it. Empty results are never returned as success.
