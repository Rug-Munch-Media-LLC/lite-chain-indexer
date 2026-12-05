# CLICKHOUSE-CRYPTO — the free ClickHouse crypto corpus (verified 2026-12-05)

**What it is:** the public instance behind `crypto.clickhouse.com` (the project formerly called
CryptoHouse). It is a real ClickHouse server, free, read-only — **historical**, not a live feed.

## 1 · Correct endpoints (measured, not guessed)

| interface | endpoint | credentials |
|---|---|---|
| HTTPS (HTTP interface) | `https://crypto-clickhouse.clickhouse.com/?user=crypto` | user `crypto`, **empty** password |
| Native TCP (secure) | `crypto-clickhouse.clickhouse.com:9440` | `clickhouse-client --secure --user crypto --password ''` |
| UI | `https://crypto.clickhouse.com` | browser |

Probe: `SELECT 1` → **HTTP 200 in 0.21 s**. Server version **26.6.1.2589**.

```bash
curl -s 'https://crypto-clickhouse.clickhouse.com/?user=crypto' \
  --data-binary "SELECT count() FROM base.transactions"
```

## 2 · What is inside (measured 2026-12-05)

| database | tables | rows (measured) | newest data |
|---|---|---|---|
| `ethereum` | blocks, transactions, logs, traces, first_time_for_address(+mv) | transactions **3.44 B** | **2026-04-30** |
| `base` | blocks, transactions, logs, traces | transactions **8.26 B** | — |
| `solana` | blocks, accounts, instructions, block_rewards, plus pre-aggregated `*_mv` tables (creator_counts_by_day, daily_fees_by_day, txn counts) | instructions **>10.7 B** (query row-limit 10 B) | — |
| `polymarket` | assets, orders_matched/filled, user_positions, open_interest, slugs | — | — |

**Freshness verdict:** the free corpus is a deep **history** (months behind), so it is used for
history and analytics — never as the live path. Live stays on our indexer + lake.

## 3 · How we use it (routing)

- **deep history / research / entity bootstrapping** (deployer behaviour over months, long-window
  features, Polymarket books): ClickHouse Crypto.
- **last 90 days + live**: our `wallet_memory` ClickHouse + `rmi-chain-data` lake.
- **EVM beyond 90 days**: BigQuery (4 service-account projects) + AWS public blockchain.
- **Solana launch creators**: BigQuery `crypto_solana_mainnet_us` + our a paid RPC provider/a paid RPC provider/a paid RPC provider
  lanes (ClickHouse Crypto’s solana corpus is history only).

## 4 · Query discipline (the free instance bites otherwise)

- Always constrain the partition/date (`WHERE block_date = …` / `block_timestamp >= …`): a bare
  `count()` over `solana.instructions` is refused (`max_rows_to_read` = 10 B).
- Read-only user: no INSERT/DDL. No credentials beyond the public `crypto` user.
- Use the `*_mv` pre-aggregations on `solana` (creator counts, daily fees) instead of raw scans.
- Treat every result as **historical**: stamp the max timestamp in any user-facing claim.

## 5 · BigQuery accounts (verified same day)

Four service accounts, four projects, all authenticating and dry-running:
`gen-lang-client-0708984505`, `cryptorugmunch`, `crm-check-492506`, `friendly-maker-497404-u5`.
A representative `crypto_ethereum.token_transfers` day-scan dry-runs at **1.57 GB**, so each
project’s 1 TiB/month free tier covers ~600 such day-scans — rotation across four projects is
what makes the 90-day backfill and ad-hoc tracing affordable.

## 6 · Polymarket: what the free instance allows (measured 2026-12-05)

The free user caps **every result at 2,000 rows** (`TOO_MANY_ROWS_OR_BYTES`), and its
Polymarket tables are historical (orders stop **2026-01-05**). So bulk dumps are impossible;
the working split is:

| data | source | path |
|---|---|---|
| market/event metadata snapshots | **Gamma API** (`gamma-api.polymarket.com`, public, pageable; `/events` needs `Accept-Encoding: gzip`) | `biglake/polymarket/{markets,events}/snapshot=<day>/` |
| daily fills/matches aggregates (≤2k rows) | **ClickHouse Crypto** `polymarket.orders_filled|matched` | `biglake/polymarket/{orders_filled_daily,orders_matched_daily}/date=<day>/` |
| trade-level history | **CLOB `/trades` requires an API key** (401 without) — needs operator key or the Polymarket MCP | not yet |

Runner: `scripts/backfill_polymarket.py` (`--mode snapshot|aggregates|both`). Snapshot proof:
markets 101,931 B and events 210,670 B published for `snapshot=2026-12-05`; the 90-day
aggregate window present in the source is **2025-10-08 … 2026-01-05**.
