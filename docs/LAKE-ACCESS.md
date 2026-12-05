# LAKE-ACCESS — how every consumer reads the 90-day chain lake

**Status:** canonical for the lake reader contract (2026-12-05).
The lake is plain Parquet on B2 with a native 90-day lifecycle; ClickHouse is the hot
side of the same window. Every consumer reads through one of two paths, never both,
and never from a raw bucket path remembered by hand.

## 1 · Where the data lives

| tier | store | window | enforced by |
|---|---|---|---|
| hot | ClickHouse `wallet_memory.*` | recent days + all derived labels | TTLs per table |
| **cold / lake** | B2 `rmi-chain-data` | **90 days rolling** | **B2 lifecycle** on `parquet/`, `biglake/`, `jsonl/`, `snapshots/`, `archive/` (hide 90d, delete +1d, cancel unfinished +7d) |
| derived / global | B2 `rmi-chain-lake-90d` | 90 days | same lifecycle |
| permanent | B2 `rmi-chain-permanent` | forever | no rule (curated labels, deployer maps) |
| > 90 days | BigLake providers (rotating) | on demand | provider quotas |

Lake layout is CHAIN FIRST so a scan prunes by chain before date:

```
s3://rmi-chain-data/biglake/<chain>/<table>/date=<YYYY-MM-DD>/data.parquet
s3://rmi-chain-data/parquet/<chain>/<YYYY-MM-DD>/...            # indexer's own exports
s3://rmi-chain-lake-90d/parquet/_global/deployer_history/<date>/
s3://rmi-chain-lake-90d/parquet/_global/wallet_entities/<date>/
```

## 2 · The two reader paths

**Hot (scanner, rugmunchbot, live launch feed)** → ClickHouse MCP (`clickhouse-mcp`).
Recent blocks, derived tables (`deployer_events`, `deployer_history`, `token_launches`),
labels joined in SQL. Latency budget is milliseconds.

**Cold (backtests, tracing, 90-day history, rebuilds)** → DuckDB over B2 S3, in-process:

```python
from lite_indexer.lake.read import lake_sql
sql = lake_sql("ethereum", "token_transfers", ["2026-12-04"],
               columns="from_address, to_address, value, transaction_hash")
```

The consumer sets its own (read-only) B2 S3 credentials once:

```sql
SET s3_endpoint='s3.<region>.backblazeb2.com';
SET s3_access_key_id='<read-only key>';
SET s3_secret_access_key='<secret>';
SET s3_url_style='vhost';
```

No consumer needs rclone, a B2 SDK, or a bucket mount. One read-only key per
service, never the admin key used by the writers.

## 3 · Jobs, and what each one reads

| job / surface | first path | fallback |
|---|---|---|
| rugmunchbot alerting (live launches) | ClickHouse hot | lake for the day's backfill window |
| rugmunch scanner (token risk, deployer history) | ClickHouse `deployer_history` | lake `traces`/`logs` → rebuild |
| rugbrain (entity/tracing queries) | lake via DuckDB (90d) | BigLake provider rotation >90d |
| rugmaps API (deployer panel) | ClickHouse | lake |
| rebuilds (backfill of derived tables) | lake raw partitions | — |

**Launch attribution:** who deployed a token, venue-agnostic —
EVM `trace_type='create'` (deployer = trace `from_address`),
EVM factory launches from `logs` (`PoolCreated`/`TokenCreated`, deployer = tx sender),
Solana launch programs (pump.fun/bags) where the creator is the fee payer / program
instruction account. All three land in `deployer_events`, and `deployer_history_mv`
derives the history row. Backfill order is: raw lake → `deployer_events` → MV → archive.

## 4 · Freshness contract

- `archive-export.timer` (03:30 UTC): indexer's derived units → `rmi-chain-lake-90d`.
- lake backfill (`lite_indexer.query.biglake_source backfill`): raw chain tables →
  `rmi-chain-data`; skip-existing makes every run resumable, and the local staging file
  is deleted only after the uploaded size matches.
- `backup-freshness` / `b2-archive-freshness` timers assert the newest object per target
  is inside its SLA. A target older than 96h is an alert, not a footnote.

## 5 · MCP exposure

Agents reach the lake through **one** gateway surface (`mcp-jit`):

- `clickhouse-mcp` — hot queries (exists).
- `lake` tool — builds SQL with `lake_sql` and runs DuckDB with the service's read-only
  key; returns rows, never a file path the agent has to fetch itself.

A consumer never holds a write key or the admin key. Writers (backfill, archive-export)
run as system jobs on Talos only.
