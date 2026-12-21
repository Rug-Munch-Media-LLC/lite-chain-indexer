# LAKE-ORCHESTRATION.md — one provider matrix, day-complete, direct to B2

**Status:** design + first module (2026-12-20) · audience: backfill/catch-up operators

## 1 · The cohesive module

`lite_indexer/query/provider_capabilities.py` exposes ONE public function,
`provider_matrix()` → `{chain: {"logs": (...), "traces": (...), "blocks": (...)}}`.
It is **derived** from the adapters themselves (`EnvioSource.CHAIN_IDS`,
`SQDSource.DATASETS`/`EVM_DATASETS`, `BtcSource`, `BigLakeSource`,
`bigquery_solana`), never a hand-copied list, so adding a chain to a source
adapter automatically adds it here. Order is deterministic
(`sqd → envio → bigquery → btc → biglake → rpc`): **free lake providers first,
RPC last**. `rpc` is always present for `logs`/`blocks` of every chain, which
makes the matrix the single answer to "what fills this chain when we have no
RPC calls?" — every provider inside it is a no-RPC replacement for the RPC legs.

### Coverage rules (the planner reads these)

1. **Per (chain, scope) pick the first provider whose `available()` is true.**
   Fall down the tuple only when a provider answers unavailable/quota/429.
2. **A chain whose only entry is `rpc` is a named GAP** (`robinhood` today).
   It is reported, not silently scanned by RPC legs.
3. **Backfill vs catch-up are the same plan**, differing only in the day
   window: backfill = days missing in the lake within the 90-day window;
   catch-up = yesterday/today for a chain whose live legs fell behind.
4. **No provider is ever guessed**: a chain is filled by a provider only if it
   appears in that chain's tuple.

## 2 · Day finalization gate — "complete before we call it final"

A day `D` for a `(chain, table)` is **final** only when ALL hold:

- `parquet/<chain>/<table>/<D>/manifest.json` exists and its recorded
  `count` / `bytes` match the parquet object(s) (HEAD size + row count);
- `lake_coverage` sees the day as present (directory under the date prefix);
- for block-scoped tables, the day's block interval is contiguous (no holes
  between consecutive files; `lake/gap_plan.py` normalises intervals).
  `lite_indexer/lake/coverage.py` supplies the interval read.

A day that fails any check is GAP, never "probably fine"; the fill planner
re-plans it. Evidence per run goes to `/root/.knowledge/verification_log.txt`.

## 3 · Direct-to-B2 permanence — no local nightly fill, delete a night at B2

**Rule: producers write only to `rugmunch-b2:rmi-chain-lake-90d/parquet`.**
The local disk is a scratch buffer only (`TemporaryDirectory`, deleted on
success); the server keeps a day of live state at most.

- Writer: `lite_indexer/archive/unit_writer.py: write_unit` — temp dir →
  count + HEAD verify → upload → raises `WriteError` on any mismatch. Its
  `DEFAULT_REMOTE` is the lake remote above (drift fixed 2026-12-20).
- Lake publishers: `lite_indexer/query/biglake_source.py --to-b2` stages the
  partition locally then publishes (`lake/publish.py`); `lake/backfill.py`
  drives `BackfillSpec`/`ports` for one day and deletes local staging.
- **Retention = B2 lifecycle clock.** `rmi-chain-lake-90d` carries the 6
  verified age rules (rev8); nothing on the server deletes older days — B2
  expires them. "Deleting one night" = age 90 rolls off the oldest night on
  its own; a manual day removal is a single prefix delete
  (`rclone purge rugmunch-b2:rmi-chain-lake-90d/parquet/<chain>/<table>/<D>`),
  never a local sweep.
- `rmi-chain-data` (biglake mirror, `rugmunch-b2:rmi-chain-data/biglake/`)
  is the same 90-day rule set; legacy `rmi-chain-data/parquet` (72 GiB) is
  stale and is removed after the lake proves 90/90.

## 4 · Catch-up when a chain falls behind

1. `plan_lake_gaps` (lake/gap_plan.py) + `lake_coverage.py --days 90 --target 90`
   list every GAP day per chain.
2. For each day run the fill via the provider tuple; Envio logs first (free,
   fastest), SQD for traces/other chains, BigQuery for solana, `btc_backfill.py`
   for bitcoin, `biglake_source.py` for eth blocks.
3. Re-run the gate for that day; only then is the day final.
4. Put the same command on a timer/worker so catch-up is enforced, not remembered.

## 5 · Misconfiguration guard (2026-12-20 audit)

- All live defaults now resolve to the lake remote (22 files patched:
  `unit_writer.DEFAULT_REMOTE`, `archive_export`, `config/storage.py`
  `PARQUET_REMOTE`, `cold_parquet.PRODUCER_REMOTE`, `duckdb_query`,
  `sqd_backfill_cli`, `sqd-window-day`, `archive-preflight.sh`,
  `partition-day-export.sh`, `lite-indexer-parquet-daily.sh` ×2,
  `query_parquet.sh` ×2, `parquet-backfill-heavy.sh`). Only
  `scripts/backfill_lake.py` keeps the old remote (it is the migration source).
- `scripts/serve-b2-http.sh` still defaults to the retired `b2-crypt:chain-data`
  (v1) — dev helper only, flagged.

## 6 · The campaign worker (scripts/lake_campaign.py + lake-campaign.timer)

`scripts/lake_campaign.py` is the scheduled fill engine: for every SQD-backed
chain (taken from `provider_matrix()`) it lists the date partitions present
under `<remote>/parquet/<chain>/<table>/`, subtracts them from the rolling
`--days` window (yesterday included), and drives `sqd-window-day.py --publish`
per missing day in resumable sittings. `--publish` calls `write_unit` (verify →
upload) then `clear_parts`, so the only local bytes are the sitting's parts.
A portal 529/429 retries with backoff; a still-failing day is recorded in
`/var/lib/chain-indexer/lake-campaign-state.json` and the campaign continues
with the next day (the next timer run picks the day up again).

`lake-campaign.timer` runs daily at 05:50 (after `lake-coverage` 05:20,
`b2-restore-drill` 05:32 and `lake-evict` 05:44) with `--days 90 --max-days 3
--sittings 2`, so the gap list shrinks run by run until
`lake_coverage --days 90 --target 90` reports zero GAP.

Other layers stay distinct: `chain-parquet-delta.timer` (03:42) exports the
live day direct to the same lake and deletes the local stage; `lake-gapfill`
retains CH partitions from the lake (lake → ClickHouse, not lake fill).

## 7 · Consumption — who reads the lake, and with what

- **Scanner / rugmunchbot**: query the lake directly with DuckDB over the B2
  S3 endpoint (`lite_indexer/storage/duckdb_query.py`, `lite_indexer/lake/read.py`
  `lake_sql(chain, table, dates)`), so reading does not depend on server disk.
- **End-user presentation** (OSS): DuckDB is installed (`duckdb` CLI) for ad hoc
  SQL over the parquet; Evidence.dev-style markdown dashboards or Superset /
  Metabase over DuckDB for durable public views (none installed yet — proposal,
  not claim); Grafana stays the ops view. All read `rugmunch-b2:rmi-chain-lake-90d`
  (`s3` endpoint + region), never a local copy.
- **Entities / permanent knowledge**: entities grow naturally via rugbrain and
  live in the permanence tier (`rmi-rag-permanence`, 0 auto-delete rules), loaded
  from B2 rather than managed on the box.

## 8 · Achievability — what "direct to B2" does and does not mean

- Achieved: no *retained* local day data; scratch is deleted per partition
  / per day; publish is verify-then-upload; 90-day roll-off is B2 lifecycle
  (91d rules); backfill paths (`sqd-window-day --publish`, `biglake_source
  --to-b2`, `lake/publish.py`) all target the lake remote.
- Not claimed: byte-zero local I/O. Sittings buffer part files locally before
  `write_unit`, and ClickHouse still holds live state until `lake-evict` drops
  partitions only after the lake proves every day. True B2-only serving of the
  scanner would require moving read traffic off ClickHouse (DuckDB-on-B2) — the
  readers above are the path; this doc does not pretend that is done.
- 90/90 per chain is feasible for every chain in `provider_matrix()`; the
  single exception is `robinhood` (no free provider: RPC only) and metis right
  now depends on SQD portal availability (HTTP 529 measured 2026-12-20).
