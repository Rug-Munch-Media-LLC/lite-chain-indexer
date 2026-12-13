# RPC day fill — re-deriving a chain-day no source ever produced

**Status:** working, pilot proven · owner: Rug Munch Media LLC Engineering · 2026-12-13

## The problem this closes

`/root/.knowledge/b2-source-availability.json` lists chain-days that no source
ever produced: the day is absent from the B2 lake AND past the ClickHouse window
that would have exported it, so there is nothing left to copy FROM. bsc has 30
such days, hyperliquid 30, fraxtal 28. The only remaining source is the chain
itself.

## The command

```
python3 scripts/rpc-fill-day.py --chain fraxtal --date 2026-11-05
python3 scripts/rpc-fill-day.py --chain bsc --date 2026-11-05 --dry-run   # bounds only
```

Exit 0 only when BOTH proofs are present: the B2 object + manifest for the day,
AND ClickHouse rows for that day's block range **all falling on that one date**.
The driver prints `ch_rows_by_date` and a `verdict`, so a unit whose rows drifted
to another date reports FAILED instead of counting itself correct.

## The four steps, and which existing piece each one reuses

| step | module | reuses |
|---|---|---|
| bounds | `fill/rpc_day_bounds` | header bisection over the pool |
| fetch | `fill/rpc_day_fetch` | `rpc.RpcClient.get_logs` (pool health + circuit breakers + in-call range split), `dex.transfers.parse_transfer_logs`, `query.sqd_day_state` cursor |
| timestamps | `fill/rpc_day_timestamps` | `RpcClient.call_batch` (batched headers) |
| publish | `fill/rpc_day_publish` | `archive.unit_writer.write_unit` (verify-then-upload), archive layout + manifest |
| ingest | `fill/rpc_day_ingest` | `storage.clickhouse.ClickHouseWriter.write_transfers` (dedup + `tx_log_key`) |

No second fetcher, parser, writer, or insert SQL.

## The defect this pilot found (and why the fix is permanent)

A day must be dated by the CHAIN, not by the ingest clock. The first pilot run used
`rpc.fetch_block_timestamps` — the live-sync helper, which samples 64 anchors,
INTERPOLATES the rest, and returns what it has at its deadline. Result on fraxtal
2026-11-05: **3 202 of 44 760 archived rows landed on the wrong UTC date** (3 085
on the ingest day, because an empty timestamp falls back to `now()` in the writer;
117 on the next day from extrapolation). Both the B2 manifest and ClickHouse
"agreed" on 44 760 rows, so a count-only gate could never have caught it.

Two guards now make that impossible:

* `fill/rpc_day_timestamps.exact_timestamps` fetches EVERY block that has rows and
  **raises** when any cannot be resolved — no interpolation, no silent `now()`.
* `check_within_day` asserts every timestamp falls inside the day the unit is filed
  under, before the upload. A timestamp outside the boundary means the timestamp is
  wrong, because the boundary itself came from the chain.

## Pilot evidence (fraxtal, 2026-11-05 — a day no source produced)

| proof | value |
|---|---|
| block range | 43 513 045 → 43 556 208 (43 200 blocks) |
| B2 objects | `part-000.parquet` 869 342 B, `manifest.json` 444 B |
| manifest | `rows 44760`, `source rpc_backfill`, `date 2026-11-05` |
| parquet (duckdb) | 44 760 rows, ts `2026-11-05 00:00:01` → `23:58:47` |
| ClickHouse (by block-date) | **2026-11-05 only — 44 760 rows**, blocks 43 513 045 → 43 556 208 |
| wrong-date rows | **0** (was 3 202 before the fix) |

## Cost of a bsc day (measured, not estimated)

bsc 2026-11-05 is **191 946 blocks**; a 2 000-block sample returned **359 144 rows**
in 26 s. That is ~34 M rows and ~384 chunks per day, and the free pool 429-bans
above ~2 concurrent bulk getLogs (measured: `rpc_rate_limit_streak_softban`,
1 800 s). A bsc day is therefore a SCHEDULED job across sittings, not one sitting —
which is exactly what the per-`(chain, table, day)` cursor is for.

## Resume

The cursor is the existing `query.sqd_day_state` JSON,
`/var/lib/lite-chain-indexer/rpc-day-state/<chain>__evm_transfers__<date>.json`
(`next_block` = first block NOT yet fetched). A killed run resumes there; replay is
idempotent because `write_unit` skips an existing object and `write_transfers`
dedups on `tx_log_key`.
