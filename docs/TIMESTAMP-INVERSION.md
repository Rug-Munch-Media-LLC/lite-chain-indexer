# FINDING — block timestamp inverted against block number (bsc, polygon)

**Status:** root cause identified, un-fixed at time of writing
**Measured:** 2026-12-13 on talos, ClickHouse `wallet_memory.evm_transfers`

## Symptom

`argMax(toDate(block_timestamp), block_number)` returns an OLDER day than
`max(block_timestamp)` — the tip looks stale while the middle of the table
looks current:

| chain | tip_day (argMax) | max(block_timestamp) |
|---|---|---|
| bsc | 2026-10-24 | 2026-12-11 |
| polygon | 2026-11-22 | 2026-12-13 |

## The resolver, exactly

EVM transfers are parsed from `eth_getLogs`, which carries no timestamp. The
timestamp is attached afterwards by a separate enrichment phase:

1. `lite_indexer/indexer/_sync_loop.py:461` — `events = await self._enrich_timestamps(events)`
2. `lite_indexer/indexer/_rpc_fetch.py:132` — `_enrich_timestamps()` collects the
   distinct `blockNumber` set and calls `self.fetch_block_timestamps(...)`
3. `lite_indexer/indexer/_rpc_fetch.py:43` → `lite_indexer/strategies/evm/strategy.py:254`
   — `EVMLedgerStrategy.fetch_block_timestamps`, which picks
   `GET_LOGS_ENDPOINTS[chain]` and delegates
4. `lite_indexer/rpc/client_timestamps.py:79` — `fetch_block_timestamps()`:
   the actual resolver. Three layers:
   - **cache** `lite_indexer/rpc/ts_cache.py:20` (`_ts_cache_get`) — an 8192-entry
     LRU keyed `(chain, block)`
   - **sampled batch fetch** `client_timestamps.py:144` `_ts_sample()` caps the
     fetch at `_TS_SAMPLE_MAX_FETCHES = 64` anchors, then
     `client_timestamps.py:145` `get_best_endpoint(endpoints)` picks ONE endpoint and
     `client_ts_fetch.py:51` `_ts_fetch_batched()` posts them as ONE JSON-RPC array
     with **`fallback=False`** (`client_ts_fetch.py:70`)
   - **interpolation** `client_timestamps.py:42` `_ts_interpolate()` fills blocks
     between the anchors it *did* get
5. Back in `_rpc_fetch.py:183` the resolved timestamp is written to the event;
   the writer persists it at `lite_indexer/storage/ch_transfers.py:79`
   (`_parse_ts(event.get("blockTimestamp", ""), now)`).

## Root cause (one sentence)

**`lite_indexer/indexer/_rpc_fetch.py:185` substitutes wall-clock ingest time —
`datetime.now(UTC)` — as `block_timestamp` whenever the enrichment phase resolves
no anchor for a block, so every row written during a phase that returned `{}`
carries the ingest clock instead of a block timestamp; because ingest time is
monotonically later than any block in a historical backfill window, those rows
sort newer than the correctly-timestamped tip, which is exactly what
`max(block_timestamp) > argMax(block_timestamp, block_number)` measures.**

The phase returns `{}` in bulk because three guarantees interact badly:

- `client_ts_fetch.py:70` passes `fallback=False`, so a single failed array POST
  yields `None` for **every** anchor in that chunk — zero anchors, no retry.
- `client_timestamps.py:144` caps anchors at 64 and `client_timestamps.py:129`
  caps the whole phase at `TIMESTAMP_PHASE_DEADLINE_S` (20 s), so a wide backfill
  range cannot resolve within budget.
- with no anchors, `_ts_interpolate()` (`client_timestamps.py:51-52`) returns
  immediately without filling anything, so `timestamps` stays empty and every
  event hits the `datetime.now` branch.
- the LRU (`TIMESTAMP_CACHE_MAX = 8192`, `config/rpc.py:59`) is far too small to
  carry a multi-day backfill across cycles, so nothing warms.

This is why the *recent tail* reads correctly and the *historical bulk* does not:
live sync resolves a handful of blocks well inside the budget, while the backfill
never resolves an anchor. It is one defect, not two — both chains share the same
line, and the chain is irrelevant to it.

## Damage (measured)

Fingerprint: `block_timestamp = ingested_at` is a now()-fallback row (a real block
timestamp essentially never equals the ingest second).

| chain | rows | corrupt rows | % | block range | corrupt date span |
|---|---:|---:|---:|---|---|
| polygon | 384,487,468 | 106,300,228 | 27.65 | 95,425,717 – 97,783,634 | 2026-11-01 → 2026-12-13 |
| bsc | 19,170,155 | 18,883,882 | 98.51 | 119,982,767 – 129,551,481 | 2026-11-18 → 2026-12-11 |

Distinct block numbers whose every row is fallback-only: **bsc 75,496**,
**polygon 370,038**.

Chains carrying the same fingerprint (same line, not in this lane's scope):
ethereum 11,748,584 · hyperliquid 11,472,444 · optimism 7,272,771 ·
fantom 2,960,632 · celo 2,817,507 · arbitrum 2,151,196 · gnosis 1,141,239 ·
base 892,842 · robinhood 516,900 · zksync 335,098 · scroll 249,390 ·
linea 136,519 · blast 106,977 · metis 101,664 · avalanche 77,487 ·
fraxtal 29,076 · mantle 22,808.

Note the reported framing is inverted by measurement: the *tip* rows are the
correct ones — bsc block 129,551,291 resolves to the real chain time
2026-10-24 17:09:10, and polygon 97,783,634 resolves to 2026-11-22 20:54 — while
the *older* rows carry the ingest clock. Both chains are also behind tip
(bsc ≈ 50 d, polygon ≈ 21 d), which is what makes the correctly-timestamped tip
look anomalous next to the ingest-clock bulk.

## Fix (both parts required)

1. **Never invent a timestamp.** `_rpc_fetch.py:185` must not fall back to
   `datetime.now`. Leave `blockTimestamp` empty (the writer already handles it)
   and count the miss, so a failed phase is visible instead of fabricating data.
2. **Make the phase actually resolve.** `client_ts_fetch.py:70` must not zero a
   whole chunk on one bad element (fallback on, or split the chunk); the anchor
   sampling must scale with the backfill window; and `TIMESTAMP_CACHE_MAX` must be
   sized to that window.
3. **Backfill the corrupt rows**: re-derive `block_timestamp` from the correct
   `eth_getBlockByNumber` header for the affected range — resumable and logged,
   touching only rows matching the fingerprint.
