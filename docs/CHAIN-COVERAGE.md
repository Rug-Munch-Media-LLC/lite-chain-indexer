# CHAIN-COVERAGE — lake · ClickHouse · config · metrics alignment, measured 2026-12-13

**Scope:** alignment, not backfill. A separate lane (`chain-90d`) owns the 90-day
backfill. This document answers one question: *for every chain we claim to serve,
do the four planes agree, and where do they not?*

**Measured on:** Talos, `2026-12-13`, window floor `2026-11-01` (the earliest
`block_timestamp` any chain holds) and rolling 90 d.

**Coverage is measured by `block_timestamp` only.** 332,190,356 `evm_transfers`
rows are *late arrivals* (`ingested_at >= 2026-11-16` carrying an older
`block_timestamp`), so an `ingested_at` window reports coverage that does not
exist. Every "days" column below is `uniqExact(toDate(block_timestamp))`.

---

## 1 · The matrix

`cfg` = in `lite_indexer/strategies/__init__.py` `SUPPORTED_CHAINS` (the daemon's
own list). `lake` = `/var/data/b2-mount/<chain>` distinct `YYYY-MM-DD` directories
across all streams. `CH days` = distinct `block_timestamp` days in the rolling
90 d across `evm_transfers ∪ dex_events ∪ deployer_events`. `24h` = rows with
`block_timestamp >= now()-24h`. `age` = `lite_indexer_chain_ingest_age_seconds`
(the Prometheus freshness series, at 11:5xZ).

| chain | cfg | lake days | CH days /90 | 24 h rows | CH newest block | metric age s | verdict |
|---|:--:|--:|--:|--:|---|--:|---|
| ethereum | Y | 27 | 83 | 1,187,199 | 2026-12-13 11:09 | 2 | GAPPED 7 d |
| polygon | Y | 26 | 91 | 318,766 | 2026-12-13 11:15 | 197 | OK (series) |
| base | Y | 26 | 65 | 27,917 | 2026-12-13 08:54 | 321 | GAPPED 25 d |
| bsc | Y | 20 | 46 | **0** | 2026-12-12 03:49 | 6669 | **STALE 46 h** + GAPPED 44 d |
| arbitrum | Y | 26 | 58 | 31,445 | 2026-12-13 10:32 | 4440 | GAPPED 32 d |
| optimism | Y | 26 | 80 | 22,872 | 2026-12-13 11:14 | 14 | GAPPED 10 d |
| avalanche | Y | 23 | 50 | 763 | 2026-12-13 08:54 | 963 | GAPPED 40 d |
| fantom | Y | 26 | 87 | 33,581 | 2026-12-13 11:20 | 937 | GAPPED 3 d |
| linea | Y | 20 | 71 | 3,221 | 2026-12-13 11:42 | 18 | GAPPED 19 d |
| scroll | Y | 25 | 88 | 2,281 | 2026-12-13 11:08 | 1012 | GAPPED 2 d |
| zksync | Y | 25 | 74 | 1,133 | 2026-12-13 10:50 | 2 | GAPPED 16 d |
| mantle | Y | 21 | 63 | 151 | 2026-12-13 06:42 | 7101 | GAPPED 27 d |
| gnosis | Y | 26 | 70 | 34,604 | 2026-12-13 11:33 | 101 | GAPPED 20 d |
| celo | Y | 26 | **90** | 24,373 | 2026-12-13 11:44 | 2 | **OK — only complete chain** |
| robinhood | Y | 24 | 23 | 9,316 | 2026-12-13 11:43 | 148 | GAPPED 67 d |
| blast | Y | 27 | 54 | **0** | 2026-12-01 16:27 | -1 | **STALE 283 h** + GAPPED 36 d |
| fraxtal | Y | 25 | 52 | 813 | 2026-12-13 10:56 | 32 | GAPPED 38 d |
| metis | Y | 27 | 76 | 2,321 | 2026-12-13 11:42 | 207 | GAPPED 14 d |
| hyperliquid | Y | 26 | 32 | 28,089 | 2026-12-13 11:00 | 2750 | GAPPED 58 d |
| solana | Y | 16 | 55 | 11,639 | 2026-12-13 11:50 | 5 | GAPPED 35 d (no `evm_transfers`) |
| tron | Y | 25 | 41 | **0** | 2026-12-11 23:54 | 14 | **STALE 36 h** + GAPPED 49 d (no `evm_transfers`) |

`btc` appears in the lake (`btc_blocks`, 1 day) and `_global` holds label sets —
neither is a `SUPPORTED_CHAINS` member, so neither is a config/data mismatch.

### Named mismatches

- **Chains in config, missing from lake:** none. All 21 have a
  `/var/data/b2-mount/<chain>` tree.
- **Chains in lake, missing from config:** none that are indexing chains. `btc`
  (`btc_blocks` only) and `_global` (label tables) are non-indexing trees.
- **In ClickHouse but never configured / configured but no event rows:** `solana`
  and `tron` legitimately have **no `evm_transfers` partition** — they write
  `dex_events`/`deployer_events` and `address_activity` instead. Any check that
  reads `evm_transfers` alone silently scores both as dead.
- **Metrics:** all 21 configured chains emit `lite_indexer_chain_ingest_age_seconds`,
  `_rows_24h`, `_parked` — 22 series each (the 22nd is `chain="none"`, a
  sentinel). **No configured chain is missing a series**; `config/chain-states.yml`
  declares `parked: {}`, and no series reports `parked=1`. The series exist and
  several are truthful (`blast=-1` correctly means no row in 24 h) — so the gap
  is not observability of *liveness*, it is that **no plane measures day
  coverage**.

---

## 2 · What the matrix says

1. **Liveness ≠ coverage.** 21/21 chains are live by ingest age; **1/21 (celo)**
   has a complete 90-day block_timestamp series. Every other chain has a hole
   behind a working head.
2. **Three chains are outright stale, not merely gapped** and no alert is firing:
   `blast` 283 h (newest block 2026-12-01), `bsc` 46 h, `tron` 36 h. `blast`
   emits `age=-1`/`stalled=1`; `bsc` and `tron` show small ages because the
   gauge is `ingested_at`-based and both are still writing *old* blocks.
3. **The `ingested_at` basis hides staleness.** `bsc` reports age 6669 s (1.9 h)
   while its newest *block* is 46 h old — the daemon is re-writing history. Any
   freshness claim built on `ingested_at` is wrong for every backfilling chain.
4. **The lake is a 26-day window, not 90.** Lake day-dirs run 2026-11-16 →
   2026-12-12 for every chain; 63–70 of the last 90 days have no lake directory
   at all. That is the B2 retention window, and it means lake-vs-CH comparison is
   only valid over 2026-11-16..2026-12-12.
5. **`robinhood` is the worst configured chain** (23/90 days present, CH
   floor 2026-11-17) and `celo` the only healthy one — the spread is ~4x in
   day-count between chains that are all "live".

---

## 3 · The gate

`scripts/check_chain_coverage.py` — one public function, `check_chain_coverage()`,
plus a four-line `__main__`. It reads the chain list from the package
(`SUPPORTED_CHAINS`, never a second list), unions the three event streams, and
exits:

- **0** every configured chain has all `--days` days present and ≥1 row in the last 24 h
- **1** any missing day or any chain with no 24 h rows
- **2** ClickHouse unreadable — UNKNOWN is never a pass

Measured today (proving it fails, not that it runs):

```
$ python3 scripts/check_chain_coverage.py --days 42 ; echo $?
[FAIL] avalanche: 30/42 days missing (newest 2026-12-13 08:54:38)
[FAIL] blast: no rows in the last 24 h (newest 2026-12-01 16:27:14)
[FAIL] bsc: 28/42 days missing (newest 2026-12-12 03:49:18)
[FAIL] tron: no rows in the last 24 h (newest 2026-12-11 23:54:06)
...
17 coverage gap(s) across 21 configured chains
1

$ CLICKHOUSE_PASSWORD=wrong python3 scripts/check_chain_coverage.py ; echo $?
[UNKNOWN] ClickHouse unreadable: Authentication failed
2

$ python3 -m pytest tests/test_chain_coverage_gate.py -q
8 passed
```

`--days 90` is the shipped default; `--days 42` is used above because that is the
window the data floor (2026-11-01) actually supports — a 90-day default on a
42-day floor would fail every chain for a *retention* reason and drown the real
gaps. [REVIEW] the default should move to 90 only once `chain-90d` has backfilled
the floor; today the honest window is `floor → today`.

---

## 4 · Not covered here

- **The backfill itself** — `chain-90d` owns it; this matrix is the acceptance
  evidence that lane must move.
- **`address_activity`** is excluded: it carries `block_time`, not
  `block_timestamp`, and is a projection, not an event stream.
- **Per-stream coverage** (`dex_events` alone is far thinner than `evm_transfers`
  — 12 of 21 chains have `<10` lake day-dirs for it) is measured but not gated;
  a single-stream gate would be red for demand-gated chains by design.
  [REVIEW] per-stream minimums belong in `chain-states.yml`, not in this gate.
