---
title: "LAKE-90D-STATE — what each of the 21 chains actually holds, and what can still fill it"
type: explanation
status: canonical
owner: Rug Munch Media LLC Engineering
last_updated: 2026-12-13
---

# The 90-day lake: measured state per chain, and the exact remaining action

**Window:** `2026-09-14 .. 2026-12-12`, 90 days, **ending yesterday** — the same
window `lite_indexer/coverage/window.py` judges. Today is excluded on purpose: a
day still being written must never read as a hole.

**Measured on:** Talos, `2026-12-13`, against live ClickHouse (`wallet_memory`),
live B2 listings, and the repository at `37c544261` (post-#52).
Every number below is a query result or an `rclone lsf` count, not an inference.

**Coverage is measured by `block_timestamp` only.** `ingested_at` is the arrival
clock; 332 M `evm_transfers` rows arrived late carrying older block times, so an
`ingested_at` window reports coverage that does not exist.

---

## 0 · The three corrections this measurement forces

**1 · `rmi-chain-data/biglake` is a BLOCK-DAY dataset; the arrival-cursor delta is
`rmi-chain-lake-90d/parquet`.** These were previously conflated, and the
conflation makes the whole lake look useless. The manifests are unambiguous:

```
biglake/polygon/evm_transfers/2026-11-01/manifest.json
  "mode": "cursor", "cursor": "block_timestamp",
  "predicate": "chain = 'polygon' AND toDate(block_timestamp) = toDate('2026-11-01')"
biglake/base/evm_transfers/date=2026-11-28/manifest.json
  "source": "s3://aws-public-blockchain/v1.1/sonarx/base/transfers/date=2026-11-28/*.parquet"
```

versus, in the 90-day lake:

```
rmi-chain-lake-90d/parquet/polygon/evm_transfers/2026-12-12/manifest.json
  "export_mode":"arrival_cursor", "cursor_col":"ingested_at",
  "time_min":"2026-11-22 12:13:52+01", "time_max":"2026-12-13 00:58:31+01"
```

A directory named `2026-12-12` whose block times span `2026-11-22 .. 2026-12-13`
is a delta of what **arrived** that day. It cannot backfill a block-day. The
`biglake` object with a `toDate(block_timestamp) = toDate(...)` predicate can,
and does. So the answer to "can the archive supply it" is **yes for `biglake`
and `parquet`, never for `rmi-chain-lake-90d`**.

**2 · `rmi-chain-data/parquet` is frozen — it stopped at `2026-10-24`.** Measured:
`bsc` and `polygon` 30 days each ending `2026-10-24`; `optimism` 29, `base` 28,
`avalanche`/`gnosis` 27, `arbitrum` 25, `ethereum` 21. It supplies early-window
days only, which is exactly where it is useful.

**3 · 534 chain-days sit in the 90-day lake and supply ZERO block-days.** Those
directories are not wasted — they are the live-tier delta of a correct publisher —
but they are the wrong tool for a historical hole, and counting them as coverage
is the error this document exists to stop.

---

## 1 · The per-chain state

`lake` = day directories anywhere under `rmi-chain-lake-90d/parquet/<chain>/`
(any stream). `CH` = distinct `toDate(block_timestamp)` days in the window across
`evm_transfers ∪ dex_events ∪ deployer_events`. `missing` = `90 - CH`.
`lake-days` / `archive` = missing days an **existing B2 object can supply**, from
`biglake` (block-day) or `parquet` (frozen) respectively. `no source` = missing
days no current B2 object can supply — these need a provider or the RPC pool.
All 21 chains are in `SUPPORTED_CHAINS`.

| chain | lake | CH | missing | lake-days | archive | no source | verdict |
|---|--:|--:|--:|--:|--:|--:|---|
| polygon | 28 | **90** | 0 | 0 | 0 | 0 | **COMPLETE** |
| celo | 27 | 89 | 1 | 0 | 0 | 1 | 1-day hole `2026-10-31` |
| scroll | 26 | 87 | 3 | 0 | 2 | 1 | 2 fillable, 1 RPC-only |
| fantom | 27 | 86 | 4 | 0 | 3 | 1 | 3 fillable, 1 RPC-only |
| ethereum | 29 | 82 | 8 | **8** | 0 | 0 | **fully fillable from `biglake`** |
| optimism | 28 | 79 | 11 | 0 | 7 | 4 | 7 archive, 4 provider |
| metis | 27 | 75 | 15 | 0 | 1 | 14 | **no third-party source** |
| zksync | 26 | 73 | 17 | 0 | 3 | 14 | 3 archive, 14 provider |
| linea | 21 | 70 | 20 | 0 | 3 | 17 | 3 archive, 17 provider |
| gnosis | 27 | 69 | 21 | 0 | 19 | 2 | 19 archive, 2 provider |
| base | 28 | 64 | 26 | **20** | 5 | 6 | **20 fillable**, 6 provider |
| mantle | 22 | 62 | 28 | 0 | 2 | 26 | 2 archive, 26 provider |
| arbitrum | 28 | 57 | 33 | **29** | 16 | 4 | **29 fillable**, 4 provider |
| blast | 27 | 54 | 36 | 0 | 1 | 35 | 1 archive, 35 provider |
| solana | 16 | 54 | 36 | 0 | 2 | 34 | 2 archive, 34 provider |
| fraxtal | 25 | 53 | 37 | 0 | 1 | 36 | 1 archive, 36 provider |
| avalanche | 24 | 49 | 41 | 0 | 9 | 32 | 9 archive, 32 provider |
| bsc | 22 | 46 | 44 | 0 | 6 | 38 | 6 archive, 38 provider |
| tron | 26 | 42 | 48 | 0 | 3 | 45 | 3 archive, 45 provider |
| hyperliquid | 26 | 31 | 59 | 0 | 1 | 58 | 1 archive, 58 provider |
| robinhood | 24 | 22 | 68 | 0 | 1 | 67 | 1 archive, 67 provider |
| **TOTAL** | **534** | **1334** | **556** | **57** | **85** | **435** | 121 fillable today (21 objects overlap both) |

`lake-days` and `archive` overlap on 21 days (a `biglake` and a frozen `parquet`
object for the same day), hence 57 + 85 = 142 against 121 distinct fillable days.

---

## 2 · Can a provider supply the remainder? Per chain, with the actual source

The provider columns are the ones that can produce a **block-day** of transfers,
not merely a block header: **HyperSync** (Envio), **SQD** (Subsquid), **Goldsky**
(CryptoHouse), **BigQuery** public, **AWS sonarx** S3. Facts from
`docs/DATA-SOURCE-MATRIX.md` (validated 2026-10-03) plus the measured B2 inventory.

| chain | no-source days | can a provider supply? | which one | why / caveat |
|---|--:|:--:|---|---|
| ethereum | 0 | n/a | — | nothing missing once `biglake` is read |
| polygon | 0 | n/a | — | complete |
| celo | 1 | **YES** | HyperSync, SQD | HS lists celo (42220); traces included |
| scroll | 1 | **YES** | HyperSync, SQD | `2026-09-14`, one day |
| fantom | 1 | **YES** | HyperSync, SQD | `2026-09-14` only |
| optimism | 4 | **YES** | HyperSync, SQD | `2026-11-12..11-15` |
| base | 6 | **YES** | AWS sonarx, Goldsky, HyperSync | `2026-12-05..12-10`; sonarx is the free full set |
| arbitrum | 4 | **YES** | AWS sonarx, HyperSync | `2026-11-29..30`, `12-05`, `12-10` |
| zksync | 14 | **YES** | HyperSync, SQD | HS includes zksync |
| linea | 17 | **YES** | HyperSync, SQD | HS includes linea |
| gnosis | 2 | **YES** | HyperSync, SQD | traces on-request at HS, transfers fine |
| mantle | 26 | **YES** | HyperSync, SQD | HS includes mantle |
| blast | 35 | **YES** | HyperSync, SQD | HS includes blast; chain is low-volume |
| fraxtal | 36 | **YES** | HyperSync, SQD | HS includes fraxtal |
| avalanche | 32 | **YES** | HyperSync, SQD | HS includes avalanche |
| bsc | 38 | **YES** | HyperSync, SQD | AWS `bnb` is blocks+txs ONLY — no transfers, so HS/SQD are the real path |
| tron | 45 | **YES** | SQD, HyperSync | SQD carries tron natively; HS tron 728126428 |
| hyperliquid | 58 | **YES** | HyperSync, SQD | HS includes hyperliquid (999) |
| robinhood | 67 | **YES** | HyperSync, SQD | HS includes robinhood (4663) |
| solana | 34 | **YES** | Goldsky/CryptoHouse, BigQuery | CryptoHouse `solana` is the $0 source with instruction depth; BigQuery `crypto_solana_mainnet_us` |
| metis | 14 | **NO** | — | **no third-party free source exists**; HS does not list metis, no BigQuery dataset, no sonarx path. RPC-pool re-derivation (`backfill-evm-hours.py`) is the only route |

**Reading of §2:** 20 of 21 chains have a third-party provider for every
source-absent day. **Metis does not** — it is the one chain where the RPC pool is
the only answer, and its 14 days are therefore the most expensive in the fleet.

---

## 3 · The exact remaining action, per chain

Ordered by cost, cheapest first. "Fill" means load the existing B2 object into
ClickHouse; "acquire" means pull from a provider and then publish.

| chain | action |
|---|---|
| **polygon** | nothing — complete. Keep the daemon writing. |
| **celo** | acquire `2026-10-31` from HyperSync (1 day), then re-run the gate. |
| **scroll** | fill `2026-09-15..09-16` from frozen `parquet`; acquire `2026-09-14`. |
| **fantom** | fill `2026-09-15..09-16`, `2026-10-24`; acquire `2026-09-14`. |
| **ethereum** | fill all 8 days from `biglake/ethereum/{token_transfers,traces}` — no provider call needed. |
| **optimism** | fill 7 days from `parquet`; acquire `2026-11-12..11-15`. |
| **base** | fill 20 days from `biglake/base/evm_transfers` (sonarx-sourced); acquire `2026-12-05..12-10` from sonarx. |
| **arbitrum** | fill 29 days from `biglake/arbitrum/evm_transfers`; acquire `11-29..30`, `12-05`, `12-10`. |
| **gnosis** | fill 19 days from `parquet`; acquire `2026-09-14`, `2026-09-21`. |
| **zksync** | fill 3 days from `parquet`; acquire the 14 listed days. |
| **linea** | fill 3 days from `parquet`; acquire the 17 listed days. |
| **mantle** | fill 2 days from `parquet`; acquire 26 days. |
| **blast** | fill `2026-09-16`; acquire 35 days. **Chain is stale** (newest `2026-12-01`) — restart it first or the gap regrows. |
| **solana** | fill 2 days from `parquet`; acquire 34 days from CryptoHouse (`solana.instructions` for traces). |
| **fraxtal** | fill `2026-09-16`; acquire 36 days. |
| **avalanche** | fill 9 days from `parquet`; acquire 32 days. |
| **bsc** | fill 6 days from `parquet`; acquire 38 days. **Also carries 18,883,568 fingerprint rows** (§4) — repair before filling or the day counts stay wrong. |
| **tron** | fill 3 days from `parquet`; acquire 45 days via SQD. **Stale** since `2026-12-02`. |
| **hyperliquid** | fill `2026-09-16`; acquire 58 days. Longest single gap `2026-09-21..11-15`. |
| **robinhood** | fill `2026-09-16`; acquire 67 days. Worst chain in the fleet. |
| **metis** | acquire 14 days from the **RPC pool only** (`scripts/backfill-evm-hours.py`, chain=metis). No provider exists; budget the RPC calls explicitly. |

---

## 4 · The two defects this measurement found

### 4a · The repair tool from #52 cannot run against the live schema

`scripts/repair-block-timestamps.py` queries a column that does not exist:

```
Python exception: RuntimeError: ClickHouse 404: Code: 47.
Unknown expression or function identifier `_block_timestamp` ...
Maybe you meant: ['block_timestamp']. (UNKNOWN_IDENTIFIER)
  at scripts/repair-block-timestamps.py:206 in _corrupt_blocks
```

The live columns are `block_number UInt64`, `block_timestamp DateTime`,
`ingested_at DateTime` — the leading underscore is a stale name from before a
rename. So `--plan`, the documented mandatory first step, **fails closed and
writes nothing** (which is the safe direction, but it means the repair has never
been planned, let alone run). The fingerprint itself is real and is still there:

```
bsc      block_timestamp = ingested_at → 18,883,568 of 19,170,155 rows
polygon  block_timestamp = ingested_at → 106,329,931 of 385,121,947 rows
```

**Fix:** rename `_block_timestamp` → `block_timestamp` in the query builders
(`_FINGERPRINT`, `_corrupt_blocks`, `_rewrite_batch`) and re-run `--plan` for
`bsc` and `polygon` before any fill. Not done here: it is a repair of a repair,
and the repair is a multi-hour data operation that belongs in its own lane.

### 4b · The coverage gate's numerator spans 91 calendar days

`_UNION_SQL` filters `block_timestamp >= today() - {days}`, which is **today plus
90 earlier days — 91 distinct dates**, while the window it claims to judge is
`days=90` ending yesterday. The off-by-one is visible in the numbers: polygon
reports `91` days present for a 90-day window.

It is not cosmetic — it produces a **false pass**. `celo` is missing
`2026-10-31` and still passes the live gate, because its present-day count reaches
90 by counting today:

```
celo: uniqExact(toDate(block_timestamp)) over the gate's span  = 90
celo: same, restricted to the real window (d < today)          = 89   ← 1 day short
gate verdict for celo: no [FAIL] line, i.e. PASS (measured 2026-12-13)
```

**Fix:** bound the numerator with `AND block_timestamp < today()` so the gate
counts the same days it judges. That is a two-line change plus a regression test
for a chain holding today and missing one earlier day. Also not done here — the
lane's contract is the document, and changing a gate that currently fails (exit 1,
22 gaps) mid-measurement would make this document unreproducible.

---

## 5 · Honest summary

- **1334 of 1890** chain-days exist in ClickHouse (21 × 90). **556 missing.**
- **121 of the 556 are fillable today** from an object already in B2 — 57 from
  `biglake`, 85 from the frozen `parquet`, 21 on both.
- **435 need a provider.** 20 of 21 chains have one (HyperSync 18 chains, SQD for
  tron and the long tail, CryptoHouse/BigQuery for solana). **Metis has none.**
- **534 chain-days in `rmi-chain-lake-90d` are arrival deltas** and supply zero
  block-days. They are correct data in the wrong shape for this job.
- **`#52` closed the fabrication at the writer.** The rows already written keep
  the wrong stamp, and the tool that would repair them does not run (4a).
- **The gate that reported this faithfully also over-reports by one day** and
  passes celo while celo is one day short (4b).
