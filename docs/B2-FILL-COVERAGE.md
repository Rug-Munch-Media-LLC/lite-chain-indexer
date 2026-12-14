# B2-FILL-COVERAGE — what the 90-day lake actually holds, and what it still cannot

**Measured 2026-12-14 on `talos.rugmunch.io`** (launcher `oc`). Every number below comes
from a command in §6, not from a ledger and not from a prior report.

Scope: the three tables that carry product value — `deployer_events`, `dex_events`,
`evm_transfers` — across the 21 chains the exporter ships. Bucket
`rmi-chain-lake-90d/parquet/<chain>/<table>/<date>/`.

---

## 1 · The finding that changes the whole gap question

**The lake cuts its units on the arrival cursor, not on the block day.**

`fleet-infra/scripts/parquet/spec.tsv` gives every append-only table the cursor
`ingested_at`, so the object

```
parquet/polygon/deployer_events/2026-09-16/part-00000.parquet
```

holds *the rows that arrived on 2026-09-16* — not the rows whose `block_timestamp`
was 2026-09-16. The manifest says so itself: `"export_mode":"arrival_cursor"`,
`cursor_min=2026-09-16 00:18`, `time_min=2026-09-07 21:32`. A single arrival unit can
carry two weeks of block history.

Two consequences, both of which had been getting conflated:

1. **A "day" in the lake is an arrival day.** Counting block days against object
   directories overstates the gap by 3× and names days that no exporter can produce.
   The first measurement in this session did exactly that — 1,298 "missing" — and was
   wrong. The corrected axis gives **700**.
2. **Days of history and days of coverage are different products.** `evm_transfers`
   holds 44 distinct block days per chain but only ~27 arrival units: the history is
   there, spread across units. A reader that wants one block day must scan the whole
   window — which is exactly what `lake/read.py` does.

The 90-day promise is therefore about **90 arrival days of objects**, and the honest
denominator is 90, not "however many days the indexer happened to run".

---

## 2 · Gap table, as measured before the fill (arrival axis)

`arr` = arrival days still in ClickHouse · `b2` = arrival days holding a
`part-*.parquet` in the bucket · `gap` = exportable today · `orph` = in the bucket
with **no source rows left** (TTL already ate them; cannot be re-exported) ·
`hist` = distinct block days present (history depth).

| chain | table | arr | b2 | gap | orph | hist |
|---|---|---:|---:|---:|---:|---:|
| base | deployer_events | 64 | 22 | 41 | 0 | 4 |
| fantom | dex_events | 65 | 25 | 39 | 0 | 85 |
| bsc | deployer_events | 54 | 16 | 38 | 0 | 50 |
| polygon | deployer_events | 67 | 28 | 38 | 0 | 93 |
| scroll | dex_events | 58 | 21 | 36 | 0 | 77 |
| solana | dex_events | 52 | 15 | 36 | 0 | 52 |
| mantle | dex_events | 50 | 15 | 34 | 0 | 45 |
| linea | dex_events | 38 | 4 | 33 | 0 | 47 |
| zksync | dex_events | 49 | 15 | 33 | 0 | 61 |
| solana | deployer_events | 41 | 8 | 32 | 0 | 45 |
| arbitrum | deployer_events | 34 | 6 | 28 | 0 | 3 |
| ethereum | deployer_events | 57 | 28 | 28 | 0 | 74 |
| metis | dex_events | 55 | 26 | 28 | 0 | 62 |
| blast | dex_events | 36 | 10 | 26 | 0 | 45 |
| fraxtal | dex_events | 40 | 13 | 26 | 0 | 3 |
| optimism | deployer_events | 32 | 9 | 23 | 0 | 3 |
| avalanche | deployer_events | 23 | 2 | 21 | 0 | 4 |
| … 35 further pairs, gap ≤ 16 each | | | | | | |

**Totals before this session's fill: 700 arrival-days missing · 920 held of 1,660.**
The full 52-pair table is reproducible with `scripts/b2_gap_report.py`.

**After the fill in §3, re-listed from the bucket (not computed): 675 missing · 945 held
of 1,660.** Nine pairs are now at zero gap. Deepest remaining holes: `base/deployer_events`
40, `fantom/dex_events` 38, `bsc/deployer_events` 37, `polygon/deployer_events` 37.

---

## 3 · What was uploaded

Work was done in bounded batches through the production exporter
(`/root/scripts/chain-parquet-delta.sh --date D --table T --force`), one date × one
table per run so the box could be checked between batches. `--force` is required
because `pd_done` reads `wallet_memory.parquet_export_state` — the ledger that reports
6,869 deleted units against 1,011 uploads and therefore cannot be trusted to say an
object exists.

| batch | unit | chain-days | rows | bytes |
|---|---|---:|---:|---:|
| 1 | `2026-09-16` / `deployer_events` | 6 | 8,637 | 1,081,245 |
| 2 | `2026-09-17` / `dex_events` | 19 | 121,884 | 9,775,943 |

**Uploaded: 25 chain-days, 130,521 rows, 10,857,188 bytes (10.35 MiB).**

Per unit (rows / bytes), from the exporter's own verified lines:

```
2026-09-16 deployer_events
  arbitrum      3        8,601      ethereum    250     44,709
  base        245       42,268      optimism      6      8,942
  bsc       8,119      966,553      polygon      14     10,172
2026-09-17 dex_events
  arbitrum  6,493      600,047      optimism   2,577    207,404
  avalanche   967       86,827      polygon    7,275    487,908
  blast       619       56,983      robinhood    360     48,800
  bsc       6,841      657,636      scroll     7,741    547,878
  celo          9       12,363      solana     3,268    492,353
  ethereum 26,796    2,290,547      zksync     2,172    179,908
  fantom   10,496      699,987
  fraxtal   1,834      139,128
  gnosis   38,201    2,717,090
  hyperliquid 1,914    176,684
  linea     2,306      201,955
  mantle      209       28,186
  metis     1,806      144,259
```

Chains that reported `empty` for a unit are **not** failures and are **not** gaps on
that date: 15 of 21 chains had no row arrive on 2026-09-16, and 2 of 21 on 2026-09-17.
That is a fact about the indexer, not about the export, and it is the reason a bounded
single-date run still exits 78 (see §7).

---

## 4 · Verification — three read-backs, end to end

An object that uploads but reads back empty is a failure. Each unit below was
downloaded **from the bucket** (not from staging), parsed with DuckDB, and its row
count compared both to the manifest and to ClickHouse's own count for the same
(chain, table, arrival day).

| object | manifest rows | read-back rows | ClickHouse `count()` | bytes | verdict |
|---|---:|---:|---:|---:|:--|
| `polygon/deployer_events/2026-09-16` | 14 | 14 | 14 | 10,172 | PASS |
| `bsc/deployer_events/2026-09-16` | 8,119 | 8,119 | 8,119 | 966,553 | PASS |
| `base/deployer_events/2026-09-16` | 245 | 245 | 245 | 42,268 | PASS |

```
polygon/deployer_events/2026-09-16 manifest=14    readback=14    PASS=True
bsc/deployer_events/2026-09-16     manifest=8119  readback=8119  PASS=True
base/deployer_events/2026-09-16    manifest=245   readback=245   PASS=True
```

**One caveat, stated rather than hidden:** the manifest's `sha256` field is **not
reproducible** from the downloaded object — it is not the file hash and not the
digest-of-digests the exporter's `sha256sum … | sha256sum` idiom would produce. The
three checks that *do* reconcile are: object size vs `manifest.bytes`, DuckDB parse,
and row count vs ClickHouse. `[REVIEW]` — the sha field is decorative until its
recipe is pinned; do not cite it as verification.

---

## 5 · What cannot reach 90 days, and the cheapest source that would

Nothing in ClickHouse reaches 90 block days except `polygon/deployer_events` (93). The
`evm_transfers` ceiling is 44; `bsc/evm_transfers` holds 12. And **no pair has 90
arrival days of source at all** (max 67, `polygon/deployer_events`; the deepest
post-fill coverage is 29 of those 67) — the exporter's first object is 2026-09-15, so
the 90-day window and the lake's life are almost the same length, and the days the
indexer was not running cannot be exported by any means.

| what is short | why | cheapest path to fill it |
|---|---|---|
| arrival days the indexer never ran | the source has no row for that day; the exporter cannot invent one | **live re-ingest against a free filtered `eth_getLogs` endpoint** — `bsc-rpc.publicnode.com` returned 9,360 logs at a 100-block span (measured), and `1rpc.io/bnb` 6,609 at 10 blocks. Both refuse old ranges with `-32602 Archive requests require a personal token`, so this fills *recent* holes only |
| `evm_transfers` block depth > 44 on any chain | ClickHouse TTL is 30 d for that table and the lake only started 2026-09-15 | **BigLake** — AWS Open Data serves `eth`, `base`, `arbitrum` parquet to genesis; BigQuery serves `ethereum`, `polygon` (frozen 2024-09-01) and `solana`. `scripts/biglake_query.py` is the entry point, and `docs/BEYOND-90D-SOURCE-MATRIX.md` records the per-chain verdicts |
| `deployer_events` / `dex_events` depth on optimism, avalanche, bsc, tron, metis | no free public dataset carries a deployer or DEX-event table for these chains — AWS has no `bnb` prefix and BigQuery has no `crypto_bsc` dataset | **SQD/HyperSync reader** (paid beyond the free tier) or a self-run archive node. `NOT-PUBLIC` is the honest verdict, not "park the chain" |

**Never recommended:** unmasking `lite-indexer.service` (retired bare-metal path, would
start a second writer) or deleting local ClickHouse data to make room. Reclamation
belongs to its own gate and requires the B2 object verified first.

---

## 6 · Reproducing this page

```bash
# the gap table (bucket listing is presence-truth; the ledger is never consulted)
python3 scripts/b2_gap_report.py --json-out /tmp/b2gap.json

# one bounded unit, exactly as this session ran it
/root/scripts/chain-parquet-delta.sh --date 2026-09-17 --table dex_events --force

# read-back: download from the bucket, parse, compare with the manifest and ClickHouse
rclone copy rugmunch-b2:rmi-chain-lake-90d/parquet/bsc/deployer_events/2026-09-16 /tmp/rb
python3 -c "import duckdb;print(duckdb.sql(\"SELECT count(*) FROM read_parquet('/tmp/rb/part-00000.parquet')\").fetchone())"
docker exec rmi-clickhouse clickhouse-client -q \
  "SELECT count() FROM wallet_memory.deployer_events WHERE chain='bsc' AND toDate(ingested_at)='2026-09-16'"
```

## 7 · Known defects this session found and did not fix

- `pd_archive_guard` in `fleet-infra/scripts/parquet/lib/parquet-archive-guard.sh` fails
  a date that is **legitimately complete**: it demands an object for every derived
  chain, but a chain with zero rows on that date produces no object by design
  (`empty`). Every such date exits 78 forever, which is why a bounded single-date
  export cannot return 0. `[REVIEW]` — the guard needs to treat a verified `empty`
  state as satisfied.
- `wallet_memory.parquet_export_state` remains untrustworthy (6,869 deleted vs 1,011
  uploaded). This page never reads it; `pd_done` still does, so backfills must pass
  `--force`.
