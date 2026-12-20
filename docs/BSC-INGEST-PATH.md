# BSC ingest path — measured, not argued

**Date:** 2026-12-14 · **Host:** the build box (`[INTERNAL_HOST]`, launcher `oc`) · **Repo:** the `lite-chain-indexer` checkout
**Verdict: bsc ingests. The blocker is a query shape the code sends and misclassifies — not BSC, not CPU, not slots, and not "free endpoints refuse everything".** Every number below is a raw response measured from this host in this session.

---

## 1. Root cause — two defects, both proven

The previous lane's claim was "free BSC nodes refuse the query shape at any span". That is
half right and the wrong half was acted on. Measured:

**Defect A — the slice is an ARCHIVE read, 9.72 M blocks behind tip.**

```
logs: chain_disabled_stalled stalled_s=40407 last_block=129551891
logs: sync_slice_timeout slice_from=129551892 slice_to=129551901 timeout_s=90.0 slices_done=0
metrics: lite_indexer_state_last_block{chain="bsc"} 129551891
         lite_indexer_chain_ingest_age_seconds{chain="bsc"} 41809   (11.6 h)
         lite_indexer_chain_rows_1h{chain="bsc"} 0
         lite_indexer_rpc_pool_logs_endpoints{chain="bsc"} 4
```

```
bsc head (measured)     139,271,344
next slice requested    129,551,892
gap                     9,719,452 blocks  (~84 days at 0.75 s/block)
```

The daemon is not stalled at the tip — it is **catching up through history** and has fallen out of
the free-archive window. `pre-jump-120079834` shows it was re-anchored from 120.08 M to 129.55 M on
2026-10-23, i.e. it has been grinding forward through old blocks ever since. A 10-block slice at
129.55 M costs 90 s not because 10 blocks are expensive (they cost **1.0 s**, §3) but because the
height is archival.

**Defect B — the query carries no `address`, and `-32602` is misclassified as a range error.**

`lite_indexer/rpc/client_logs.py::_logs_filter` emits `{"fromBlock","toBlock","topics":[topic]}` and
**omits `address` whenever the caller passes `None`**. Every archive-capable free endpoint *requires*
`address` on an archival read:

```
pocket      topic-only @129551892 -> ERR[-32602]: invalid argument 0: missing required field 'address'
publicnode  topic-only @tip       -> ERR[-32701]: Please specify an address in your request
```

Then `lite_indexer/rpc/range_split.py`:

```
INVALID_PARAMS_CODE = -32602
classify_logs_error(...)        # -32602 -> "range"
```

`-32602` is treated as *"range too large"*, so the splitter **bisects a query that can never
succeed**: 10 → 5+5 → 2+2 → 1-block calls, each rejected for a missing field, across 4 logs
endpoints with retries and backoff, until the 90 s slice budget expires. `slices_done` stays 0
forever. The same code also swallows `-32602 "eth_getLogs is limited to 0-50 blocks"` (1rpc) and
`"Archive requests require a personal token"` (publicnode) as range errors, so no amount of
bisection helps either.

**That is the whole failure.** Fix the shape, not the chain.

---

## 2. Endpoint / span table (raw, measured)

BSC head ≈ 139,270,917–139,271,344 during the sweep. `OK:n=` is the number of logs returned.

| endpoint | head | topic-only /10 | topic-only /100 | topic-only /1000 | addr+topic /100 | at the daemon's archive height 129,551,892 |
|---|---:|---|---|---|---|---|
| **bsc.api.pocket.network** | 139,271,282 | OK n=1919 | **OK n=19814** | `-32602` range exceeded | — | topic-only `-32602 missing 'address'`; **addr+topic 10 blk → OK n=560 in 1.03 s**, **100 blk → OK n=6,754 in 2.29 s** |
| **rpc-bsc.48.club** | 139,271,309 | OK n=2192 | **OK n=20398** | `-32602` latest 250 only | `-32602` latest 250 | `-32602 only the latest 250 blocks are served` |
| **bsc-rpc.publicnode.com** | 139,271,332 | `-32701` need address | `-32701` | `-32701` | **OK n=9443** (500 blk → `-32602 >20000 results`) | **HTTP 403 Forbidden** |
| bsc.publicnode.com | 139,271,332 | `-32701` | `-32701` | `-32701` | `-32602 >20000` | — |
| **1rpc.io/bnb** | 139,271,026 | **OK n=1950** (unfiltered n=6860) | `-32602` max **50 blocks** | — | OK n=4517 @49 blk (`-32029` rate limit) | `-32000 header not found` |
| bsc-dataseed.binance.org | — | `-32005 limit_exceeded` | `-32005` | `-32005` | `-32005` | `-32005` |
| bsc.blockrazor.xyz | 139,271,344 | OK n=2141 | `-32602` max **25 blocks** | — | `-32602` | — |
| binance.nodereal.io | 139,270,930 | `-32005` | `-32005` | `-32005` | `-32005` | — |
| bsc-mainnet.public.blastapi.io | 139,270,927 | `-32000` | `-32000` | — | — | — |
| bsc.llamarpc.com | DOWN | Cloudflare 525 | | | | |
| bsc.blockpi.network/v1/rpc/public | DOWN | `Apikey not found` | | | | |
| rpc.ankr.com/bsc | DOWN | `Unauthorized` | | | | |
| bsc.drpc.org | DOWN | public rate limit | | | | |

**Two endpoints already in our own pool carry the whole load and the previous lane never probed
them**: `pocket` (T1, keyless, archive-capable) and `48.club` (T1). Both serve the indexer's
100-block topic-only shape near tip.

### Per-endpoint structural caps (what the span must respect)

| endpoint | cap | limiting axis |
|---|---|---|
| pocket | 100-block topic-only near tip; **no fixed block cap when `address` is set** | result count / relay timeout (~20 s at 1000 blk) |
| publicnode | **20,000 results** | result count, **not** block range |
| 1rpc | **50 blocks** hard | block range |
| 48.club | **latest 250 blocks** | age |
| blockrazor | **25 blocks** | block range |

`publicnode`'s cap is a **result count**, so the span must be chosen by expected log volume, not a
constant. 100 blocks of USDT Transfers = 9,443 logs (safe); 500 blocks = >20 k (rejected).

---

## 3. Filtered vs unfiltered — the proof

Same 10-block span, same endpoint, only the filter differs:

```
publicnode @ tip 139,271,344
  topic-only  10 blk  -> ERR[-32701]: Please specify an address in your request
  addr+topic  10 blk  -> OK n=727
  addr+topic 100 blk  -> OK n=9,443
  addr+topic 500 blk  -> ERR[-32602]: query exceeds max results 20000

pocket @ archive 129,551,892   (the daemon's own stuck slice)
  topic-only  10 blk  -> ERR[-32602]: invalid argument 0: missing required field 'address'
  addr+topic  10 blk  -> OK n=560     1,030 ms
  addr+topic 100 blk  -> OK n=6,754   2,292 ms
  addr+topic  10 blk x3 (same range, 1 s apart) -> 1,071 / 1,191 / 1,238 ms, n=560/681/710
  addr array n=1 / 10 / 100 / 300 addresses -> 580 / 541 / 853 / 867 ms, all accepted
```

**Conclusion, explicitly: the fix is filtered ingestion, not a new provider.** A 10-block archival
slice costs **1.0 s filtered** and **never completes unfiltered** — the difference is the filter, at
the same height, same endpoint, same second.

---

## 4. HyperSync (Envio) — reachable, needs a free token, no adapter today

```
POST https://bsc.hypersync.xyz/query   -> {"error":"Your token is malformed. API Tokens can be
                                          created at https://app.envio.dev/api-tokens"}
GET  https://bsc.hypersync.xyz/heights -> same
```

**Verdict:** the service is up and it is exactly the right tool for the archive gap, but it now
requires an API token on every request. Free tier exists (signup at app.envio.dev). There is **no
HyperSync adapter in this repo** — `lite_indexer/ingest/lake_sqd.py` is the nearest cousin and is
not a drop-in. Cost: one token + one adapter (~a day), only needed for the 9.72 M-block history,
**not** for live ingestion. Keep as the backfill fallback behind §5's option 1.

---

## 5. Our own lake — it cannot close the gap (measured, and it is the opposite of the assumption)

`wallet_memory` in ClickHouse (`rmi-clickhouse`), chain `bsc`:

| table | rows | min block | max block | distinct days |
|---|---:|---:|---:|---:|
| `evm_transfers` | 19,005,660 | 119,982,768 | **129,542,491** | 12 |
| `dex_events` | 161,251 | 119,257,623 | **129,551,891** | 10 |
| `deployer_events` | 77,781 | 119,029,507 | 129,551,877 | 50 |

The lake's highest bsc block is **129,551,891 — exactly the highwater**. Rows above it: **zero**.
The 9,719,452-block gap (`129,551,892 → 139,271,344`) is absent from our own data, because our data
is the output of the very ingest that is stuck.

Object storage confirms it: `rmi-minio` holds only `langfuse-events/`, `langfuse-media/`,
`rmi-backups/` — there is **no `rmi-chain-lake-90d` bucket on this host** (referenced in
`docs/B2-PERMANENCE.md` as a B2 bucket, not a MinIO one), and `scripts/biglake_query.py` is a
one-line `...` stub from the previous lane — not a usable query path.

**Backfill-from-our-own-lake is therefore not available for the gap.** It *is* available for
re-verification of 119.0 M–129.55 M (19 M transfer rows) if the re-anchor in §6 needs a
reconciliation after the jump.

---

## 6. The one change that makes bsc ingest

Ordered by preference. **1 and 2 together are the fix; the rest is history.**

### 6.1 Stop sending an address-less archive query (the defect)

`lite_indexer/chains/endpoints.py` — bsc pool: `pocket` first, then the tip-only endpoints. Drop
the ones measured dead (`llamarpc`, `blockpi`, `ankr`, `drpc`), keep `1rpc` and `48.club` as
tip-only sweepers, and demote `bsc-dataseed.binance.org`/`nodereal` (unconditional `-32005`).

```diff
 "bsc": [
-    "https://bsc-dataseed.binance.org",      # -32005 at every span, every height
+    "https://bsc.api.pocket.network",        # T1 archive-capable, REQUIRES address on archive
+    "https://bsc-rpc.publicnode.com",        # tip only: 20k-result cap, 403 in archive
+    "https://1rpc.io/bnb",                   # tip only: 50-block range cap
+    "https://rpc-bsc.48.club",               # tip only: latest 250 blocks
+    "https://bsc-dataseed.binance.org",      # last resort (measured -32005)
 ]
```

`lite_indexer/rpc/client_logs.py` — **never emit an address-less log query for bsc**. The decoder
already supports `address: str | None`; the workflow set is already narrow (`enabled_events:
["deployer","dex"]` in `/data/state/lite_bsc.json`), so a watchlist exists:

```diff
 filter_params: dict[str, Any] = {
     "fromBlock": hex(from_block),
     "toBlock": hex(to_block),
     "topics": [topic],
 }
 if address:
     filter_params["address"] = address
+elif chain_watchlist(topic):            # bsc: facts, pools, deployer targets
+    filter_params["address"] = chain_watchlist(topic)
```

`lite_indexer/rpc/range_split.py` — **a shape error is not a range error**:

```diff
-INVALID_PARAMS_CODE = -32602   # treated as "range"
+def is_shape_error(message: str) -> bool:
+    m = message.lower()
+    return ("missing required field" in m            # pocket: no address
+            or "archive requests require" in m       # publicnode: no personal token
+            or "please specify an address" in m)     # publicnode -32701
```

A shape error must **fail the endpoint out of the pool for that height** and be reported — never
bisected. Bisecting it is what converts a 1 s query into a 90 s timeout.

### 6.2 Re-anchor the highwater over the gap (there is no free RPC for 84 days of history)

Re-anchoring is an established operation here — `/data/state/lite_bsc.json.pre-jump-120079834` is
the artefact of the last one. Same convention:

```bash
docker exec rmi-lite-indexer sh -c '
  cd /data/state &&
  cp lite_bsc.json lite_bsc.json.pre-jump-129551891 &&
  cp highwater_bsc.json highwater_bsc.json.pre-jump-129551891 &&
  python3 - <<PY
import json, datetime, urllib.request
req = urllib.request.Request("https://bsc.api.pocket.network",
    data=b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"eth_blockNumber\",\"params\":[]}",
    headers={"Content-Type":"application/json"})
tip = int(json.loads(urllib.request.urlopen(req, timeout=10).read())["result"], 16)
for f in ("lite_bsc.json", "highwater_bsc.json"):
    d = json.load(open(f))
    d["last_block"] = tip - 50          # 50-block reorg margin
    d["last_timestamp"] = datetime.datetime.now(datetime.timezone.utc).isoformat()
    json.dump(d, open(f, "w"), indent=2)
print("re-anchored bsc to", tip - 50)
PY'
```

The gap is recorded, not hidden: open a `lite_indexer_coverage_gap_blocks{chain="bsc"}` counter with
the jumped span so `scripts/check_chain_coverage.py` fails until it is backfilled (§6.4), instead of
a silent hole.

### 6.3 Span and endpoint policy (chosen from the caps in §2, not guessed)

| chain | span | endpoint order | why |
|---|---:|---|---|
| bsc | **100 blocks, address-filtered** | pocket → publicnode → 1rpc → 48.club | 2.3 s and 6.7 k logs on pocket; publicnode's 20 k-result cap is only safe *because* the address filter narrows it |
| bsc (tip sweep) | 10 blocks | 1rpc (unfiltered answers, n=6,860) | closes the filtered-only blind spot, §7 |

`METRICS_PORT=9109`; pool already reports `max_span=100 usable_span=110 logs_endpoints=4`, so the
span needs no new machinery — it needs the address to make those spans *acceptable*.

### 6.4 Backfill of the 84-day gap (deliberately out of the live path)

Options, cheapest first: **(a)** HyperSync free tier + a new `ingest/hypersync.py` adapter (§4);
**(b)** publicnode/QuickNode archive token — the smallest paid tier that serves BSC archive logs is
NodeReal/QuickNode BSC at roughly **$10–50/month** (personal token, `-32602` names it explicitly);
**(c)** accept the gap permanently and let `check_chain_coverage.py` carry it as declared debt.
Live ingestion does not wait on any of them.

### 6.5 Acceptance command — proves `slices_done` rising and `last_block` advancing

```bash
# 1. slices complete and the highwater moves
docker logs --since 10m rmi-lite-indexer 2>&1 | grep '"chain": "bsc"' \
  | grep -E 'sync_slice_timeout|slice_done|sync_cycle' | tail -10

# 2. the number that must increase (run twice, 5 min apart)
docker exec rmi-lite-indexer cat /data/state/lite_bsc.json | python3 -c 'import json,sys;print(json.load(sys.stdin)["last_block"])'

# 3. metrics: lag falling, rows appearing, stall clearing
docker exec rmi-lite-indexer sh -c 'curl -s http://127.0.0.1:9109/metrics' \
  | grep -E 'lite_indexer_(chain_lag_blocks|chain_rows_1h|chain_stalled|state_last_block)\{chain="bsc"'
```

Pass = `sync_slice_timeout` absent for bsc, `last_block` strictly increasing across the two samples,
`chain_rows_1h{chain="bsc"} > 0`, `chain_stalled{chain="bsc"} 0`.

---

## 7. What filtered-only ingestion misses, and how the gap is closed

`enabled_events: ["deployer","dex"]` — bsc indexes deployer + dex events, **not** all transfers.
Under an `address` filter we see only what is in the watchlist:

| event | filterable by | what we would MISS |
|---|---|---|
| `PairCreated` (V2/V3 factories) | factory address — **fixed, 2 addresses** | nothing: discovery stays complete |
| `Swap` / `Mint` / `Burn` (V2/V3 pools) | pool address array (**9,794 pools** known in `dex_events`) | swaps on pools created after the last factory sweep — bounded by sweep latency |
| deployer events | deployer address set | deployments from addresses not yet known |

**The blind spot is new-pool discovery lag**, not data loss: a pool's first swaps are invisible until
its `PairCreated` is seen. Close it with the **periodic unfiltered tip sweep on 1rpc**, which is
measured working (`unfiltered /10 → OK n=6,860`): every 60 s, a 10-block unfiltered scan at tip, run
purely to discover new pools/factories, which then join the address array. That converts
"filtered-only" into "filtered + discovery", with 1rpc's 50-block cap respected by construction.

Address arrays are cheap — 300 addresses answered in **867 ms** — so the watchlist can hold the full
known-pool set without a per-call penalty.

---

## 8. Evidence log (this session)

- `hostname` → the build box (`[INTERNAL_HOST]`); launcher `oc`; container `rmi-lite-indexer` (Up 24 h, healthy);
  `lite-indexer.service` **inactive/masked and untouched** — no restart, no unmask.
- Live logs: `chain_disabled_stalled stalled_s=40407 last_block=129551891`,
  `sync_slice_timeout slice_from=129551892 timeout_s=90.0 slices_done=0`.
- Metrics (9109): `chain_stalled=1`, `chain_ingest_age_seconds=41809`, `chain_rows_1h=0`,
  `logs_endpoints=4`, `healthy_endpoints=2`, `usable_span=110`.
- Endpoint sweep from Talos: 11 endpoints, 4 filter/span shapes each (§2).
- Archive probe at 129,551,892: pocket filtered 1.03 s / 2.29 s; unfiltered `-32602 missing address`;
  publicnode 403; 48.club 250-block window; 1rpc `header not found`.
- Address-array scaling: 1/10/100/300 → 580/541/853/867 ms.
- HyperSync: token required on `/query` and `/heights`.
- ClickHouse bsc maxima: 129,542,491 / 129,551,891 / 129,551,877 → gap empty.
- MinIO: no `rmi-chain-lake-90d`; `scripts/biglake_query.py` is a `...` stub.
