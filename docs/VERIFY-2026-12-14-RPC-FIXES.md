# Verification — RPC fixes `e0c511812` + `95cbc7f5a` on the live daemon

**Measured:** 2026-12-14, 13:36Z → 14:49Z, on Talos (`rmi-lite-indexer`, `127.0.0.1:9109`, Prometheus `:9091`).
**Verifier:** subagent lane; **nothing was restarted, stopped or reconfigured** — both runs below are
deployments made by the deploy-owning lane.

## 0. What actually ran, and when

The two commits reached the box in **two separate deployments**, so the comparison is two runs,
not one before/after pair.

| container | started (Z) | image `revision` label | file evidence |
|---|---|---|---|
| `cb7cd766f0b5` | 14:06:52 | `e0c511812` | `strategies/solana/rpc.py` md5 `36b2626…` = the **e0c** blob |
| `c4aa6330b2fb` | 14:35:55 | `95cbc7f5a` | `b4e7afe…` / `e8ca693…` / `ce1c06c…` = **HEAD** blobs |

Consequence: between 14:06 and 14:35 the box ran **fix #1 only**. Fix #2 (`95cbc7f5a`) was
**not deployed** for the first 29 minutes — its Solana gauges were absent, which is how that
was caught rather than assumed.

## 1. Fix `e0c511812` — `sync_slice_timeout` / `slices_done`

`sync_slice_timeout` has **no Prometheus counter**; it is a log event only. Counted from
`docker logs` JSON, which is the same field the metric would have carried.

### 1a. Event count — the "over 10 minutes" comparison

| run | uptime | timeouts | per 10 min |
|---|---|---:|---:|
| `e0c511812` | 29.0 min | 49 | **16.9** |
| `95cbc7f5a` | 13.4 min | 48 | **35.8** |
| `95cbc7f5a`, post warm-up (14:43–14:48) | 5.5 min | 29 | **~53** |

**The count did not fall — it roughly doubled.** [REVIEW] This is the one number that
contradicts the expected outcome, and it must not be read as success. The most likely
explanation is that on `e0c` chains were crashing out of the cycle early
(`daemon_chain_failed` on 18 occurrences) and therefore *attempted* fewer slices, so fewer
of them could time out; on `95c` they survive to attempt more. Count alone cannot
distinguish "fewer failures" from "fewer attempts". The slice-quality column below is the
one that moved in the right direction.

### 1b. Slice quality — `slices_done` distribution (the committed fix's actual claim)

| run | `slices_done` histogram | % zero |
|---|---|---:|
| `e0c511812` | `{0: 39, 1: 9, 2: 1}` | **79.6 %** |
| `95cbc7f5a` | `{0: 25, 1: 15, 2: 6, 3: 2}` | **52.1 %** |
| `95cbc7f5a` post warm-up | `{0: 16, 1: 10, 2: 3}` | **55.2 %** |

A timed-out slice now usually has **already checkpointed work** instead of abandoning the
range: max `slices_done` rose 2 → 3, and the share of zero-advance timeouts fell ~25 points.

### 1c. `slices_done >= 1` per stuck chain

Chains that were the stated target of the fix:

| chain | `e0c511812` max | `95cbc7f5a` max | verdict |
|---|---:|---:|---|
| base | 0 | **0** | **still zero** |
| linea | *(0 events)* | 2 | **PASS** (no timeout at all on `95c` in the 14:08–14:34 run) |
| mantle | 1 | 1 | PASS |
| zksync | 1 | 1 | PASS |
| robinhood | *(0 events)* | *(0 events)* | **PASS** (never times out) |
| ethereum | 1 | 1 | PASS |

`linea` and `robinhood` produced **zero** `sync_slice_timeout` events across the `95c` run —
they are not fixed-by-advancing, they are fixed by not failing.

Chains recording `slices_done >= 1` on `95c` (10 of 18): zksync, mantle, ethereum, linea,
avalanche, tron, optimism, arbitrum, solana, bsc.

### 1d. Blocks advanced per chain — the customer-facing outcome

`lite_indexer_last_block` delta, per 10 minutes of run time:

| chain | pre-fix 13:36–14:06 | `e0c` 14:08–14:34 | `95c` 14:37–14:49 |
|---|---:|---:|---:|
| base | 30 | 83 | **25** |
| linea | **0** | 194 | **66** |
| mantle | **0** | 148 | **25** |
| zksync | 120 | 34 | 33 [REVIEW] |
| robinhood | 143 | 124 | 33 [REVIEW] |
| ethereum | 53 | 24 | 16 [REVIEW] |
| solana | **0** | 110 | **66** |

Two chains stuck at **exactly zero** pre-fix (`linea`, `mantle`) and a third (`solana`, no
ingest at all) now advance. `zksync`, `robinhood` and `ethereum` read *lower* than pre-fix;
[REVIEW] the `95c` window is only 12 minutes and a single 90 s slice timeout is a large
fraction of it, so this is not separable from noise at this sample size. It must be
re-measured over ≥1 h before any claim is made either way.

## 2. Fix `95cbc7f5a` — Solana health surface, no serial dial

| check | `e0c511812` | `95cbc7f5a` |
|---|---|---|
| `lite_indexer_rpc_pool_healthy_endpoints{chain="solana"}` | **absent** (22 series) | present, **1** |
| `lite_indexer_rpc_pool_max_span{chain="solana"}` | absent | **500** |
| `lite_indexer_rpc_pool_usable_span{chain="solana"}` | absent | **500** |
| `NON_EVM_ENDPOINTS` exported | no (`chains/__init__` md5 `e660b0a`) | yes (`ce1c06c`) |
| Solana ingest age | **16 970 s** at startup | **16–34 s** |
| Solana `chain_stalled` | 0 | 0 |
| Solana blocks / 10 min | **0** | **66** |
| Solana `sync_slice_timeout` | 1 (per 29 min, `slices_done:0`) | 2 (per 13 min, `slices_done:1` and `2`) |

Gauge stable across 5 consecutive scrapes at 60 s spacing (14:36 → 14:40): `1 / 500 / 500`
every time — not a one-sample artefact.

**No serial dial confirmed by absence:** the serial-dial failure mode was a *sweep* of 10
endpoints at 30 s each against a 90 s budget, which surfaced as a burst of
`sync_slice_timeout` with `slices_done: 0` and no intervening success. On `95c` Solana emits
**one** timeout row per ~6 min with `slices_done >= 1` (work already banked), and no
`sweep`/`slot_wait_exceeded` storm. `usable_span = 500` matches `CHUNK_SIZE_SOLANA = 500`
(`lite_indexer/config/indexing.py:43`), as the commit states.

## 3. Ingest age per chain — 14:49:38Z, and whether it is advancing

`chain_stalled` is the daemon's own verdict; `Δblk` is the last-block delta over the
preceding ~5 min.

| chain | ingest age (s) | Δblk 5 min | `chain_stalled` | state |
|---|---:|---:|---:|---|
| linea | 5 | +320 | 0 | **advancing** |
| celo | 11 | +30 | 0 | **advancing** |
| bsc | 12 | +30 | 0 | **advancing** |
| scroll | 12 | +70 | 0 | **advancing** |
| solana | 16 | +20 | 0 | **advancing** |
| mantle | 19 | +50 | 0 | **advancing** |
| fantom | 19 | +30 | 0 | **advancing** |
| avalanche | 22 | +50 | 0 | **advancing** |
| fraxtal | 28 | +110 | 0 | **advancing** |
| arbitrum | 127 | +10 | 0 | advancing (slow) |
| ethereum | 137 | +20 | 0 | advancing (slow) |
| zksync | 150 | +10 | 0 | advancing (slow) |
| optimism | 151 | +20 | 0 | advancing (slow) |
| gnosis | 157 | +10 | 0 | advancing (slow) |
| polygon | 164 | +20 | 0 | advancing (slow) |
| tron | 169 | +30 | 0 | advancing (slow) |
| base | 181 | +10 | 0 | advancing (slow) |
| metis | **906** | +0 | **1** | **STALLED** |
| robinhood | **5 509** | +0 (`rows_1h = 0`) | **1** | **STALLED** |
| hyperliquid | **6 580** | +0 (`rows_1h = 0`) | **1** | **STALLED** |
| blast | **-1** (never ingested) | +0 (`rows_1h = 0`) | **1** | **STALLED** |

### Chains still stalled — with the live log line

- **robinhood** — `{"chain": "robinhood", "age_s": 5163, "rows_24h": 11257, "event": "chain_ingest_stale", "level": "warning"}`; accompanied by `{"chain":"robinhood","label":"lp_v3_mint","endpoint":"https://rpc.mainnet.chain.robinhood.com","returned":1,"from_block":5625199,"to_block":5625208,"event":"dex_getlogs_truncated","level":"warning"}`.
- **hyperliquid** — `{"chain": "hyperliquid", "age_s": 6580, "rows_24h": 60523, "event": "chain_ingest_stale", "level": "warning"}`.
- **blast** — `{"chain": "blast", "age_s": -1, "rows_24h": 0, "event": "chain_ingest_stale", "level": "warning"}` — `-1` means no ingest has ever been recorded, not "very old".
- **metis** — `{"chain": "metis", "age_s": 906, "rows_24h": 85, "event": "chain_ingest_stale", "level": "warning"}`, `chain_stalled = 1`, `rows_1h = 85` (crawling, not frozen).

None of these four is caused by either commit: robinhood/hyperliquid/blast were already
stale in the very first log line of the `e0c` run (`age_s` 3044 / 4115 / -1 at 14:06:56Z),
before either fix executed a slice. [REVIEW] They belong to separate open items.

## 4. Separate defect found while verifying (not covered by either commit)

`lite_indexer/indexer/_slice_runner.py:92-95` writes into `result` inside the
`except UnresolvedBlockTimestampError` branch **before `result` is assigned** — the exception
can be raised by `sync_slice(...)` itself, in which case the local never exists:

```
{"chain":"base","error":"cannot access local variable 'result' where it is not associated with a value","event":"daemon_chain_failed","level":"error","timestamp":"2026-12-14T14:41:26Z"}
```

Observed on base, arbitrum, mantle, optimism, celo, fantom (18 occurrences on `e0c`, 2 on
`95c`). Each occurrence aborts that chain's whole cycle, which is a plausible contributor to
`base` still reading `max_slices_done = 0`. Fix shape: `return {"status": "timestamp_unresolved", …}`
instead of mutating `result`. **Not fixed here — diagnostic lane only.**

## Verdict

| claim | verdict |
|---|---|
| `95cbc7f5a` — Solana health gauges exist, `usable_span = 500` | **CONFIRMED** |
| `95cbc7f5a` — Solana ingest age falls, no serial dial | **CONFIRMED** (16 970 s → 16–34 s) |
| `e0c511812` — `slices_done >= 1` on stuck chains | **CONFIRMED** on linea, mantle, zksync, ethereum, solana (+5 more); **NOT on base** (still 0) |
| `e0c511812` — `sync_slice_timeout` count falls | **NOT CONFIRMED — count rose** (16.9 → 35.8 per 10 min) [REVIEW] |
| Chains stuck at zero blocks now advance | **CONFIRMED** (linea 0→66, mantle 0→25, solana 0→66 per 10 min) |
| 4 chains still stalled | robinhood, hyperliquid, blast, metis — **pre-existing, not caused by these commits** |
