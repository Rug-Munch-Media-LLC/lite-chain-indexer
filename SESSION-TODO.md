# SESSION-TODO — lite-chain-indexer — 2026-12-13 · lane chain-align

## State
Chain **alignment** is now measured and gated. `docs/CHAIN-COVERAGE.md` holds the
four-plane matrix (lake / ClickHouse / config / Prometheus) for all 21 configured
chains, and `scripts/check_chain_coverage.py` is the first gate that fails on a
coverage *hole* rather than on liveness. Landed as PR #46.

## Done (verified — with the command that proved it)
- [x] Coverage matrix for 21 chains — lake day-dirs, CH `block_timestamp`
      min/max/distinct-days, 24 h rows, Prometheus age, verdict.
- [x] `check_chain_coverage()` — ONE public function; reads `SUPPORTED_CHAINS`,
      unions the 3 event streams, `block_timestamp` only.
      `--days 42` → exit **1**, 17 gaps / 21 chains. Bad password → exit **2**.
- [x] `tests/test_chain_coverage_gate.py` → `pytest -q` **8 passed**.
- [x] Ruff clean, `lint-imports` 3 kept / 0 broken, `check-monkeypatch` PASS.

## Open (with the exact next command)
- [ ] **CI `lint-and-test` is red on `main`, pre-existing** — `check-mypy-budget.py`
      reports 31 → 42 across 7 files (`storage/compaction.py` +3,
      `storage/archives.py` +2, `parquet/schema.py` +2, `bigquery_rest.py` +1,
      `sqd_parts.py` +1, `parquet/reader.py` +1, `parquet/writer.py` +1), and
      `check-antipatterns.py` reports monkeypatch 318 → 325. Identical on a clean
      `origin/main` worktree, so neither is caused by PR #46.
      next: `git worktree add /tmp/mc origin/main && env -C /tmp/mc python3 scripts/check-mypy-budget.py --repo .`
- [ ] **Merge PR #46** — blocked on the above; needs the ratchets fixed or an
      owner decision. Never relax a ratchet to go green.
- [ ] **Three chains are silently stale** and no alert fires: blast 283 h
      (newest block 2026-12-01), bsc 46 h, tron 36 h. The gauge cannot see them.
      next: re-run `python3 scripts/check_chain_coverage.py --days 42`
- [ ] **Gate default `--days`** is 90 in code but the data floor is 2026-11-01
      (42 days). [REVIEW] settle at 90 once `chain-90d` backfills the floor.

## Do not re-derive
- **`lite_indexer_chain_ingest_age_seconds` is `ingested_at`-based**, so it reports
  a *healthy* age for a chain that is re-writing old blocks. Measured: bsc shows
  6669 s (1.9 h) while its newest **block** is 46 h old. Any freshness claim built
  on ingest age is wrong for every backfilling chain — measure `block_timestamp`.
- **332,190,356 `evm_transfers` rows are late arrivals** (`ingested_at` >= 2026-11-16
  with an older `block_timestamp`), so an `ingested_at` coverage window reports
  coverage that does not exist.
- **`solana` and `tron` have no `evm_transfers` partition** — they write
  `dex_events`/`deployer_events`/`address_activity`. A check reading `evm_transfers`
  alone scores both dead.
- **The lake is a 26-day window** (2026-11-16..2026-12-12) for every chain — B2
  retention, not an ingest fault. Lake-vs-CH comparison is only valid in that range.
- **`address_activity` uses `block_time`, not `block_timestamp`** — it is a
  projection and is out of scope for the gate.
- **Methodology gate rejects a literal `/srv/secrets/...` path in committed code.**
  Read credentials via `LITE_INDEXER_ENV_FILE` (the file the daemon and the stall
  guard already read) instead.
