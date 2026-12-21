# SQD-CHAIN-MAP.md — verified against portal.sqd.dev (2026-12-20)

Live catalogue: `GET https://portal.sqd.dev/datasets` (106 datasets) + `?expand[]=schema`.

| our chain | SQD dataset | real_time | schema tables | our EVM_DATASETS map |
|---|---|---|---|---|
| ethereum | `ethereum-mainnet` | True | blocks,logs,state_diffs,traces,transactions | supported |
| base | `base-mainnet` | True | blocks,logs,state_diffs,traces,transactions | supported |
| bsc | `binance-mainnet` | True | blocks,logs,state_diffs,traces,transactions | supported |
| polygon | `polygon-mainnet` | True | blocks,logs,traces,transactions | supported |
| arbitrum | `arbitrum-one` | True | blocks,logs,traces,transactions | supported |
| optimism | `optimism-mainnet` | True | blocks,logs,state_diffs,traces,transactions | supported |
| avalanche | `avalanche-mainnet` | True | blocks,logs,state_diffs,traces,transactions | supported |
| linea | `linea-mainnet` | True | blocks,logs,traces,transactions | supported |
| scroll | `scroll-mainnet` | False | blocks,logs,traces,transactions | supported |
| zksync | `zksync-mainnet` | True | blocks,logs,traces,transactions | supported |
| mantle | `mantle-mainnet` | False | blocks,logs,transactions | supported |
| gnosis | `gnosis-mainnet` | True | blocks,logs,state_diffs,traces,transactions | supported |
| celo | `celo-mainnet` | True | blocks,logs,transactions | supported |
| metis | `metis-mainnet` | False | blocks,logs,traces,transactions | supported |
| hyperliquid | `hyperliquid-fills` | True | blocks | supported |
| solana | `solana-mainnet` | True | logs,transactions | supported |
| tron | `tron-mainnet` | True | blocks,logs,transactions | supported |
| bitcoin | `bitcoin-mainnet` | True | blocks,transactions | supported |
| fantom | — | — | — | no public SQD dataset |
| blast | — | — | — | no public SQD dataset |
| fraxtal | — | — | — | no public SQD dataset |
| robinhood | — | — | — | no public SQD dataset |

Notes (measured):
- traces *field* presence is enforced per request: optimism-mainnet schema lists traces but a real traces request returns 400 `table traces does not exist` — keep `NO_TRACES={celo,mantle,optimism}` (sqd_tables.py).
- metis-mainnet / scroll-mainnet / mantle-mainnet / arbitrum-nova: real_time=false (historical only; fine for backfill/catch-up).
- no public SQD dataset for fantom, blast, fraxtal; robinhood-mainnet is Enterprise-only (not in public catalogue). Use Envio/BigQuery/other for those.
- Public Portal rate limit: 20 requests / 10 s; 529 `overloaded` carries a mandatory `Retry-After` (seconds). class SQDSource honors Retry-After (2026-12-20).
- v2 archive gateways (v2.archive.subsquid.io) retire 2027-01-10 12:00 UTC; we use Portal only.
- `bsc` was added to EVM_DATASETS on 2026-12-20 (binance-mainnet, chain_id 56, real_time=true, blocks/logs/state_diffs/traces/transactions).
