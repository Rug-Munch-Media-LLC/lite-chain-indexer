# RPC-PROVIDER-AUDIT.md — what is wired vs held (2026-12-20, secrets-parsed, values never printed)

## Wired in the endpoint overlay (18 placeholders, 28 hosts)

Placeholders: ALCHEMY_KEY ALCHEMY_KEY_2 ALCHEMY_KEY_3 ANKR_KEY CHAINSTACK_SOLANA_URL DRPC_KEY DRPC_KEY_2 DWELLIR_HL_EVM_URL GETBLOCK_BSC_URL GETBLOCK_SOLANA_URL GOLDSKY_API_KEY GOLDSKY_API_KEY_2 GOLDSKY_EDGE_API_KEY GOLDSKY_EDGE_API_KEY_2 HELIUS_KEY HELIUS_KEY_2 HELIUS_KEY_3 NODEREAL_KEY

Hosts: api.avax.network arb-mainnet.g.alchemy.com arbitrum-one-rpc.publicnode.com arbitrum-one.public.blastapi.io avalanche-c-chain-rpc.publicnode.com avax-mainnet.g.alchemy.com base-mainnet.g.alchemy.com base-mainnet.public.blastapi.io base-rpc.publicnode.com bsc-dataseed.bnbchain.org bsc-mainnet.nodereal.io bsc-mainnet.public.blastapi.io celo-mainnet.g.alchemy.com edge.goldsky.com eth-mainnet.g.alchemy.com lb.drpc.org linea-mainnet.g.alchemy.com mainnet.helius-rpc.com mainnet.optimism.io mantle-mainnet.g.alchemy.com opt-mainnet.g.alchemy.com optimism-rpc.publicnode.com polygon-bor-rpc.publicnode.com polygon-mainnet.g.alchemy.com rpc.ankr.com scroll-mainnet.g.alchemy.com solana-mainnet.g.alchemy.com zksync-mainnet.g.alchemy.com

## Held in lite-indexer.env but NOT referenced by the overlay or the code

(dead keys — candidates to add or retire; limits research in the fleet rpc-limits catalog, 743 lines)

    BLOCKPI_APTOS_KEY, BLOCKPI_ARBITRUM_KEY, BLOCKPI_AVALANCHE_KEY, BLOCKPI_BITCOIN_KEY, BLOCKPI_BSC_KEY, BLOCKPI_CRONOS_KEY, BLOCKPI_ETH_ARCHIVE_KEY, BLOCKPI_ETH_KEY, BLOCKPI_FANTOM_KEY, BLOCKPI_LINEA_KEY, BLOCKPI_OPTIMISM_KEY, BLOCKPI_SCROLL_KEY, BLOCKPI_TAIKO_KEY, BLOCKPI_ZKSYNC_KEY, BLOCKVISION_BSC_KEY, BLOCKVISION_ETH_KEY, BLOCKVISION_MONAD_KEY, BLOCKVISION_SUI_KEY, DWELLIR_HL_INDEX_URL, DWELLIR_HL_INFO_URL, INDEXED_XYZ_ACCESS_KEY, INDEXED_XYZ_SECRET_KEY, INFURA_KEY, LIQUIFY_SOLANA_KEY, LOCAL_EMBED_URL, MORALIS_KEY_1, MORALIS_KEY_2, MORALIS_KEY_3, NOWNODES_API_KEY, ONERPC_KEY, ONFINALITY_API_KEY, QUICKNODE_KEY, ROUTEMESH_KEY, RPC_PROVIDER_DAILY_BUDGET, SPECTRUM_ROBINHOOD_ARCHIVE_URL, SPECTRUM_SOLANA_API_KEY, SPECTRUM_TRON_JSONRPC_URL, SPECTRUM_TRON_WALLET_URL, TENDERLY_ACCESS_KEY, TENDERLY_PROJECT_ACCESS_KEY, THIRDWEB_SECRET_KEY, TRONGRID_API_KEY, UNIBLOCK_KEY, W3NODE_APTOS_KEY

## Limits catalog coverage (2026-09-14 librarian batch)

drpc, blockpi, nodereal, blockvision, ankr, onfinality + cross-provider matrix + eth_getLogs verdicts.
Not covered in catalog: alchemy, helius, chainstack, getblock, dwellir, quicknode, infura, moralis, tenderly, thirdweb, onerpc, nownodes, routemesh, uniblock, spectrum, tron, etherscan/solscan.

## Known limits already recorded (subset)

- nodereal Free: 300 CUPS, ~10M monthly CU (docs conflict 100M); eth_getLogs max 50,000 blocks; archive on BNB/Ethereum/AVAX only
- blockpi public: keyless 10 qps, eth_getLogs max 1024 blocks; private free 50M RU / 32 days
- SQD public portal: 20 req / 10 s, 529 overloaded w/ mandatory Retry-After (SQDSource honors it)
- Envio HyperRPC: 429 per-package unit budget window; x-ratelimit-* headers; free token expires 14 days

## Free-RPC / biglake candidates to add (not yet wired)

- keys already held: ONERPC (1rpc.io), INFURA, QUICKNODE, MORALIS x3, ONFINALITY, NOWNODES, ROUTEMESH, UNIBLOCK, TENDERLY, THIRDWEB, TRONGRID, SPECTRUM (solana/rH archive), BLOCKPI x14, BLOCKVISION x4, LIQUIFY, W3NODE
- keyless additions to evaluate: rpc.flashbots.net (eth), official chain RPCs already partly in pool, publicnode/blastapi (in pool), Solana public (api.mainnet-beta.solana.com), Tron (api.trongrid.io), mempool.space / blockchain.info (BTC)
- biglake providers already known: SQD Portal, Envio HyperSync/HyperRPC, Goldsky (4 keys: API x2 + Edge x2), ClickHouse CryptoHouse (CryptoHouse repo+blog registered), BigQuery (4 SA), AWS Open Data aws-public-blockchain (eth/btc), biglake mirror

## Next

1. Ingest docs for every wired/held RPC provider into ContextCrypto (docs-registry: kind url/llms_txt per provider) and cross-link the catalog limits.
2. Decide each dead key: add endpoint to lite-indexer-endpoints.json with its documented budget, or retire.
3. Encode per-account daily budgets (budgets.py + ledger.py exist) from the catalog; verify 429 handling per provider; never exceed.
4. Then: 90-day fill campaign across all providers (sqd-window-day / envio / goldsky / bigquery / btc).
