"""Contract tests for the derived provider capability matrix."""

from __future__ import annotations

from lite_indexer.query.provider_capabilities import provider_matrix


def test_evm_chain_has_free_replacements_before_rpc():
    eth = provider_matrix()["ethereum"]
    assert eth["logs"][0] == "sqd"
    assert "envio" in eth["logs"]
    assert eth["logs"][-1] == "rpc"


def test_eth_traces_and_blocks_prefer_free_sources():
    eth = provider_matrix()["ethereum"]
    assert eth["traces"][:2] == ("sqd", "envio")
    assert eth["blocks"][:2] == ("biglake", "rpc")


def test_no_rpc_replacement_exists_for_every_provider_chain():
    m = provider_matrix()
    for chain, scopes in m.items():
        logs = scopes["logs"]
        assert any(p != "rpc" for p in logs), f"{chain} has no no-RPC source"


def test_robinhood_logs_are_envio_backed_and_traces_stay_rpc():
    # 2026-12-20 origin/main d3389c952 wired robinhood into EnvioSource
    # (HyperSync chain 4663); the derived matrix must pick that up. Traces
    # have no free provider for robinhood, so rpc stays the only entry there.
    m = provider_matrix()
    assert m["robinhood"]["logs"] == ("envio", "rpc")
    assert m["robinhood"]["traces"] == ("rpc",)


def test_solana_logs_have_sqd_and_bigquery():
    logs = provider_matrix()["solana"]["logs"]
    assert "sqd" in logs
    assert "bigquery" in logs


def test_tron_and_hyperliquid_logs_have_sqd_and_envio():
    m = provider_matrix()
    assert "sqd" in m["tron"]["logs"]
    assert "envio" in m["tron"]["logs"]
    assert "sqd" in m["hyperliquid"]["logs"]
    assert "envio" in m["hyperliquid"]["logs"]


def test_bitcoin_blocks_and_metis_traces_prefer_free_source():
    m = provider_matrix()
    assert m["bitcoin"]["blocks"][0] == "btc"
    assert "sqd" in m["metis"]["traces"]
