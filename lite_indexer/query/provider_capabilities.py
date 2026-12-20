"""Provider capability matrix — one place that says who can fill a chain.

Derived from the source adapters themselves, never a copied list: each
adapter's own chain map is the truth. The backfill/catch-up planner reads this
matrix to choose a provider per (chain, scope), and to name the **no-RPC
replacements** a chain has when its RPC legs are down, disabled or rate
limited. Ordering is deterministic: free lake providers first, ``rpc`` last.

Scopes:
    logs    ERC-20/SPL transfers, swaps, instruction activity
    traces  internal transfers / full-history decode (where a provider has it)
    blocks  block headers / raw transactions (fork detection, BTC)
"""

from __future__ import annotations

from lite_indexer.query.envio_source import EnvioSource
from lite_indexer.query.sqd_source import SQDSource

#: Fixed preference order; a provider not in this tuple is never offered.
_ORDER: tuple[str, ...] = ("sqd", "envio", "bigquery", "btc", "biglake", "rpc")

#: Chains that exist in the warehouse but have no free lake provider yet.
_MANUAL_GAPS: frozenset[str] = frozenset({"robinhood"})


def _chain_sets() -> dict[str, dict[str, set[str]]]:
    """Provider -> scope -> chains, derived from the source adapters."""
    return {
        "sqd": {
            "logs": set(SQDSource.DATASETS) | set(SQDSource.EVM_DATASETS),
            "traces": set(SQDSource.EVM_DATASETS) | {"solana", "tron"},
        },
        "envio": {"logs": set(EnvioSource.CHAIN_IDS), "traces": set(EnvioSource.TRACES_CHAINS)},
        "bigquery": {"logs": {"solana"}},
        "btc": {"blocks": {"bitcoin"}},
        "biglake": {"blocks": {"ethereum"}},
    }


def _scopes(chain: str, sets: dict[str, dict[str, set[str]]]) -> dict[str, tuple[str, ...]]:
    """Ordered providers per scope for one chain; rpc is always the last rung."""
    out: dict[str, tuple[str, ...]] = {}
    for scope in ("logs", "traces", "blocks"):
        names = {p for p, by_scope in sets.items() if chain in by_scope.get(scope, set())}
        names.add("rpc")
        out[scope] = tuple(p for p in _ORDER if p in names)
    return out


def provider_matrix() -> dict[str, dict[str, tuple[str, ...]]]:
    """Return ``{chain: {scope: (provider, ...)}}`` ordered by `_ORDER`."""
    sets = _chain_sets()
    chains = {c for by_scope in sets.values() for names in by_scope.values() for c in names}
    chains |= _MANUAL_GAPS
    return {chain: _scopes(chain, sets) for chain in sorted(chains)}
