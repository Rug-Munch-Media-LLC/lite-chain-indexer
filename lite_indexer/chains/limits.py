"""Chain rate limits and block range caps.

Provider-specific caps are NOT in the public tree. The public code ships
conservative defaults; the deployment overlay names its providers via two JSON
env vars (same pattern as LITE_INDEXER_ENDPOINT_OVERLAY):

  LITE_INDEXER_PROVIDER_LIMITS      {"host-substring": {"req_per_sec": 10, "burst": 20}}
  LITE_INDEXER_PROVIDER_MAX_RANGE   {"host-substring": 2000, "other-host": null}

A host that is not listed gets the conservative default, so an unconfigured
deployment is slow but never banned. `refresh()` rebuilds the maps in place
after the environment changes (tests use it; production sets env at boot).

Why: the public repo must stay free of provider-specific configuration — the
freemium gate failed the build when vendor hostnames were in the tree
(measured 2026-12-05), and a public list of keyed endpoints is also a target.
"""

from __future__ import annotations

import json
import os
from typing import Any


def _load(name: str) -> dict[str, Any]:
    raw = os.environ.get(name, "").strip()
    if not raw:
        return {}
    try:
        value = json.loads(raw)
    except json.JSONDecodeError:
        return {}
    return value if isinstance(value, dict) else {}


# Populated by refresh(); kept as module dicts so callers can iterate them.
PROVIDER_RATE_LIMITS: dict[str, dict[str, int]] = {}
MAX_BLOCK_RANGE: dict[str, int | None] = {}


def refresh() -> None:
    """Rebuild the overlay maps in place from the environment."""
    PROVIDER_RATE_LIMITS.clear()
    for host, caps in _load("LITE_INDEXER_PROVIDER_LIMITS").items():
        if isinstance(caps, dict) and "req_per_sec" in caps:
            req_per_sec = int(caps["req_per_sec"])
            burst = caps.get("burst", req_per_sec)
            PROVIDER_RATE_LIMITS[str(host)] = {
                "req_per_sec": req_per_sec,
                "burst": int(burst),
            }
    MAX_BLOCK_RANGE.clear()
    for host, cap in _load("LITE_INDEXER_PROVIDER_MAX_RANGE").items():
        MAX_BLOCK_RANGE[str(host)] = None if cap is None else int(cap)


refresh()

# Default rate limit when provider isn't listed
DEFAULT_RATE_LIMIT = {"req_per_sec": 5, "burst": 10}

DEFAULT_MAX_RANGE = 500

CHAIN_BLOCK_RANGE_LIMITS: dict[str, int] = {
    "ethereum": 10000,
    "base": 1000,  # Base RPCs are restrictive
    "bsc": 5000,
    "polygon": 10000,
    "arbitrum": 50000,  # Fast blocks, can handle large ranges
    "optimism": 10000,
    "avalanche": 10000,
    "fantom": 10000,
    "linea": 5000,
    "scroll": 5000,
    "zksync": 10000,
    "mantle": 5000,
    "gnosis": 5000,
    "celo": 5000,
    "robinhood": 1000,  # New Orbit L2 (~0.25s blocks) — conservative until RPC live-verified
}
