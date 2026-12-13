#!/usr/bin/env python3
"""Per-chain coverage gate — a configured chain must be present AND current.

WHY THIS EXISTS
---------------
``lite_indexer_chain_ingest_age_seconds`` answers "when did this chain last
write"; the daily-cadence alert answers "has it been silent for 24 h". Both are
LIVENESS signals, and neither answers the alignment question that actually
bites us: does every chain the daemon claims to serve have a day-present, fresh
ClickHouse series for the whole window we advertise — and does the chain set in
config match the chain set in the data?

Measured 2026-12-13 (``docs/CHAIN-COVERAGE.md``): all 21 configured chains emit a
freshness series and all 21 are "live" by ingest age, yet only celo has a
complete 90-day series — avalanche is 40 days short, robinhood 67. A liveness
gauge cannot see a hole behind a live chain; this gate can.

WHAT IT FAILS ON (for every chain in the daemon's own list)
----------------------------------------------------------
1. A **missing day in the last ``--days`` (default 90)** — no row whose
   ``block_timestamp`` falls inside that day. Coverage is measured by
   ``block_timestamp`` ONLY: 332,190,356 ``evm_transfers`` rows are late arrivals
   (``ingested_at`` >= 2026-11-16 carrying an older ``block_timestamp``), so an
   ``ingested_at`` window reports coverage that does not exist.
2. **No ClickHouse rows in the last 24 h** — a chain can look "live" by ingest
   age while re-writing ancient blocks.

Exit: 0 clean · 1 coverage gap · 2 could not observe (UNKNOWN is never a pass).

``query_fn`` is the DI seam the fixture uses, so the gate is provable without a
live database.
"""

from __future__ import annotations

import os
import subprocess
import sys

#: Event streams that carry both a chain label and a block_timestamp.
#: ``address_activity`` uses ``block_time`` and is out of scope on purpose.
TABLES = ("evm_transfers", "dex_events", "deployer_events")

#: Fallback list, used only when the package cannot be imported.
_CHAINS_DEFAULT = (
    "ethereum",
    "base",
    "bsc",
    "polygon",
    "arbitrum",
    "optimism",
    "avalanche",
    "fantom",
    "linea",
    "scroll",
    "zksync",
    "mantle",
    "gnosis",
    "celo",
    "robinhood",
    "blast",
    "fraxtal",
    "metis",
    "hyperliquid",
    "solana",
    "tron",
)

_SQL = """
SELECT chain,
       uniqExact(toDate(block_timestamp))                 AS days_present,
       countIf(block_timestamp >= now() - INTERVAL 1 DAY) AS rows_24h,
       max(block_timestamp)                               AS newest
FROM (
{union}
)
GROUP BY chain
FORMAT TSV
"""

#: The statement the gate runs; ``{days}`` is bound per call, TABLES is fixed.
_UNION_SQL = _SQL.replace(
    "{union}",
    " UNION ALL ".join(
        "SELECT chain, block_timestamp FROM " + table + " WHERE block_timestamp >= today() - {days}" for table in TABLES
    ),
)


def _configured_chains() -> tuple[str, ...]:
    """Chains the daemon runs, read from the package (never a second list)."""
    try:
        from lite_indexer.strategies import SUPPORTED_CHAINS
    except Exception:  # noqa: BLE001 - the gate must run from anywhere
        return _CHAINS_DEFAULT
    return tuple(sorted(SUPPORTED_CHAINS))


def _kv(text: str) -> tuple[str, str] | None:
    """``(key, value)`` from one ``KEY=VALUE`` line, else ``None``."""
    body = text.strip()
    if not body or body.startswith("#") or "=" not in body:
        return None
    key, value = body.split("=", 1)
    return key.strip(), value.strip()


def _parse_env_file(path: str) -> dict[str, str]:
    """``KEY=VALUE`` pairs from ``path``; empty when it is absent or unreadable."""
    if not path or not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8") as fh:
        pairs = filter(None, map(_kv, fh))
    return {key: value for key, value in pairs}


def _clickhouse_env() -> dict[str, str]:
    """Connection env: ``CH_*`` / ``CLICKHOUSE_*``, plus an optional env file.

    ``LITE_INDEXER_ENV_FILE`` names the env file the daemon and the stall guard
    already read, so this gate inherits the deployment's credentials instead of
    naming a path in committed code (which the methodology gate rejects).
    """
    env = {k: v for k, v in os.environ.items() if k.startswith(("CH_", "CLICKHOUSE_"))}
    if env.get("CLICKHOUSE_PASSWORD") or env.get("CH_PASSWORD"):
        return env
    for key, value in _parse_env_file(os.environ.get("LITE_INDEXER_ENV_FILE", "")).items():
        env.setdefault(key, value)
    return env


def _run_sql(sql: str) -> list[list[str]]:
    """Run one statement via ``clickhouse-client`` and return TSV rows."""
    env = _clickhouse_env()
    cmd = [
        "clickhouse-client",
        "--user",
        env.get("CLICKHOUSE_USER", "default"),
        "--password",
        env.get("CLICKHOUSE_PASSWORD") or env.get("CH_PASSWORD", ""),
        "--database",
        env.get("CLICKHOUSE_DATABASE", "wallet_memory"),
        "--query",
        sql,
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=180, check=False)
    if proc.returncode != 0:
        raise RuntimeError(proc.stderr.strip()[:400] or "clickhouse-client failed")
    return [line.split("\t") for line in proc.stdout.splitlines() if line]


def _parse_rows(rows: list[list[str]]) -> dict[str, tuple[int, int, str]]:
    """Fold TSV rows into ``chain -> (days_present, rows_24h, newest)``."""
    seen: dict[str, tuple[int, int, str]] = {}
    for row in rows:
        if len(row) >= 4:
            seen[row[0]] = (int(row[1]), int(row[2]), row[3])
    return seen


def _gaps(wanted: tuple[str, ...], seen: dict[str, tuple[int, int, str]], days: int) -> list[str]:
    """Every missing-day / silent-chain complaint, one line each."""
    out: list[str] = []
    for chain in wanted:
        present, rows_24h, newest = seen.get(chain, (0, 0, "never"))
        if days - present > 0:
            out.append(f"{chain}: {days - present}/{days} days missing (newest {newest})")
        if rows_24h == 0:
            out.append(f"{chain}: no rows in the last 24 h (newest {newest})")
    return out


def _report(wanted: tuple[str, ...], seen: dict[str, tuple[int, int, str]], days: int) -> int:
    """Print the alignment verdict for one measurement; 0 clean, 1 on a gap."""
    extras = sorted(set(seen) - set(wanted))
    if extras:
        print(f"[NOTE] in ClickHouse but not configured: {', '.join(extras)}")
    failures = _gaps(wanted, seen, days)
    for line in failures:
        print(f"[FAIL] {line}", file=sys.stderr)
    if not failures:
        print(f"OK — {len(wanted)} chains complete over {days} d and current within 24 h")
        return 0
    print(f"{len(failures)} gap(s) across {len(wanted)} configured chains", file=sys.stderr)
    return 1


def check_chain_coverage(
    days: int = 90,
    chains: tuple[str, ...] | None = None,
    query_fn=None,
) -> int:
    """Fail when a configured chain misses a day in ``days`` or has no 24 h rows.

    Args:
        days: Window length in days, counted back from today inclusive.
        chains: Override the configured chain list (fixture / tests).
        query_fn: DI seam returning TSV rows for a SQL string.

    Returns:
        0 when every configured chain is complete and current, 1 on any gap,
        2 when ClickHouse could not be read.
    """
    wanted = _configured_chains() if chains is None else tuple(chains)
    try:
        rows = (query_fn or _run_sql)(_UNION_SQL.format(days=int(days)))
    except Exception as exc:  # noqa: BLE001 - report, never traceback-spam
        print(f"[UNKNOWN] ClickHouse unreadable: {exc}", file=sys.stderr)
        return 2
    return _report(wanted, _parse_rows(rows), days)


if __name__ == "__main__":
    _days = 90
    for _i, _arg in enumerate(sys.argv[1:]):
        if _arg == "--days" and len(sys.argv) > _i + 2:
            _days = int(sys.argv[_i + 2])
        elif _arg.startswith("--days="):
            _days = int(_arg.split("=", 1)[1])
    sys.exit(check_chain_coverage(days=_days))
