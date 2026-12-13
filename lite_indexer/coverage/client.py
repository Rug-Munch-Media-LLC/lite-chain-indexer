"""client — read DISTINCT block-day presence per chain out of ClickHouse.

The SELECT groups on `toDate(block_timestamp)`, which is the whole point.
`wallet_memory.evm_transfers` held 682M rows and a fresh tip on 2026-12-13
while 44 of the last 90 block-days did not exist, because 332,190,356 rows were
LATE ARRIVALS: a `block_timestamp` before 2026-11-16 with an `ingested_at` on
or after it. Grouping on the partition or on `ingested_at` reports arrival, and
arrival is what lied. When the block happened is the only question asked here.

CH_PORT defaults to 8123 — the HTTP interface. 9000 is the native protocol and
will not answer a plain GET.
"""

from __future__ import annotations

import os
import urllib.error
import urllib.parse
import urllib.request

_ALIASES = {
    "host": ("CH_HOST", "CLICKHOUSE_HOST"),
    "port": ("CH_PORT", "CLICKHOUSE_PORT"),
    "user": ("CH_USER", "CLICKHOUSE_USER"),
    "password": ("CH_PASSWORD", "CLICKHOUSE_PASSWORD"),
    "database": ("CH_DATABASE", "CLICKHOUSE_DATABASE"),
}
_DEFAULTS = {
    "host": "127.0.0.1",
    "port": "8123",
    "user": "default",
    "password": "",
    "database": "wallet_memory",
}


class CoverageError(RuntimeError):
    """The measurement could not be taken — never treated as a pass."""


def _pick(key: str) -> str:
    for name in _ALIASES[key]:
        value = os.getenv(name)
        if value:
            return value
    return _DEFAULTS[key]


def _query(cfg: dict[str, str], sql: str) -> str:
    params = urllib.parse.urlencode({k: cfg[k] for k in ("user", "password", "database")})
    url = f"http://{cfg['host']}:{cfg['port']}/?{params}"
    try:
        return urllib.request.urlopen(url, data=sql.encode(), timeout=180).read().decode()
    except urllib.error.HTTPError as exc:
        detail = exc.read().decode(errors="replace").strip().splitlines()
        raise CoverageError(f"clickhouse rejected the query: {detail[0] if detail else exc}") from exc
    except (urllib.error.URLError, OSError) as exc:
        raise CoverageError(f"clickhouse unreachable at {cfg['host']}:{cfg['port']}: {exc}") from exc


def loaded_days(table: str, day_window: list[str]) -> dict[str, set[str]]:
    """Every block-day each chain actually holds inside `day_window`."""
    cfg = {key: _pick(key) for key in _ALIASES}
    sql = (
        f"SELECT chain, toDate(block_timestamp) AS d FROM {cfg['database']}.{table} "
        f"WHERE block_timestamp >= toDate('{day_window[0]}') "
        f"AND block_timestamp < toDate('{day_window[-1]}') + 1 "
        "GROUP BY chain, d FORMAT TSV"
    )
    days: dict[str, set[str]] = {}
    for line in _query(cfg, sql).splitlines():
        chain, sep, day = line.partition("\t")
        if sep:
            days.setdefault(chain, set()).add(day)
    if not days:
        raise CoverageError(f"{table} returned no rows in {day_window[0]}..{day_window[-1]}")
    return days
