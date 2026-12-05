"""ch_export — pull a Parquet file straight from ClickHouse's HTTP interface.

ClickHouse Crypto (crypto-clickhouse.clickhouse.com, user `crypto`, no password)
serves a deep HISTORICAL corpus (ethereum, base, solana, polymarket). It is not a
live feed, so callers must always constrain the date range in `sql`.

The export is server-side: ClickHouse writes Parquet and we stream it to
`out_path`; nothing is buffered in Python.
"""

from __future__ import annotations

import os
import urllib.parse
import urllib.request

DEFAULT_HOST = "https://crypto-clickhouse.clickhouse.com"
DEFAULT_USER = "crypto"


class ClickHouseExportError(RuntimeError):
    """The export did not produce a non-empty file."""


def export_clickhouse(
    sql: str,
    out_path: str,
    *,
    host: str = DEFAULT_HOST,
    user: str = DEFAULT_USER,
    timeout: float = 600.0,
) -> int:
    """Run ``sql`` with FORMAT Parquet and stream the result to `out_path`.

    Returns the written size in bytes. Raises ClickHouseExportError on an empty
    result: an empty partition is a source gap and must be visible, not silently
    published as a zero-row file.
    """
    query = sql.rstrip().rstrip(";") + " FORMAT Parquet"
    url = f"{host}/?{urllib.parse.urlencode({'user': user})}"
    req = urllib.request.Request(url, data=query.encode(), headers={"Content-Type": "text/plain"})
    with urllib.request.urlopen(req, timeout=timeout) as resp, open(out_path, "wb") as fh:
        while chunk := resp.read(1 << 20):
            fh.write(chunk)
    size = os.path.getsize(out_path)
    if size == 0:
        raise ClickHouseExportError(f"empty export for {sql[:80]!r}")
    return size
