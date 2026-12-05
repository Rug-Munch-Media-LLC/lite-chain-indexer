"""export — one DuckDB COPY of a partition into local Parquet staging.

The lake keeps the LAKE as the system of record: the local file exists only to
be uploaded, and `publish` removes it once B2 has the verified bytes.
"""

from __future__ import annotations

import os
from typing import Any


class ExportError(RuntimeError):
    """The COPY produced no file or an empty one."""


def export_partition(con: Any, sql: str, out_path: str) -> int:
    """Run `sql` through a DuckDB connection and write Parquet to `out_path`.

    Returns the written size in bytes. Raises ExportError when nothing landed —
    an empty partition is a source gap and must be reported, not published.
    """
    con.execute(sql)
    if not os.path.exists(out_path):
        raise ExportError(f"COPY produced no file at {out_path}")
    size = os.path.getsize(out_path)
    if size == 0:
        raise ExportError(f"COPY produced an empty file at {out_path}")
    return size
