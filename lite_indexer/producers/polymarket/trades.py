"""``pm_trades`` producer — newest-first ``/trades`` pages, cut at the stored cursor.

The endpoint has no "since" parameter, so the cursor is applied locally: page
backwards until a page's oldest trade is older than ``since``, then drop the
tail. Repeat rows are removed on the table's ORDER BY key before the insert, so
an overlapping replay costs no duplication.
"""

from __future__ import annotations

import datetime as dt
from typing import Any

from lite_indexer.logging import get_logger
from lite_indexer.producers.polymarket.http import DATA_API, fetch_json
from lite_indexer.producers.polymarket.rows import trade_rows

logger = get_logger(__name__)

PAGE = 500
MAX_PAGES = 6


def _page(http, cursor: str | None) -> dict:
    params: dict[str, str] = {"limit": PAGE, "takerOnly": "true"}
    if cursor:
        params["cursor"] = cursor
    return fetch_json(http, f"{DATA_API}/trades", params)


def _absorb(seen: dict[tuple, tuple], batch: list[tuple]) -> bool:
    """Merge one page; True when the caller should stop paging."""
    for row in batch:
        seen[(row[0], row[1], row[2], row[3], row[7])] = row
    return len(batch) < PAGE


def _done(batch: list[tuple], since: dt.datetime | None) -> bool:
    """A short page or one crossing ``since`` ends the walk."""
    if len(batch) < PAGE:
        return True
    return since is not None and min(row[1] for row in batch) <= since


def _cursor(payload: Any) -> tuple[str | None, bool]:
    pagination = (payload.get("pagination") if isinstance(payload, dict) else None) or {}
    return pagination.get("next_cursor") or None, bool(pagination.get("has_more"))


def collect(http, since: dt.datetime | None, max_pages: int = MAX_PAGES) -> list[tuple]:
    """Trades to write: every page newer than ``since`` (all pages when None).

    v2 is CURSOR-ONLY (offset is 400); the token lives under
    payload.pagination.next_cursor and has_more says whether to continue.
    """
    seen: dict[tuple, tuple] = {}
    cursor: str | None = None
    for _page_no in range(max_pages):
        payload = _page(http, cursor)
        batch = trade_rows(payload)
        if not batch or _done(batch, since):
            break
        _absorb(seen, batch)
        cursor, has_more = _cursor(payload)
        if not cursor or not has_more:
            break
    rows = list(seen.values())
    if since is not None:
        rows = [row for row in rows if row[1] >= since]
    logger.info("polymarket_trades_collected", rows=len(rows), since=str(since))
    return rows
