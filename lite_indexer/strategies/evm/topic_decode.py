"""Decode one ``eth_getLogs`` response for a DEX topic fetch.

Split out of ``strategies/evm/dex_topic.py`` so that module stays under its
shrink-only size ratchet, and so the silent-truncation rule — the one thing
here that can silently corrupt the index — is testable on its own.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Literal

from lite_indexer.dex.log_context import LogDecodeContext
from lite_indexer.dex.lp_logs import parse_dex_logs
from lite_indexer.logging import get_logger
from lite_indexer.strategies.evm.log_budget import is_truncated_log_response, last_present_block

logger = get_logger(__name__)

#: Refuse to accept a page with fewer than this many bytes as a real answer.
#: A genuine empty result serialises to "[]"; anything shorter is a stub or
#: an error page that happens to parse as JSON.
MIN_RESULT_BYTES = 10

#: Why a page was not accepted. The distinction is load-bearing: a
#: ``truncated`` page means the provider capped a range it can serve, so the
#: RANGE must be split; an ``invalid`` page means this endpoint is not
#: answering, so the ENDPOINT must rotate. Treating both as failure is what
#: froze avalanche on one 10-block range for a day (2026-12-13).
PageStatus = Literal["ok", "truncated", "invalid"]


@dataclass(frozen=True, slots=True)
class TopicPage:
    """One decoded page: events when accepted, else the reason it was not.

    ``cap_block`` is the highest block actually present when the page was
    truncated — the splitter resumes exactly there, so no block is queried
    twice and none is skipped.
    """

    status: PageStatus
    events: list[dict[str, Any]] | None
    cap_block: int | None = None


def decode_topic_page(
    resp_text: str,
    ctx: LogDecodeContext,
    label: str,
    endpoint: str,
) -> TopicPage:
    """Decode a getLogs response, or say why the page must not be accepted.

    * ``invalid`` — a body too short to be a real result (a stub or an error
      page) or malformed JSON: the endpoint did not serve the request, so
      penalise it and try the next one.
    * ``truncated`` — **silent truncation**: a capped public RPC answers HTTP
      200 with a SHORT log list and no error. Accepting it lets the watermark
      advance past blocks that were never queried, so the page is rejected —
      but the endpoint is healthy and the RANGE is too wide, so the caller
      splits it instead of failing the leg.

    Args:
        resp_text: The response body, already read off the socket.
        ctx: Chain, block range, topic and pair tokens for this fetch.
        label: Human label for logging ("v2", "v3", "lp_v2", ...).
        endpoint: Endpoint URL, for the log record.

    Returns:
        A :class:`TopicPage`; ``events`` is non-``None`` only when ``ok``.
    """
    if not resp_text or len(resp_text) < MIN_RESULT_BYTES:
        return TopicPage("invalid", None)

    import json

    try:
        data = json.loads(resp_text)
    except (json.JSONDecodeError, ValueError):
        return TopicPage("invalid", None)

    if not (isinstance(data, dict) and "result" in data):
        return TopicPage("invalid", None)
    logs = data["result"]
    if not isinstance(logs, list):
        return TopicPage("invalid", None)

    if is_truncated_log_response(logs, ctx.from_block, ctx.to_block):
        logger.warning(
            "dex_getlogs_truncated",
            chain=ctx.chain,
            label=label,
            endpoint=endpoint[:50],
            returned=len(logs),
            from_block=ctx.from_block,
            to_block=ctx.to_block,
        )
        return TopicPage("truncated", None, last_present_block(logs))

    # parse_dex_logs dispatches per topic, so it covers both swap legs and the
    # LP Mint/Burn legs, with `type` derived from the topic rather than
    # hardcoded per decoder.
    return TopicPage("ok", parse_dex_logs(logs, ctx))


__all__ = ["MIN_RESULT_BYTES", "TopicPage", "decode_topic_page"]
