"""backfill — the 90-day lake fill as a use case, not a script.

Flow per date: does B2 already have it (skip) -> is there room to stage it ->
export one partition -> publish (upload, verify, torch local). Every side effect
is an injected port, so the whole loop is unit-testable and the same use case
serves the CLI, a systemd unit and the MCP lake tool.
"""

from __future__ import annotations

import dataclasses
import logging
from collections.abc import Callable

from lite_indexer.lake.export import ExportError
from lite_indexer.lake.layout import partition_uri
from lite_indexer.lake.publish import PublishError
from lite_indexer.lake.space import LakeSpaceError

log = logging.getLogger(__name__)


@dataclasses.dataclass(frozen=True, slots=True)
class BackfillSpec:
    """What to fill, and the two operator switches that change behaviour."""

    chain: str
    table: str
    dates: tuple[str, ...]
    keep_local: bool = False
    min_free_gb: float = 40.0
    force: bool = False
    dry_run: bool = False


@dataclasses.dataclass(frozen=True, slots=True)
class BackfillPorts:
    """Everything the use case needs from the outside world."""

    stage: Callable[[str], tuple[str, str]]  # day -> (sql, local_path)
    export: Callable[[str, str], int]  # (sql, local_path) -> bytes
    publish: Callable[[str, str, bool], int]  # (local, uri, keep_local) -> bytes
    remote_bytes: Callable[[str], int]
    ensure_space: Callable[[], None]


def backfill_dates(spec: BackfillSpec, ports: BackfillPorts) -> int:
    """Fill every requested date; 0 = all present, 1 = stopped on an error.

    A failure STOPS the run: continuing would export the next date while the
    previous one is missing from B2, which is how a lake ends up with silent
    holes that only surface during a trace months later.
    """
    for day in spec.dates:
        uri = partition_uri(spec.chain, spec.table, day)
        if not spec.force and ports.remote_bytes(uri):
            log.info("lake_skip_existing uri=%s", uri)
            continue
        if spec.dry_run:
            log.info("lake_dry_run uri=%s", uri)
            continue
        try:
            ports.ensure_space()
            sql, local_path = ports.stage(day)
            size = ports.export(sql, local_path)
            ports.publish(local_path, uri, spec.keep_local)
            log.info("lake_partition_done uri=%s bytes=%d", uri, size)
        except (ExportError, PublishError, LakeSpaceError) as exc:
            log.error("lake_backfill_stopped uri=%s error=%s", uri, exc)
            return 1
    return 0
