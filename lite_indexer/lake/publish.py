"""publish — upload one staged partition, verify it, then torch the local copy.

Safety contract: the local file is deleted ONLY after rclone exits 0 AND the
remote size equals the local size. A failed upload or a size mismatch keeps the
staging file (it is the resume state) and raises, so the caller can stop the
run instead of exporting the next date on top of a silent gap.
"""

from __future__ import annotations

import dataclasses
import logging
import os
import subprocess
from collections.abc import Callable

log = logging.getLogger(__name__)


class PublishError(RuntimeError):
    """The upload did not land or did not verify; local staging was kept."""


@dataclasses.dataclass(frozen=True, slots=True)
class PublishPorts:
    """Injectable edges so the use case is testable without rclone or a disk."""

    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run
    remote_bytes: Callable[[str], int] = lambda _uri: 0
    remover: Callable[[str], None] = os.remove


def publish(local_path: str, uri: str, *, keep_local: bool, ports: PublishPorts) -> int:
    """Upload `local_path` to `uri`, verify size, delete local unless kept.

    Returns the verified byte count. Raises PublishError on a failed or
    unverifiable upload (local file untouched in both cases).
    """
    proc = ports.runner(["rclone", "copyto", local_path, uri], capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise PublishError(f"rclone copyto failed for {uri}: {proc.stderr[:200]}")
    size = os.path.getsize(local_path)
    remote = ports.remote_bytes(uri)
    if remote != size:
        raise PublishError(f"size mismatch for {uri}: local={size} remote={remote}")
    log.info("lake_published uri=%s bytes=%d keep_local=%s", uri, size, keep_local)
    if not keep_local:
        ports.remover(local_path)
    return size
