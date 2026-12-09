"""probe — does this partition already exist in B2, and at what size?

Idempotent backfills need one cheap question answered before an expensive
export: `rclone lsl <uri>` returns the object's size or nothing. A size match is
the resume contract — a re-run skips a date that already landed.
"""

from __future__ import annotations

import subprocess
from collections.abc import Callable
from typing import Any


def remote_bytes(uri: str, *, runner: Callable[..., Any] = subprocess.run) -> int:
    """Size in bytes of a remote object, or 0 when absent or unreadable."""
    proc = runner(["rclone", "lsl", uri], capture_output=True, text=True, check=False)
    if proc.returncode != 0 or not proc.stdout.strip():
        return 0
    try:
        return int(proc.stdout.split()[0])
    except (ValueError, IndexError):
        return 0
