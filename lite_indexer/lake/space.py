"""space — refuse to start an export the box cannot finish.

A backfill that fills / is worse than one that waits: the export dies mid-write,
the staging file is unverifiable, and every service on the box degrades. The
guard is a preflight, not a retry.
"""

from __future__ import annotations

import shutil


class LakeSpaceError(RuntimeError):
    """Not enough free space to stage the next partition."""


def ensure_free_space(path: str, min_gb: float) -> None:
    """Raise LakeSpaceError when `path` has less than `min_gb` gibibytes free."""
    free_gb = shutil.disk_usage(path).free / 1e9
    if free_gb < min_gb:
        raise LakeSpaceError(f"{path}: {free_gb:.1f} GB free < required {min_gb:.1f} GB")
