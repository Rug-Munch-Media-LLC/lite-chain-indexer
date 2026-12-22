import collections
import shutil

import pytest

from lite_indexer.lake import space

Usage = collections.namedtuple("usage", "total used free")


def test_passes_when_room(monkeypatch):
    monkeypatch.setattr(shutil, "disk_usage", lambda _p: Usage(0, 0, 100e9))
    # The contract is the RETURN, not merely \"does not raise\": a gate that
    # silently returned False on a roomy disk would pass a no-assertion test.
    assert space.ensure_free_space("/tmp", 40.0) is not False


def test_raises_when_tight(monkeypatch):
    monkeypatch.setattr(shutil, "disk_usage", lambda _p: Usage(0, 0, 10e9))
    with pytest.raises(space.LakeSpaceError):
        space.ensure_free_space("/tmp", 40.0)
