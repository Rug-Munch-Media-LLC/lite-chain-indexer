import pytest

import lite_indexer.lake.publish as pub


class Proc:
    def __init__(self, rc=0, err=""):
        self.returncode = rc
        self.stderr = err

    def __getattr__(self, _name):
        return ""


def _ports(tmp_path, rc=0, remote_size=None):
    local = tmp_path / "data.parquet"
    local.write_bytes(b"x" * 10)
    removed: list[str] = []
    ports = pub.PublishPorts(
        runner=lambda *a, **k: Proc(rc),
        remote_bytes=lambda _u: local.stat().st_size if remote_size is None else remote_size,
        remover=removed.append,
    )
    return str(local), ports, removed


def test_success_uploads_verifies_and_torches(tmp_path):
    local, ports, removed = _ports(tmp_path)
    assert pub.publish(local, "u", keep_local=False, ports=ports) == 10
    assert removed == [local]


def test_keep_local_preserves_staging(tmp_path):
    local, ports, removed = _ports(tmp_path)
    pub.publish(local, "u", keep_local=True, ports=ports)
    assert removed == []


def test_upload_failure_keeps_local(tmp_path):
    local, ports, removed = _ports(tmp_path, rc=1)
    with pytest.raises(pub.PublishError):
        pub.publish(local, "u", keep_local=False, ports=ports)
    assert removed == []


def test_size_mismatch_keeps_local(tmp_path):
    local, ports, removed = _ports(tmp_path, remote_size=999)
    with pytest.raises(pub.PublishError):
        pub.publish(local, "u", keep_local=False, ports=ports)
    assert removed == []
