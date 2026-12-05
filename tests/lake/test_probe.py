from lite_indexer.lake.probe import remote_bytes


class Proc:
    def __init__(self, rc=0, out=""):
        self.returncode = rc
        self.stdout = out


def test_parses_size():
    assert remote_bytes("u", runner=lambda *a, **k: Proc(0, "1234 2026-12-04 x\n")) == 1234


def test_absent_is_zero():
    assert remote_bytes("u", runner=lambda *a, **k: Proc(0, "")) == 0


def test_failure_is_zero():
    assert remote_bytes("u", runner=lambda *a, **k: Proc(1, "boom")) == 0


def test_junk_is_zero():
    assert remote_bytes("u", runner=lambda *a, **k: Proc(0, "not-a-size")) == 0
