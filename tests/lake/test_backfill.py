from lite_indexer.lake import backfill as bf


def _ports(calls):
    def stage(day):
        calls.append(("stage", day))
        return f"sql {day}", f"/tmp/{day}.parquet"

    def export(sql, path):
        calls.append(("export", sql, path))
        return 1

    def publish(local, uri, keep_local):
        calls.append(("publish", uri, keep_local))
        return 1

    return bf.BackfillPorts(
        stage=stage,
        export=export,
        publish=publish,
        remote_bytes=lambda uri: 7,
        ensure_space=lambda: calls.append(("space",)),
    )


def test_skips_dates_already_in_b2():
    calls: list = []
    spec = bf.BackfillSpec("ethereum", "token_transfers", ("2026-12-04",))
    assert bf.backfill_dates(spec, _ports(calls)) == 0
    assert calls == []


def test_force_exports_even_when_present():
    calls: list = []
    spec = bf.BackfillSpec("ethereum", "token_transfers", ("2026-12-04",), force=True)
    ports = _ports(calls)
    ports = bf.BackfillPorts(ports.stage, ports.export, ports.publish, lambda _u: 7, ports.ensure_space)
    assert bf.backfill_dates(spec, ports) == 0
    assert [c[0] for c in calls] == ["space", "stage", "export", "publish"]


def test_dry_run_calls_no_ports():
    calls: list = []
    spec = bf.BackfillSpec("ethereum", "token_transfers", ("2026-12-04",), dry_run=True)
    ports = _ports(calls)
    ports = bf.BackfillPorts(ports.stage, ports.export, ports.publish, lambda _u: 0, ports.ensure_space)
    assert bf.backfill_dates(spec, ports) == 0
    assert calls == []


def test_failure_stops_the_run():
    def boom(_sql, _path):
        raise bf.ExportError("source gap")

    ports = bf.BackfillPorts(
        stage=lambda d: ("sql", d),
        export=boom,
        publish=lambda *a: 1,
        remote_bytes=lambda _u: 0,
        ensure_space=lambda: None,
    )
    spec = bf.BackfillSpec("ethereum", "token_transfers", ("2026-12-04", "2026-12-05"))
    assert bf.backfill_dates(spec, ports) == 1
