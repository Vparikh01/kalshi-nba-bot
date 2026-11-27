from knba.run import record


def test_disk_guard_stops_with_exit_4(cfg, monkeypatch):
    rec = record.Recorder(cfg, use_ws=False)
    monkeypatch.setattr(record, "disk_free_gb", lambda _p: 5.0)
    assert rec.disk_guard() is False and rec.exit_code == 0 and not rec._stop.is_set()
    monkeypatch.setattr(record, "disk_free_gb", lambda _p: 0.1)
    assert rec.disk_guard() is True
    assert rec.exit_code == record.EXIT_DISK_FULL == 4 and rec._stop.is_set()


def test_unit_does_not_restart_on_disk_full():
    from tests.conftest import REPO

    unit = (REPO / "deploy" / "systemd" / "knba-recorder.service").read_text()
    assert "RestartPreventExitStatus=2 3 4" in unit
