"""Scheduled-agent diagnostics tested without changing permissions or live state."""
from datetime import datetime, timedelta, timezone
import errno
import importlib.util
from pathlib import Path
import sys
import urllib.error

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import launcher
from terminal.service import Application
from terminal.service_health import recorded_status
from terminal.store import Store


@pytest.mark.parametrize("number", [errno.EPERM, errno.EACCES])
def test_denied_probe_never_attempts_to_restart_a_service(tmp_path, monkeypatch, number):
    class Denied:
        def open(self, *args, **kwargs):
            raise urllib.error.URLError(PermissionError(number, "Fixture permission denial"))
    monkeypatch.setattr(launcher.urllib.request, "build_opener", lambda *a: Denied())
    monkeypatch.setattr(launcher, "launchctl", lambda *a, **k: pytest.fail("Denied probe must not touch launchd"))
    with pytest.raises(launcher.ServiceProbeDenied, match="may already be healthy"):
        launcher.ensure_server(tmp_path)


def test_connection_refused_still_means_not_reachable(tmp_path, monkeypatch):
    class Refused:
        def open(self, *args, **kwargs):
            raise urllib.error.URLError(ConnectionRefusedError(errno.ECONNREFUSED, "Fixture refusal"))
    monkeypatch.setattr(launcher.urllib.request, "build_opener", lambda *a: Refused())
    assert launcher.healthy(8787, tmp_path) is False


def test_recorded_heartbeat_distinguishes_fresh_stale_stopped_and_invalid(tmp_path):
    store = Store(tmp_path)
    clock = datetime(2026, 11, 23, 15, tzinfo=timezone.utc)
    record = {"root": str(tmp_path.resolve()), "now": clock.isoformat(), "status": "ok", "background_status": "running"}
    assert recorded_status(store, clock)["status"] == "unknown"
    store.setting("service_health", record)
    assert recorded_status(store, clock)["status"] == "observed"
    assert "HTTP reachability is not tested" in recorded_status(store, clock)["evidence"]
    assert recorded_status(store, clock + timedelta(seconds=91))["status"] == "stale"
    assert recorded_status(store, clock - timedelta(seconds=1))["status"] == "unknown"
    for changed in ({"now": "invalid"}, {"now": "2026-11-23T15:00:00"}, {"root": str(tmp_path / 'other')}):
        store.setting("service_health", {**record, **changed})
        assert recorded_status(store, clock)["status"] == "unknown"
    store.setting("service_health", {**record, "status": "degraded"})
    assert recorded_status(store, clock)["status"] == "degraded"
    store.setting("service_health", {**record, "background_status": "stopped"})
    assert recorded_status(store, clock)["status"] == "stopped"


def test_service_records_real_cycles_and_stop_without_simulating_agent_activity(tmp_path, monkeypatch):
    app = Application(tmp_path)
    monkeypatch.setattr(app, "recover_runs", lambda: None)
    monkeypatch.setattr(app.store, "recover", lambda: None)
    monkeypatch.setattr(app.paper, "tick", lambda: None)
    monkeypatch.setattr(app.market_tools, "evaluate", lambda: None)
    observed = []
    def end_loop(delay):
        observed.append(recorded_status(app.store))
        return True
    monkeypatch.setattr(app.stop, "wait", end_loop)
    app.background()
    assert observed[0]["status"] == "observed"
    assert observed[0]["record"]["workers"]["execution"]["status"] == "ok"
    assert recorded_status(app.store)["status"] == "stopped"
    assert app.store.rows("SELECT * FROM agents") == []


def test_brief_cli_retains_failure_and_integrity_evidence_without_replay_arrays():
    spec = importlib.util.spec_from_file_location("quant_agent_cli", ROOT / "terminal.py")
    cli = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(cli)
    result = cli.brief_record({"id": "run_fixture", "status": "failed", "timeline": [1] * 100,
                              "code": "large source", "payload": {"error": "Required benchmark failed"},
                              "artifact_integrity": {"status": "unavailable"},
                              "result": {"metrics": {}, "software_checks": [{"passed": False}]}})
    assert result["error"] == "Required benchmark failed"
    assert result["artifact_integrity"]["status"] == "unavailable"
    assert result["result"]["software_checks"] == [{"passed": False}]
    assert "timeline" not in result and "code" not in result
