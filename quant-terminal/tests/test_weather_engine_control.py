import importlib.util
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from terminal.weather_engine_control import request_stop


def test_stop_request_preserves_recorded_status_and_is_idempotent(tmp_path):
    status = tmp_path / "status.json"
    status.write_text('{"status":"running"}')
    result = request_stop(tmp_path)
    marker = tmp_path / "STOP"
    original = marker.read_bytes()
    assert result["status"] == "stop_requested"
    assert status.read_text() == '{"status":"running"}'
    assert request_stop(tmp_path)["status"] == "stop_requested"
    assert marker.read_bytes() == original


def test_stop_request_rejects_symlink_without_touching_target(tmp_path):
    target = tmp_path / "evidence.json"
    target.write_text("retained")
    (tmp_path / "STOP").symlink_to(target)
    with pytest.raises(ValueError, match="Unsafe"):
        request_stop(tmp_path)
    assert target.read_text() == "retained"


def test_stop_request_rejects_directory(tmp_path):
    (tmp_path / "STOP").mkdir()
    with pytest.raises(ValueError, match="Unsafe"):
        request_stop(tmp_path)


def cli_module():
    path = Path(__file__).resolve().parents[1] / "terminal.py"
    spec = importlib.util.spec_from_file_location("weather_cli_entry", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_cli_uses_reviewed_active_version_for_status(monkeypatch, tmp_path, capsys):
    from terminal import weather_engine_results
    module = cli_module()
    study = tmp_path / "research/weather-engine-20261126/repairs/002"
    monkeypatch.setattr(module, "ROOT", tmp_path)
    monkeypatch.setattr(module.sys, "argv", ["terminal.py", "weather-collector", "status"])
    monkeypatch.setattr(weather_engine_results, "active_study_root", lambda root: study)
    commands = []
    def run(command, **kwargs):
        commands.append(command)
        return SimpleNamespace(returncode=0, stdout='{"status":"awaiting_capacity"}', stderr="")
    monkeypatch.setattr(module.subprocess, "run", run)
    module.main()
    assert commands == [[module.sys.executable, "-B", str(study / "source/collector.py"), "status"]]
    assert json.loads(capsys.readouterr().out)["status"] == "awaiting_capacity"


def test_cli_stop_never_executes_candidate_or_rewrites_status(monkeypatch, tmp_path, capsys):
    from terminal import weather_engine_results
    module = cli_module()
    study = tmp_path / "research/weather-engine-20261126"
    study.mkdir(parents=True)
    status = study / "status.json"
    status.write_text('{"status":"awaiting_capacity"}')
    monkeypatch.setattr(module, "ROOT", tmp_path)
    monkeypatch.setattr(module.sys, "argv", ["terminal.py", "weather-collector", "stop"])
    monkeypatch.setattr(weather_engine_results, "active_study_root", lambda root: study)
    monkeypatch.setattr(module.subprocess, "run", lambda *a, **k: pytest.fail("Stop must not execute candidate code"))
    module.main()
    assert json.loads(capsys.readouterr().out)["status"] == "stop_requested"
    assert (study / "STOP").is_file()
    assert json.loads(status.read_text())["status"] == "awaiting_capacity"
