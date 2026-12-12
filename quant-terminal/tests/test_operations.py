from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from terminal.store import Store
from terminal import operations


def test_quiet_checks_and_substantive_notifications(tmp_path):
    store = Store(tmp_path)
    for status in ("idle", "completed", "failed"):
        agent = store.agent_begin("builder")
        store.agent_end(agent["id"], status, "Fixture " + status)
    with store.tx() as db:
        store.event(db, "run_completed", "run_fixture", "Experiment completed")
        store.event(db, "state_changed", "idea_fixture", "Needs decision", {"state": "needs_input"})
    kinds = [r["kind"] for r in operations.snapshot(store)["notifications"]]
    assert "agent_idle" not in kinds and "agent_completed" not in kinds
    assert {"run_completed", "state_changed", "agent_failed"} <= set(kinds)


def test_missing_and_stopped_native_scheduler_are_explicit(tmp_path, monkeypatch):
    store = Store(tmp_path / "app")
    store.setting("schedules", [{"id": "task", "role": "researcher"}])
    monkeypatch.setattr(operations, "desktop_status", lambda root: {"status": "unavailable", "reason": "Desktop stopped"})
    assert operations.schedules(store)[0]["health"] == "unavailable"
    folder = store.root / "state/automations/task"
    folder.mkdir(parents=True)
    (folder / "automation.toml").write_text('id="task"\nstatus="ACTIVE"\nname="Quant Researcher"')
    entry = operations.schedules(store)[0]
    assert entry["health"] == "unavailable" and entry["native_status"] == "ACTIVE"
    assert entry["reason"] == "Desktop stopped"
