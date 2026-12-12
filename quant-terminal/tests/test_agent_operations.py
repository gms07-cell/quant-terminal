"""Agent callbacks and Operations diagnostics use isolated local records only."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from terminal import operations
from terminal import store as store_module
from terminal.store import Store
from test_queue import spec


def registered_schedule(tmp_path, monkeypatch, role="builder"):
    store = Store(tmp_path / "app")
    store.setting("schedules", [{"id": "task", "role": role}])
    monkeypatch.setattr(operations, "desktop_status", lambda root: {"status": "running", "reason": "Fixture desktop"})
    folder = store.root / "state/automations/task"
    folder.mkdir(parents=True)
    (folder / "automation.toml").write_text('id="task"\nstatus="ACTIVE"\nname="Fixture task"')
    return store


def ready_job(store, title="Fixture"):
    job = store.submit({"title": title, "description": title})
    owner = store.claim("researcher", "manual-researcher", job["id"])["owner"]
    store.update_job(job["id"], "ready_to_build", {"spec": spec()}, owner)
    return job["id"]


@pytest.mark.parametrize("heartbeat", [None, "not-a-date", "2026-01-01T10:00:00", "2999-01-01T00:00:00+00:00"])
def test_bad_heartbeat_is_an_explicit_diagnostic_not_an_operations_crash(tmp_path, monkeypatch, heartbeat):
    store = registered_schedule(tmp_path, monkeypatch)
    agent = store.agent_begin("builder", "task")
    with store.tx() as db:
        db.execute("UPDATE agents SET heartbeat=? WHERE id=?", (heartbeat, agent["id"]))
    result = operations.snapshot(store)
    assert result["agents"][0]["health"] == "heartbeat_invalid"
    assert result["schedules"][0]["health"] == "attention"
    assert result["agents"][0]["heartbeat"] == heartbeat


@pytest.mark.parametrize("state,changes", [
    ("blocked_data", {"blockers": ["Unsupported matched-cost benchmark"]}),
    ("needs_input", {"questions": ["Which cost model is intended?"]}),
    ("failed", {"error": "Fixture adapter failed"}),
])
def test_idle_latest_run_does_not_hide_outstanding_work(tmp_path, monkeypatch, state, changes):
    store = registered_schedule(tmp_path, monkeypatch)
    job_id = ready_job(store)
    first = store.agent_begin("builder", "task")
    store.claim("builder", first["id"], job_id)
    store.update_job(job_id, state, changes, first["id"])
    store.agent_end(first["id"], "failed" if state == "failed" else "blocked", "Fixture dependency")
    idle = store.agent_begin("builder", "task")
    store.agent_end(idle["id"], "idle", "No eligible work")
    result = operations.snapshot(store)
    entry = result["schedules"][0]
    assert entry["last_run"]["id"] == idle["id"]  # Same-second ordering is deterministic.
    assert entry["health"] == "attention"
    assert entry["outstanding_work"][0]["id"] == job_id
    assert entry["outstanding_work"][0]["state"] == state
    assert entry["outstanding_counts"][state] == 1
    assert result["outstanding_work"][0]["id"] == job_id
    assert store.get_job(job_id)["state"] == state


def test_later_idle_run_does_not_hide_older_stale_running_agent(tmp_path, monkeypatch):
    store = registered_schedule(tmp_path, monkeypatch)
    old = store.agent_begin("builder", "task")
    timestamp = (datetime.now(timezone.utc) - timedelta(minutes=11)).isoformat()
    with store.tx() as db:
        db.execute("UPDATE agents SET started_at=?,heartbeat=? WHERE id=?", (timestamp, timestamp, old["id"]))
    idle = store.agent_begin("builder", "task")
    store.agent_end(idle["id"], "idle", "No eligible work")
    entry = operations.schedules(store)[0]
    assert entry["last_run"]["id"] == idle["id"]
    assert entry["health"] == "heartbeat_stale"
    assert entry["active_runs"][0]["id"] == old["id"]


def test_ended_agents_reject_heartbeat_and_second_end_without_changing_history(tmp_path):
    store = Store(tmp_path)
    agent = store.agent_begin("researcher")
    store.agent_end(agent["id"], "idle", "No work")
    before = store.rows("SELECT * FROM agents WHERE id=?", (agent["id"],))[0]
    before_events = store.events()
    with pytest.raises(ValueError, match="active"):
        store.agent_heartbeat(agent["id"])
    with pytest.raises(ValueError, match="ended|active"):
        store.agent_end(agent["id"], "failed", "Rewrite")
    assert store.rows("SELECT * FROM agents WHERE id=?", (agent["id"],))[0] == before
    assert store.events() == before_events


def test_registered_agent_role_and_lifecycle_fence_claims(tmp_path):
    store = Store(tmp_path)
    job_id = ready_job(store)
    researcher = store.agent_begin("researcher")
    with pytest.raises(ValueError, match="role"):
        store.claim("builder", researcher["id"], job_id)
    builder = store.agent_begin("builder")
    store.agent_end(builder["id"], "idle", "No work")
    with pytest.raises(ValueError, match="active"):
        store.claim("builder", builder["id"], job_id)
    assert store.get_job(job_id)["owner"] is None


def test_agent_must_release_owned_work_before_ending(tmp_path):
    store = Store(tmp_path)
    job_id = ready_job(store)
    agent = store.agent_begin("builder")
    store.claim("builder", agent["id"], job_id)
    with pytest.raises(ValueError, match="Release or finish"):
        store.agent_end(agent["id"], "idle", "No work")
    store.update_job(job_id, "blocked_data", {"blockers": ["Fixture"]}, agent["id"])
    assert store.agent_end(agent["id"], "blocked", "Fixture")["status"] == "blocked"


def test_one_registered_builder_run_cannot_claim_two_proposals(tmp_path):
    store = Store(tmp_path)
    first, second = ready_job(store, "First"), ready_job(store, "Second")
    agent = store.agent_begin("builder")
    store.claim("builder", agent["id"], first)
    store.update_job(first, "blocked_data", {"blockers": ["Fixture"]}, agent["id"])
    with pytest.raises(ValueError, match="one proposal"):
        store.claim("builder", agent["id"], second)


def test_actual_late_heartbeat_is_retained_after_run_ends(tmp_path, monkeypatch):
    store = registered_schedule(tmp_path, monkeypatch)
    timestamp = datetime.now(timezone.utc) - timedelta(minutes=18)
    monkeypatch.setattr(store_module, "now", lambda: timestamp.isoformat(timespec="seconds"))
    agent = store.agent_begin("researcher", "task")
    timestamp += timedelta(minutes=17)
    heartbeat = store.agent_heartbeat(agent["id"])
    timestamp += timedelta(seconds=30)
    store.agent_end(agent["id"], "completed", "Proposal recorded")
    record = store.rows("SELECT * FROM agents WHERE id=?", (agent["id"],))[0]
    assert record["heartbeat"] == heartbeat["heartbeat"]
    result = operations.snapshot(store)
    assert result["agents"][0]["reporting"]["max_gap_seconds"] == 1020
    assert result["agents"][0]["reporting"]["late_heartbeat_count"] == 1
    assert result["agents"][0]["status"] == "completed"
    assert result["schedules"][0]["health"] == "attention"


def test_agent_blocked_is_a_substantive_notification_but_heartbeat_is_quiet(tmp_path, monkeypatch):
    store = registered_schedule(tmp_path, monkeypatch)
    agent = store.agent_begin("builder", "task")
    store.agent_heartbeat(agent["id"])
    store.agent_end(agent["id"], "blocked", "Dependency unavailable")
    kinds = {event["kind"] for event in operations.snapshot(store)["notifications"]}
    assert "agent_blocked" in kinds
    assert "agent_heartbeat" not in kinds


def test_separate_tasks_do_not_inherit_each_others_blockers(tmp_path, monkeypatch):
    store = registered_schedule(tmp_path, monkeypatch)
    job_id = ready_job(store)
    agent = store.agent_begin("builder", "different-task")
    store.claim("builder", agent["id"], job_id)
    store.update_job(job_id, "blocked_data", {"blockers": ["Fixture"]}, agent["id"])
    store.agent_end(agent["id"], "blocked", "Fixture")
    entry = operations.schedules(store)[0]
    assert entry["health"] == "scheduled"
    assert entry["outstanding_work"] == []
    assert operations.snapshot(store)["outstanding_counts"]["blocked_data"] == 1


def test_manual_same_role_blocker_is_visible_without_claiming_native_authorship(tmp_path, monkeypatch):
    store = registered_schedule(tmp_path, monkeypatch)
    job_id = ready_job(store)
    store.claim("builder", "manual-verification", job_id)
    store.update_job(job_id, "blocked_data", {"blockers": ["Fixture"]}, "manual-verification")
    entry = operations.schedules(store)[0]
    assert entry["health"] == "attention"
    assert entry["last_run"] is None
    assert entry["outstanding_work"][0]["owner"] == "manual-verification"
    assert entry["outstanding_work"][0]["task_id"] is None


def test_explicit_agent_heartbeat_does_not_renew_queue_lease(tmp_path):
    store = Store(tmp_path)
    job_id = ready_job(store)
    agent = store.agent_begin("builder", "manual-verification-task")
    store.claim("builder", agent["id"], job_id)
    before = store.get_job(job_id)
    store.agent_heartbeat(agent["id"])
    assert store.get_job(job_id) == before


@pytest.mark.parametrize("status,ended", [("running", "2026-01-01T00:00:00+00:00"), ("completed", None)])
def test_inconsistent_legacy_lifecycle_cannot_be_reopened(tmp_path, status, ended):
    store = Store(tmp_path)
    agent = store.agent_begin("builder")
    with store.tx() as db:
        db.execute("UPDATE agents SET status=?,ended_at=? WHERE id=?", (status, ended, agent["id"]))
    original = store.rows("SELECT * FROM agents WHERE id=?", (agent["id"],))
    with pytest.raises(ValueError, match="active"):
        store.agent_heartbeat(agent["id"])
    with pytest.raises(ValueError, match="active"):
        store.agent_end(agent["id"], "completed", "Rewrite")
    assert store.rows("SELECT * FROM agents WHERE id=?", (agent["id"],)) == original


def test_legacy_unlogged_heartbeats_are_unknown_not_invented_late_history(tmp_path, monkeypatch):
    store = registered_schedule(tmp_path, monkeypatch)
    start = (datetime.now(timezone.utc) - timedelta(minutes=20)).isoformat()
    end = (datetime.now(timezone.utc) - timedelta(minutes=1)).isoformat()
    with store.tx() as db:
        db.execute("INSERT INTO agents VALUES('legacy','builder','task','completed',?,?,?,'Historical outcome')", (start, end, end))
        store.event(db, "agent_started", "legacy", "Legacy start", {"task_id": "task"})
        store.event(db, "agent_completed", "legacy", "Historical outcome")
    result = operations.snapshot(store)
    agent = result["agents"][0]
    assert agent["reporting"]["history_complete"] is False
    assert agent["reporting"]["max_gap_seconds"] is None
    assert agent["reporting"]["late_heartbeat_count"] == 0
    assert result["schedules"][0]["health"] == "scheduled"


def test_new_long_run_without_heartbeats_retains_gap_at_completion(tmp_path, monkeypatch):
    store = registered_schedule(tmp_path, monkeypatch)
    timestamp = datetime.now(timezone.utc) - timedelta(minutes=18)
    monkeypatch.setattr(store_module, "now", lambda: timestamp.isoformat(timespec="seconds"))
    agent = store.agent_begin("builder", "task")
    timestamp += timedelta(minutes=17)
    store.agent_end(agent["id"], "idle", "No work, but callback was delayed")
    record = operations.snapshot(store)["agents"][0]
    assert record["status"] == "idle"
    assert record["health"] == "heartbeat_late"
    assert record["reporting"]["max_gap_seconds"] == 1020
    assert operations.schedules(store)[0]["health"] == "attention"


def test_released_same_proposal_can_receive_a_bounded_repair_in_same_run(tmp_path):
    store = Store(tmp_path)
    job_id = ready_job(store)
    agent = store.agent_begin("builder")
    store.claim("builder", agent["id"], job_id)
    store.update_job(job_id, "failed", {"error": "Fixture software error"}, agent["id"])
    store.update_job(job_id, "ready_to_build")
    assert store.claim("builder", agent["id"], job_id)["job"]["id"] == job_id


def test_stale_owner_cannot_renew_or_edit_a_job_after_legacy_end(tmp_path):
    store = Store(tmp_path)
    job_id = ready_job(store)
    agent = store.agent_begin("builder")
    store.claim("builder", agent["id"], job_id)
    with store.tx() as db:
        db.execute("UPDATE agents SET status='completed',ended_at=? WHERE id=?", (store_module.now(), agent["id"]))
    with pytest.raises(ValueError, match="active"):
        store.heartbeat(job_id, agent["id"])
    with pytest.raises(ValueError, match="active"):
        store.update_job(job_id, "validating", {}, agent["id"])


def completed_by_manual_verification(store, job_id):
    store.update_job(job_id, "ready_to_build", {"spec": spec()})
    manual = store.agent_begin("builder", "manual-verification-task")
    store.claim("builder", manual["id"], job_id)
    candidate = store.root / "fixture-candidate.py"
    candidate.write_text("# Isolated lifecycle fixture, never executed\n")
    version = store.add_version(job_id, manual["id"], candidate)
    store.update_job(job_id, "validating", {}, manual["id"])
    run = store.launch_run(version["id"], manual["id"])
    store.finish_run(run["id"], {"verdict": "Isolated lifecycle fixture completed"})
    store.agent_end(manual["id"], "completed", "Isolated lifecycle fixture completed")
    return run["id"]


@pytest.mark.parametrize("final_status,job_state", [("blocked", "blocked_data"), ("failed", "failed")])
def test_later_manual_completion_resolves_schedule_warning_without_rewriting_agent_history(tmp_path, monkeypatch, final_status, job_state):
    store = registered_schedule(tmp_path, monkeypatch)
    job_id = ready_job(store)
    original = store.agent_begin("builder", "task")
    store.claim("builder", original["id"], job_id)
    store.update_job(job_id, job_state, {"error": "Original dependency failure"}, original["id"])
    store.agent_end(original["id"], final_status, "Original failure retained")
    before = store.rows("SELECT * FROM agents WHERE id=?", (original["id"],))[0]
    before_events = store.rows("SELECT * FROM events WHERE ref=? ORDER BY seq", (original["id"],))
    run_id = completed_by_manual_verification(store, job_id)
    idle = store.agent_begin("builder", "task")
    store.agent_end(idle["id"], "idle", "No eligible work")
    entry = operations.schedules(store)[0]
    assert entry["health"] == "scheduled"
    assert entry["last_run"]["id"] == idle["id"]
    assert entry["last_non_idle_run"]["status"] == final_status
    assert entry["last_non_idle_resolved"] is True
    assert entry["last_non_idle_resolution"]["completed_jobs"] == [{"id": job_id, "run_id": run_id}]
    assert store.rows("SELECT * FROM agents WHERE id=?", (original["id"],))[0] == before
    assert store.rows("SELECT * FROM events WHERE ref=? ORDER BY seq", (original["id"],)) == before_events


def test_failure_without_attributed_proposal_is_not_resolved_by_an_unrelated_completion(tmp_path, monkeypatch):
    store = registered_schedule(tmp_path, monkeypatch)
    failed = store.agent_begin("builder", "task")
    store.agent_end(failed["id"], "failed", "Startup failed before claiming")
    job_id = ready_job(store)
    completed_by_manual_verification(store, job_id)
    idle = store.agent_begin("builder", "task")
    store.agent_end(idle["id"], "idle", "No eligible work")
    entry = operations.schedules(store)[0]
    assert entry["health"] == "attention"
    assert entry["last_non_idle_resolved"] is False


def test_all_attributed_proposals_must_be_completed_before_resolving_run(tmp_path, monkeypatch):
    store = registered_schedule(tmp_path, monkeypatch, role="researcher")
    agent = store.agent_begin("researcher", "task")
    jobs = []
    for title in ("First", "Second"):
        job_id = store.submit({"title": title, "description": title})["id"]
        store.claim("researcher", agent["id"], job_id)
        store.update_job(job_id, "blocked_data", {"blockers": ["Fixture"]}, agent["id"])
        jobs.append(job_id)
    store.agent_end(agent["id"], "blocked", "Two blocked proposals")
    completed_by_manual_verification(store, jobs[0])
    entry = operations.schedules(store)[0]
    assert entry["health"] == "attention"
    assert entry["last_non_idle_resolved"] is False
    assert entry["outstanding_work"][0]["id"] == jobs[1]


@pytest.mark.parametrize("state", ["ready_to_build", "completed"])
def test_requeue_or_bare_completed_state_cannot_resolve_without_subsequent_run_evidence(tmp_path, monkeypatch, state):
    store = registered_schedule(tmp_path, monkeypatch)
    job_id = ready_job(store)
    agent = store.agent_begin("builder", "task")
    store.claim("builder", agent["id"], job_id)
    store.update_job(job_id, "blocked_data", {"blockers": ["Fixture"]}, agent["id"])
    store.agent_end(agent["id"], "blocked", "Fixture")
    if state == "ready_to_build":
        store.update_job(job_id, state)
    else:
        # Inconsistent legacy-state fixture must not fabricate a completed run.
        with store.tx() as db:
            db.execute("UPDATE jobs SET state='completed' WHERE id=?", (job_id,))
    entry = operations.schedules(store)[0]
    assert entry["health"] == "attention"
    assert entry["last_non_idle_resolved"] is False
