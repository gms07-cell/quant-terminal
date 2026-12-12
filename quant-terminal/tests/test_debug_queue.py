"""Regression faults found during the deep debug round; isolated state only."""
from copy import deepcopy
import gc
import hashlib
import json
from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from terminal.store import Store, check_spec, digest
from test_queue import prepared, spec


def claimed_source(tmp_path):
    store, job_id = prepared(tmp_path)
    store.claim("builder", "builder", job_id)
    source = tmp_path / "candidate.py"
    source.write_text("# Deliberately inert software fixture, not a market strategy.\n")
    return store, job_id, source


def test_read_connections_close_without_waiting_for_cyclic_gc(tmp_path):
    store = Store(tmp_path)
    if not Path("/dev/fd").is_dir():
        pytest.skip("Descriptor inventory not available on this platform")
    gc.collect()
    enabled = gc.isenabled()
    gc.disable()
    try:
        before = len(list(Path("/dev/fd").iterdir()))
        for _ in range(150):
            assert store.rows("SELECT 1 AS value") == [{"value": 1}]
        after = len(list(Path("/dev/fd").iterdir()))
        assert after <= before + 2
    finally:
        if enabled:
            gc.enable()
        gc.collect()


def test_failed_sqlite_commit_does_not_strand_a_complete_version(tmp_path, monkeypatch):
    store, job_id, source = claimed_source(tmp_path)
    original_event = store.event
    def fail_commit(db, kind, *args, **kwargs):
        if kind == "version_frozen":
            raise OSError("Injected failure after publication, before SQLite commit")
        return original_event(db, kind, *args, **kwargs)
    monkeypatch.setattr(store, "event", fail_commit)
    with pytest.raises(OSError, match="Injected"):
        store.add_version(job_id, "builder", source)
    assert store.versions() == []
    orphan = next((tmp_path / "strategies").glob("v_*"))
    original_bytes = (orphan / "strategy.py").read_bytes()
    monkeypatch.setattr(store, "event", original_event)
    registered = store.add_version(job_id, "builder", source)
    assert registered["path"] == str(orphan.relative_to(tmp_path))
    assert (orphan / "strategy.py").read_bytes() == original_bytes
    store.verify_version(registered["id"])
    assert any(e["kind"] == "version_registration_recovered" for e in store.events())


def test_partial_uncommitted_version_is_retained_then_rebuilt(tmp_path):
    store, job_id, source = claimed_source(tmp_path)
    spec_hash = check_spec(store.get_job(job_id)["payload"]["spec"])
    code_hash = hashlib.sha256(source.read_bytes()).hexdigest()
    version_id = "v_" + hashlib.sha256((job_id + spec_hash + code_hash + digest(store.execution_fingerprint())).encode()).hexdigest()[:16]
    folder = tmp_path / "strategies" / version_id
    folder.mkdir(parents=True)
    (folder / "strategy.py").write_text("# partial artifact from an interrupted attempt")
    version = store.add_version(job_id, "builder", source)
    retained = list((folder.parent / ".interrupted").glob(version_id + ".*"))
    assert len(retained) == 1
    assert "partial artifact" in (retained[0] / "strategy.py").read_text()
    assert (folder / "strategy.py").read_bytes() == source.read_bytes()
    store.verify_version(version["id"])


def test_source_spec_remains_frozen_after_failed_attempt(tmp_path):
    store, job_id, source = claimed_source(tmp_path)
    original = deepcopy(store.get_job(job_id)["payload"]["spec"])
    store.add_version(job_id, "builder", source)
    store.update_job(job_id, "failed", {"error": "Software fixture failure"}, "builder")
    changed = deepcopy(original)
    changed["signal"] = "Changed after observing this attempt"
    with pytest.raises(ValueError, match="frozen"):
        store.update_job(job_id, "ready_to_build", {"spec": changed})
    store.update_job(job_id, "ready_to_build", {"spec": original})
    assert store.claim("builder", "repair", job_id)["job"]["payload"]["spec"] == original


def test_public_updates_cannot_bypass_claims_or_fabricate_completion(tmp_path):
    store = Store(tmp_path)
    job = store.submit({"title": "Fixture", "description": "Lifecycle bypass fixture"})
    with pytest.raises(ValueError, match="atomic claim"):
        store.update_job(job["id"], "researching")
    store.claim("researcher", "research", job["id"])
    store.update_job(job["id"], "ready_to_build", {"spec": spec()}, "research")
    with pytest.raises(ValueError, match="atomic claim"):
        store.update_job(job["id"], "building")
    store.claim("builder", "builder", job["id"])
    store.update_job(job["id"], "validating", {"review": "Fixture only"}, "builder")
    with pytest.raises(ValueError, match="atomic claim"):
        store.update_job(job["id"], "backtesting", owner="builder")
    code = tmp_path / "candidate.py"
    code.write_text("# inert fixture")
    version = store.add_version(job["id"], "builder", code)
    run = store.launch_run(version["id"], "builder")
    with pytest.raises(ValueError, match="atomic claim"):
        store.update_job(job["id"], "completed", owner="builder")
    store.finish_run(run["id"], {"verdict": "Software fixture only"})
    assert store.get_job(job["id"])["state"] == "completed"


def test_original_submission_and_internal_run_link_are_not_editable(tmp_path):
    store, job_id = prepared(tmp_path)
    with pytest.raises(ValueError, match="Original submission"):
        store.update_job(job_id, "ready_to_build", {"description": "Rewritten original idea"})
    with pytest.raises(ValueError, match="Execution-maintained"):
        store.update_job(job_id, "ready_to_build", {"active_run_id": "old_run"})
    store.update_job(job_id, "needs_input", {"questions": ["Which data source?"]})
    store.update_job(job_id, "submitted", {"discussion": ["The source is the frozen test fixture."]})
    assert store.get_job(job_id)["state"] == "submitted"


def test_explicit_claim_cannot_return_a_different_owned_proposal(tmp_path):
    store, first = prepared(tmp_path)
    other = store.submit({"title": "Another", "description": "Another explicit claim target"})
    store.claim("builder", "builder", first)
    with pytest.raises(ValueError, match="different proposal"):
        store.claim("builder", "builder", other["id"])
    with pytest.raises(ValueError, match="ownership"):
        store.heartbeat(other["id"], None)


def test_runs_created_in_one_second_are_newest_first(tmp_path, monkeypatch):
    monkeypatch.setattr("terminal.store.now", lambda: "2026-11-23T00:00:00+00:00")
    store, job_id, source = claimed_source(tmp_path)
    version = store.add_version(job_id, "builder", source)
    store.update_job(job_id, "validating", {"review": "Fixture only"}, "builder")
    first = store.launch_run(version["id"], "builder")
    store.finish_run(first["id"], {})
    second = store.launch_run(version["id"])
    store.finish_run(second["id"], {})
    assert [r["id"] for r in store.runs()] == [second["id"], first["id"]]


@pytest.mark.parametrize("payload", [[], {"title": None, "description": "Fixture"},
    {"title": "Fixture", "description": {"nested": "not text"}},
    {"title": "Fixture", "description": "Fixture", "priority": True},
    {"title": "Fixture", "description": "Fixture", "priority": 3.5}])
def test_cli_store_rejects_invalid_submission_shapes(tmp_path, payload):
    store = Store(tmp_path)
    with pytest.raises(ValueError): store.submit(payload)
    assert store.jobs() == []


@pytest.mark.parametrize("changes", [[], "text", 1])
def test_cli_store_rejects_invalid_update_shapes(tmp_path, changes):
    store, job_id = prepared(tmp_path)
    with pytest.raises(ValueError, match="object"):
        store.update_job(job_id, "ready_to_build", changes)


def test_explicit_dates_and_verified_boolean_are_required():
    invalid = spec()
    invalid["evaluation"]["start"] = "2018-99-99"
    with pytest.raises(ValueError, match="ISO"): check_spec(invalid)
    invalid = spec()
    invalid["data"]["verified"] = "false"
    with pytest.raises(ValueError, match="verified"): check_spec(invalid)
