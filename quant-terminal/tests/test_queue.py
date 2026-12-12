import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from terminal.store import Store, check_spec


def spec():
    return {"strategy_id": "buy_hold", "universe": ["SPY"], "signal": "Always long", "target": "Next session return", "timing": "close_t_to_close_t1", "sizing": "Whole shares with fees", "exits": "Terminal close", "risk_limits": {"max_gross": 1}, "data": {"source": "verified local", "verified": True, "coverage": "2011–2023"}, "costs": "2 bps", "cost_bps": 2, "benchmark": "Matched buy hold", "evaluation": {"start": "2018-01-02", "end": "2023-12-29"}}


def prepared(tmp_path):
    store = Store(tmp_path)
    job = store.submit({"title": "Timing baseline", "description": "Buy hold sample"})
    claim = store.claim("researcher", "research-worker")
    store.update_job(job["id"], "ready_to_build", {"spec": spec()}, claim["owner"])
    return store, job["id"]


def test_claim_is_transactional_across_workers(tmp_path):
    store, job_id = prepared(tmp_path)
    def claim(i):
        return Store(tmp_path).claim("builder", f"worker-{i}")
    with ThreadPoolExecutor(max_workers=10) as pool:
        results = list(pool.map(claim, range(10)))
    winners = [r for r in results if r["job"]]
    assert len(winners) == 1
    assert winners[0]["job"]["id"] == job_id
    assert store.get_job(job_id)["attempts"] == 2  # researcher and builder


def test_duplicate_and_material_variant(tmp_path):
    store = Store(tmp_path)
    first = store.submit({"title": "A", "description": "Same question", "source_url": "https://example.org/paper"})
    duplicate = store.submit({"title": "B", "description": "  same  QUESTION ", "source_url": "https://example.org/paper/"})
    assert duplicate["id"] == first["id"] and duplicate["duplicate"]
    different = store.submit({"title": "Variant", "description": "New frozen rules", "source_url": "https://example.org/paper"})
    assert different["id"] != first["id"]


def test_lease_recovery_retains_attempt_and_rejects_late_writer(tmp_path):
    store, job_id = prepared(tmp_path)
    store.claim("builder", "lost-worker")
    # Fault injection into an isolated test database only.
    with store.tx() as db:
        db.execute("UPDATE jobs SET lease_until='2000-01-01T00:00:00+00:00' WHERE id=?", (job_id,))
    assert store.recover()["recovered"] == 1
    new = store.claim("builder", "replacement")
    assert new["job"]["id"] == job_id
    with pytest.raises(ValueError, match="ownership"):
        store.update_job(job_id, "validating", {}, "lost-worker")
    assert any(a["status"] == "interrupted" for a in store.get_job(job_id)["attempt_history"])


def test_spec_freeze_holdout_and_code_integrity(tmp_path):
    store, job_id = prepared(tmp_path)
    store.claim("builder", "worker")
    changed = spec()
    changed["signal"] = "Optimize after returns"
    with pytest.raises(ValueError, match="frozen"):
        store.update_job(job_id, "validating", {"spec": changed}, "worker")
    code = tmp_path / "candidate.py"
    code.write_text("def build_signals(frame, parameters): return frame\n")
    version = store.add_version(job_id, "worker", code)
    store.update_job(job_id, "validating", {"review": "test fixture"}, "worker")
    run = store.launch_run(version["id"], "worker")
    assert store.launch_run(version["id"], "worker")["duplicate"]
    store.finish_run(run["id"], {"verdict": "No edge", "software_checks": []})
    with pytest.raises(ValueError, match="immutable"):
        store.finish_run(run["id"], {"verdict": "Overwrite"})
    (tmp_path / version["path"] / "strategy.py").write_text("modified")
    with pytest.raises(ValueError, match="changed"):
        store.verify_version(version["id"])
    invalid = spec()
    invalid["evaluation"]["end"] = "2025-12-31"
    with pytest.raises(ValueError, match="sealed"):
        check_spec(invalid)


def test_missing_spec_is_not_build_ready(tmp_path):
    store = Store(tmp_path)
    job = store.submit({"title": "Vague", "description": "Make money with AI"})
    claim = store.claim("researcher")
    with pytest.raises(ValueError, match="specification"):
        store.update_job(job["id"], "ready_to_build", {}, claim["owner"])
    final = store.update_job(job["id"], "needs_input", {"questions": ["What market and holding period?"]}, claim["owner"])
    assert final["owner"] is None


def test_different_proposals_share_one_builder_lease(tmp_path):
    store = Store(tmp_path)
    jobs = []
    for index in range(6):
        job = store.submit({"title": f"Question {index}", "description": f"Distinct question {index}"})
        store.claim("researcher", f"research-{index}", job["id"])
        store.update_job(job["id"], "ready_to_build", {"spec": spec()}, f"research-{index}")
        jobs.append(job["id"])

    def claim(index):
        return Store(tmp_path).claim("builder", f"build-{index}", jobs[index])

    with ThreadPoolExecutor(max_workers=len(jobs)) as pool:
        results = list(pool.map(claim, range(len(jobs))))
    winners = [result for result in results if result["job"]]
    assert len(winners) == 1
    winner = winners[0]
    # Idempotent repeated claims retain the same attempt, even with other queued work.
    assert store.claim("builder", winner["owner"])["job"]["id"] == winner["job"]["id"]
    store.update_job(winner["job"]["id"], "failed", {"error": "Fixture repair needed"}, winner["owner"])
    assert store.claim("builder", "next-builder")["job"]["id"] != winner["job"]["id"]


def test_two_builder_repairs_are_separate_from_research_attempt(tmp_path):
    store, job_id = prepared(tmp_path)
    for index in range(3):
        owner = f"builder-{index}"
        assert store.claim("builder", owner)["job"]["id"] == job_id
        store.update_job(job_id, "failed", {"error": f"Software failure {index}"}, owner)
        if index < 2:
            store.update_job(job_id, "ready_to_build")
        else:
            with pytest.raises(ValueError, match="budget is exhausted"):
                store.update_job(job_id, "ready_to_build")
    assert store.claim("builder", "fourth-builder")["job"] is None
    job = store.get_job(job_id)
    assert job["attempts"] == 4
    assert job["researcher_attempts"] == 1
    assert job["builder_attempts"] == 3
    assert job["state"] == "failed"
    assert [a["status"] for a in job["attempt_history"] if a["role"] == "builder"] == ["failed"] * 3


def test_expired_builds_exhaust_only_the_builder_budget(tmp_path):
    store, job_id = prepared(tmp_path)
    for index in range(3):
        assert store.claim("builder", f"lost-{index}")["job"]["id"] == job_id
        with store.tx() as db:
            db.execute("UPDATE jobs SET lease_until='2000-01-01T00:00:00+00:00' WHERE id=?", (job_id,))
        assert store.recover()["recovered"] == 1
        assert store.get_job(job_id)["state"] == ("failed" if index == 2 else "ready_to_build")
    assert store.claim("builder", "replacement")["job"] is None
    assert len([a for a in store.get_job(job_id)["attempt_history"] if a["status"] == "interrupted"]) == 3
