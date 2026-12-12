"""Independent regression fixtures; none are market-performance evidence.

All mutable state is confined to pytest temporary roots. The real parent market
cache and live terminal database are never changed by this module.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from terminal.paper import PaperEngine
from terminal.store import Store
from test_paper import setup as paper_setup
from test_queue import prepared


def filled_account(tmp_path):
    store, version, feed, clock, engine = paper_setup(tmp_path)
    account = engine.create("Independent fixture", version["id"], 1000)
    feed.add("2026-11-23", 100)
    clock[0] = datetime(2026, 11, 23, 21, 10, tzinfo=timezone.utc)
    engine.tick()
    return store, version, feed, clock, engine, engine.account(account["id"])


def test_provider_rollback_cannot_recredit_dividend_or_regress_mark(tmp_path):
    _, _, feed, clock, engine, account = filled_account(tmp_path)
    engine.control(account["id"], "pause")
    feed.add("2026-11-24", 105, dividend=1)
    clock[0] = datetime(2026, 11, 24, 21, 10, tzinfo=timezone.utc)
    engine.tick()
    after_dividend = engine.account(account["id"])
    current_history = list(feed.rows)
    feed.rows = feed.rows[:-1]
    engine.tick()
    rollback = engine.account(account["id"])
    assert rollback["last_observation"] == after_dividend["last_observation"]
    assert rollback["summary"]["equity"] == after_dividend["summary"]["equity"]
    feed.rows = current_history
    engine.tick()
    restored = engine.account(account["id"])
    assert restored["cash"] == after_dividend["cash"]
    assert len([e for e in restored["events"] if e["kind"] == "corporate_action"]) == 1


def test_concurrent_ticks_fill_once_and_keep_balanced_cash(tmp_path):
    _, version, feed, clock, engine = paper_setup(tmp_path)
    account = engine.create("Concurrent fixture", version["id"], 1000)
    feed.add("2026-11-23", 100)
    clock[0] = datetime(2026, 11, 23, 21, 10, tzinfo=timezone.utc)
    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(lambda _: engine.tick(account["id"]), range(6)))
    result = engine.account(account["id"])
    assert result["positions"] == {"SPY": 9}
    assert result["cash"] == pytest.approx(99.82)
    assert result["summary"]["equity"] == pytest.approx(999.82)
    assert len([e for e in result["events"] if e["kind"] == "fill"]) == 1


def test_restart_reconciles_passive_split_dividend_without_backfilled_order(tmp_path):
    store, _, feed, clock, engine, account = filled_account(tmp_path)
    feed.add("2026-11-24", 50)
    feed.rows[-1]["split"] = 2
    feed.add("2026-11-25", 51, dividend=1)
    clock[0] = datetime(2026, 11, 26, 12, tzinfo=timezone.utc)
    restarted = PaperEngine(store, feed, clock[0].isoformat(), lambda: clock[0])
    restarted.tick()
    restarted.tick()
    result = restarted.account(account["id"])
    assert result["positions"] == {"SPY": 18}
    assert result["cash"] == pytest.approx(account["cash"] + 18)
    assert result["summary"]["equity"] == pytest.approx(account["cash"] + 18 + 18 * 51)
    assert len([e for e in result["events"] if e["kind"] == "fill"]) == 1
    assert len([e for e in result["events"] if e["kind"] == "missed_run"]) == 1
    assert len([e for e in result["events"] if e["kind"] == "corporate_action"]) == 2


def test_strategy_name_does_not_authorize_different_source_for_paper(tmp_path):
    store, job_id = prepared(tmp_path)
    store.claim("builder", "builder")
    candidate = tmp_path / "different_rule.py"
    candidate.write_text("def build_signals(frame, parameters):\n    return frame.assign(weight=0, prediction=0, explanation='cash')\n")
    version = store.add_version(job_id, "builder", candidate)
    store.update_job(job_id, "validating", {}, "builder")
    run = store.launch_run(version["id"], "builder")
    store.finish_run(run["id"], {"software_checks": [{"name": "unit fixture", "passed": True}]})
    class Feed:
        def instrument(self, symbol):
            return {"monitoring_history": [], "stale": False}
    with pytest.raises(ValueError, match="adapter|source|frozen"):
        PaperEngine(store, Feed()).create("Unsupported source", version["id"], 1000)


def test_execution_helper_change_invalidates_frozen_version(tmp_path):
    helper = tmp_path / "integrations/candidate_runner.py"
    helper.parent.mkdir()
    helper.write_text("# reviewed helper v1\n")
    store, job_id = prepared(tmp_path)
    store.claim("builder", "builder")
    candidate = tmp_path / "candidate.py"
    candidate.write_text("# independent test source\n")
    version = store.add_version(job_id, "builder", candidate)
    store.verify_version(version["id"])
    helper.write_text("# changed helper v2\n")
    with pytest.raises(ValueError, match="Execution|dependency|changed"):
        store.verify_version(version["id"])


def test_late_run_cannot_complete_an_expired_queue_lease(tmp_path):
    store, job_id = prepared(tmp_path)
    store.claim("builder", "builder")
    candidate = tmp_path / "candidate.py"
    candidate.write_text("# independent test source\n")
    version = store.add_version(job_id, "builder", candidate)
    store.update_job(job_id, "validating", {}, "builder")
    run = store.launch_run(version["id"], "builder")
    # Fault injection into an isolated unit-test database; no production writes.
    with store.tx() as db:
        db.execute("UPDATE jobs SET lease_until='2000-01-01T00:00:00+00:00' WHERE id=?", (job_id,))
    store.finish_run(run["id"], {"verdict": "late unit-test result"})
    assert store.run(run["id"])["status"] == "completed"
    assert store.get_job(job_id)["state"] != "completed"


def test_resumed_pending_decision_has_matching_audit_event(tmp_path):
    _, version, _, clock, engine = paper_setup(tmp_path)
    account = engine.create("Resume audit fixture", version["id"], 1000)
    engine.control(account["id"], "pause")
    clock[0] = datetime(2026, 11, 23, 11, tzinfo=timezone.utc)
    resumed = engine.control(account["id"], "start")
    decisions = [e["payload"] for e in resumed["events"] if e["kind"] == "decision"]
    assert resumed["pending"] in decisions


def test_reused_owner_does_not_let_old_run_complete_new_attempt(tmp_path):
    store, job_id = prepared(tmp_path)
    store.claim("builder", "reused-owner")
    candidate = tmp_path / "candidate.py"
    candidate.write_text("# independent version one\n")
    first_version = store.add_version(job_id, "reused-owner", candidate)
    store.update_job(job_id, "validating", {}, "reused-owner")
    old_run = store.launch_run(first_version["id"], "reused-owner")
    with store.tx() as db:
        db.execute("UPDATE jobs SET lease_until='2000-01-01T00:00:00+00:00' WHERE id=?", (job_id,))
    store.recover()
    store.claim("builder", "reused-owner")
    candidate.write_text("# independent version two\n")
    second_version = store.add_version(job_id, "reused-owner", candidate)
    store.update_job(job_id, "validating", {}, "reused-owner")
    new_run = store.launch_run(second_version["id"], "reused-owner")
    store.finish_run(old_run["id"], {"verdict": "old unit-test result"})
    current = store.get_job(job_id)
    assert current["state"] == "backtesting"
    assert current["owner"] == "reused-owner"
    assert current["payload"]["active_run_id"] == new_run["id"]
    store.finish_run(new_run["id"], {"verdict": "current unit-test result"})
    assert store.get_job(job_id)["state"] == "completed"


def test_frozen_qlib_source_is_executed_and_hash_checked(tmp_path, monkeypatch):
    import pandas as pd
    from terminal import engines
    frozen = tmp_path / "strategies/frozen/strategy.py"
    frozen.parent.mkdir(parents=True)
    frozen.write_text("# exact reviewed Qlib source\n")
    mutable = tmp_path / "integrations/qlib_predictions.py"
    mutable.parent.mkdir()
    mutable.write_text("# a different mutable helper\n")
    source_hash = hashlib.sha256(frozen.read_bytes()).hexdigest()
    spec = {"strategy_id": "qlib_lgbm", "qlib_script_path": str(frozen), "qlib_script_sha256": source_hash}
    dates = pd.to_datetime(["2018-01-02", "2018-01-03"])
    frame = pd.DataFrame({"price": [100., 101.], "total_return": [100., 101.], "volume": [100., 100.]}, index=dates)
    observed_scripts = []

    def process(args, cwd, log, timeout, env):
        # This is only a unit-test subprocess boundary fixture, not a Qlib result.
        observed_scripts.append(Path(args[1]).read_text())
        output = Path(args[-1])
        output.mkdir()
        pd.DataFrame({"date": dates, "weight": [1., 1.], "prediction": [.01, .01], "explanation": ["fixture", "fixture"],
                      "trained_through": ["2017-12-29", "2017-12-29"], "model_hash": ["unit", "unit"]}).to_csv(output / "predictions.csv", index=False)
        (output / "training.json").write_text(json.dumps({"classification": "unit fixture only"}))

    monkeypatch.setattr(engines, "_process", process)
    engines._signals(tmp_path, spec, frame, tmp_path / "first")
    assert observed_scripts == [frozen.read_text()]
    frozen.write_text("# changed after registration\n")
    with pytest.raises(ValueError, match="checksum|changed|hash"):
        engines._signals(tmp_path, spec, frame, tmp_path / "second")


def test_missing_runtime_is_never_reported_verified(tmp_path):
    from terminal.engines import capabilities
    provenance = tmp_path / "integrations/verification.json"
    provenance.parent.mkdir()
    provenance.write_text(json.dumps({"lean_executed": True, "qlib_executed": True,
                                     "lean_run": str(tmp_path / "missing"), "qlib_run": str(tmp_path / "missing")}))
    status = capabilities(tmp_path)
    assert status["lean"]["status"] == "unavailable"
    assert status["qlib"]["status"] == "unavailable"
