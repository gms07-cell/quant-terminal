"""Configuration is a new frozen study, never an edit to observed evidence."""
from copy import deepcopy
from pathlib import Path
import shutil
import sys
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from terminal.store import Store
from terminal.engines import example_specs
from terminal.experiments import ExperimentConfigurator, ExperimentBusy


@pytest.fixture
def configured(tmp_path, synthetic_etf_root):
    relative = Path("strategies/sma_trend/v1/strategy.py")
    (tmp_path / relative.parent).mkdir(parents=True)
    shutil.copy(ROOT / relative, tmp_path / relative)
    store = Store(tmp_path)
    job = store.submit({"title": "Verified parent fixture", "description": "Isolated software fixture"})
    store.claim("researcher", "research", job["id"])
    spec = example_specs(synthetic_etf_root)[1]
    store.update_job(job["id"], "ready_to_build", {"spec": spec}, "research")
    store.claim("builder", "build", job["id"])
    version = store.add_version(job["id"], "build", tmp_path / relative)
    store.update_job(job["id"], "validating", {}, "build")
    run = store.launch_run(version["id"], "build")
    store.finish_run(run["id"], {"software_checks": [{"passed": True}], "verdict": "Software fixture only"})
    return store, version, ExperimentConfigurator(store)


def test_new_configuration_retains_parent_and_deduplicates(configured):
    store, parent, config = configured
    original = deepcopy(store.version(parent["id"]))
    payload = {"version_id": parent["id"], "name": "Cost scenario", "parameters": {"lookback": 40},
               "cost_bps": 5, "initial_capital": 25000, "start": "2020-01-02", "end": "2020-06-30"}
    result = config.prepare(payload)
    assert result["run"]["status"] == "queued"
    new = store.version(result["version"]["id"])
    assert new["id"] != parent["id"] and new["code_hash"] == parent["code_hash"]
    spec = new["payload"]["spec"]
    assert spec["configuration_parent"] == parent["id"]
    assert spec["parameters"]["lookback"] == 40 and spec["cost_bps"] == 5
    assert "40-session" in spec["signal"] and "5 bps" in spec["costs"]
    assert "not untouched" in spec["evaluation"]["classification"]
    assert store.version(parent["id"]) == original
    store.finish_run(result["run"]["id"], {"software_checks": [{"passed": True}]})
    duplicate = config.prepare(payload)
    assert duplicate["duplicate"] and duplicate["run"]["id"] == result["run"]["id"]


@pytest.mark.parametrize("changes", [{"cost_bps": float("nan")}, {"initial_capital": True}, {"initial_capital": 99},
    {"cost_bps": 1001}, {"start": "2024-01-01"}, {"end": "2025-01-01"}, {"start": "invalid"},
    {"parameters": {"lookback": 1}}, {"parameters": {"lookback": 2.5}}, {"parameters": {"lookback": True}},
    {"parameters": {"magic": 1}}, {"candidate_path": "/tmp/unreviewed.py"}])
def test_strict_configuration_rejections(configured, changes):
    store, parent, config = configured
    with pytest.raises(ValueError):
        config.prepare({"version_id": parent["id"], **changes})
    assert len(store.jobs()) == 1


def test_configuration_respects_active_builder(configured):
    store, parent, config = configured
    job = store.submit({"title": "Other work", "description": "Separate proposal"})
    store.claim("researcher", "other", job["id"])
    store.update_job(job["id"], "ready_to_build", {"spec": parent["payload"]["spec"]}, "other")
    store.claim("builder", "other", job["id"])
    with pytest.raises(ExperimentBusy):
        config.prepare({"version_id": parent["id"]})
    assert len(store.jobs()) == 2


def test_configuration_recovers_pre_registration_failure(configured, monkeypatch):
    store, parent, config = configured
    payload = {"version_id": parent["id"], "name": "Registration repair", "cost_bps": 6}
    original = store.add_version
    def fail(*args, **kwargs):
        raise OSError("Injected disk failure in isolated test state")
    monkeypatch.setattr(store, "add_version", fail)
    with pytest.raises(OSError): config.prepare(payload)
    failed = next(j for j in store.jobs() if j["state"] == "failed")
    monkeypatch.setattr(store, "add_version", original)
    result = config.prepare(payload)
    assert result["job"]["id"] == failed["id"]
    assert result["run"]["status"] == "queued"
    assert any(a["status"] == "failed" and "disk failure" in a["error"] for a in result["job"]["attempt_history"])
    assert sum(a["role"] == "builder" for a in result["job"]["attempt_history"]) == 2


def test_same_configuration_failed_run_repairs_are_bounded(configured):
    store, parent, config = configured
    payload = {"version_id": parent["id"], "name": "Bounded repairs", "cost_bps": 7}
    run_ids = []
    for _ in range(3):
        result = config.prepare(payload)
        run_ids.append(result["run"]["id"])
        store.finish_run(result["run"]["id"], {}, error="Injected native failure")
    assert len(set(run_ids)) == 3
    with pytest.raises(ValueError, match="exhausted"): config.prepare(payload)
