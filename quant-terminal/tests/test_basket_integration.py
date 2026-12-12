"""Output integrity and isolated CLI-worker tests; fixtures are not market evidence."""
import hashlib
import json
from pathlib import Path

import pytest

from terminal import basket_results, basket_study


def fixture_run(root):
    folder = root / "output/basket-research/basket-fixture"
    folder.mkdir(parents=True)
    (folder / "report.json").write_text(json.dumps({"run_id": "basket-fixture", "status": "completed", "summaries": []}))
    (folder / "rows.jsonl").write_text('{"fixture":true}\n')
    for name in basket_results.COMPLETED_FILES - {"report.json", "rows.jsonl"}:
        (folder / name).write_text('{}')
    files = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in folder.iterdir()}
    (folder / "manifest.json").write_text(json.dumps({"run_id": "basket-fixture", "artifacts": files}))
    return folder


def test_basket_report_and_full_artifacts_are_verified(tmp_path):
    folder = fixture_run(tmp_path)
    assert basket_results.study(tmp_path, folder.name, True)["integrity"] == "verified"
    (folder / "rows.jsonl").write_text('tampered')
    assert basket_results.study(tmp_path, folder.name)["integrity"] == "summary_verified"
    with pytest.raises(ValueError, match="checksum"):
        basket_results.study(tmp_path, folder.name, True)


def test_tampered_summary_is_withheld_without_breaking_overview(tmp_path):
    folder = fixture_run(tmp_path)
    (folder / "report.json").write_text('{}')
    assert basket_results.overview(tmp_path)["studies"][0]["status"] == "unavailable"


@pytest.mark.parametrize("name", ["../state/terminal.sqlite3", "undeclared.json", "/etc/passwd"])
def test_only_declared_artifacts_are_downloadable(tmp_path, name):
    fixture_run(tmp_path)
    with pytest.raises(ValueError):
        basket_results.artifact(tmp_path, "basket-fixture", name)


def test_symlink_and_malformed_manifest_are_rejected(tmp_path):
    folder = fixture_run(tmp_path)
    original = (folder / "manifest.json").read_text()
    (folder / "manifest.json").write_text('[]')
    assert basket_results.overview(tmp_path)["studies"][0]["status"] == "unavailable"
    (folder / "manifest.json").write_text(original)
    (folder / "rows.jsonl").unlink()
    (folder / "rows.jsonl").symlink_to(folder / "report.json")
    with pytest.raises(ValueError):
        basket_results.study(tmp_path, folder.name)


def test_empty_basket_history_is_valid(tmp_path):
    assert basket_results.overview(tmp_path)["studies"] == []


def prepare_worker(root, code):
    folder = root / basket_study.DESIGN
    folder.mkdir(parents=True)
    (folder / "strategy.py").write_text(code)
    (folder / "spec.json").write_text('{}')
    (folder / "reviewed.json").write_text(json.dumps({"status": "reviewed", "sha256": {
        name: basket_study.digest(folder / name) for name in ["strategy.py", "spec.json"]}}))
    return folder


def test_candidate_change_fails_before_execution_and_retains_attempt(tmp_path):
    folder = prepare_worker(tmp_path, 'raise RuntimeError("must not execute")')
    (folder / "strategy.py").write_text('raise RuntimeError("changed")')
    result = basket_study.run_study(tmp_path, "unused")
    assert result["status"] == "failed"
    assert "Reviewed basket input changed" in result["error"]
    assert basket_results.study(tmp_path, result["run_id"], True)["status"] == "failed"


def test_offline_worker_retains_inputs_and_has_no_paper_eligibility(tmp_path, monkeypatch):
    from terminal import basket_data
    prepare_worker(tmp_path, 'def evaluate(universe, snapshots, spec):\n    return {"rows":[{"status":"rejected","reasons":["test fixture"]}], "checks":[{"name":"fixture","passed":True}], "summaries":[]}\n')
    monkeypatch.setattr(basket_data, "load_collection", lambda *a, **k: {"universe":{"dataset_id":"fixture","groups":[]},"snapshots":[{"fixture":True}],"manifest":{},"summary":{}})
    result = basket_study.run_study(tmp_path, "fixture")
    assert result["status"] == "completed", result
    report = basket_results.study(tmp_path, result["run_id"], True)
    assert report["paper_eligible"] is False and report["real_orders"] == 0
    assert report["row_count"] == 1 and report["blockers"] == ["test fixture"]


def test_worker_failure_is_retained_and_does_not_publish_summaries(tmp_path, monkeypatch):
    from terminal import basket_data
    prepare_worker(tmp_path, 'def evaluate(*args):\n    raise ValueError("fixture calculation failure")\n')
    monkeypatch.setattr(basket_data, "load_collection", lambda *a, **k: {"universe":{"groups":[]},"snapshots":[{}],"manifest":{},"summary":{}})
    result = basket_study.run_study(tmp_path, "fixture")
    assert result["status"] == "failed"
    report = basket_results.study(tmp_path, result["run_id"], True)
    assert report["summaries"] == []
    assert "fixture calculation failure" in (Path(result["path"]) / "worker.stderr.log").read_text()


def test_cycle_stops_at_storage_budget_without_fetching(tmp_path, monkeypatch):
    from terminal import basket_cycle, basket_data
    prepare_worker(tmp_path, 'def evaluate(*args): pass')
    monkeypatch.setattr(basket_cycle, "retained_bytes", lambda root: basket_cycle.DISK_LIMIT)
    monkeypatch.setattr(basket_data, "discover", lambda *a, **k: pytest.fail("must not fetch"))
    result = basket_cycle.run_cycle(tmp_path)
    assert result["status"] == "blocked"
    saved = json.loads((Path(result["path"]) / "report.json").read_text())
    assert saved["status"] == "blocked" and saved["finished_at"]


def test_cycle_lock_prevents_duplicate_capture(tmp_path):
    import fcntl
    from terminal import basket_cycle
    prepare_worker(tmp_path, 'def evaluate(*args): pass')
    base = tmp_path / "output/basket-cycles"
    base.mkdir(parents=True)
    with (base / "cycle.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert basket_cycle.run_cycle(tmp_path)["status"] == "busy"


def test_cycle_records_discovery_failure_without_collection(tmp_path, monkeypatch):
    from terminal import basket_cycle, basket_data
    prepare_worker(tmp_path, 'def evaluate(*args): pass')
    monkeypatch.setattr(basket_data, "discover", lambda *a, **k: {"status":"failed","path":"fixture"})
    monkeypatch.setattr(basket_data, "collect", lambda *a, **k: pytest.fail("must not collect"))
    result = basket_cycle.run_cycle(tmp_path)
    assert result["status"] == "failed" and result["discovery"]["status"] == "failed"


def test_empty_catalogue_cycle_is_blocked_and_keeps_evidence(tmp_path, monkeypatch):
    from terminal import basket_cycle, basket_data
    prepare_worker(tmp_path, 'def evaluate(*args): pass')
    monkeypatch.setattr(basket_data, "discover", lambda *a, **k: {"status":"empty","path":"retained-empty-universe"})
    monkeypatch.setattr(basket_data, "collect", lambda *a, **k: pytest.fail("must not collect"))
    result = basket_cycle.run_cycle(tmp_path)
    assert result["status"] == "blocked"
    assert result["discovery"]["path"] == "retained-empty-universe"


def test_cycle_uses_fixed_sampling_plan_and_preserves_partial_status(tmp_path, monkeypatch):
    from terminal import basket_cycle, basket_data
    prepare_worker(tmp_path, 'def evaluate(*args): pass')
    monkeypatch.setattr(basket_data, "discover", lambda root, **k: {"status":"completed","path":"universe"})
    def capture(root, universe, **kwargs):
        assert universe == "universe"
        assert kwargs == {"duration_seconds":60,"interval_seconds":1,"max_bytes":50_000_000}
        return {"status":"partial","path":"collection"}
    monkeypatch.setattr(basket_data, "collect", capture)
    monkeypatch.setattr(basket_study, "run_study", lambda *a: {"status":"completed","run_id":"fixture"})
    result = basket_cycle.run_cycle(tmp_path)
    assert result["status"] == "partial" and result["study"]["run_id"] == "fixture"
