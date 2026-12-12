import hashlib
import json

import pytest

from terminal.prediction_results import artifact, overview, study


def fixture_run(root):
    folder = root / "output/prediction-research/pred_test"
    folder.mkdir(parents=True)
    report = {"run_id": "pred_test", "status": "completed", "summaries": []}
    (folder / "report.json").write_text(json.dumps(report))
    (folder / "strategy.py").write_text("# software fixture, no market evidence\n")
    manifest = {"artifacts": {name: hashlib.sha256((folder / name).read_bytes()).hexdigest()
                              for name in ("report.json", "strategy.py")}}
    (folder / "manifest.json").write_text(json.dumps(manifest))
    return folder


def test_summary_and_full_artifact_verification_are_distinct(tmp_path):
    folder = fixture_run(tmp_path)
    assert overview(tmp_path)["studies"][0]["integrity"] == "summary_verified"
    assert study(tmp_path, "pred_test", True)["integrity"] == "verified"
    (folder / "strategy.py").write_text("changed")
    assert overview(tmp_path)["studies"][0]["integrity"] == "summary_verified"
    with pytest.raises(ValueError, match="checksum mismatch"):
        study(tmp_path, "pred_test", True)
    with pytest.raises(ValueError, match="checksum mismatch"):
        artifact(tmp_path, "pred_test", "strategy.py")


def test_modified_report_is_withheld_and_other_app_state_can_load(tmp_path):
    folder = fixture_run(tmp_path)
    (folder / "report.json").write_text('{"run_id":"pred_test","profit":999999}')
    row = overview(tmp_path)["studies"][0]
    assert row["integrity"] == "failed" and "summaries" not in row
    assert row["paper_eligible"] is False


def test_only_contained_manifested_files_can_be_downloaded(tmp_path):
    folder = fixture_run(tmp_path)
    (folder / "secret.txt").write_text("not declared")
    with pytest.raises(ValueError, match="Unknown"):
        artifact(tmp_path, "pred_test", "secret.txt")
    with pytest.raises(ValueError):
        artifact(tmp_path, "../../state", "terminal.sqlite3")
    outside = tmp_path / "outside.txt"
    outside.write_text("outside")
    manifest = json.loads((folder / "manifest.json").read_text())
    manifest["artifacts"]["escape.txt"] = hashlib.sha256(outside.read_bytes()).hexdigest()
    (folder / "escape.txt").symlink_to(outside)
    (folder / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="outside"):
        study(tmp_path, "pred_test")


def test_no_prediction_artifacts_is_a_valid_empty_state(tmp_path):
    assert overview(tmp_path)["studies"] == []


def test_malformed_manifest_cannot_break_the_dashboard(tmp_path):
    folder = fixture_run(tmp_path)
    (folder / "manifest.json").write_text("[]")
    assert overview(tmp_path)["studies"][0]["status"] == "unavailable"
