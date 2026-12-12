"""Immutable pre-capture specifications and bounded evidence storage."""
import argparse
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from terminal.prediction_lab import reward_study as study
from terminal.prediction_lab import cli


def valid_spec():
    return {"schema": "prediction-lab/reward-hedge-spec-v1", "capture": dict(study.CAPTURE_SPEC),
            "simulation": {"quote_fractions": ["0.25", "0.50", "0.75"]},
            "selection": {"path": "selection.json", "sha256": "a" * 64}, "evidence": []}


def sealed_run(tmp_path):
    folder = tmp_path / study.POOL / "runs" / "test"
    folder.mkdir(parents=True)
    study.write_json(folder / "spec.json", valid_spec())
    study.write_json(folder / "capture-manifest.json", {})
    for name in study.SOURCES:
        study.write_bytes(folder / "source" / name, b"# frozen source\n")
    compressed, index = study.report_bytes({"run_id": "test", "capture_id": "fixture", "status": "completed",
        "result": {}, "real_orders": 0, "actual_fills": 0, "paid_services": False})
    study.write_bytes(folder / "report.json.gz", compressed)
    study.write_bytes(folder / "report.json", index)
    study.seal(folder, "run", "test", "completed")
    return folder


def test_bounded_capture_and_pinned_selection_required():
    spec = valid_spec()
    study.validate_spec(spec)
    spec["capture"]["duration_seconds"] = 3600
    with pytest.raises(ValueError, match="frozen bounded"):
        study.validate_spec(spec)
    spec = valid_spec(); spec["selection"]["path"] = "../outside"
    with pytest.raises(ValueError, match="evidence path"):
        study.validate_spec(spec)


@pytest.mark.parametrize("name", ["spec.json", "capture-manifest.json", "source/reward_simulator.py", "report.json", "report.json.gz"])
def test_all_frozen_inputs_and_output_are_tamper_evident(tmp_path, name):
    folder = sealed_run(tmp_path)
    assert study.inspect(tmp_path, "test")["artifact_integrity"] == "verified"
    (folder / name).write_bytes(b"changed")
    with pytest.raises(ValueError, match="hash mismatch"):
        study.inspect(tmp_path, "test")


def test_unlisted_file_and_symlink_rejected(tmp_path):
    folder = sealed_run(tmp_path)
    (folder / "extra").write_text("unexpected")
    with pytest.raises(ValueError, match="roster changed"):
        study.inspect(tmp_path, "test")
    (folder / "extra").unlink()
    (folder / "extra").symlink_to(folder / "spec.json")
    with pytest.raises(ValueError, match="symlink"):
        study.inspect(tmp_path, "test")


def test_existing_evidence_never_overwritten(tmp_path):
    path = tmp_path / "evidence.json"
    study.write_json(path, {"first": True})
    with pytest.raises(FileExistsError):
        study.write_json(path, {"second": True})
    assert study.read_json(path)[0] == {"first": True}


def test_pool_full_and_disk_floor_stop_without_pruning(tmp_path, monkeypatch):
    base = tmp_path / study.POOL
    base.mkdir(parents=True)
    sentinel = base / "original"; sentinel.write_bytes(b"keep")
    monkeypatch.setattr(study, "POOL_CAP", 10)
    with pytest.raises(ValueError, match="reserve"):
        with study.writing(tmp_path, 8):
            pytest.fail("must not enter writer")
    assert sentinel.read_bytes() == b"keep"
    monkeypatch.setattr(study, "POOL_CAP", 128_000_000)
    monkeypatch.setattr(study.shutil, "disk_usage", lambda _: SimpleNamespace(free=5_000_000_001))
    with pytest.raises(ValueError, match="free-space"):
        with study.writing(tmp_path, 1000):
            pytest.fail("must not enter writer")


def test_concurrent_writer_rejected(tmp_path, monkeypatch):
    monkeypatch.setattr(study.shutil, "disk_usage", lambda _: SimpleNamespace(free=10_000_000_000))
    with study.writing(tmp_path, 1000):
        with pytest.raises(ValueError, match="Another reward writer"):
            with study.writing(tmp_path, 1000):
                pytest.fail("must not enter second writer")


def test_analysis_cannot_override_frozen_experiment(tmp_path):
    parser = argparse.ArgumentParser()
    cli.configure(parser.add_subparsers(dest="command"))
    args = parser.parse_args(["lab", "rewards", "analyze", "--id", "capture", "--spec", "new.json"])
    with pytest.raises(ValueError, match="frozen before capture"):
        cli.dispatch(tmp_path, args)


def test_manifest_path_escape_fails_closed(tmp_path):
    folder = sealed_run(tmp_path)
    manifest = json.loads((folder / "manifest.json").read_text())
    manifest["artifacts"]["../../outside"] = {"bytes": 1, "sha256": "a" * 64}
    (folder / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(ValueError):
        study.inspect(tmp_path, "test")


def test_compression_is_deterministic_and_decoded_content_is_verified(tmp_path):
    folder = sealed_run(tmp_path)
    first = study.load_report(folder)
    assert study.report_bytes(first) == study.report_bytes(first)
    index = json.loads((folder / 'report.json').read_bytes())
    index['uncompressed_sha256'] = '0' * 64
    (folder / 'report.json').write_bytes(study.encoded(index))
    with pytest.raises(ValueError, match='size/hash'):
        study.load_report(folder)


def test_decoded_report_bound_is_enforced_before_decompression(tmp_path, monkeypatch):
    folder = sealed_run(tmp_path)
    monkeypatch.setattr(study, 'MAX_REPORT_RAW', 10)
    with pytest.raises(ValueError, match='exceeds limit'):
        study.load_report(folder)
