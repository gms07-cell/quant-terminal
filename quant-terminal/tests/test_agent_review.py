"""Independent cross-boundary evidence tests; temporary artifacts only."""
import hashlib
import json
from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from terminal.replay import verify_run_artifacts
from terminal.store import digest


@pytest.mark.parametrize("artifact", ["benchmark-cost-5/timeline.jsonl", "cost-5/trades.jsonl"])
@pytest.mark.parametrize("fault", ["changed", "missing"])
def test_completed_comparison_requires_intact_sensitivity_evidence(tmp_path, artifact, fault):
    source = "# Independent checksum fixture, not a trading strategy\n"
    spec = {"strategy_id": "review_fixture", "sensitivity_cost_bps": [5.0]}
    frozen = tmp_path / "strategies/review/strategy.py"
    frozen.parent.mkdir(parents=True)
    frozen.write_text(source)
    folder = tmp_path / "output/review"
    files = {
        "timeline.json": "[]", "trades.json": "[]", "primary/input.csv": "date,signal\n",
        "config.json": json.dumps(spec), "candidate/data.csv": "date,price\n", "candidate/strategy.py": source,
        "result.json": json.dumps({"sensitivities": [{"kind": "cost_bps", "value": 5.0,
            "artifact": "cost-5", "benchmark": {"artifact": "benchmark-cost-5"}}]}),
        "benchmark-cost-5/timeline.jsonl": '{"date":"2018-01-02","equity":100000}\n',
        "cost-5/trades.jsonl": '{"date":"2018-01-02","quantity":1,"price":100}\n',
    }
    for name, content in files.items():
        path = folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    manifest = {name: hashlib.sha256((folder / name).read_bytes()).hexdigest() for name in files}
    (folder / "manifest.json").write_text(json.dumps({"files": manifest}))
    record = {"status": "completed", "version": {"path": "strategies/review", "spec_hash": digest(spec),
        "code_hash": hashlib.sha256(source.encode()).hexdigest(), "payload": {"spec": spec}}}
    assert verify_run_artifacts(record, folder, tmp_path)["status"] == "verified"

    if fault == "changed":
        (folder / artifact).write_text("Changed retained evidence")
    else:
        (folder / artifact).unlink()
    result = verify_run_artifacts(record, folder, tmp_path)

    assert result["status"] == "failed"
    assert artifact in result["message"]
