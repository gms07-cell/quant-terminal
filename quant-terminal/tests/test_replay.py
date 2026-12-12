from pathlib import Path
import sys
import numpy as np
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from terminal.replay import feature_frame
from terminal.service import Application


def test_reconstructed_features_are_causal():
    # Synthetic values only test formulas; they are not investment evidence.
    frame = pd.DataFrame({"total_return": np.linspace(80, 120, 150), "price": np.linspace(10, 12, 150),
                          "volume": np.arange(150) + 100}, index=pd.date_range("2010-01-01", periods=150))
    altered = frame.copy()
    altered.iloc[100:] *= 3
    for sid in ("sma_trend", "qlib_lgbm", "buy_hold"):
        first = feature_frame(frame, {"strategy_id": sid})
        second = feature_frame(altered, {"strategy_id": sid})
        pd.testing.assert_frame_equal(first.iloc[:100], second.iloc[:100])


def test_real_replay_features_match_available_frozen_inputs():
    # Read-only verification of a genuine previously completed Qlib/LEAN run.
    if not (ROOT / "output/run_9cfda7dfb92c").exists():
        pytest.skip("Requires the original local Qlib/LEAN replay")
    app = Application(ROOT)
    run = app.run_detail("run_9cfda7dfb92c")
    assert "feature_error" not in run
    row = run["timeline"][0]
    assert row["execution_signal_date"] == "2017-12-29"
    assert set(row["features"]) == {"momentum_5", "momentum_20", "momentum_60", "volatility_20", "volume_ratio"}
    assert pd.Timestamp(row["feature_source"]["available_at"]) <= pd.Timestamp(row["observed_at"])
    frame = pd.read_csv(ROOT / run["payload"]["output"] / "candidate/data.csv", index_col=0, parse_dates=True)
    expected = frame.total_return.pct_change(20).loc["2017-12-29"]
    assert abs(row["features"]["momentum_20"] - expected) < 1e-12


def test_corrupted_completed_replay_fails_integrity_without_requiring_current_runtime(tmp_path):
    import hashlib
    import json
    from terminal.replay import verify_run_artifacts
    from terminal.store import digest
    spec = {"strategy_id": "sma_trend"}
    source = "# reviewed software fixture"
    source_hash = hashlib.sha256(source.encode()).hexdigest()
    frozen = tmp_path / "strategies/v_fixture/strategy.py"
    frozen.parent.mkdir(parents=True)
    frozen.write_text(source)
    folder = tmp_path / "output/run_fixture"
    folder.mkdir(parents=True)
    files = {"timeline.json": "[]", "trades.json": "[]", "primary/input.csv": "date,signal\n", "config.json": "{}",
             "candidate/data.csv": "date,price\n", "candidate/strategy.py": source, "result.json": "{}"}
    for name, content in files.items():
        path = folder / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content)
    manifest = {name: hashlib.sha256((folder / name).read_bytes()).hexdigest() for name in files}
    (folder / "manifest.json").write_text(json.dumps({"files": manifest}))
    record = {"status": "completed", "version": {"path": "strategies/v_fixture", "spec_hash": digest(spec),
              "code_hash": source_hash, "payload": {"spec": spec, "execution_fingerprint": {"obsolete": "old runtime"}}}}
    assert verify_run_artifacts(record, folder, tmp_path)["status"] == "verified"
    (folder / "timeline.json").write_text('[{"equity":1000000000}]')
    failure = verify_run_artifacts(record, folder, tmp_path)
    assert failure["status"] == "failed" and "timeline.json" in failure["message"]
    (folder / "timeline.json").write_text(files["timeline.json"])
    frozen.write_text("# changed source")
    assert verify_run_artifacts(record, folder, tmp_path)["status"] == "failed"
    assert verify_run_artifacts({"status": "running"}, folder, tmp_path)["status"] == "unavailable"
