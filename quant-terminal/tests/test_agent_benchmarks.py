"""Native matched-cost comparisons; temporary outputs are software evidence."""
import json
from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from terminal import engines

pytestmark = pytest.mark.usefixtures("spy_history", "lean_runtime")


def inverse_variance_spec():
    spec = engines.example_specs(ROOT)[0]
    spec.update(strategy_id="spy_capped_inverse_variance", name="SPY capped inverse-variance exposure",
                parameters={"lookback": 21, "reference_annual_vol": 0.1, "variance_floor": 1e-12},
                signal="Inverse trailing 21-session variance, capped at full exposure", paper_supported=False)
    spec["evaluation"].update(start="2018-01-02", end="2018-03-29")
    spec["candidate_path"] = str(ROOT / "strategies/candidates/idea_b509e96d8d71/v1/strategy.py")
    spec["candidate_sha256"] = engines._hash(spec["candidate_path"])
    return spec


def retained_ledger(folder):
    rows = [json.loads(line) for line in (folder / "timeline.jsonl").read_text().splitlines()]
    trades = [json.loads(line) for line in (folder / "trades.jsonl").read_text().splitlines()]
    return rows, trades


def test_native_cost_cases_retain_matching_benchmarks_and_comparisons(tmp_path):
    spec = inverse_variance_spec()
    # Distinct finite costs must not collide under display-oriented :g formatting.
    spec["sensitivity_cost_bps"] = [5., 10., 5.0000001]
    output = tmp_path / "native"
    result = engines.run_experiment(ROOT, spec, output)
    frame, _ = engines.load_data(ROOT, "SPY")
    cases = [{"value": spec["cost_bps"], "artifact": "primary", **result}] + result["sensitivities"]
    paths = []
    for case in cases:
        benchmark = case["benchmark"]
        assert benchmark["cost_bps"] == case["value"]
        folder = output / benchmark["artifact"]
        paths.append(folder)
        configuration = json.loads((folder / "spec.json").read_text())
        assert configuration["strategy_id"] == "buy_hold"
        assert configuration["parameters"] == {}
        assert "candidate_path" not in configuration
        assert configuration["cost_bps"] == case["value"]
        assert configuration["evaluation"] == spec["evaluation"]
        assert configuration["initial_capital"] == spec["initial_capital"]
        strategy_rows, _ = retained_ledger(output / case["artifact"])
        benchmark_rows, benchmark_trades = retained_ledger(folder)
        assert [r["date"] for r in strategy_rows] == [r["date"] for r in benchmark_rows]
        assert all(c["passed"] for c in engines.verify_ledger(
            benchmark_rows, benchmark_trades, frame, spec["initial_capital"], case["value"]))
        assert benchmark["metrics"] == engines.metrics(benchmark_rows, benchmark_trades, spec["initial_capital"])
        assert all(c["passed"] for c in benchmark["software_checks"])
        assert case["comparison"]["sharpe_difference"] == pytest.approx(
            case["metrics"]["sharpe"] - benchmark["metrics"]["sharpe"])
        assert case["comparison"]["net_return_difference"] == pytest.approx(
            case["metrics"]["net_return"] - benchmark["metrics"]["net_return"])
        for trade in benchmark_trades:
            assert trade["cost"] == pytest.approx(trade["notional"] * case["value"] / 10000)
    assert len(set(paths)) == 4
    manifest = json.loads((output / "manifest.json").read_text())["files"]
    for folder in paths:
        for name in ["spec.json", "input.csv", "timeline.jsonl", "trades.jsonl", "engine-complete.json", "lean.log"]:
            artifact = folder / name
            assert manifest[str(artifact.relative_to(output))] == engines._hash(artifact)
    signals = __import__("pandas").read_csv(output / "candidate/signals.csv")
    assert ((signals.weight > 0) & (signals.weight < 1)).any()


def test_missing_cost_benchmark_prevents_completed_result(tmp_path, monkeypatch):
    spec = inverse_variance_spec()
    spec["sensitivity_cost_bps"] = [5.]
    original = engines._run_native

    def unavailable_benchmark(root, configured, frame, signals, output):
        if output.name == "benchmark-cost-5":
            raise RuntimeError("Fixture: matching benchmark could not execute")
        return original(root, configured, frame, signals, output)

    monkeypatch.setattr(engines, "_run_native", unavailable_benchmark)
    output = tmp_path / "incomplete"
    with pytest.raises(RuntimeError, match="matching benchmark"):
        engines.run_experiment(ROOT, spec, output)
    assert (output / "failure.json").exists()
    assert (output / "cost-5/engine-complete.json").exists()
    assert not (output / "result.json").exists()
    assert not (output / "manifest.json").exists()


def test_lookback_comparison_uses_matching_base_cost_benchmark(tmp_path):
    spec = engines.example_specs(ROOT)[1]
    spec.update(cost_bps=7.5, sensitivity_cost_bps=[], sensitivity_lookbacks=[20])
    spec["evaluation"].update(start="2018-01-02", end="2018-01-12")
    result = engines.run_experiment(ROOT, spec, tmp_path / "lookback")
    scenario = result["sensitivities"][0]
    assert scenario["kind"] == "lookback"
    assert scenario["value"] == 20
    assert scenario["benchmark"]["cost_bps"] == 7.5
    assert scenario["benchmark"]["artifact"] == "benchmark"
    assert scenario["benchmark"]["metrics"] == result["benchmark"]["metrics"]
    assert all(c["passed"] for c in scenario["software_checks"])
    assert scenario["comparison"]["net_return_difference"] == pytest.approx(
        scenario["metrics"]["net_return"] - result["benchmark"]["metrics"]["net_return"])
