from copy import deepcopy
import hashlib
import json
from pathlib import Path
import shutil

import pytest

from terminal.prediction_study import (FROZEN_SPEC_SHA256, FROZEN_SOURCE_SHA256, correctness_checks, run_study,
                                       source_module, summarize)


ROOT = Path(__file__).resolve().parents[1]
CANDIDATE = ROOT / "research/prediction-2026-11-23/strategy.py"
SPEC_PATH = ROOT / "research/prediction-2026-11-23/study-spec.json"


@pytest.fixture
def spec():
    return json.loads(SPEC_PATH.read_text())


@pytest.fixture
def candidate():
    return source_module(CANDIDATE)


def market(prices=None, *, count=100):
    start = 1767312000  # 2 Jan 2026, UTC
    prices = prices or [min(.5 + i*.01, .94) for i in range(count)]
    return {"market_id": "a", "event_id": "event-a", "question": "Fixture only",
            "outcomes": [{"name": name, "asset_id": asset,
                          "history": [{"timestamp": start+i*10800, "resolution_seconds": 10800,
                                       "price": p if name == "Yes" else 1-p}
                                      for i, p in enumerate(prices)]}
                         for name, asset in (("Yes", "100"), ("No", "101"))]}


def test_frozen_design_precedes_candidate(spec):
    assert hashlib.sha256(SPEC_PATH.read_bytes()).hexdigest() == FROZEN_SPEC_SHA256
    assert hashlib.sha256(CANDIDATE.read_bytes()).hexdigest() == FROZEN_SOURCE_SHA256
    assert [x["id"] for x in spec["rules"]] == ["favorite_24h", "momentum_24h", "reversal_24h"]


def test_accounting_gates_are_analytic(candidate, spec):
    checks = correctness_checks(candidate, spec)
    assert all(row["passed"] for row in checks), checks


def test_delayed_entry_and_exit_are_strict_and_fully_funded(candidate, spec):
    prepared = candidate.prepare_market(market(prices=[.5]*30))
    decision = prepared["yes"]["times"][0]
    result = candidate.leg(prepared["yes"], decision, decision+500000, 1, .05, spec["timing"])
    assert result["entry"]["available_at"] == decision+10800
    assert result["exit"]["available_at"] == result["entry"]["available_at"]+97200
    assert result["shares"] == pytest.approx(1/.6)
    assert result["cash_after_entry"] == pytest.approx(.05/.6)
    assert result["return_lower"] == pytest.approx(-.1/.6)
    assert result["cash_after_exit"] >= 0


def test_special_terminal_points_cannot_supply_signals_or_fills(candidate, spec):
    data = market(prices=[.5]*4)
    special = {"timestamp": data["outcomes"][0]["history"][-1]["timestamp"]+10800,
               "price": 1.0, "resolution_seconds": 0}
    data["outcomes"][0]["history"].append(special)
    prepared = candidate.prepare_market(data)
    assert len(prepared["yes"]["points"]) == 4
    assert all(x["price"] == .5 for x in prepared["yes"]["points"])


@pytest.mark.parametrize("mutation", ["duplicate_assets", "bad_labels", "pre2026", "nan", "duplicate_time"])
def test_rejects_ambiguous_or_corrupt_market_data(candidate, mutation):
    data = market()
    if mutation == "duplicate_assets":
        data["outcomes"][1]["asset_id"] = data["outcomes"][0]["asset_id"]
    elif mutation == "bad_labels":
        data["outcomes"][1]["name"] = "Yes"
    elif mutation == "pre2026":
        data["outcomes"][0]["history"][0]["timestamp"] = 1700000000
    elif mutation == "nan":
        data["outcomes"][0]["history"][0]["price"] = float("nan")
    else:
        data["outcomes"][0]["history"].append({**data["outcomes"][0]["history"][0], "price": .8})
    with pytest.raises(ValueError):
        candidate.prepare_market(data)


def test_future_price_perturbation_cannot_change_prior_decisions(candidate, spec):
    original = market()
    decisions = [x[0] for x in candidate.decisions(original, spec)]
    cutoff = next(x["decision_at"] for x in decisions if x["strategy"] == "momentum_24h")
    modified = deepcopy(original)
    for outcome in modified["outcomes"]:
        for point in outcome["history"]:
            if point["timestamp"]+point["resolution_seconds"] > cutoff:
                point["price"] = .01 if outcome["name"] == "Yes" else .99
    altered = [x[0] for x in candidate.decisions(modified, spec)]
    assert [x for x in decisions if x["decision_at"] <= cutoff] == [x for x in altered if x["decision_at"] <= cutoff]


def test_missing_future_quote_does_not_change_signal_selection(candidate, spec):
    original = market()
    first = next(x for x in candidate.evaluate_market(original, spec) if x["strategy"] == "momentum_24h" and x["cost_per_share"] == .01)
    truncated = deepcopy(original)
    for outcome in truncated["outcomes"]:
        outcome["history"] = [p for p in outcome["history"] if p["timestamp"]+p["resolution_seconds"] <= first["strategy_leg"]["entry"]["available_at"]]
    after = next(x for x in candidate.evaluate_market(truncated, spec) if x["strategy"] == "momentum_24h" and x["cost_per_share"] == .01)
    assert first["decision_at"] == after["decision_at"]
    assert first["signal_quotes"] == after["signal_quotes"]
    assert after["status"] == "censored"
    assert after["return_lower"] == -1


def test_split_boundary_does_not_borrow_exit(candidate, spec):
    series = candidate.prepare_market(market(prices=[.5]*30))["yes"]
    decision = series["times"][0]
    result = candidate.leg(series, decision, decision+86400, 1, .01, spec["timing"])
    assert result["status"] == "censored"
    assert result["exit"] is None


def test_stale_asof_quote_is_not_used(candidate):
    series = candidate.prepare_market(market(prices=[.5]))["yes"]
    t = series["times"][0]
    assert candidate.asof(series, t-1, 43200) is None
    assert candidate.asof(series, t+43201, 43200) is None


def test_ambiguous_dual_favorites_do_not_create_a_signal(candidate, spec):
    rule = spec["rules"][0]
    assert candidate.select_side(rule, {"price": .95}, {"price": .99}, None) is None
    assert candidate.select_side(rule, {"price": .95}, {"price": .05}, None) == "yes"


@pytest.mark.parametrize("current,past,expected", [
    (.45, .40, "yes"), (.50, .45, "yes"), (.55, .50, "yes"),
    (.40, .45, "no"), (.45, .50, "no"), (.50, .55, "no"),
    (.449999999999, .40, None), (.40, .449999999999, None),
])
def test_exact_decimal_momentum_boundaries_and_just_below(candidate, spec, current, past, expected):
    quotes = ({"price": current}, {"price": .5}, {"price": past})
    assert candidate.select_side(spec["rules"][1], *quotes) == expected
    reversed_side = {"yes": "no", "no": "yes", None: None}[expected]
    assert candidate.select_side(spec["rules"][2], *quotes) == reversed_side


def test_headline_retains_censored_and_unfilled_capital(candidate, spec):
    rows = list(candidate.evaluate_market(market(), spec))
    selected = next(x for x in rows if x["strategy"] == "momentum_24h" and x["cost_per_share"] == .01)
    censored = deepcopy(selected)
    censored.update(status="censored", return_lower=-1, return_upper=1, market_id="b", event_id="event-b")
    summary = summarize([selected, censored], "momentum_24h", "all", .01, spec)
    assert summary["signals"] == 2 and summary["censored"] == 1
    assert summary["mean_return_lower"] == pytest.approx((selected["return_lower"]-1)/2)
    assert summary["mean_return_upper"] == pytest.approx((selected["return_upper"]+1)/2)
    assert summary["event_cluster_interval"] is None


def test_benchmark_uses_independent_prices(candidate, spec):
    data = market(prices=[.92]*30)
    for p in data["outcomes"][1]["history"]:
        p["price"] = .2  # Deliberately not a synthetic 1-YES quote.
    row = next(x for x in candidate.evaluate_market(data, spec) if x["strategy"] == "favorite_24h" and x["cost_per_share"] == .01)
    assert row["benchmark_legs"][1]["entry"]["price"] == .2
    assert row["benchmark_legs"][1]["shares"] == pytest.approx(.5/.22)


def frozen_root(tmp_path):
    source = tmp_path / "research/prediction-2026-11-23"
    source.mkdir(parents=True)
    shutil.copy(CANDIDATE, source / "strategy.py")
    shutil.copy(SPEC_PATH, source / "study-spec.json")
    folder = tmp_path / "cache/prediction-research/polymarket-20261123T180000-12345678"
    folder.mkdir(parents=True)
    for name in ("acquisition-spec.json", "selection.json", "catalogue.json", "requests.json", "failures.json"):
        (folder / name).write_text("{}")
    (folder / "importer-source.py").write_text("# Software fixture only\n")
    spec_hash = hashlib.sha256((folder / "acquisition-spec.json").read_bytes()).hexdigest()
    data = {"dataset_id": folder.name, "spec_sha256": spec_hash, "summary": {"markets": 1}, "limitations": [], "markets": [market()]}
    raw = json.dumps(data).encode()
    (folder / "dataset.json").write_bytes(raw)
    digest = hashlib.sha256(raw).hexdigest()
    files = [{"path": p.name, "sha256": hashlib.sha256(p.read_bytes()).hexdigest(), "bytes": p.stat().st_size}
             for p in sorted(folder.iterdir())]
    (folder / "manifest.json").write_text(json.dumps({"dataset_id": folder.name, "dataset_sha256": digest,
                                                      "spec_sha256": spec_hash, "files": files}))
    return folder, source / "study-spec.json"


def test_frozen_run_retains_evidence_and_manifest(tmp_path):
    folder, spec_path = frozen_root(tmp_path)
    result = run_study(tmp_path, folder / "dataset.json", spec_path)
    assert result["status"] == "completed", result
    output = Path(result["path"])
    manifest = json.loads((output / "manifest.json").read_text())
    for name, digest in manifest["artifacts"].items():
        assert hashlib.sha256((output / name).read_bytes()).hexdigest() == digest
    assert "trades.jsonl" in manifest["artifacts"]
    assert len(result["summaries"]) == 48


def test_tampered_dataset_fails_and_failure_is_retained(tmp_path):
    folder, spec_path = frozen_root(tmp_path)
    (folder / "dataset.json").write_text("{}")
    result = run_study(tmp_path, folder, spec_path)
    assert result["status"] == "failed"
    assert "hash mismatch" in result["error"]
    assert (Path(result["path"]) / "manifest.json").is_file()


def test_modified_economic_spec_is_not_silently_run(tmp_path):
    folder, spec_path = frozen_root(tmp_path)
    spec = json.loads(spec_path.read_text())
    spec["rules"][1]["threshold"] = .01
    spec_path.write_text(json.dumps(spec))
    result = run_study(tmp_path, folder, spec_path)
    assert result["status"] == "failed"
    assert "frozen design" in result["error"]


def test_modified_candidate_is_rejected_before_execution(tmp_path):
    folder, spec_path = frozen_root(tmp_path)
    candidate = tmp_path / "research/prediction-2026-11-23/strategy.py"
    candidate.write_text(candidate.read_text()+"\nraise RuntimeError('tampered candidate executed')\n")
    result = run_study(tmp_path, folder, spec_path)
    assert result["status"] == "failed"
    assert "reviewed frozen code" in result["error"]
    assert "tampered candidate executed" not in result["error"]
    assert (Path(result["path"]) / "manifest.json").is_file()


def test_elapsed_budget_is_retained_as_failed_attempt(tmp_path, monkeypatch):
    from terminal import prediction_study
    folder, spec_path = frozen_root(tmp_path)
    calls = iter([0, 901])
    monkeypatch.setattr(prediction_study.time, "monotonic", lambda: next(calls))
    result = run_study(tmp_path, folder, spec_path)
    assert result["status"] == "failed"
    assert "15-minute execution budget" in result["error"]
    report = json.loads(Path(result["report_path"]).read_text())
    assert report["error_type"] == "TimeoutError"
