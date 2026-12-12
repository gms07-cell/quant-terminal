"""Independent invariants for the frozen prediction-market study.

Synthetic observations test software properties only; they are not evidence
about actual market returns.
"""
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import importlib.util
import json
from pathlib import Path

import pytest

from terminal.prediction_data import ingest, load_dataset
from terminal.prediction_results import overview
from terminal.prediction_study import summarize


ROOT = Path(__file__).resolve().parents[1]
DESIGN = json.loads((ROOT / "research/prediction-2026-11-23/study-spec.json").read_text())
MODULE = importlib.util.spec_from_file_location("independent_prediction_candidate", ROOT / "research/prediction-2026-11-23/strategy.py")
CANDIDATE = importlib.util.module_from_spec(MODULE)
MODULE.loader.exec_module(CANDIDATE)
BASE = 1767225600
DAY = 86400
WIDTH = 10800


def specimen():
    def history(yes):
        return [{"timestamp": BASE + i * WIDTH,
                 "price": (0.80 if i < 8 else 0.92) if yes else (0.20 if i < 8 else 0.08),
                 "resolution_seconds": WIDTH} for i in range(70)]
    return {"market_id": "synthetic-review", "event_id": "synthetic-event", "outcomes": [
        {"asset_id": "100", "name": "Yes", "history": history(True)},
        {"asset_id": "101", "name": "No", "history": history(False)},
    ]}


def mini_design():
    design = deepcopy(DESIGN)
    design["splits"] = [{"name": "synthetic", "start": "2026-01-01T00:00:00Z", "end": "2026-01-10T00:00:00Z"}]
    return design


def decision_records(market, design):
    return [decision for decision, _ in CANDIDATE.decisions(market, design)]


def test_complete_signal_decisions_are_invariant_to_future_price_and_availability():
    market, design = specimen(), mini_design()
    decisions = decision_records(market, design)
    assert {x["strategy"] for x in decisions} == {"favorite_24h", "momentum_24h", "reversal_24h"}
    latest = max(x["decision_at"] for x in decisions)
    changed = deepcopy(market)
    truncated = deepcopy(market)
    for outcome in changed["outcomes"]:
        for point in outcome["history"]:
            if point["timestamp"] + WIDTH > latest:
                point["price"] = 1.0 - point["price"]
    for outcome in truncated["outcomes"]:
        outcome["history"] = [point for point in outcome["history"] if point["timestamp"] + WIDTH <= latest]
    assert decision_records(changed, design) == decisions
    assert decision_records(truncated, design) == decisions


def test_actual_bucket_availability_and_special_points_cannot_leak_into_signal():
    market = specimen()
    market["outcomes"][0]["history"] = [
        {"timestamp": BASE, "price": 0.4, "resolution_seconds": WIDTH},
        {"timestamp": BASE + 1, "price": 1.0, "resolution_seconds": 0},
    ]
    series = CANDIDATE.prepare_market(market)["yes"]
    assert CANDIDATE.asof(series, BASE + WIDTH - 1, DAY) is None
    assert CANDIDATE.asof(series, BASE + WIDTH, DAY)["price"] == 0.4
    assert len(series["points"]) == 1


@pytest.mark.parametrize("present,past,momentum", [
    (.45, .40, "yes"), (.50, .45, "yes"), (.55, .50, "yes"),
    (.40, .45, "no"), (.45, .50, "no"), (.50, .55, "no"),
    (.449999, .40, None), (.400001, .45, None),
])
def test_decimal_five_cent_threshold_is_inclusive_and_symmetric(present, past, momentum):
    for rule, expected in [("momentum_24h", momentum),
                           ("reversal_24h", None if momentum is None else {"yes": "no", "no": "yes"}[momentum])]:
        selected = CANDIDATE.select_side({"id": rule, "threshold": .05},
                                         {"price": present}, {"price": 1 - present}, {"price": past})
        assert selected == expected


def test_first_signal_is_retained_even_if_future_entry_is_missing():
    market, design = specimen(), mini_design()
    decisions = decision_records(market, design)
    cutoff = max(x["decision_at"] for x in decisions)
    for outcome in market["outcomes"]:
        outcome["history"] = [point for point in outcome["history"] if point["timestamp"] + WIDTH <= cutoff]
    rows = list(CANDIDATE.evaluate_market(market, design))
    assert len(rows) == 3 * len(DESIGN["accounting"]["cost_per_share_per_side"])
    assert {x["status"] for x in rows} == {"unfilled"}
    assert all(x["return_lower"] == x["return_upper"] == 0 for x in rows)


@pytest.mark.parametrize("cost", [0.0, 0.01, 0.02, 0.05])
def test_cash_reserve_matches_analytic_fully_funded_loss_bound(cost):
    points = [{"timestamp": BASE + i * WIDTH, "available_at": BASE + i * WIDTH,
               "price": 0.25 if i < 10 else 0.5, "resolution_seconds": WIDTH} for i in range(15)]
    series = {"asset_id": "100", "points": points, "times": [x["available_at"] for x in points]}
    result = CANDIDATE.leg(series, BASE, BASE + 10 * DAY, 1.0, cost, DESIGN["timing"])
    assert result["status"] == "completed"
    expected_shares = 1 / (0.25 + 2 * cost)
    assert result["shares"] == pytest.approx(expected_shares)
    assert result["cash_after_entry"] == pytest.approx(expected_shares * cost)
    assert result["return_lower"] == pytest.approx(0.5 / (0.25 + 2 * cost) - 1)
    points[10]["price"] = 0.0
    loss = CANDIDATE.leg(series, BASE, BASE + 10 * DAY, 1.0, cost, DESIGN["timing"])
    assert loss["cash_after_exit"] == 0.0
    assert loss["return_lower"] == -1.0


def test_split_exit_and_sparse_exit_are_censored_instead_of_dropped():
    points = [{"timestamp": BASE + i * WIDTH, "available_at": BASE + i * WIDTH,
               "price": .5, "resolution_seconds": WIDTH} for i in range(15)]
    series = {"asset_id": "100", "points": points, "times": [x["available_at"] for x in points]}
    # The first potential exit is exactly the boundary and must not cross it.
    result = CANDIDATE.leg(series, BASE, BASE + 10 * WIDTH, 1., .01, DESIGN["timing"])
    assert result["status"] == "censored"
    assert result["return_lower"] == -1.0
    assert result["return_upper"] == pytest.approx(1 / .52 - 1)
    assert result["exit"] is None


def test_benchmark_uses_same_decision_policy_cost_and_total_capital():
    rows = list(CANDIDATE.evaluate_market(specimen(), mini_design()))
    for row in rows:
        assert sum(leg["stake"] for leg in row["benchmark_legs"]) == 1.0
        assert {leg["decision_at"] for leg in row["benchmark_legs"]} == {row["decision_at"]}
        assert {leg["cost_per_share"] for leg in row["benchmark_legs"]} == {row["cost_per_share"]}
        matching = [leg for leg in row["benchmark_legs"] if leg["asset_id"] == row["strategy_leg"]["asset_id"]][0]
        assert matching["entry"] == row["strategy_leg"]["entry"]
        assert matching["exit"] == row["strategy_leg"]["exit"]
        assert matching["shares"] == pytest.approx(row["strategy_leg"]["shares"] / 2)


def test_equal_event_aggregation_prevents_large_event_repetition_weight():
    def row(event, market, value):
        return {"strategy": "favorite_24h", "cost_per_share": 0., "split": "synthetic", "status": "completed",
                "event_id": event, "market_id": market, "strategy_leg": {"holding_seconds": DAY},
                "benchmark_legs": [{"status": "completed"}, {"status": "completed"}],
                "return_lower": value, "return_upper": value, "benchmark_lower": 0., "benchmark_upper": 0.,
                "excess_lower": value, "excess_upper": value}
    result = summarize([row("a", "a1", 1.), row("a", "a2", 1.), row("b", "b", -1.)], "favorite_24h", "all", 0., DESIGN)
    assert result["mean_return_lower"] == pytest.approx(1 / 3)
    assert result["event_mean_return_lower"] == 0.
    assert result["events"] == 2
    assert result["event_cluster_interval"] is None


def empty_acquisition(root):
    return ingest(root, max_markets=1, transport=lambda _: (200, b"[]", {}),
                  clock=lambda: datetime(2026, 11, 23, tzinfo=timezone.utc))


def test_dataset_directory_cannot_escape_cache_through_symlink(tmp_path):
    origin = tmp_path / "origin"
    report = empty_acquisition(origin)
    link_base = tmp_path / "other" / "cache/prediction-research"
    link_base.mkdir(parents=True)
    (link_base / report["dataset_id"]).symlink_to(Path(report["path"]), target_is_directory=True)
    with pytest.raises(ValueError):
        load_dataset(tmp_path / "other", report["dataset_id"], verify=True)


def test_dataset_manifest_cannot_omit_acquisition_provenance(tmp_path):
    report = empty_acquisition(tmp_path)
    directory = Path(report["path"])
    manifest = json.loads((directory / "manifest.json").read_text())
    manifest["files"] = [x for x in manifest["files"] if x["path"] != "acquisition-spec.json"]
    (directory / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(ValueError):
        load_dataset(tmp_path, report["dataset_id"], verify=True)


@pytest.mark.parametrize("malformed", ["manifest.json", "report.json"])
def test_malformed_artifact_object_does_not_break_dashboard_state(tmp_path, malformed):
    folder = tmp_path / "output/prediction-research/pred_review"
    folder.mkdir(parents=True)
    report = {"run_id": "pred_review", "status": "completed"}
    (folder / "report.json").write_text(json.dumps(report) if malformed != "report.json" else "[]")
    manifest = {"artifacts": {"report.json": hashlib.sha256((folder / "report.json").read_bytes()).hexdigest()}}
    (folder / "manifest.json").write_text(json.dumps(manifest) if malformed != "manifest.json" else "[]")
    result = overview(tmp_path)
    assert len(result["studies"]) == 1
    assert result["studies"][0]["status"] == "unavailable"
    assert result["studies"][0]["integrity"] == "failed"
