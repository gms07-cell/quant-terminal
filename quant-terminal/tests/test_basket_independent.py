"""Independent counterexamples for basket evidence and payout accounting.

Fixtures are synthetic and establish software properties, never profitability.
This reviewer did not implement the collector, candidate or result loader.
"""
from copy import deepcopy
from decimal import Decimal
from datetime import datetime, timedelta, timezone
import hashlib
import importlib.util
import json
from pathlib import Path
import sys
from urllib.parse import parse_qs, urlparse

import pytest

from terminal import basket_results
from terminal import basket_data
from terminal import basket_study
from terminal import basket_cycle


ROOT = Path(__file__).resolve().parents[1]


def save_json(path, value):
    path.write_text(json.dumps(value, sort_keys=True) + "\n")


def retained_result(root):
    run_id = "basket-20261124T150000-review"
    directory = root / "output/basket-research" / run_id
    directory.mkdir(parents=True)
    report = {"run_id": run_id, "status": "completed", "rows": 0}
    save_json(directory / "report.json", report)
    names = ["strategy.py", "spec.json", "reviewed.json", "runner.py", "universe.json",
             "snapshots.jsonl", "data-manifest.json", "evaluation.json", "rows.jsonl",
             "worker.stdout.log", "worker.stderr.log"]
    for name in names:
        (directory / name).write_text("{}\n")
    manifest = {"schema_version": 1, "run_id": run_id, "status": "completed", "artifacts": {
        p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in directory.iterdir()
    }}
    save_json(directory / "manifest.json", manifest)
    return run_id, directory


def test_independent_result_corruption_is_withheld(tmp_path):
    run_id, directory = retained_result(tmp_path)
    assert basket_results.study(tmp_path, run_id, verify_all=True)["integrity"] == "verified"
    (directory / "report.json").write_text('{"invented": true}')
    result = basket_results.overview(tmp_path)["studies"]
    assert result[0]["status"] == "unavailable"
    assert result[0]["integrity"] == "failed"


def test_independent_complete_result_cannot_omit_input_provenance(tmp_path):
    run_id, directory = retained_result(tmp_path)
    manifest = json.loads((directory / "manifest.json").read_text())
    del manifest["artifacts"]["snapshots.jsonl"]
    save_json(directory / "manifest.json", manifest)
    with pytest.raises(ValueError):
        basket_results.study(tmp_path, run_id, verify_all=True)


def test_independent_result_identity_cannot_be_swapped(tmp_path):
    run_id, directory = retained_result(tmp_path)
    report = json.loads((directory / "report.json").read_text())
    report["run_id"] = "basket-other"
    save_json(directory / "report.json", report)
    manifest = json.loads((directory / "manifest.json").read_text())
    manifest["artifacts"]["report.json"] = hashlib.sha256((directory / "report.json").read_bytes()).hexdigest()
    save_json(directory / "manifest.json", manifest)
    with pytest.raises(ValueError):
        basket_results.study(tmp_path, run_id)


def test_independent_result_artifact_symlink_rejected(tmp_path):
    run_id, directory = retained_result(tmp_path)
    original = directory / "rows.jsonl"
    raw = original.read_bytes()
    outside = tmp_path / "outside.jsonl"
    outside.write_bytes(raw)
    original.unlink()
    original.symlink_to(outside)
    with pytest.raises(ValueError):
        basket_results.artifact(tmp_path, run_id, "rows.jsonl")


def test_independent_result_ancestor_symlink_rejected(tmp_path):
    source = tmp_path / "source"
    run_id, _ = retained_result(source)
    other = tmp_path / "other"
    other.mkdir()
    (other / "output").symlink_to(source / "output", target_is_directory=True)
    with pytest.raises(ValueError):
        basket_results.study(other, run_id, verify_all=True)


@pytest.mark.parametrize("identifier", ["../basket-escape", "basket/escape", "basket-../escape"])
def test_independent_result_identifier_is_contained(tmp_path, identifier):
    with pytest.raises(ValueError):
        basket_results.study(tmp_path, identifier)


@pytest.fixture(scope="module")
def candidate():
    source = ROOT / "research/basket-2026-11-24/v1/strategy.py"
    module_spec = importlib.util.spec_from_file_location("independent_basket_review", source)
    module = importlib.util.module_from_spec(module_spec)
    sys.modules[module_spec.name] = module
    module_spec.loader.exec_module(module)
    return module


@pytest.fixture
def design():
    return json.loads((ROOT / "research/basket-2026-11-24/v1/spec.json").read_text())


BASE = 1795500000


def independent_fixture(offsets=(0,)):
    group = {
        "group_id": "independent-three-outcomes", "event_id": "event-review", "title": "Synthetic fixture",
        "metadata_sha256": "1" * 64, "augmented": False, "rules_verified": False,
        "markets": [{"market_id": f"market-{i}", "question": f"Outcome {i}",
                     "yes_asset_id": str(100 + 2 * i), "no_asset_id": str(101 + 2 * i),
                     "version": "ctf", "rule_sha256": str(i) * 64} for i in range(3)]
    }
    snapshots = []
    for i, offset in enumerate(offsets):
        instant = BASE + offset
        books = []
        for market in group["markets"]:
            for side in ["yes", "no"]:
                books.append({
                    "asset_id": market[side + "_asset_id"], "timestamp": instant - .05,
                    "received_at": instant, "min_order_size": "1", "tick_size": "0.01",
                    "bids": [["0.15", "3"]] if side == "yes" else [["0.70", "100"]],
                    "asks": [["0.34", "100"], ["0.20", "2"], ["0.25", "4"]] if side == "yes" else [["0.75", "100"]],
                    "hash": "synthetic-book", "raw_ref": "synthetic-only.json",
                })
        snapshots.append({"sample_id": f"s{i}", "group_id": group["group_id"],
                          "requested_at": instant - .1, "received_at": instant + .1,
                          "metadata_sha256": group["metadata_sha256"], "metadata_changed": False,
                          "books": books, "errors": []})
    return {"schema_version": 1, "groups": [group]}, snapshots


def matching_row(result, sample="s0", side="YES", size="10", cost="0"):
    return next(row for row in result["rows"] if
                (row["sample_id"], row["side"], row["size"], row["adverse_cost_per_share"]) ==
                (sample, side, size, cost))


def add_synthetic_audit(universe):
    group = universe["groups"][0]
    group["rules_verified"] = True
    for market in group["markets"]:
        market["fee_model"] = {"verified": True, "rule_sha256": market["rule_sha256"],
                               "reviewer": "synthetic test", "source_url": "https://example.invalid/fixture",
                               "source_sha256": "f" * 64, "available_at": BASE - 100,
                               "precision": "0.001", "model": "per_share", "rate": "0.001"}
    group["audit"] = {"complete_registry": True, "states_exhaustive": True,
                      "collateral_verified": True, "redemption_verified": True,
                      "no_complement_verified": True, "metadata_sha256": group["metadata_sha256"],
                      "asset_ids": sorted(m[key] for m in group["markets"] for key in ["yes_asset_id", "no_asset_id"]),
                      "rule_hashes": {m["market_id"]: m["rule_sha256"] for m in group["markets"]},
                      "settlement_market_ids": [m["market_id"] for m in group["markets"]],
                      "reviewer": "synthetic test", "source_urls": ["https://example.invalid/fixture"],
                      "collateral_id": "synthetic-unit", "available_at": BASE - 100,
                      "settlement_states": [{"source": "synthetic", "yes_payouts": ["1" if i == k else "0" for i in range(3)]} for k in range(3)],
                      "redemption_cost_per_basket": "0.03"}


def test_independent_depth_cost_uses_all_levels_and_each_acquired_share(candidate, design):
    universe, snapshots = independent_fixture()
    result = candidate.evaluate(universe, snapshots, design)
    # Each leg: 2*.20 + 4*.25 + 4*.34 = 2.76. Three legs cost 8.28.
    zero = matching_row(result)
    stressed = matching_row(result, cost="0.01")
    assert Decimal(zero["quoted_acquisition_cost"]) == Decimal("8.28")
    assert Decimal(zero["diagnostic_edge"]) == Decimal("1.72")
    assert Decimal(stressed["adverse_cost"]) == Decimal("0.30")
    assert Decimal(stressed["diagnostic_edge"]) == Decimal("1.42")
    assert zero["measured_acquisition_fees"] is None
    assert zero["audited_net_lower_edge"] is None
    assert zero["audited_candidate"] is False
    assert zero["executable_arbitrage"] is False


def test_independent_audited_payoff_cost_and_void_counterexample(candidate, design):
    universe, snapshots = independent_fixture()
    add_synthetic_audit(universe)
    result = candidate.evaluate(universe, snapshots, design)
    row = matching_row(result)
    # Fee = 30*.001, redemption = .03, so 10-8.28-.03-.03 = 1.66.
    assert Decimal(row["audited_net_lower_edge"]) == Decimal("1.66")
    assert row["audited_candidate"] is True
    assert row["executable_arbitrage"] is False
    universe["groups"][0]["audit"]["settlement_states"].append({"source": "void counterexample", "yes_payouts": ["0", "0", "0"]})
    void = matching_row(candidate.evaluate(universe, snapshots, design))
    assert Decimal(void["audited_lower_payoff"]) == 0
    assert Decimal(void["audited_net_lower_edge"]) == Decimal("-8.34")
    assert void["audited_candidate"] is False


@pytest.mark.parametrize("state,yes,no", [
    (["1", "0", "0"], "7", "14"),
    (["0", "0", "0"], "0", "21"),
    (["1", "1", "1"], "21", "0"),
    (["0.5", "0.5", "0.5"], "10.5", "10.5"),
    (["1", "0.5", "0"], "10.5", "10.5"),
])
def test_independent_payoff_vectors(candidate, state, yes, no):
    result = candidate.state_payoffs(state, "7")
    assert Decimal(result["YES"]) == Decimal(yes)
    assert Decimal(result["NO"]) == Decimal(no)


@pytest.mark.parametrize("defect", ["missing_book", "duplicate_book", "future_timestamp", "stale_timestamp", "skew", "metadata_missing", "metadata_changed", "error", "nan_price", "crossed", "duplicate_price"])
def test_independent_invalid_observations_stay_in_denominator(candidate, design, defect):
    universe, snapshots = independent_fixture()
    sample, book = snapshots[0], snapshots[0]["books"][0]
    if defect == "missing_book": sample["books"].pop()
    elif defect == "duplicate_book": sample["books"].append(deepcopy(book))
    elif defect == "future_timestamp": book["timestamp"] = sample["received_at"] + 1
    elif defect == "stale_timestamp": book["timestamp"] = sample["received_at"] - 3
    elif defect == "skew": book["timestamp"] -= 1.5
    elif defect == "metadata_missing": del sample["metadata_changed"]
    elif defect == "metadata_changed": sample["metadata_changed"] = True
    elif defect == "error": sample["errors"].append("lost packet")
    elif defect == "nan_price": book["asks"][0][0] = "NaN"
    elif defect == "crossed": book["bids"] = [["0.30", "100"]]
    elif defect == "duplicate_price": book["asks"].append(deepcopy(book["asks"][0]))
    result = candidate.evaluate(universe, snapshots, design)
    assert result["coverage"]["samples"] == 1
    assert len(result["rows"]) == 18
    assert all(not row["quote_eligible"] and row["reasons"] for row in result["rows"])
    assert all(row["realized_return"] is None for row in result["rows"])
    assert all(s["observation_count"] == 1 and s["rejected_count"] == 1 for s in result["summaries"])


def test_independent_partial_depth_does_not_invent_full_basket_or_unwind(candidate, design):
    universe, snapshots = independent_fixture()
    snapshots[0]["books"][0]["asks"] = [["0.20", "2"]]
    row = matching_row(candidate.evaluate(universe, snapshots, design), cost="0.01")
    assert row["quote_eligible"] is False
    assert row["diagnostic_edge"] is None
    # 2 + 10 + 10 actual hypothetical shares, not 30 requested shares.
    assert Decimal(row["adverse_cost"]) == Decimal("0.22")
    assert Decimal(row["legs"][0]["filled_quantity"]) == 2
    assert Decimal(row["legs"][0]["unfilled_quantity"]) == 8
    # An acquired two-leg prefix cannot all be unwound against three-share bids.
    assert row["partial_acquisition"][1]["unwind_complete"] is False
    assert Decimal(row["partial_acquisition"][1]["zero_payoff_loss"]) < 0


def test_independent_five_second_polling_cannot_establish_one_second_persistence(candidate, design):
    universe, snapshots = independent_fixture((0, 5, 10))
    row = matching_row(candidate.evaluate(universe, snapshots, design))
    assert all(point["status"] == "censored" for point in row["persistence"])
    assert all(point["positive_at_both_observations"] is None for point in row["persistence"])


def test_independent_future_changes_cannot_change_entry_costs(candidate, design):
    universe, snapshots = independent_fixture((0, 1, 2, 3, 4, 5))
    base = matching_row(candidate.evaluate(universe, snapshots, design))
    changed = deepcopy(snapshots)
    for sample in changed[1:]:
        for book in sample["books"]:
            book["asks"] = [["0.90", "1000"]]
    after = matching_row(candidate.evaluate(universe, changed, design))
    for field in ["decision_at", "diagnostic_cost", "diagnostic_edge", "legs", "partial_acquisition", "audit_blockers", "audited_net_lower_edge"]:
        assert after[field] == base[field]
    assert base["persistence"][0]["positive_at_both_observations"] is True
    assert after["persistence"][0]["positive_at_both_observations"] is False


@pytest.mark.parametrize("defect", ["rules_flag_only", "future_audit", "future_fee", "missing_fee", "negative_fee", "registry_changed", "metadata_audit_changed"])
def test_independent_audit_gates_withhold_net_claim(candidate, design, defect):
    universe, snapshots = independent_fixture()
    add_synthetic_audit(universe)
    group = universe["groups"][0]
    if defect == "rules_flag_only": del group["audit"]
    elif defect == "future_audit": group["audit"]["available_at"] = BASE + 100
    elif defect == "future_fee": group["markets"][0]["fee_model"]["available_at"] = BASE + 100
    elif defect == "missing_fee": del group["markets"][0]["fee_model"]
    elif defect == "negative_fee": group["markets"][0]["fee_model"]["rate"] = "-1"
    elif defect == "registry_changed": group["audit"]["asset_ids"].pop()
    elif defect == "metadata_audit_changed": group["audit"]["metadata_sha256"] = "f" * 64
    row = matching_row(candidate.evaluate(universe, snapshots, design))
    assert row["quote_eligible"] is True
    assert row["audited_net_lower_edge"] is None
    assert row["audited_candidate"] is False
    assert row["audit_blockers"]


def test_independent_unknown_group_is_not_silently_dropped(candidate, design):
    universe, snapshots = independent_fixture()
    snapshots.append({**snapshots[0], "sample_id": "other", "group_id": "not-in-universe"})
    with pytest.raises(ValueError):
        candidate.evaluate(universe, snapshots, design)


def install_independent_venue(monkeypatch):
    """Synthetic public responses, with metadata arriving after each book batch."""
    group_id = "0x" + "a" * 64
    end = (datetime.now(timezone.utc) + timedelta(days=10)).isoformat()
    event = {"id": "9", "title": "Synthetic test event", "description": "Synthetic only",
             "active": True, "closed": False, "archived": False, "endDate": end,
             "negRisk": True, "negRiskAugmented": False, "negRiskMarketID": group_id,
             "markets": []}
    for i in range(2):
        event["markets"].append({
            "id": str(20 + i), "question": f"Synthetic outcome {i}", "description": f"Synthetic rule {i}",
            "active": True, "closed": False, "archived": False, "acceptingOrders": True,
            "enableOrderBook": True, "endDate": end, "negRisk": True, "negRiskMarketID": group_id,
            "negRiskOther": False, "version": "v1", "outcomes": '["Yes","No"]',
            "clobTokenIds": json.dumps([str(400 + 2 * i), str(401 + 2 * i)]),
            "conditionId": "0x" + str(i + 1) * 64,
            "orderMinSize": "1", "orderPriceMinTickSize": "0.01", "feesEnabled": None,
        })
    current = [float(BASE)]
    requests = []

    class Response:
        status_code = 200
        headers = {"Content-Type": "application/json"}
        encoding = "utf-8"

        def __init__(self, payload):
            self.raw = json.dumps(payload).encode()

        def __enter__(self): return self
        def __exit__(self, *args): return None
        def iter_content(self, _): yield self.raw

    class Session:
        def __init__(self): self.headers = {}
        def close(self): pass

        def request(self, method, url, **kwargs):
            requests.append((method, url, kwargs.get("json")))
            if method == "POST":
                assert url == "https://clob.polymarket.com/books"
                current[0] += .2
                books = []
                for item in kwargs["json"]:
                    asset = item["token_id"]
                    index = (int(asset) - 400) // 2
                    books.append({"asset_id": asset, "market": event["markets"][index]["conditionId"],
                                  "timestamp": str(round(current[0] * 1000)), "hash": "fixture",
                                  "bids": [{"price": "0.40", "size": "100"}],
                                  "asks": [{"price": "0.50", "size": "100"}],
                                  "tick_size": "0.01", "min_order_size": "1"})
                return Response(books)
            assert method == "GET" and url.startswith("https://gamma-api.polymarket.com/events")
            current[0] += .7
            return Response([event] if "/events?" in url else event)

    monkeypatch.setattr(basket_data.requests, "Session", Session)
    monkeypatch.setattr(basket_data.time, "time", lambda: current[0])
    monkeypatch.setattr(basket_data.time, "monotonic", lambda: current[0])
    monkeypatch.setattr(basket_data.time, "sleep", lambda seconds: current.__setitem__(0, current[0] + seconds))
    return event, requests


def captured_independent_fixture(tmp_path, monkeypatch):
    event, calls = install_independent_venue(monkeypatch)
    universe = basket_data.discover(tmp_path, max_groups=1, max_events=1)
    assert universe["summary"]["groups"] == 1
    capture = basket_data.collect(tmp_path, universe["path"], duration_seconds=3, interval_seconds=1)
    loaded = basket_data.load_collection(tmp_path, capture["path"], verify=True)
    return capture, loaded, calls


def test_independent_capture_decision_includes_later_metadata_and_no_private_requests(tmp_path, monkeypatch):
    capture, loaded, calls = captured_independent_fixture(tmp_path, monkeypatch)
    first = loaded["snapshots"][0]
    assert first["metadata_changed"] is False
    assert first["metadata_received_at"] > max(b["received_at"] for b in first["books"])
    assert first["received_at"] >= first["metadata_received_at"]
    assert all(url.startswith("https://gamma-api.polymarket.com/events") or
               (method == "POST" and url == "https://clob.polymarket.com/books") for method, url, _ in calls)
    assert loaded["universe"]["groups"][0]["rules_verified"] is False
    assert loaded["universe"]["groups"][0]["fees_verified"] is False
    assert Path(capture["path"], "manifest.json").exists()


def test_independent_normalized_price_must_match_retained_raw_book(tmp_path, monkeypatch):
    capture, _, _ = captured_independent_fixture(tmp_path, monkeypatch)
    directory = Path(capture["path"])
    rows = [json.loads(line) for line in (directory / "snapshots.jsonl").read_text().splitlines()]
    rows[0]["books"][0]["asks"][0][0] = "0.01"
    target = directory / "snapshots.jsonl"
    target.write_text("".join(json.dumps(row) + "\n" for row in rows))
    manifest = json.loads((directory / "manifest.json").read_text())
    manifest["artifacts"]["snapshots.jsonl"] = {"sha256": hashlib.sha256(target.read_bytes()).hexdigest(), "bytes": target.stat().st_size}
    save_json(directory / "manifest.json", manifest)
    with pytest.raises(ValueError):
        basket_data.load_collection(tmp_path, capture["path"], verify=True)


def test_independent_source_corruption_is_rejected(tmp_path, monkeypatch):
    capture, loaded, _ = captured_independent_fixture(tmp_path, monkeypatch)
    raw_ref = loaded["snapshots"][0]["books"][0]["raw_ref"]
    Path(capture["path"], raw_ref).write_bytes(b"[]")
    with pytest.raises(ValueError):
        basket_data.load_collection(tmp_path, capture["path"], verify=True)


def test_independent_collection_missing_source_provenance_is_rejected(tmp_path, monkeypatch):
    capture, _, _ = captured_independent_fixture(tmp_path, monkeypatch)
    directory = Path(capture["path"])
    manifest = json.loads((directory / "manifest.json").read_text())
    del manifest["artifacts"]["source-manifest.json"]
    save_json(directory / "manifest.json", manifest)
    with pytest.raises(ValueError):
        basket_data.load_collection(tmp_path, capture["path"], verify=True)


def test_independent_inactive_child_rejects_whole_group(monkeypatch):
    event, _ = install_independent_venue(monkeypatch)
    event["markets"][1]["closed"] = True
    now = datetime.now(timezone.utc)
    with pytest.raises(ValueError):
        basket_data.normalize_event(event, "synthetic.json", now, now + timedelta(days=30))


@pytest.mark.parametrize("number", ["1e-100000", "0e-100000", "1e100000", "NaN", "Infinity"])
def test_independent_provider_decimal_cannot_expand_unboundedly(number):
    with pytest.raises(ValueError):
        basket_data._decimal(number)


def test_independent_acquisition_does_not_follow_ancestor_symlink(tmp_path):
    outside = tmp_path / "outside"
    outside.mkdir()
    root = tmp_path / "root"
    root.mkdir()
    (root / "cache").symlink_to(outside, target_is_directory=True)
    with pytest.raises(ValueError):
        basket_data.Acquisition(root, "universe", 1000000)
    assert list(outside.iterdir()) == []


def synthetic_review(root):
    folder = root / basket_study.DESIGN
    folder.mkdir(parents=True)
    (folder / "strategy.py").write_text("def evaluate(*args):\n    raise RuntimeError('synthetic failure')\n")
    (folder / "spec.json").write_text('{}')
    save_json(folder / "reviewed.json", {"status": "reviewed", "sha256": {
        name: hashlib.sha256((folder / name).read_bytes()).hexdigest() for name in ["strategy.py", "spec.json"]}})
    return folder


def synthetic_loaded_data():
    return {"universe": {"dataset_id": "synthetic", "groups": []}, "snapshots": [{"synthetic": True}],
            "manifest": {}, "summary": {}}


def test_independent_edit_between_review_and_copy_cannot_execute(tmp_path, monkeypatch):
    folder = synthetic_review(tmp_path)
    original = basket_study.reviewed_inputs

    def changed_after_review(root):
        result = original(root)
        (folder / "strategy.py").write_text("raise RuntimeError('new unreviewed source')\n")
        return result

    monkeypatch.setattr(basket_study, "reviewed_inputs", changed_after_review)
    monkeypatch.setattr(basket_data, "load_collection", lambda *args, **kwargs: synthetic_loaded_data())
    monkeypatch.setattr(basket_study.subprocess, "run", lambda *args, **kwargs: pytest.fail("Unreviewed source reached execution"))
    result = basket_study.run_study(tmp_path, "synthetic")
    assert result["status"] == "failed"
    assert "changed during copy" in result["error"]
    assert basket_results.study(tmp_path, result["run_id"], verify_all=True)["status"] == "failed"


def test_independent_study_interrupt_retains_honest_final_report(tmp_path, monkeypatch):
    synthetic_review(tmp_path)
    monkeypatch.setattr(basket_data, "load_collection", lambda *args, **kwargs: synthetic_loaded_data())

    def interrupted(*args, **kwargs):
        raise KeyboardInterrupt()

    monkeypatch.setattr(basket_study.subprocess, "run", interrupted)
    try:
        basket_study.run_study(tmp_path, "synthetic")
    except KeyboardInterrupt:
        pass
    directories = list((tmp_path / "output/basket-research").iterdir())
    assert len(directories) == 1
    assert (directories[0] / "manifest.json").exists()
    report = json.loads((directories[0] / "report.json").read_text())
    assert report["status"] in {"failed", "interrupted"}
    assert report.get("finished_at")


def test_independent_cycle_interrupt_cannot_leave_running_record(tmp_path, monkeypatch):
    monkeypatch.setattr(basket_study, "reviewed_inputs", lambda root: (None, {}))

    def interrupted(*args, **kwargs):
        raise KeyboardInterrupt()

    monkeypatch.setattr(basket_data, "discover", interrupted)
    try:
        basket_cycle.run_cycle(tmp_path)
    except KeyboardInterrupt:
        pass
    reports = list((tmp_path / "output/basket-cycles").glob("cycle-*/report.json"))
    assert len(reports) == 1
    report = json.loads(reports[0].read_text())
    assert report["status"] in {"failed", "interrupted"}
    assert report.get("finished_at")


def test_independent_known_non_json_metadata_error_retains_loadable_partial_capture(tmp_path, monkeypatch):
    install_independent_venue(monkeypatch)
    original_session = basket_data.requests.Session
    detail_reads = [0]

    class FailedResponse:
        status_code = 503
        headers = {"Content-Type": "text/html"}
        encoding = "utf-8"
        def __enter__(self): return self
        def __exit__(self, *args): return None
        def iter_content(self, _): yield b"<html>temporarily unavailable</html>"

    def session_factory():
        session = original_session()
        original_request = session.request
        def request(method, url, **kwargs):
            response = original_request(method, url, **kwargs)
            if url == "https://gamma-api.polymarket.com/events/9":
                detail_reads[0] += 1
                if detail_reads[0] > 1:
                    return FailedResponse()
            return response
        session.request = request
        return session

    monkeypatch.setattr(basket_data.requests, "Session", session_factory)
    universe = basket_data.discover(tmp_path, max_groups=1, max_events=1)
    capture = basket_data.collect(tmp_path, universe["path"], duration_seconds=3, interval_seconds=1)
    assert capture["status"] == "partial"
    loaded = basket_data.load_collection(tmp_path, capture["path"], verify=True)
    assert len(loaded["snapshots"]) >= 1
    assert all(row["metadata_changed"] is True and row["errors"] for row in loaded["snapshots"])
    assert any(error.get("http_status") == 503 for error in json.loads(Path(capture["path"], "errors.json").read_text()))


def test_independent_cycle_storage_limit_blocks_before_acquisition(tmp_path, monkeypatch):
    monkeypatch.setattr(basket_study, "reviewed_inputs", lambda root: (None, {}))
    monkeypatch.setattr(basket_cycle, "retained_bytes", lambda root: basket_cycle.DISK_LIMIT)
    monkeypatch.setattr(basket_data, "discover", lambda *args, **kwargs: pytest.fail("Storage-blocked cycle made a network acquisition"))
    result = basket_cycle.run_cycle(tmp_path)
    assert result["status"] == "blocked"
    assert "discovery" not in result
    report = json.loads(Path(result["path"], "report.json").read_text())
    assert report["status"] == "blocked" and report["finished_at"]


def test_independent_simultaneous_cycles_cannot_both_acquire(tmp_path, monkeypatch):
    import fcntl
    monkeypatch.setattr(basket_study, "reviewed_inputs", lambda root: (None, {}))
    monkeypatch.setattr(basket_data, "discover", lambda *args, **kwargs: pytest.fail("Busy cycle made a network acquisition"))
    folder = tmp_path / "output/basket-cycles"
    folder.mkdir(parents=True)
    with (folder / "cycle.lock").open("a") as owner:
        fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
        result = basket_cycle.run_cycle(tmp_path)
        assert result["status"] == "busy"
    assert not list(folder.glob("cycle-*"))


def test_independent_discovery_revision_records_actual_supported_ordering(tmp_path, monkeypatch):
    _, calls = install_independent_venue(monkeypatch)
    result = basket_data.discover(tmp_path, max_groups=1, max_events=1)
    plan = json.loads(Path(result["path"], "acquisition-spec.json").read_text())
    query = parse_qs(urlparse(next(url for _, url, _ in calls if "/events?" in url)).query)
    assert plan["acquisition_revision"] == 2
    assert plan["provider_query"]["order"] == query["order"][0] == "negRisk,endDate,id"
    assert plan["provider_query"]["ascending"] == query["ascending"][0] == "false"
    assert plan["provider_neg_risk_filter"] is None
    assert "neg_risk" not in query and "negRisk" not in query
    assert query["end_date_min"] == [plan["date_start"]]
    assert query["end_date_max"] == [plan["date_end"]]
    assert result["summary"]["events_inspected"] <= plan["max_events"]


def test_independent_metadata_order_does_not_replace_group_eligibility(tmp_path, monkeypatch):
    event, _ = install_independent_venue(monkeypatch)
    event["negRisk"] = False
    result = basket_data.discover(tmp_path, max_groups=1, max_events=1)
    assert result["status"] == "empty"
    assert result["summary"]["groups"] == 0


def test_independent_empty_discovery_blocks_without_collection(tmp_path, monkeypatch):
    monkeypatch.setattr(basket_study, "reviewed_inputs", lambda root: (None, {}))
    monkeypatch.setattr(basket_data, "discover", lambda *args, **kwargs: {"status": "empty", "summary": {"groups": 0}})
    monkeypatch.setattr(basket_data, "collect", lambda *args, **kwargs: pytest.fail("Empty universe reached collection"))
    result = basket_cycle.run_cycle(tmp_path)
    assert result["status"] == "blocked"
    assert "collection" not in result and "study" not in result
    saved = json.loads(Path(result["path"], "report.json").read_text())
    assert saved["status"] == "blocked" and saved["finished_at"]
