import copy
from decimal import Decimal, localcontext
import hashlib

import pytest

from terminal.prediction_lab.episodes import write_episode, iter_records
from terminal.prediction_lab.replay import Replay, build_closed_fixture, replay_episode

SECOND = 1_000_000_000


def fixture(tmp_path):
    built = build_closed_fixture(tmp_path / "episode")
    return built, list(iter_records(built["episode_path"]))


def modified(tmp_path, records, name="modified"):
    destination = tmp_path / name
    write_episode(destination, {"episode_id": name, "data_kind": "synthetic", "independent_event_id": None,
                               "provenance": {"kind": "software_fixture"}, "claims": {}, "limitations": []},
                  sorted(records, key=lambda r: r["available_ns"]))
    return destination


def test_closed_example_agrees_with_hand_calculation(tmp_path):
    built, _ = fixture(tmp_path)
    report = replay_episode(built["episode_path"], built["spec"])
    assert Decimal(report["balance"]["cash"]) == Decimal("11.82")
    assert Decimal(report["balance"]["fees_paid"]) == Decimal(".08")
    assert report["balance"]["positions"] == {}
    assert report["balance"]["fully_liquidated"]
    assert report["actual_fills"] == report["real_orders"] == 0
    assert report["empirical_performance_eligible"] is False
    assert report["data_kind"] == "synthetic"
    assert replay_episode(built["episode_path"], built["spec"]) == report


def test_settlement_receivable_stays_locked_at_early_horizon(tmp_path):
    built, _ = fixture(tmp_path)
    spec = {**built["spec"], "end_ns": 25 * SECOND}
    report = replay_episode(built["episode_path"], spec)
    assert Decimal(report["balance"]["cash"]) == Decimal("7.82")
    assert Decimal(report["balance"]["locked_settlement_cash"]) == Decimal("4")
    assert report["balance"]["cash_pnl_is_total_pnl"] is False


def test_same_snapshot_depth_is_not_reused(tmp_path):
    built, _ = fixture(tmp_path)
    order = built["spec"]["orders"][0]
    spec = {**built["spec"], "initial_cash": "100", "end_ns": 5 * SECOND,
            "orders": [order, {**order, "id": "again", "arrival_ns": 3 * SECOND}]}
    report = replay_episode(built["episode_path"], spec)
    assert [Decimal(x["filled_quantity"]) for x in report["actions"]] == [Decimal(6), Decimal(2)]
    assert report["actions"][1]["status"] == "partial"
    assert report["actions"][1]["reason"] == "insufficient_depth"


def test_cash_fee_reserved_before_partial_fill(tmp_path):
    built, _ = fixture(tmp_path)
    spec = {**built["spec"], "initial_cash": "1", "end_ns": 5 * SECOND,
            "orders": built["spec"]["orders"][:1]}
    report = replay_episode(built["episode_path"], spec)
    assert Decimal(report["balance"]["cash"]) >= 0
    action = report["actions"][0]
    assert action["status"] == "partial" and action["reason"] == "insufficient_cash"
    assert Decimal(action["gross"]) + Decimal(action["fee"]) <= 1
    assert Decimal(action["filled_quantity"]) < Decimal("2.44")


def test_no_shorting(tmp_path):
    built, _ = fixture(tmp_path)
    spec = {**built["spec"], "orders": built["spec"]["orders"][1:]}
    report = replay_episode(built["episode_path"], spec)
    assert report["actions"][0]["reason"] == "insufficient_position"
    assert Decimal(report["balance"]["cash"]) == 10


def test_future_news_book_fee_outcome_mutations_do_not_change_past_actions(tmp_path):
    built, records = fixture(tmp_path)
    baseline = replay_episode(built["episode_path"], built["spec"])
    changed = copy.deepcopy(records)
    for row in changed:
        if row["kind"] == "settlement":
            row["payout_per_share"] = "0.5"
        if row["id"] == "synthetic-end":
            row["headline"] = "Future information that cannot alter an earlier action"
    future_book = {**copy.deepcopy(next(r for r in records if r["kind"] == "book")),
                   "id": "future-price", "available_ns": 5 * SECOND, "received_ns": 5 * SECOND,
                   "asks": [{"price": "0.90", "size": "10000"}]}
    future_fee = {**copy.deepcopy(next(r for r in records if r["kind"] == "fee")),
                  "id": "future-fee", "available_ns": 5 * SECOND, "parameters": {"rate": "0.9"}}
    changed.extend([future_book, future_fee])
    report = replay_episode(modified(tmp_path, changed), built["spec"])
    assert report["actions"] == baseline["actions"]
    assert [x for x in report["ledger"] if x["at_ns"] < 5 * SECOND] == [x for x in baseline["ledger"] if x["at_ns"] < 5 * SECOND]
    assert report["balance"] != baseline["balance"]


@pytest.mark.parametrize("mutation,reason", [
    (lambda rows: next(r for r in rows if r["kind"] == "book").update(valid=False), "invalid_book"),
    (lambda rows: next(r for r in rows if r["kind"] == "book").update(market_id="other"), "book_market_mismatch"),
    (lambda rows: next(r for r in rows if r["kind"] == "fee").update(verified=False), "unverified_fee"),
    (lambda rows: next(r for r in rows if r["kind"] == "fee").update(model="magic"), "unsupported_fee_model"),
    (lambda rows: next(r for r in rows if r["kind"] == "fee").update(valid_until_ns=0), "expired_or_unbounded_fee"),
    (lambda rows: next(r for r in rows if r["kind"] == "fee").update(source_ref=None), "fee_provenance_missing"),
    (lambda rows: next(r for r in rows if r["id"] == "yes-rules").update(trading_status="unknown"), "contract_not_known_open"),
])
def test_unknown_invalid_or_stale_inputs_fail_closed(tmp_path, mutation, reason):
    built, records = fixture(tmp_path)
    mutation(records)
    report = replay_episode(modified(tmp_path, records), built["spec"])
    assert reason in report["actions"][0]["reason"]
    assert report["simulated_fill_count"] == 0


def test_rules_changed_in_flight_and_closure_block_order(tmp_path):
    built, records = fixture(tmp_path)
    contract = copy.deepcopy(records[0])
    contract.update(id="changed-rules", available_ns=1_500_000_000, rules="Different payout rule")
    contract["rules_sha256"] = hashlib.sha256(contract["rules"].encode()).hexdigest()
    records.append(contract)
    report = replay_episode(modified(tmp_path, records), built["spec"])
    assert report["actions"][0]["reason"] == "contract_rules_or_identity_changed_in_flight"
    contract.update(trading_status="closed")
    report = replay_episode(modified(tmp_path, records, "closed"), built["spec"])
    assert report["actions"][0]["reason"] == "contract_not_known_open"


def test_gap_and_stale_book_are_exclusions(tmp_path):
    built, records = fixture(tmp_path)
    records.append({"kind": "gap", "id": "disconnect", "available_ns": 1_500_000_000, "reason": "transport_loss"})
    report = replay_episode(modified(tmp_path, records), built["spec"])
    assert report["actions"][0]["reason"] == "unrecovered_observation_gap"
    spec = {**built["spec"], "max_book_age_ns": 0}
    report = replay_episode(built["episode_path"], spec)
    assert report["actions"][0]["reason"] == "future_or_stale_book"


def test_price_limit_and_minimum_and_tick(tmp_path):
    built, _ = fixture(tmp_path)
    first = built["spec"]["orders"][0]
    spec = {**built["spec"], "orders": [{**first, "limit_price": "0.40"}]}
    report = replay_episode(built["episode_path"], spec)
    assert Decimal(report["actions"][0]["filled_quantity"]) == 3
    assert report["actions"][0]["reason"] == "limit_price"
    for change, reason in [({"quantity": "0.5"}, "below_minimum"), ({"limit_price": "0.405"}, "limit_not_on_tick")]:
        spec["orders"] = [{**first, **change}]
        assert reason in replay_episode(built["episode_path"], spec)["actions"][0]["reason"]


def test_market_specific_cash_curve_and_rounding(tmp_path):
    built, records = fixture(tmp_path)
    row = next(r for r in records if r["kind"] == "fee")
    row.update(model="polymarket_post_april2026_cash_taker_v1", parameters={
        "rate": "0.01", "exponent": "1", "currency": "USDC", "application": "cash_both_sides_no_share_withholding",
        "rounding": "ROUND_HALF_UP", "quantum": "0.00001", "sub_quantum_zero": True})
    report = replay_episode(modified(tmp_path, records), built["spec"])
    # 3*.01*.4*.6 + 3*.01*.5*.5 + 2*.01*.3*.7 = .01890
    assert Decimal(report["balance"]["fees_paid"]) == Decimal(".01890")
    assert Decimal(report["balance"]["cash"]) == Decimal("11.88110")


def test_unverified_settlement_never_creates_cash_and_suspends_trading(tmp_path):
    built, records = fixture(tmp_path)
    next(r for r in records if r["id"] == "yes-resolution")["verified"] = False
    spec = copy.deepcopy(built["spec"])
    spec["orders"].append({**spec["orders"][0], "id": "after-resolution", "decision_ns": 21 * SECOND, "arrival_ns": 22 * SECOND})
    report = replay_episode(modified(tmp_path, records), spec)
    assert Decimal(report["balance"]["cash"]) == Decimal("7.82")
    assert report["exclusions"][0]["reason"] == "unverified_settlement"
    assert "contract_not_known_open" in report["actions"][-1]["reason"]


def test_partial_fills_remain_visible_if_later_level_fails(tmp_path):
    built, records = fixture(tmp_path)
    book = next(r for r in records if r["kind"] == "book")
    book["bids"] = [{"price": "0.30", "size": "1"}, {"price": "0.01", "size": "5"}]
    next(r for r in records if r["kind"] == "fee")["parameters"] = {"rate": "0.02"}
    report = replay_episode(modified(tmp_path, records), built["spec"])
    assert report["actions"][1]["status"] == "partial"
    assert Decimal(report["actions"][1]["filled_quantity"]) == 1
    assert report["actions"][1]["reason"] == "sale_fee_exceeds_proceeds"


def test_incremental_shadow_input_matches_batch_without_global_decimal_dependency(tmp_path):
    built, records = fixture(tmp_path)
    expected = replay_episode(built["episode_path"], built["spec"])
    with localcontext() as context:
        context.prec = 5
        shadow = Replay(built["spec"])
        for row in records:
            if row["available_ns"] <= SECOND: shadow.consume(row)
        first, second = built["spec"]["orders"]
        shadow.decide(first)
        # At t=2 both decisions are known before the first arrival, matching FIFO.
        shadow.decide(second)
        shadow.arrive(first)
        shadow.arrive(second)
        for row in records:
            if row["available_ns"] > SECOND: shadow.consume(row)
        shadow.ledger.advance(40 * SECOND)
        assert shadow.actions == expected["actions"]
        assert shadow.ledger.snapshot() == expected["balance"]


def test_ws_diagnostic_gap_does_not_invalidate_independent_rest_book(tmp_path):
    built, records = fixture(tmp_path)
    records.append({"kind": "gap", "id": "ws-only", "available_ns": 1_500_000_000,
                    "scope": "ws_diagnostic_only", "invalidates_primary_sampled_books": False})
    report = replay_episode(modified(tmp_path, records), built["spec"])
    assert report["actions"][0]["status"] == "filled"


def test_latest_book_tick_is_authoritative_when_catalogue_is_older(tmp_path):
    built, records = fixture(tmp_path)
    for row in records:
        if row["kind"] == "contract": row["tick_size"] = "0.001"
    report = replay_episode(modified(tmp_path, records), built["spec"])
    assert report["actions"][0]["status"] == "filled"
    assert report["actions"][0]["arrival_constraints"]["tick_size"] == "0.01"


def test_required_news_must_be_available_when_decision_is_made(tmp_path):
    built, _ = fixture(tmp_path)
    spec = copy.deepcopy(built["spec"])
    spec["orders"][0]["required_record_ids"] = ["synthetic-end"]
    report = replay_episode(built["episode_path"], spec)
    assert report["actions"][0]["reason"] == "decision:required_decision_information_unavailable"
    spec["orders"][0]["required_record_ids"] = ["synthetic-event"]
    report = replay_episode(built["episode_path"], spec)
    assert report["actions"][0]["status"] == "filled"
    assert report["actions"][0]["decision"]["required_records"] == {"synthetic-event": SECOND}


@pytest.mark.parametrize("field,wrong", [("condition_id", "other-condition"), ("protocol", "other-protocol"), ("outcome", "NO")])
def test_declared_settlement_identity_mismatch_keeps_position_unsettled(tmp_path, field, wrong):
    built, records = fixture(tmp_path)
    for row in records:
        if row["kind"] in {"contract", "book", "fee", "settlement"}:
            row.update(condition_id="fixture-condition", protocol="v2")
    settlement = next(row for row in records if row["id"] == "yes-resolution")
    settlement["outcome"] = "YES"
    settlement[field] = wrong
    report = replay_episode(modified(tmp_path, records), built["spec"])
    assert Decimal(report["balance"]["cash"]) == Decimal("7.82")
    assert report["balance"]["positions"] == {"YES": "4"}
    assert not report["balance"]["cash_pnl_is_total_pnl"]
    assert report["exclusions"][0]["reason"] == "settlement_" + field + "_mismatch"


@pytest.mark.parametrize("field,wrong", [("market_id", "other-market"), ("condition_id", "other-condition"),
                                        ("protocol", "other-protocol"), ("outcome", "NO")])
def test_held_token_cannot_be_reassigned_to_a_new_contract_identity(tmp_path, field, wrong):
    built, records = fixture(tmp_path)
    for row in records:
        if row["kind"] in {"contract", "book", "fee", "settlement"}:
            row.update(condition_id="fixture-condition", protocol="v2")
    original = next(row for row in records if row["id"] == "yes-rules")
    replacement = {**original, "id": "reassigned-token", "available_ns": 10 * SECOND, field: wrong}
    records.append(replacement)
    # Even a settlement agreeing with the incompatible replacement is withheld.
    settlement = next(row for row in records if row["id"] == "yes-resolution")
    settlement[field] = wrong
    report = replay_episode(modified(tmp_path, records), built["spec"])
    assert Decimal(report["balance"]["cash"]) == Decimal("7.82")
    assert report["balance"]["positions"] == {"YES": "4"}
    assert [row["reason"] for row in report["exclusions"]] == ["incompatible_token_identity", "settlement_token_identity_conflict"]


@pytest.mark.parametrize("kind,field,wrong", [("book", "rules_sha256", "0" * 64),
                                             ("fee", "outcome", "NO"),
                                             ("fee", "rules_sha256", "0" * 64)])
def test_all_declared_quote_and_fee_bindings_must_match(tmp_path, kind, field, wrong):
    built, records = fixture(tmp_path)
    next(row for row in records if row["kind"] == kind)[field] = wrong
    report = replay_episode(modified(tmp_path, records), built["spec"])
    assert report["actions"][0]["status"] == "rejected"
    assert report["simulated_fill_count"] == 0


def test_supplied_order_identity_is_not_silently_ignored(tmp_path):
    built, _ = fixture(tmp_path)
    spec = copy.deepcopy(built["spec"])
    spec["orders"][0]["outcome"] = "NO"
    report = replay_episode(built["episode_path"], spec)
    assert report["actions"][0]["reason"] == "decision:order_outcome_mismatch"
