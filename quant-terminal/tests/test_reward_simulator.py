"""Capital, fees and counterfactual timing: fixtures are never market evidence."""
from copy import deepcopy
from decimal import Decimal as D

import pytest

from terminal.prediction_lab.reward_simulator import (
    RewardError, competitor_score_bounds, hedge_fill, score_quote, simulate_capture,
)


def book(outcome="NO", asks=None, **extras):
    return {"outcome": outcome, "asks": asks if asks is not None else [[".53", "1000"]],
            "bids": [[".49", "1000"]], "match_status": "exact", **extras}


def spec():
    return {"quote_fractions": ["0.25", "0.50", "0.75"], "hedge_latencies_seconds": [0, 1, 5, 10],
            "capital_per_market": "1000", "fee_rates": ["0", "0.01", "0.05", "0.07"],
            "extra_cost_per_share": ["0", "0.005"]}


def capture():
    settings = {"rate_per_day": "864", "min_size": "100", "max_spread_cents": "4",
                "observed_ms": 0, "active_from_ms": 0, "active_to_ms": 1000000, "min_age_ms": 0}
    fee = {"known": True, "rate": ".01", "exponent": 1, "taker_only": True,
           "observed_ms": 0, "source_sha256": "a"*64}
    market = {"id": "m", "tokens": {"YES": "y", "NO": "n"}, "reward_settings": settings,
              "fee_model": fee, "hedge_match": {"status": "unverified"}}
    rows = [{"received_ms": t, "market_id": "m", "venue": "polymarket", "token_id": token,
             "bids": [[".49", "1000"]], "asks": [[".51", "1000"]], "tick_size": ".01", "valid": True}
            for t in range(0, 64000, 2000) for token in ("y", "n")]
    return {"start_ms": 2000, "end_ms": 62000, "markets": [market], "observations": rows,
            "settings_history": []}


def test_per_venue_prefunding_pays_fees_without_transferring_primary_cash():
    result = hedge_fill({"price": ".01", "outcome": "YES", "maker_venue_cash": "500",
                         "hedge_cash_available": "500", "other_quote_reserved": "10"},
                        book(asks=[[".98", "1000"]]), "600", fee_rate=".07")
    spend = D(result["hedge_cost"]) + D(result["hedge_fees"])
    assert spend <= 500
    assert D(result["unhedged_shares"]) > 0
    assert D(result["remaining_cash"]) >= 494
    assert D(result["hedge_cash_remaining"]) >= 0


def test_unfilled_quote_reserve_cannot_be_spent_on_hedge():
    result = hedge_fill({"price": ".4", "outcome": "YES", "other_quote_reserved": "5"},
                        book(asks=[[".6", "100"]]), "10", capital="10")
    assert D(result["hedge_cost"]) <= 1
    assert D(result["remaining_cash"]) >= 5
    assert result["unfilled_quote_cash_reserved"] == "5"


def test_reserve_exceeding_maker_wallet_fails_before_imposed_fill():
    with pytest.raises(RewardError, match="funded cash"):
        hedge_fill({"price": ".4", "outcome": "YES", "other_quote_reserved": "2",
                    "maker_venue_cash": "5", "hedge_cash_available": "5"},
                   book(), "10", capital="10")


def test_fee_extra_and_funding_conserve_cash_separately():
    result = hedge_fill({"price": ".48", "outcome": "YES"}, book(), "100",
                        fee_rate=".01", extra_cost_per_share=".005", funding_cost=".2")
    assert D(result["hedge_fees"]) == D(".2491")
    assert D(result["extra_execution_cost"]) == D(".5")
    assert D(result["funding_cost"]) == D(".2")
    spent = sum(D(result[k]) for k in ("maker_cost", "hedge_cost", "hedge_fees", "extra_execution_cost", "funding_cost"))
    assert spent + D(result["remaining_cash"]) == 1000
    assert D(result["conditional_locked_margin"]) == D("-1.9491")


def test_cent_fee_rounding_is_separate_explicit_assumption():
    result = hedge_fill({"price": ".4", "outcome": "YES"},
                        book(asks=[[".6", "1"]], fee_rounding="ceil_cent_per_level"), "1", fee_rate=".07")
    assert D(result["hedge_fees"]) == D(".02")
    assert result["fee_rounding"] == "ceil_cent_per_level"


def test_approximate_cross_venue_can_lose_both_legs():
    result = hedge_fill({"price": ".48", "outcome": "YES"}, book(match_status="approximate"), "100")
    assert result["locked_payoff"] is None
    assert result["conditional_locked_margin"] is None
    assert D(result["joint_settlement_pnl"]["both_lose"]) == -101
    assert D(result["joint_settlement_pnl"]["both_win"]) == 99
    assert list(map(D, result["terminal_pnl_bounds_before_rewards"])) == [-101, 99]


def test_incompatible_control_market_identity_fails_closed():
    with pytest.raises(RewardError, match="identity mismatch"):
        hedge_fill({"price": ".48", "outcome": "YES", "market_id": "m"},
                   book(match_status="same_venue_complement_control", market_id="different"), "100")


def test_unknown_individual_minimum_sizes_remove_positive_competition_lower():
    result = competitor_score_bounds("100", "100", ".5")
    assert D(result["lower"]) == 0
    assert D(result["conditional_lower_if_eligible"]) == 50
    assert D(result["upper"]) == 100


def test_quote_minimum_clip_is_funded_and_post_only():
    fixture = capture()
    result = score_quote(fixture["markets"][0]["reward_settings"], fixture["observations"][0], ".25",
                         opposite_book=fixture["observations"][1])
    assert result["status"] == "eligible"
    assert D(result["quote_cash_reserved"]) == 98
    assert all(D(q["quantity"]) == 100 for q in result["quotes"].values())
    assert result["exact_reward_eligibility_verified"] is False
    insufficient = score_quote(fixture["markets"][0]["reward_settings"], fixture["observations"][0], ".25", capital="90")
    assert insufficient["status"] == "unavailable"


def test_observed_fee_metadata_remains_separate_from_sensitivity_grid():
    report = simulate_capture(capture(), spec())
    costs = report["scenarios"][0]["cost_scenarios"]
    measured = [c for c in costs if c["fee_evidence"]["kind"] == "observed_fee_metadata"]
    assumed = [c for c in costs if c["fee_evidence"]["kind"] == "assumed_fee_sensitivity"]
    assert len(measured) == 2 and len(assumed) == 8
    assert all(D(c["assumed_fee_rate"]) == D(".01") for c in measured)
    assert all(c["net_profit"] is None and c["actual_rewards"] is None for c in costs)


def test_future_fee_metadata_cannot_change_earlier_cost_scenarios():
    fixture = capture()
    fixture["markets"][0]["fee_model"]["observed_ms"] = 50000
    report = simulate_capture(fixture, spec())
    early = [s for s in report["scenarios"] if s["hedge_arrival_ms"] < 50000 and s["status"] == "evaluated"]
    assert early
    assert all(c["fee_evidence"]["kind"] == "assumed_fee_sensitivity" for s in early for c in s["cost_scenarios"])


def test_approximate_route_keeps_costs_but_cannot_claim_reward_coverage():
    fixture = capture()
    fixture["markets"][0]["hedge_match"] = {"status": "approximate", "kind": "external_approximate_diagnostic",
        "venue": "kalshi", "market_id": "k", "tokens": {"YES": "ky", "NO": "kn"}}
    fixture["observations"] += [{**r, "venue": "kalshi", "market_id": "k", "token_id": "k"+r["token_id"]}
                                for r in deepcopy(fixture["observations"])]
    report = simulate_capture(fixture, spec())
    external = [s for s in report["scenarios"] if s["route"] == "external_approximate_diagnostic" and s["status"] == "evaluated"]
    assert external
    assert all(c["rewards_cover_this_fill_loss"] == "not_comparable_contract_mismatch" for s in external for c in s["cost_scenarios"])
    assert all(c["locked_payoff"] is None for s in external for c in s["cost_scenarios"])


def test_overlapping_windows_cannot_double_use_capital():
    settings = spec()
    settings["quote_lifetime_ms"] = 60000
    with pytest.raises(RewardError, match="reserved capital"):
        simulate_capture(capture(), settings)


def test_conflicting_reward_expiry_at_identical_receipt_is_rejected():
    fixture = capture()
    settings = deepcopy(fixture["markets"][0]["reward_settings"])
    settings["active_to_ms"] = 5000
    fixture["settings_history"] = [{"market_id": "m", "reward_settings": settings}]
    with pytest.raises(RewardError, match="Conflicting reward"):
        simulate_capture(fixture, spec())


def test_reward_pool_time_conservation_and_no_cash_credit():
    report = simulate_capture(capture(), spec())
    for row in report["no_fill_windows"]:
        reward = row["reward"]
        assert D(reward["conditional_reward_upper"]) == D("864") * reward["eligible_ms"] / 86400000
        assert D(reward["conditional_reward_lower"]) <= D(reward["conditional_reward_upper"])
        assert reward["actual_rewards"] is None and reward["cash_credited"] == "0"
    assert report["real_orders"] == report["actual_fills"] == 0
    assert report["profitability_established"] is False


def test_exact_label_and_hash_without_independent_rule_proof_are_insufficient():
    fixture = capture()
    fixture["markets"][0]["hedge_match"] = {"status": "exact", "venue": "kalshi",
        "market_id": "k", "tokens": {"YES": "ky", "NO": "kn"}, "rule_proof_sha256": "a"*64}
    report = simulate_capture(fixture, spec())
    assert any(r["reason"] == "exact_route_lacks_independently_reviewed_payoff_proof" for r in report["unavailable"])
    assert not any(r["contract_match_status"] == "exact" for r in report["scenarios"])


def test_tighter_competition_reward_range_never_exceeds_unknown_order_size_upper():
    report = simulate_capture(capture(), spec())
    for row in report["no_fill_windows"]:
        reward = row["reward"]
        assert D(reward["conditional_reward_lower"]) <= D(reward["conditional_reward_upper_if_all_displayed_orders_eligible"]) <= D(reward["conditional_reward_upper"])
    for summary in report["summary"]:
        assert D(summary["observed_reward_range_if_all_displayed_orders_eligible"][1]) < D(summary["observed_conditional_reward_range"][1])


def test_spread_gain_is_not_misclassified_as_rewards_covering_a_loss():
    report = simulate_capture(capture(), spec())
    cases = [c for s in report["scenarios"] if s["status"] == "evaluated" for c in s["cost_scenarios"]
             if c["conditional_locked_margin"] is not None and D(c["conditional_locked_margin"]) >= 0]
    assert cases
    assert all(c["rewards_cover_this_fill_loss"] == "no_hedge_loss_in_imposed_fill_scenario" for c in cases)


def test_reward_versus_hedging_charge_comparison_separates_price_principal():
    report = simulate_capture(capture(), spec())
    for row in report["scenarios"]:
        if row["status"] != "evaluated":
            continue
        for cost in row["cost_scenarios"]:
            charges = D(cost["hedge_fees"]) + D(cost["extra_execution_cost"]) + D(cost["funding_cost"])
            assert D(cost["hedge_charges_before_rewards"]) == charges
            assert D(cost["conditional_reward_minus_charges_range"][0]) == D(row["reward_before_fill"]["conditional_reward_lower"]) - charges
            assert D(cost["conditional_reward_minus_charges_range"][1]) == D(row["reward_before_fill"]["conditional_reward_upper"]) - charges
            if charges == 0:
                assert cost["reward_covers_hedge_charges"] == "no_hedge_charges_in_scenario"
