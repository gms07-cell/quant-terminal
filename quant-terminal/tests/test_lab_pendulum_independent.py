"""Independent causal reconstruction checks, authored before importer review.

These fixtures are deliberately small and hand-calculated. They are software
tests, never historical observations or empirical strategy results.
"""
from copy import deepcopy
from datetime import datetime, timezone
from decimal import Decimal
import hashlib
import json

import pytest

from terminal.prediction_lab import pendulum as p
from terminal.prediction_lab import pendulum_study as study


MARKET = "0x" + "a1" * 32
PAIRS = {MARKET: ["1", "2"]}
HOUR = "2026-11-27/01"
ORIGIN = 1795741200000  # 2026-11-27 01:00:00 UTC


def row(kind="price_change", **kw):
    value = {
        "event_type": kind,
        "timestamp": datetime.fromtimestamp(ORIGIN / 1000, timezone.utc),
        "market": bytes.fromhex(MARKET[2:]),
        "asset_id": (1).to_bytes(32, "big"),
        "recv_lag_ms": 5,
        "row_ordinal": 10,
        "mirror_dropped": False,
        "price": Decimal("0.25"),
        "size": Decimal("17"),
        "side": "BUY",
        "best_bid": Decimal("0.25"),
        "best_ask": Decimal("0.60"),
        "bids": None,
        "asks": None,
        "fee_rate_bps": None,
    }
    value.update(kw)
    return value


def provenance(**kw):
    value = {
        "row_ordinal": 10, "sequence": 100,
        "source_witness": "a", "is_primary_copy": True,
        "witness_set": "|a|b|", "twin_seq_delta": 1,
        "twin_recv_delta_ns": 2000000,
        "spread_differs": False,
    }
    value.update(kw)
    return value


def event(kind="book", at=0, seq=1, **kw):
    value = {
        "id": f"{kind}-{seq}", "hour": HOUR,
        "market_id": MARKET, "token_id": "1", "event_type": kind,
        "exchange_ms": ORIGIN + at, "received_ms": ORIGIN + at,
        "available_ms": ORIGIN + at + 1, "sequence": seq,
        "row_ordinal": seq, "source_witness": "a", "derived_mirror": False,
        "best_bid": "0.40", "best_ask": "0.60", "price": None,
        "size": None, "side": None,
        "bids": [["0.40", "10"]] if kind == "book" else None,
        "asks": [["0.60", "10"]] if kind == "book" else None,
        "fee_rate_bps": None,
    }
    value.update(kw)
    return value


def state(events, at, **kw):
    values = p.replay_cutoffs(events, [ORIGIN + at], token_ids=["1"], **kw)
    return values[0]["tokens"]["1"]


def levels(state_value, side):
    return {Decimal(str(x[0])): Decimal(str(x[1])) for x in state_value[side]}


def test_mirror_is_reversed_and_has_its_own_clock_and_sequence():
    got = p.normalize_row(row(mirror_dropped=True), provenance(), PAIRS, HOUR)
    assert len(got) == 2
    twin = next(x for x in got if x["token_id"] == "2")
    original = next(x for x in got if x["token_id"] == "1")
    assert Decimal(twin["price"]) == Decimal("0.75")
    assert twin["side"] == "SELL"
    assert Decimal(twin["size"]) == Decimal("17")
    assert Decimal(twin["best_bid"]) == Decimal("0.40")
    assert Decimal(twin["best_ask"]) == Decimal("0.75")
    assert twin["received_ms"] == original["received_ms"] + 2
    assert twin["available_ms"] == twin["received_ms"] + 1
    assert twin["sequence"] == original["sequence"] + 1


def test_mirror_book_swaps_depth_without_changing_quantity():
    r = row("book", mirror_dropped=True,
            bids=[{"price": Decimal("0.20"), "size": Decimal("7")}],
            asks=[{"price": Decimal("0.60"), "size": Decimal("13")}])
    got = p.normalize_row(r, provenance(), PAIRS, HOUR)
    twin = next(x for x in got if x["token_id"] == "2")
    assert levels(twin, "bids") == {Decimal("0.40"): Decimal("13")}
    assert levels(twin, "asks") == {Decimal("0.80"): Decimal("7")}


def test_unknown_pair_cannot_manufacture_mirrored_token():
    with pytest.raises((ValueError, KeyError)):
        p.normalize_row(row(mirror_dropped=True), provenance(), {}, HOUR)


def test_mirror_timing_missing_cannot_default_to_original():
    with pytest.raises((ValueError, KeyError, TypeError)):
        p.normalize_row(row(mirror_dropped=True), provenance(twin_recv_delta_ns=None), PAIRS, HOUR)


def test_ms_floor_is_not_available_early():
    got = p.normalize_row(row(), provenance(), PAIRS, HOUR)[0]
    assert got["received_ms"] == ORIGIN + 5
    assert got["available_ms"] == ORIGIN + 6
    assert not state([event(at=5)], 5)["depth_valid"]
    assert state([event(at=5)], 6)["depth_valid"]


def test_future_received_snapshot_does_not_use_older_exchange_time():
    r = event(at=200, exchange_ms=ORIGIN - 100000)
    assert not state([r], 100)["depth_valid"]


def test_future_perturbation_does_not_change_existing_cutoff():
    initial = event()
    future = event(at=100, seq=2, asks=[["0.91", "999"]], best_ask="0.91")
    mutated = deepcopy(future)
    mutated.update(asks=[["0.05", "1"]], best_ask="0.05")
    assert state([initial, future], 50) == state([initial, mutated], 50)


def test_updates_without_snapshot_never_prove_full_depth():
    r = event("price_change", price="0.6", size="12", side="SELL")
    assert not state([r], 10)["depth_valid"]


def test_absolute_update_overwrites_then_zero_removes():
    tape = [event(), event("price_change", 10, 2, price="0.55", size="3", side="SELL", best_ask="0.55"),
            event("price_change", 20, 3, price="0.55", size="2", side="SELL", best_ask="0.55"),
            event("price_change", 30, 4, price="0.55", size="0", side="SELL", best_ask="0.60")]
    assert levels(state(tape, 25), "asks")[Decimal("0.55")] == Decimal("2")
    got = state(tape, 35)
    assert Decimal("0.55") not in levels(got, "asks")
    assert got["depth_valid"]
    assert Decimal(got["best_ask"]) == Decimal("0.60")


def test_new_book_replaces_old_levels():
    tape = [event(), event(at=20, seq=2, bids=[["0.30", "2"]], asks=[["0.70", "3"]],
                           best_bid="0.30", best_ask="0.70")]
    got = state(tape, 25)
    assert levels(got, "bids") == {Decimal("0.30"): Decimal("2")}
    assert levels(got, "asks") == {Decimal("0.70"): Decimal("3")}


def test_same_millisecond_source_sequence_beats_input_order():
    first = event(at=10, seq=1)
    second = event("price_change", 10, 2, price="0.55", size="2", side="SELL", best_ask="0.55")
    assert state([first, second], 11) == state([second, first], 11)
    assert Decimal(state([second, first], 11)["best_ask"]) == Decimal("0.55")


def test_quote_only_does_not_assert_fill_capacity():
    got = state([event("best_bid_ask")], 5)
    assert got["quote_valid"]
    assert not got["depth_valid"]
    assert not got["coverage_verified"]


def test_new_quote_disagreement_invalidates_old_depth():
    tape = [event(), event("best_bid_ask", 10, 2, best_ask="0.50")]
    got = state(tape, 15)
    assert got["quote_valid"]
    assert not got["depth_valid"]


def test_fresh_quote_cannot_refresh_stale_depth():
    tape = [event(), event("best_bid_ask", 70000, 2)]
    got = state(tape, 70005, max_quote_age_ms=60000)
    assert got["quote_valid"]
    assert not got["depth_valid"]


def test_quote_staleness_is_explicit():
    got = state([event("best_bid_ask")], 60002, max_quote_age_ms=60000)
    assert not got["quote_valid"]


@pytest.mark.parametrize("bid,ask", [("0.7", "0.6"), ("0.6", "0.6"), ("-0.1", "0.6"), ("0.4", "1.1")])
def test_invalid_quotes_cannot_be_valid(bid, ask):
    r = event("best_bid_ask", best_bid=bid, best_ask=ask)
    try:
        got = state([r], 5)
    except ValueError:
        return
    assert not got["quote_valid"]


def test_cross_witness_update_cannot_extend_old_single_clock_depth():
    tape = [event(), event("price_change", 10, 2, source_witness="b", price="0.55", size="3", side="SELL", best_ask="0.55")]
    try:
        got = state(tape, 15)
    except ValueError:
        return
    assert not got["depth_valid"]


def delay_spec():
    return {
        "schema": "prediction-lab/pendulum-delay-spec-v1",
        "delays_seconds": [5, 10, 30, 60], "clock_shifts_ms": [-1000, 0, 1000],
        "quantities": ["10", "100"], "friction_per_share": ["0", "0.005", "0.02"],
        "max_quote_age_ms": 60000,
        "events": [{"id": "synthetic-software-fixture", "release_utc": "2026-11-27T01:00:00Z",
                    "time_basis": "publisher_declared_historical", "source_url": "https://example.test/release",
                    "source_evidence": [{"artifact": "synthetic-fixture"}],
                    "markets": [{"market_id": "synthetic-contract", "condition_id": MARKET,
                                 "question": "Synthetic software fixture only?", "token_yes": "1", "token_no": "2",
                                 "outcome_implied_by_release": "YES", "historical_fee_status": "unknown"}]}],
    }


def valid_state(**kw):
    value = {"market_id": MARKET, "quote_valid": True, "depth_valid": True,
             "best_bid": "0.40", "best_ask": "0.60", "bids": [["0.40", "100"]],
             "asks": [["0.60", "3"], ["0.70", "2"]], "reasons": [],
             "coverage_verified": False}
    value.update(kw)
    return value


def test_partial_displayed_depth_is_not_full_requested_capacity():
    result = study.walk_asks(valid_state(), "10")
    assert result["status"] == "partial_displayed_depth"
    assert Decimal(result["displayed_shares"]) == 5
    assert Decimal(result["unavailable_shares"]) == 5
    assert Decimal(result["gross_cost"]) == Decimal("3.20")
    assert Decimal(result["vwap"]) == Decimal("0.64")
    assert result["actual_fill"] is False


@pytest.mark.parametrize("quantity", ["0", "-1", "NaN", "Infinity"])
def test_displayed_depth_rejects_nonpositive_or_nonfinite_size(quantity):
    with pytest.raises(ValueError):
        study.walk_asks(valid_state(), quantity)


def test_quote_only_has_no_invented_depth_scenario():
    result = study.walk_asks(valid_state(depth_valid=False), "10")
    assert result["status"] == "unavailable"
    assert "displayed_shares" not in result


def test_depth_walk_does_not_mutate_shared_counterfactual_state():
    original = valid_state()
    before = deepcopy(original)
    one = study.walk_asks(original, "10")
    assert study.walk_asks(original, "10") == one
    assert original == before


def test_study_unknown_fees_never_turn_gross_discounts_into_net_profit():
    def replay(events, cutoffs, **kwargs):
        return [{"cutoff_ms": t, "tokens": {"1": valid_state(quote_received_ms=t - 2, quote_age_ms=2),
                                            "2": valid_state(quote_received_ms=t - 2, quote_age_ms=2)}} for t in cutoffs]
    result = study.evaluate(delay_spec(), [], replay)
    assert result["profitability_established"] is False
    assert result["paper_eligible"] is False
    assert result["actual_fills"] == result["real_orders"] == 0
    assert result["independent_announcements"] == 1
    assert all(r["net_profit"] is None and not r["executable_edge_verified"] for r in result["rows"])
    pre = [r for r in result["rows"] if r["delay_seconds"] < 0]
    assert all(r["conditional_gross_discount_per_share"] is None and not r["depth_scenarios"] for r in pre)
    positive = [r for r in result["rows"] if r["delay_seconds"] == 5 and r["outcome"] == "YES"]
    assert all(Decimal(r["conditional_gross_discount_per_share"]) == Decimal("0.40") for r in positive)


def test_study_rejects_locked_quote_from_adapter():
    def replay(events, cutoffs, **kwargs):
        return [{"cutoff_ms": t, "tokens": {"1": valid_state(best_bid="0.60", quote_received_ms=t - 2, quote_age_ms=2),
                                            "2": {}}} for t in cutoffs]
    with pytest.raises(ValueError):
        study.evaluate(delay_spec(), [], replay)


def test_study_does_not_relabel_missing_quotes_as_zero_opportunities():
    def replay(events, cutoffs, **kwargs):
        return [{"cutoff_ms": t, "tokens": {}} for t in cutoffs]
    result = study.evaluate(delay_spec(), [], replay)
    assert all(r["best_ask"] is None and r["conditional_gross_discount_per_share"] is None for r in result["rows"])
    assert all("no_recorded_quote" in r["reasons"] for r in result["rows"])
    assert all(s["valid_quotes"] == 0 and s["max_conditional_gross_discount"] is None for s in result["summary"])


def test_study_future_events_after_all_cutoffs_do_not_change_diagnostics():
    initial = event(at=-5000)
    future = event(at=400000, seq=2, best_ask="0.95", asks=[["0.95", "10"]])
    mutation = deepcopy(future)
    mutation.update(best_ask="0.05", asks=[["0.05", "10"]])
    assert study.evaluate(delay_spec(), [initial, future], p.replay_cutoffs) == study.evaluate(
        delay_spec(), [initial, mutation], p.replay_cutoffs)


def test_depth_walk_rejects_quotes_that_disagree_with_depth():
    with pytest.raises(ValueError):
        study.walk_asks(valid_state(best_ask="0.55"), "10")


def test_study_rejects_falsely_valid_future_received_quote():
    def replay(events, cutoffs, **kwargs):
        return [{"cutoff_ms": t, "tokens": {"1": valid_state(quote_received_ms=t + 1, quote_age_ms=-1)}} for t in cutoffs]
    with pytest.raises(ValueError):
        study.evaluate(delay_spec(), [], replay)


class FakeResponse:
    def __init__(self, body=b"", status=200, headers=None):
        self.body, self.status_code = body, status
        self.headers = headers or {"Content-Length": str(len(body))}

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"fixture HTTP {self.status_code}")

    def iter_content(self, size):
        yield self.body


class FakeSession:
    def __init__(self, routes):
        self.routes, self.calls = routes, []

    def get(self, url, **kwargs):
        self.calls.append(url)
        return self.routes.get(url, FakeResponse(status=404))


def archive_fixture(*, declared_parts=1, corrupt_data=False):
    stamp = HOUR.replace("/", "T")
    base = "https://archive.pendulumflow.com/v3.1/" + HOUR + "/"
    files = []
    routes = {}
    for role in ("lean", "provenance"):
        suffix = ".business" + (".p1" if declared_parts > 1 else "")
        suffix += ".provenance" if role == "provenance" else ""
        name = stamp + suffix + ".parquet"
        payload = b"PAR1"
        files.append({"category": "business", "sub_tag": None, "part": 1 if declared_parts > 1 else None,
                      "role": role, "file": name, "size": 4, "rows": 0,
                      "sha256": hashlib.sha256(payload).hexdigest()})
        routes["https://dl.pendulumflow.com/v3.1/" + HOUR + "/" + name] = FakeResponse(
            b"evil" if corrupt_data else payload)
    manifest = {"hour": HOUR, "layout_version": "v3.1-pair-4", "generation": "fixture",
                "primary_witness": "a", "files": files, "row_count": 0,
                "layout_split": {"parts": {"business": declared_parts}, "split": {"units": []}}}
    url = base + stamp + ".manifest.json"
    routes[url] = FakeResponse(json.dumps(manifest).encode())
    return routes, url


def test_download_rejects_missing_declared_partition_before_data_fetch(tmp_path):
    routes, manifest_url = archive_fixture(declared_parts=2)
    session = FakeSession(routes)
    with pytest.raises(ValueError):
        p.download_bundle(tmp_path / "missing-part", [HOUR], ["business"], token_pairs=PAIRS,
                          max_bytes=100000, session=session)
    assert session.calls == [manifest_url]


def test_download_refuses_redirect_to_unrelated_host(tmp_path):
    routes, manifest_url = archive_fixture()
    routes[manifest_url] = FakeResponse(status=302, headers={"Location": "https://unrelated.test/data"})
    session = FakeSession(routes)
    with pytest.raises(ValueError):
        p.download_bundle(tmp_path / "bad-redirect", [HOUR], ["business"], token_pairs=PAIRS,
                          max_bytes=100000, session=session)
    assert session.calls == [manifest_url]


def test_download_retains_failure_on_checksum_mismatch(tmp_path):
    routes, _ = archive_fixture(corrupt_data=True)
    destination = tmp_path / "corrupt"
    with pytest.raises(ValueError):
        p.download_bundle(destination, [HOUR], ["business"], token_pairs=PAIRS,
                          max_bytes=100000, session=FakeSession(routes))
    assert (destination / "failure.json").exists()
    assert not (destination / "bundle.json").exists()


def test_download_never_overwrites_existing_evidence(tmp_path):
    destination = tmp_path / "existing"
    destination.mkdir()
    original = destination / "evidence"
    original.write_bytes(b"original")
    session = FakeSession({})
    with pytest.raises(ValueError):
        p.download_bundle(destination, [HOUR], ["business"], token_pairs=PAIRS,
                          max_bytes=100000, session=session)
    assert original.read_bytes() == b"original"
    assert session.calls == []
