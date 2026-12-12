"""Independent v2 timing/identity witnesses; synthetic evidence, no returns search."""
from copy import deepcopy

import pytest

from terminal.prediction_lab import window2_books as b


def event(kind="book", at=100, **extra):
    return {"id": f"{kind}-{at}", "event_type": kind, "market_id": "m", "token_id": "y",
        "received_ms": at, "available_ms": at + 1, "exchange_ms": at - 1,
        "connection_id": "c", "source_sha256": "a" * 64, "clock_mode": "live_receipt",
        "sequence": at, "bids": [[".4", "100"]], "asks": [[".6", "100"]], **extra}


def metadata(at=80, status="active", **extra):
    return {"market_id": "m", "observed_ms": at, "available_ms": at + 1,
        "source_sha256": "b" * 64, "valid": status == "active",
        "eligibility_status": status, "eligibility_verified": status != "unknown", **extra}


def state(path="ws"):
    s = b._new("y")
    s.update(market_id="m", book_path=path)
    b.apply_metadata(s, metadata())
    return s


def checkpoint(at=100, **extra):
    return {"id": f"rest-{at}", "kind": "rest_snapshot", "market_id": "m", "token_id": "y",
        "received_ms": at, "available_ms": at + 1, "request_started_ms": at - 20,
        "exchange_ms": at - 1, "independent": True, "valid": True, "source_sha256": "c" * 64,
        "bids": [[".4", "100"]], "asks": [[".6", "100"]],
        "min_order_size": "5", "min_order_size_unit": "shares", "tick_size": ".01", **extra}


def view(s, cutoff):
    return b._observation(s, cutoff, require_metadata=True)


def test_transport_25_seconds_is_separate_from_five_second_depth():
    s = state()
    b._apply(s, [event()])
    at = 20100
    b._apply(s, [event("price_change", at, price=".4", size="110", side="BUY", best_bid=".4", best_ask=".6")])
    # Force only the transport clock back: this synthetic witness isolates the gate.
    s["feed_last_received_ms"] = 100
    assert view(s, 25101)["transport_fresh"] is True
    assert view(s, 25101)["depth_fresh"] is True
    assert view(s, 25101)["valid"] is True
    assert view(s, 25102)["transport_fresh"] is False
    assert view(s, 25102)["valid"] is False


def test_fresh_pong_never_refreshes_quote_or_depth():
    s = state()
    b._apply(s, [event()])
    b._apply(s, [event("heartbeat", 10000)])
    r = view(s, 10001)
    assert r["transport_fresh"] is True
    assert r["quote_received_ms"] == r["depth_received_ms"] == 100
    assert r["quote_fresh"] is False and r["depth_fresh"] is False and r["valid"] is False


def test_independent_rest_does_not_require_or_establish_websocket_continuity():
    s = state("rest")
    b._checkpoint(s, checkpoint())
    r = view(s, 101)
    assert r["valid"] is True and r["transport_fresh"] is None
    assert r["ws_continuity_proven"] is False and r["queue_continuity_proven"] is False
    assert r["book_path"] == "independent_rest_samples"
    assert b.observation_available(r) == 101


def test_rest_cannot_repair_websocket_gap():
    s = state()
    b._apply(s, [event()])
    b._quarantine(s, "explicit_recording_gap_requires_resync")
    s["gap_end_ms"] = 150
    b._checkpoint(s, checkpoint(200))
    assert view(s, 201)["valid"] is False
    assert s["depth_received_ms"] == 100


@pytest.mark.parametrize("changes", [
    {"valid": False}, {"token_id": "other"}, {"market_id": "other"},
    {"independent": False}, {"source_sha256": "bad"}, {"request_started_ms": 201},
    {"bids": [[".8", "1"]]}, {"exchange_ms": 2201},
])
def test_latest_invalid_rest_blocks_older_valid_sample(changes):
    s = state("rest")
    b._checkpoint(s, checkpoint())
    before = deepcopy(s["bids"]), deepcopy(s["asks"])
    b._checkpoint(s, checkpoint(200, **changes))
    assert view(s, 201)["valid"] is False
    assert (s["bids"], s["asks"]) == before


def test_older_conflicting_rest_never_rolls_depth_backward():
    s = state("rest")
    b._checkpoint(s, checkpoint(200, exchange_ms=190))
    b._checkpoint(s, checkpoint(300, exchange_ms=150, bids=[[".5", "100"]]))
    assert s["best_bid"] == b.dec(".4") and view(s, 301)["valid"] is False


@pytest.mark.parametrize("status", ["unknown", "paused"])
def test_metadata_recovery_requires_strictly_later_proven_response(status):
    s = state("rest")
    b._checkpoint(s, checkpoint())
    b.apply_metadata(s, metadata(150, status))
    assert view(s, 151)["valid"] is False
    b.apply_metadata(s, metadata(150))
    assert view(s, 152)["valid"] is False
    b.apply_metadata(s, metadata(200))
    assert view(s, 201)["valid"] is True
    # Unchanged body bytes are valid recovery evidence when receipt is genuinely later.
    assert s["metadata_source_sha256"] == "b" * 64


def test_request_failure_is_unknown_not_confirmed_pause():
    s = state("rest")
    b.apply_metadata(s, metadata(150, "unknown"))
    assert s["eligibility_unknown"] is True
    assert s.get("market_paused", False) is False


def test_terminal_resolution_cannot_reopen_on_metadata_or_book():
    s = state("rest")
    b._checkpoint(s, checkpoint())
    b.apply_metadata(s, metadata(150, "resolved"))
    b.apply_metadata(s, metadata(200))
    b._checkpoint(s, checkpoint(250))
    r = view(s, 251)
    assert r["valid"] is False and r["market_resolved"] is True


def test_future_metadata_does_not_validate_current_book():
    s = state("rest")
    b._checkpoint(s, checkpoint())
    b.apply_metadata(s, metadata(200))
    assert view(s, 150)["valid"] is False


def test_same_receipt_conflicting_metadata_fails_closed():
    s = state("rest")
    b._checkpoint(s, checkpoint())
    b.apply_metadata(s, metadata(150, source_sha256="d" * 64))
    b.apply_metadata(s, metadata(150, source_sha256="e" * 64))
    assert view(s, 151)["valid"] is False


def test_rejected_absolute_batch_cannot_partially_change_depth():
    s = state()
    b._apply(s, [event()])
    original = deepcopy(s["bids"]), deepcopy(s["asks"])
    updates = [event("price_change", 150, price=".45", size="10", side="BUY", best_bid=".45", best_ask=".6"),
        event("price_change", 150, price=".46", size="10", side="BUY", best_bid=".49", best_ask=".6")]
    b._apply(s, updates)
    assert (s["bids"], s["asks"]) == original
    assert view(s, 151)["valid"] is False


def test_complete_batch_accepts_true_intermediate_or_final_bba():
    s = state()
    b._apply(s, [event()])
    updates = [event("price_change", 150, price=".45", size="10", side="BUY", best_bid=".45", best_ask=".6"),
        event("price_change", 150, price=".46", size="10", side="BUY", best_bid=".46", best_ask=".6")]
    b._apply(s, updates)
    assert view(s, 151)["valid"] is True and s["best_bid"] == b.dec(".46")


def test_first_informative_event_remains_selected_even_if_execution_is_unavailable():
    from terminal.prediction_lab.window2_capture import eligible, selected_event
    candidate = {"original_source_verified": True, "is_correction": False, "is_backfill": False,
        "capture_trigger_eligible": True, "newly_excluded_market_ids": ["m"], "signals": {"m": "NO"},
        "report_id": "first", "book_valid": False, "fees_known": False}
    assert eligible(candidate, 900000, 0, 7200000, None)
    first = selected_event(candidate, 900000)
    assert not eligible({**candidate, "report_id": "second", "book_valid": True}, 950000, 0, 7200000, first)
    assert first["selected_window_end_ms"] - first["selected_window_start_ms"] == 2700000


@pytest.mark.parametrize("change", [{"signals": {}}, {"newly_excluded_market_ids": []},
    {"is_correction": True}, {"is_backfill": True}, {"capture_trigger_eligible": False},
    {"original_source_verified": False}])
def test_nonqualifying_source_updates_never_select_window(change):
    from terminal.prediction_lab.window2_capture import eligible
    candidate = {"original_source_verified": True, "is_correction": False, "is_backfill": False,
        "capture_trigger_eligible": True, "newly_excluded_market_ids": ["m"], "signals": {"m": "NO"}, **change}
    assert not eligible(candidate, 900000, 0, 7200000, None)


def envelope(seq, stream, value, at):
    return {"sequence": seq, "stream": stream, "value": value,
        "recorded_at": {"wall_ns": at * 1000000, "monotonic_ns": at * 1000000}}


def stream_replay(cutoffs):
    from terminal.prediction_lab.window2_replay import StreamReplay
    return StreamReplay({"markets": [{"id": "m", "tokens": {"YES": "y", "NO": "n"}}]},
        cutoffs, 0, max(cutoffs), anchor=1000)


def test_recorder_delay_does_not_backdate_or_rejuvenate_rest_evidence():
    r = stream_replay([101, 2000, 2001, 5101, 5102])
    r.consume(envelope(1, "settings", metadata(), 90))
    r.consume(envelope(2, "checkpoints", {**checkpoint(), "network_received_ms": 100}, 2000))
    out = r.finish()
    rows = {x["sampled_at_ms"]: x for x in out["observations"] if x["token_id"] == "y"}
    assert not rows[101]["valid"] and not rows[2000]["valid"]
    assert rows[2001]["valid"] and rows[2001]["quote_received_ms"] == 100
    assert rows[5101]["valid"] and not rows[5102]["valid"]


def test_stream_global_ws_gap_keeps_fresh_rest_diagnostic_available():
    r = stream_replay([201])
    r.consume(envelope(1, "settings", metadata(), 90))
    r.consume(envelope(2, "gaps", {"scope": "all", "start_ms": 100, "end_ms": 120}, 120))
    r.consume(envelope(3, "checkpoints", {**checkpoint(150), "network_received_ms": 150}, 160))
    out = r.finish()
    assert next(x for x in out["observations"] if x["token_id"] == "y")["valid"] is True
    assert next(x for x in out["ws_observations"] if x["token_id"] == "y")["valid"] is False
    assert out["gaps"] == [] and len(out["ws_gaps"]) == 1


def test_stream_latest_invalid_rest_remains_causally_invalid():
    r = stream_replay([200, 201])
    r.consume(envelope(1, "settings", metadata(), 90))
    r.consume(envelope(2, "checkpoints", {**checkpoint(), "network_received_ms": 100}, 110))
    r.consume(envelope(3, "checkpoints", {**checkpoint(190, valid=False), "network_received_ms": 190}, 200))
    rows = {x["sampled_at_ms"]: x for x in r.finish()["observations"] if x["token_id"] == "y"}
    assert rows[200]["valid"] and not rows[201]["valid"]


def test_stream_terminal_metadata_resolution_propagates_to_both_outcomes_and_paths():
    r = stream_replay([301])
    r.consume(envelope(1, "settings", metadata(), 90))
    r.consume(envelope(2, "settings", metadata(150, "resolved"), 160))
    r.consume(envelope(3, "settings", metadata(200), 210))
    r.consume(envelope(4, "checkpoints", {**checkpoint(250), "network_received_ms": 250}, 260))
    r.consume(envelope(5, "checkpoints", {**checkpoint(270, token_id="n"), "network_received_ms": 270}, 280))
    out = r.finish()
    for row in out["observations"] + out["ws_observations"]:
        assert row["market_resolved"] is True and row["valid"] is False


def weather_source():
    from terminal.prediction_lab import window2_sources as w
    return {"id": "fixture", "kind": "awc_metar_observation", "station": "RKSI", "city_date": "2026-11-29",
        "url": w.METAR_URLS["RKSI"]["json"], "raw_url": w.METAR_URLS["RKSI"]["raw"],
        "market_ids": ["9", "10", "11"], "brackets": [{"market_id": str(n), "lower": n, "upper": n} for n in (9, 10, 11)]}


def weather_ms(iso):
    from datetime import datetime
    return int(datetime.fromisoformat(iso.replace("Z", "+00:00")).timestamp() * 1000)


def weather_report(at="2026-11-28T22:30:00Z", temperature=10, suffix=""):
    from datetime import datetime, timezone
    stamp = datetime.fromtimestamp(weather_ms(at)/1000, timezone.utc).strftime("%d%H%M")
    return {"icaoId": "RKSI", "obsTime": weather_ms(at)//1000, "receiptTime": at,
        "metarType": "METAR", "rawOb": f"METAR RKSI {stamp}Z 32006KT CAVOK {temperature:02d}/00 Q1014 {suffix}".strip(),
        "temp": temperature}


def weather_response(provider, rows, at, *, raw=None, error=None):
    from terminal.prediction_lab import window2_sources as w, event_sources as e
    source = weather_source()
    urls = {x["id"]: x["url"] for x in w.feed_specs(source)}
    body = raw if raw is not None else (e.encode(rows) if provider == "awc_json" else
        ("\n".join(x["rawOb"] for x in rows) + "\n").encode())
    return {"body": body, "error": error, "receipt": {"url": urls[provider], "status": 503 if error else 200,
        "error": error, "body_sha256": e.digest(body), "headers": {"Cache-Control": "max-age=60"},
        "requested_at": {"wall_ns": (at-10)*1000000, "monotonic_ns": (at-10)*1000000},
        "received_at": {"wall_ns": at*1000000, "monotonic_ns": at*1000000}}}


def test_same_bulletin_identity_is_normalized_but_COR_remains_distinct():
    from terminal.prediction_lab import window2_sources as w
    now = weather_ms("2026-11-28T23:10:00Z")
    raw = weather_report()["rawOb"]
    a = w.report_fingerprint(raw, weather_source(), now)
    c = w.report_fingerprint("  " + raw.removeprefix("METAR ").replace(" ", "   ") + "=", weather_source(), now)
    assert a["report_key"] == c["report_key"] and a["raw_report_sha256"] != c["raw_report_sha256"]
    assert w.report_fingerprint(raw + " COR", weather_source(), now)["report_key"] != a["report_key"]


def test_first_seen_baseline_is_left_censored_and_cache_headers_do_not_prove_speed():
    from terminal.prediction_lab import window2_sources as w
    t = w.ComparisonTracker(weather_source())
    at = weather_ms("2026-11-28T23:10:00Z")
    first = t.observe("awc_raw", weather_response("awc_raw", [weather_report()], at))
    proof = first["comparison_rows"][0]["providers"]["awc_raw"]
    assert proof["first_seen_lower_ms"] is None and proof["left_censored"] is True
    assert proof["headers"]["Cache-Control"] == "max-age=60"
    assert first["state"]["global_first_publication_verified"] is False


def test_failed_source_poll_cannot_narrow_first_seen_interval():
    from terminal.prediction_lab import window2_sources as w
    t = w.ComparisonTracker(weather_source()); at = weather_ms("2026-11-28T23:10:00Z")
    old, new = weather_report(), weather_report("2026-11-28T23:00:00Z", 11)
    t.observe("awc_raw", weather_response("awc_raw", [old], at))
    bad = t.observe("awc_raw", weather_response("awc_raw", [], at+5000, error="HTTP 503"))
    assert bad["errors"]
    result = t.observe("awc_raw", weather_response("awc_raw", [old, new], at+10000))
    proof = next(x for x in result["comparison_rows"] if x["observed_ms"] == new["obsTime"]*1000)["providers"]["awc_raw"]
    assert proof["first_seen_lower_ms"] == at and proof["first_seen_upper_ms"] == at+10000
    assert proof["failed_polls_since_previous_success"] == 1


def test_malformed_success_body_cannot_claim_successful_absence_of_new_bulletin():
    from terminal.prediction_lab import window2_sources as w
    t = w.ComparisonTracker(weather_source()); at = weather_ms("2026-11-28T23:10:00Z")
    t.observe("awc_raw", weather_response("awc_raw", [weather_report()], at))
    bad = t.observe("awc_raw", weather_response("awc_raw", [], at+5000, raw=b"<html>temporarily unavailable</html>"))
    assert bad["errors"]
    assert bad["state"]["feeds"]["awc_raw"]["last_success_received_ms"] == at


@pytest.mark.parametrize("first", ["awc_json", "awc_raw"])
def test_primary_generation_requires_matching_json_and_raw_in_either_arrival_order(first):
    from terminal.prediction_lab import window2_sources as w
    t = w.ComparisonTracker(weather_source()); at = weather_ms("2026-11-28T23:10:00Z")
    old, new = weather_report(), weather_report("2026-11-28T23:00:00Z", 11)
    for i, provider in enumerate(("awc_json", "awc_raw")):
        assert not t.observe(provider, weather_response(provider, [old], at+i))["candidates"]
    other = "awc_raw" if first == "awc_json" else "awc_json"
    early = t.observe(first, weather_response(first, [old, new], at+5000))
    assert not early["candidates"]
    later = t.observe(other, weather_response(other, [old, new], at+5010))
    assert len(later["candidates"]) == 1
    candidate = later["candidates"][0]
    assert candidate["signals"] == {"10": "NO"} and candidate["capture_trigger_eligible"] is True
    assert candidate["source_available_ms"] > at+5010


def test_warmup_exclusion_never_becomes_fresh_again_when_body_repeats():
    from terminal.prediction_lab import window2_sources as w
    t = w.ComparisonTracker(weather_source()); at = weather_ms("2026-11-28T23:10:00Z")
    old, new = weather_report(), weather_report("2026-11-28T23:00:00Z", 11)
    for i, provider in enumerate(("awc_json", "awc_raw")):
        t.observe(provider, weather_response(provider, [old], at+i))
    for i, provider in enumerate(("awc_json", "awc_raw")):
        r = t.observe(provider, weather_response(provider, [old, new], at+5000+i))
    assert r["candidates"][0]["signals"] == {"10": "NO"}
    for i, provider in enumerate(("awc_json", "awc_raw")):
        assert not t.observe(provider, weather_response(provider, [old, new], at+905000+i))["candidates"]


@pytest.mark.parametrize("received,recorded,requested", [
    ((1000, 1000), (1001, 1302), (900, 900)),
    ((1000, 1301), (1001, 1302), (900, 900)),
    ((1000, 1000), (999, 1001), (900, 900)),
    ((1000, 1000), (1001, 1001), (1001, 900)),
    ((1000, 1000), (1001, 1001), (900, 1001)),
])
def test_original_network_clocks_cannot_hide_behind_valid_recorder_clock(received, recorded, requested):
    from terminal.prediction_lab.window2_replay import validate_network_clocks
    def stamp(values): return {"wall_ns": values[0]*1000000, "monotonic_ns": values[1]*1000000}
    with pytest.raises(ValueError):
        validate_network_clocks(stamp(received), stamp(recorded), stamp(requested))


def test_network_clock_fixed_offset_and_queue_delay_are_allowed_without_retiming():
    from terminal.prediction_lab.window2_replay import validate_network_clocks
    stamp = lambda ms: {"wall_ns": ms*1000000, "monotonic_ns": (ms+50000)*1000000}
    assert validate_network_clocks(stamp(1100), stamp(8000), stamp(1000)) is None


def test_missing_first_selection_cannot_be_replaced_by_later_candidate(tmp_path):
    from terminal.prediction_lab.window2_replay import SourceAudit
    from terminal.prediction_lab.window2_capture import selected_event
    inspection = {"header": {"metadata": {"selection": {"sources": [weather_source()],
        "markets": [{"id": "m", "tokens": {"YES": "y", "NO": "n"}}]}}},
        "manifest": {"summary": {"started_ms": 0, "absolute_end_ms": 7200000}}}
    audit = SourceAudit(tmp_path, inspection)
    first = {"original_source_verified": True, "is_correction": False, "is_backfill": False,
        "capture_trigger_eligible": True, "newly_excluded_market_ids": ["m"], "signals": {"m": "NO"},
        "report_id": "first", "source_available_ms": 900000}
    second = {**first, "report_id": "second", "source_available_ms": 950000}
    audit.candidates = [first, second]
    audit.consume(envelope(1, "source_candidates", first, 900000))
    audit.consume(envelope(2, "source_candidates", second, 950000))
    assert audit.expected["report_id"] == "first"
    with pytest.raises(ValueError, match="first eligible"):
        audit.consume(envelope(3, "selected_event", selected_event(second, 950001), 950002))
