"""Adversarial paper/provider fixtures; no production mutations or market evidence."""
from datetime import datetime, timedelta, timezone
from pathlib import Path
import copy
import json
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from terminal.store import Store
from terminal.paper import PaperEngine
from terminal.markets import MarketData, atomic_json, iso, number
from terminal.market_tools import MarketTools
from test_paper import Feed, setup
from test_queue import spec
from test_markets import yahoo, NOW
from test_market_tools import FixtureMarkets, price_alert


def configured_case(tmp_path, *, cost=100, kind="buy_hold", lookback=2):
    store = Store(tmp_path)
    job = store.submit({"title": "Deep software fixture", "description": "Accounting regression"})
    store.claim("researcher", "research", job["id"])
    rules = spec()
    rules.update(strategy_id=kind, cost_bps=cost, parameters={"lookback": lookback} if kind == "sma_trend" else {})
    store.update_job(job["id"], "ready_to_build", {"spec": rules}, "research")
    store.claim("builder", "builder", job["id"])
    source = Path(__file__).resolve().parents[1] / "strategies" / kind / "v1/strategy.py"
    version = store.add_version(job["id"], "builder", source)
    store.update_job(job["id"], "validating", {}, "builder")
    run = store.launch_run(version["id"], "builder")
    store.finish_run(run["id"], {"software_checks": [{"name": "Fixture only", "passed": True}]})
    feed = Feed()
    clock = [datetime(2026, 11, 23, 10, tzinfo=timezone.utc)]
    return store, version, feed, clock, PaperEngine(store, feed, clock[0].isoformat(), lambda: clock[0])


def test_full_long_does_not_sell_to_reserve_a_second_fee(tmp_path):
    _, version, feed, clock, engine = configured_case(tmp_path)
    account = engine.create("Flat market", version["id"], 1010)
    for day in ("2026-11-23", "2026-11-24", "2026-11-25"):
        feed.add(day, 100)
        clock[0] = datetime.fromisoformat(day + "T21:10:00+00:00")
        engine.tick()
    result = engine.account(account["id"])
    assert result["positions"] == {"SPY": 10}
    assert result["cash"] == 0
    assert result["summary"]["costs"] == 10
    assert len([e for e in result["events"] if e["kind"] == "fill"]) == 1


@pytest.mark.parametrize("metadata", [{"stale": True}, {"refresh_error": "Provider unavailable"}, {"status": "failed"}])
def test_unhealthy_source_cannot_record_new_decision(tmp_path, metadata):
    _, version, feed, _, engine = setup(tmp_path)
    original = feed.instrument
    feed.instrument = lambda symbol: {**original(symbol), **metadata}
    account = engine.create("Source gate", version["id"], 1000)
    assert account["pending"] is None and account["last_observation"] is None
    assert account["cash"] == 1000
    assert "Blocked" in account["summary"]["status"]


@pytest.mark.parametrize("changes", [
    {"available_at": "2026-11-24T21:05:00Z"},
    {"available_at": "2026-11-20T20:00:00Z"},
    {"available_at": "2026-11-20T21:05:00"},
    {"close": float("nan")}, {"close": -1}, {"dividend": -1}, {"split": -1},
])
def test_invalid_or_unavailable_completed_input_is_not_consumed(tmp_path, changes):
    _, version, feed, _, engine = setup(tmp_path)
    feed.rows[-1].update(changes)
    account = engine.create("Input gate", version["id"], 1000)
    assert account["pending"] is None and account["last_observation"] is None
    assert not any(e["kind"] in {"fill", "mark", "decision"} for e in account["events"])


def test_future_input_later_becomes_usable_without_retrospective_fill(tmp_path):
    _, version, feed, clock, engine = setup(tmp_path)
    account = engine.create("Availability", version["id"], 1000)
    feed.add("2026-11-23", 100)
    feed.rows[-1]["available_at"] = "2026-11-24T21:05:00Z"
    clock[0] = datetime(2026, 11, 23, 21, 10, tzinfo=timezone.utc)
    engine.tick()
    blocked = engine.account(account["id"])
    assert blocked["positions"] == {} and blocked["cash"] == 1000
    clock[0] = datetime(2026, 11, 24, 21, 10, tzinfo=timezone.utc)
    engine.tick()
    result = engine.account(account["id"])
    assert result["positions"] == {} and not any(e["kind"] == "fill" for e in result["events"])
    assert any(e["kind"] == "missed_run" for e in result["events"])
    assert result["pending"]["input_available_at"] == "2026-11-24T21:05:00+00:00"


def test_revision_does_not_silently_rewrite_recorded_equity(tmp_path):
    _, version, feed, clock, engine = setup(tmp_path)
    account = engine.create("Revised close", version["id"], 1000)
    feed.add("2026-11-23", 100)
    clock[0] = datetime(2026, 11, 23, 21, 10, tzinfo=timezone.utc)
    engine.tick()
    before = engine.account(account["id"])
    feed.rows[-1]["close"] = 110
    engine.tick()
    after = engine.account(account["id"])
    assert after["cash"] == before["cash"] and after["summary"]["equity"] == before["summary"]["equity"]
    assert "revised" in after["summary"]["status"]
    assert [e for e in after["events"] if e["kind"] == "mark"] == [e for e in before["events"] if e["kind"] == "mark"]


def test_equivalent_timezone_spelling_is_not_a_new_or_revised_close(tmp_path):
    _, version, feed, _, engine = setup(tmp_path)
    account = engine.create("Timestamp normalisation", version["id"], 1000)
    feed.rows[-1]["observed_at"] = "2026-11-20T16:00:00-05:00"
    engine.tick()
    after = engine.account(account["id"])
    assert after["summary"]["equity"] == 1000
    assert after["last_observation"] == account["last_observation"]
    assert not any(e["kind"] == "error" for e in after["events"])


def test_duplicate_start_does_not_replace_a_recorded_pending_order(tmp_path):
    _, version, _, clock, engine = setup(tmp_path)
    account = engine.create("Repeated control", version["id"], 1000)
    clock[0] += timedelta(minutes=20)
    restarted = engine.control(account["id"], "start")
    assert restarted["pending"] == account["pending"]
    assert restarted["events"] == account["events"]


def test_tick_error_cannot_mutate_concurrently_stopped_account(tmp_path):
    _, version, feed, _, engine = setup(tmp_path)
    account = engine.create("Stop race", version["id"], 1000)
    stopped = []
    def stop_then_fail(symbol):
        stopped.append(engine.control(account["id"], "stop"))
        raise OSError("Source failed after account stopped")
    feed.instrument = stop_then_fail
    engine.tick(account["id"])
    assert engine.account(account["id"]) == stopped[0]


def test_raw_share_split_preserves_sma_signal_but_vendor_basis_is_blocked(tmp_path):
    _, version, feed, clock, engine = configured_case(tmp_path, cost=0, kind="sma_trend")
    feed.rows = []
    feed.add("2026-11-19", 100)
    feed.add("2026-11-20", 102)
    account = engine.create("Raw split fixture", version["id"], 1000)
    feed.add("2026-11-23", 52)
    feed.rows[-1]["split"] = 2
    clock[0] = datetime(2026, 11, 23, 21, 10, tzinfo=timezone.utc)
    engine.tick()
    after = engine.account(account["id"])
    assert after["pending"]["target_weight"] == 1  # split-neutral total return: 100,102,104
    original = feed.instrument
    feed.instrument = lambda symbol: {**original(symbol), "price_basis": "vendor_split_adjusted"}
    engine.tick()
    assert "split-basis adapter" in engine.account(account["id"])["summary"]["status"]


def test_fractional_split_entitlement_does_not_invent_cash_in_lieu(tmp_path):
    _, version, feed, clock, engine = setup(tmp_path)
    account = engine.create("Fractional reverse split", version["id"], 1000)
    feed.add("2026-11-23", 100)
    clock[0] = datetime(2026, 11, 23, 21, 10, tzinfo=timezone.utc)
    engine.tick()
    before = engine.account(account["id"])
    feed.add("2026-11-24", 200)
    feed.rows[-1]["split"] = .5
    clock[0] = datetime(2026, 11, 24, 21, 10, tzinfo=timezone.utc)
    engine.tick()
    after = engine.account(account["id"])
    assert after["positions"] == before["positions"] and after["cash"] == before["cash"]
    assert "cash-in-lieu" in after["summary"]["status"]


def test_alerts_require_a_verified_gap_check(tmp_path):
    feed = FixtureMarkets()
    tools = MarketTools(Store(tmp_path), feed)
    feed.data["SPY"]["monitoring_quality"]["gap_check"] = "not_available"
    alert = tools.create_alert(price_alert())
    assert alert["status"] == "unverified"
    feed.advance("2026-11-23", 110)
    assert tools.evaluate()["triggered"] == 0
    feed.data["SPY"]["monitoring_quality"]["gap_check"] = "verified"
    assert tools.evaluate()["triggered"] == 0
    feed.advance("2026-11-24", 100)
    assert tools.evaluate()["triggered"] == 0
    feed.advance("2026-11-25", 110)
    assert tools.evaluate()["triggered"] == 1


def test_extreme_finite_pair_values_do_not_overflow_worker(tmp_path):
    feed = FixtureMarkets()
    for row, close in zip(feed.data["IWM"]["monitoring_history"], (50, 51, 52, 53, 54)):
        row["close"] = close
    tools = MarketTools(Store(tmp_path), feed)
    pair = tools.pair(beta=1e307, window=5)
    assert pair["status"] == "ready" and pair["latest"]["zscore"] is not None
    json.dumps(pair, allow_nan=False)


def test_split_basis_ambiguity_blocks_alert_crossings(tmp_path):
    feed = FixtureMarkets()
    tools = MarketTools(Store(tmp_path), feed)
    alert = tools.create_alert(price_alert())
    feed.advance("2026-11-23", 110)
    feed.data["SPY"]["monitoring_quality"]["split_basis"] = "review_required"
    assert tools.evaluate()["triggered"] == 0
    assert tools._get(alert["id"])["status"] == "corporate_action_review"


def test_current_feed_survives_missing_archive_and_invalid_freshness(tmp_path, monkeypatch):
    import terminal.markets as module
    monkeypatch.setattr(module, "WATCHLIST", ["SPY"])
    market = MarketData(tmp_path / "terminal", clock=lambda: NOW)
    current = market._parse_yahoo(yahoo(), {"fetched_at": iso(NOW), "url": "https://example.test"}, "SPY")
    atomic_json(market.cache / "etf-monitoring.json", {"SPY": current})
    detail = market.instrument("SPY")
    assert detail["price"] == 103 and not detail["stale"]
    assert detail["research_history"] == [] and detail["research_error"]
    assert market.overview()["catalogue"][0]["status"] == "unavailable"
    current["monitoring_history"][-1]["split"] = 2
    atomic_json(market.cache / "etf-monitoring.json", {"SPY": current})
    assert market.instrument("SPY")["monitoring_quality"]["split_basis"] == "review_required"
    for invalid in (None, "invalid", iso(NOW + timedelta(days=1))):
        current["fetched_at"] = invalid
        atomic_json(market.cache / "etf-monitoring.json", {"SPY": current})
        assert market.instrument("SPY")["stale"]
    assert number(True) is None
