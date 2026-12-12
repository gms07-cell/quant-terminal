"""Software-only fixtures: pair arithmetic and alert state, not investment evidence."""
import copy
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
import json
import math
import statistics

import pytest

from terminal.market_tools import MarketTools
from terminal.markets import MarketData, atomic_json, iso
from terminal.store import Store


DAYS = ["2026-11-16", "2026-11-17", "2026-11-18", "2026-11-19", "2026-11-20"]


def bar(day, close, **extra):
    return dict({"date": day, "close": close, "complete": True,
                 "observed_at": day + "T21:00:00Z", "available_at": day + "T21:05:00Z"}, **extra)


class FixtureMarkets:
    def __init__(self):
        self.now = datetime(2026, 11, 20, 22, tzinfo=timezone.utc)
        self.clock = lambda: self.now
        self.data = {}
        for symbol, prices in (("SPY", [100, 101, 102, 103, 104]), ("IWM", [50] * 5)):
            self.data[symbol] = {"symbol": symbol, "status": "delayed", "stale": False, "research_only": False,
                "source": "https://example.test/software-fixture", "source_name": "Software fixture",
                "provenance": {"sha256": "fixture-only", "fetched_at": iso(self.now)},
                "observed_at": DAYS[-1] + "T21:00:00Z", "fetched_at": iso(self.now),
                "monitoring_history": [bar(day, price) for day, price in zip(DAYS, prices)],
                "monitoring_quality": {"missing_sessions": [], "gap_check": "verified"},
                "research_history": [{"date": "2023-12-28", "close": 40}, {"date": "2023-12-29", "close": 41}],
                "research_coverage": {"start": "2023-12-28", "end": "2023-12-29", "rows": 2,
                                      "path": "/software-fixture/archive.csv", "sha256": "archive-fixture"}}

    def instrument(self, symbol):
        return copy.deepcopy(self.data[symbol])

    def advance(self, day, left, right=50, **extra):
        self.now = datetime.fromisoformat(day + "T22:00:00+00:00")
        for symbol, price in (("SPY", left), ("IWM", right)):
            item = self.data[symbol]
            item["monitoring_history"].append(bar(day, price, **extra))
            item.update(observed_at=day + "T21:00:00Z", fetched_at=iso(self.now))


@pytest.fixture
def tools(tmp_path):
    markets = FixtureMarkets()
    return MarketTools(Store(tmp_path / "terminal"), markets)


def price_alert(**extra):
    return dict({"name": "SPY close crossing", "metric": "price", "left": "SPY",
                 "direction": "above", "threshold": 105}, **extra)


def test_pair_exact_log_definition_sample_zscore_and_causality(tools):
    for row, value in zip(tools.markets.data["SPY"]["monitoring_history"], range(1, 6)):
        row["close"] = math.exp(value)
    for row in tools.markets.data["IWM"]["monitoring_history"]:
        row["close"] = math.e
    result = tools.pair(beta=2, window=3)
    assert [row["spread"] for row in result["rows"]] == pytest.approx([-1, 0, 1, 2, 3])
    assert [row["zscore"] for row in result["rows"][:2]] == [None, None]
    assert [row["zscore"] for row in result["rows"][2:]] == pytest.approx([1, 1, 1])
    assert result["status"] == "ready"
    assert result["sources"]["left"]["provenance"]["sha256"] == "fixture-only"
    # Future perturbation cannot change values or the window on earlier dates.
    tools.markets.data["SPY"]["monitoring_history"][-1]["close"] = 1e8
    changed = tools.pair(beta=2, window=3)
    assert changed["rows"][:-1] == result["rows"][:-1]


def test_common_dates_only_and_gap_visibility(tools):
    tools.markets.data["IWM"]["monitoring_history"].pop(2)
    result = tools.pair(window=3)
    assert [row["date"] for row in result["rows"]] == [DAYS[0], DAYS[1], DAYS[3], DAYS[4]]
    assert result["quality"]["left_only_dates"] == [DAYS[2]]
    assert result["status"] == "gapped"
    last = result["rows"][-1]
    trailing = [row["spread"] for row in result["rows"][-3:]]
    assert last["zscore"] == pytest.approx((last["spread"] - statistics.mean(trailing)) / statistics.stdev(trailing))
    tools.markets.data["IWM"]["monitoring_history"].pop()
    assert tools.pair(window=2)["status"] == "unaligned"


def test_missing_incomplete_invalid_and_duplicate_rows_are_not_filled(tools):
    tools.markets.data["IWM"]["monitoring_history"][-1]["complete"] = False
    result = tools.pair(window=2)
    assert result["status"] == "incomplete"
    assert result["latest"]["date"] == DAYS[-2]
    assert "Incomplete" in result["quality"]["excluded_rows"][0]["reason"]
    tools.markets.data["IWM"]["monitoring_history"][-1].update(complete=True, close=0)
    assert tools.pair()["status"] == "invalid_data"
    tools.markets.data["IWM"]["monitoring_history"][-1]["close"] = float("nan")
    json.dumps(tools.pair(), allow_nan=False)
    tools.markets.data["IWM"]["monitoring_history"][-1]["close"] = 50
    tools.markets.data["IWM"]["monitoring_history"].append(copy.deepcopy(tools.markets.data["IWM"]["monitoring_history"][-1]))
    assert tools.pair()["latest"]["date"] == DAYS[-2]
    assert any("Duplicate" in e["reason"] for e in tools.pair()["quality"]["excluded_rows"])


def test_archive_and_current_are_separate_and_sealed_rows_rejected(tools):
    archive = tools.pair(mode="archive", window=2)
    assert archive["status"] == "historical"
    assert all(row["date"] < "2024-01-01" and row["available_at"] is None for row in archive["rows"])
    current = tools.pair(window=2)
    assert all(row["date"] >= "2026-01-01" for row in current["rows"])
    for symbol in ("SPY", "IWM"):
        tools.markets.data[symbol]["monitoring_history"].append(bar("2025-12-30", 1))
    assert tools.pair()["status"] == "invalid_data"
    assert len(tools.pair()["rows"]) == len(DAYS)
    tools.markets.data["SPY"]["monitoring_history"] = []
    assert tools.pair()["rows"] == []  # Never fall back to the archive.


def test_available_at_includes_all_zscore_inputs_and_market_time(tools):
    # A correction to an older input becomes available after the latest close.
    tools.markets.data["SPY"]["monitoring_history"][-2]["available_at"] = "2026-11-20T21:45:00Z"
    pair = tools.pair(window=3)
    assert pair["latest"]["spread_available_at"] == "2026-11-20T21:05:00Z"
    assert pair["latest"]["available_at"] == "2026-11-20T21:45:00Z"
    assert pair["latest"]["observed_at"] == "2026-11-20T21:00:00Z"
    tools.markets.data["SPY"]["monitoring_history"][-1]["available_at"] = "2026-11-20T20:00:00Z"
    assert tools.pair()["status"] == "invalid_data"


def test_zero_variance_and_insufficient_window_are_explicit(tools):
    for row in tools.markets.data["SPY"]["monitoring_history"]:
        row["close"] = 100
    assert tools.pair(window=2)["latest"]["zscore"] is None
    assert tools.pair(window=2)["quality"]["zscore_ready"] is False
    assert tools.pair(window=20)["status"] == "warming_up"
    alert = tools.create_alert({"name": "Warmup", "metric": "pair_zscore", "left": "SPY", "right": "IWM", "direction": "above", "threshold": 1, "window": 20})
    assert alert["baseline_pending"] is True
    assert tools.evaluate()["skipped"] == 1


@pytest.mark.parametrize("kwargs", [
    {"left": "UNKNOWN"}, {"left": "SPY", "right": "spy"}, {"right": "POLY:123"},
    {"beta": "nan"}, {"beta": float("inf")}, {"beta": True},
    {"window": 1}, {"window": 261}, {"window": 2.5}, {"window": False}, {"mode": "joined"},
])
def test_pair_validation(tools, kwargs):
    with pytest.raises(ValueError):
        tools.pair(**kwargs)


@pytest.mark.parametrize("changes", [
    {"name": " "}, {"name": "x" * 121}, {"metric": "prediction"}, {"metric": []},
    {"direction": "over"}, {"direction": []}, {"left": "QQQ"}, {"right": "IWM"},
    {"threshold": "nan"}, {"threshold": True}, {"threshold": -1},
    {"window": 1.1}, {"beta": float("inf")}, {"send_email": True},
])
def test_alert_validation(tools, changes):
    with pytest.raises(ValueError):
        tools.create_alert(price_alert(**changes))
    assert tools.alerts() == []


def test_creation_baseline_future_crossing_dedup_and_restart(tools):
    alert = tools.create_alert(price_alert())
    assert alert["condition_state"] is False
    assert tools.evaluate()["triggered"] == 0
    tools.markets.advance("2026-11-23", 106)
    assert tools.evaluate()["triggered"] == 1
    assert tools.evaluate()["triggered"] == 0
    # Reopening the service uses durable baseline and unique observation keys.
    restarted = MarketTools(Store(tools.store.root), tools.markets)
    assert restarted.evaluate()["triggered"] == 0
    tools.markets.advance("2026-11-24", 107)
    assert restarted.evaluate()["triggered"] == 0
    tools.markets.advance("2026-11-25", 104)
    assert restarted.evaluate()["triggered"] == 0
    tools.markets.advance("2026-11-27", 108)
    assert restarted.evaluate()["triggered"] == 1
    events = restarted.events()
    assert len(events) == 2
    assert events[0]["observation"] == "2026-11-27"
    assert events[0]["previous_observation"] == "2026-11-25"
    assert len([event for event in tools.store.events() if event["kind"] == "alert_triggered"]) == 2
    json.dumps({"alerts": restarted.alerts(), "events": events}, allow_nan=False)


def test_already_satisfied_baseline_never_triggers_at_creation(tools):
    alert = tools.create_alert(price_alert(threshold=100))
    assert alert["condition_state"] is True
    tools.markets.advance("2026-11-23", 106)
    assert tools.evaluate()["triggered"] == 0
    tools.markets.advance("2026-11-24", 99)
    tools.evaluate()
    tools.markets.advance("2026-11-25", 101)
    assert tools.evaluate()["triggered"] == 1


def test_below_threshold_is_strict_and_equality_rearms(tools):
    tools.create_alert(price_alert(direction="below", threshold=103))
    tools.markets.advance("2026-11-23", 103)
    assert tools.evaluate()["triggered"] == 0
    tools.markets.advance("2026-11-24", 102)
    assert tools.evaluate()["triggered"] == 1


def test_pause_resume_baseline_and_archive_preserve_history(tools):
    alert = tools.create_alert(price_alert())
    tools.control_alert(alert["id"], "pause")
    tools.markets.advance("2026-11-23", 106)
    assert tools.evaluate() == {"evaluated": 0, "triggered": 0, "skipped": 0, "events": []}
    resumed = tools.control_alert(alert["id"], "resume")
    assert resumed["condition_state"] is True
    assert tools.evaluate()["triggered"] == 0
    tools.markets.advance("2026-11-24", 104)
    tools.evaluate()
    tools.markets.advance("2026-11-25", 107)
    assert tools.evaluate()["triggered"] == 1
    archived = tools.control_alert(alert["id"], "delete")
    assert archived["state"] == "archived"
    assert len(tools.events()) == 1
    assert tools.alerts()[0]["state"] == "archived"
    assert tools.evaluate()["evaluated"] == 0
    with pytest.raises(ValueError, match="Archived"):
        tools.control_alert(alert["id"], "resume")
    with pytest.raises(KeyError):
        tools.control_alert("unknown", "pause")


def test_stale_failed_missing_and_incomplete_data_skip_and_rebaseline(tools):
    tools.create_alert(price_alert())
    tools.markets.data["SPY"]["stale"] = True
    assert tools.alerts()[0]["status"] == "stale"  # Read-time check without evaluation.
    assert tools.evaluate()["skipped"] == 1
    tools.markets.data["SPY"]["stale"] = False
    tools.markets.advance("2026-11-23", 106)
    assert tools.evaluate()["triggered"] == 0  # Cannot reconstruct a crossing during the gap.
    tools.markets.data["SPY"]["refresh_error"] = "Fixture provider unavailable"
    assert tools.evaluate()["skipped"] == 1
    assert tools.alerts()[0]["source_error"] == "Fixture provider unavailable"
    del tools.markets.data["SPY"]["refresh_error"]
    tools.markets.advance("2026-11-24", 104, complete=False)
    assert tools.evaluate()["skipped"] == 1
    assert tools.alerts()[0]["status"] == "incomplete"
    tools.markets.data["SPY"]["monitoring_history"] = []
    assert tools.evaluate()["skipped"] == 1
    assert "not a fallback" in tools.alerts()[0]["source_error"]
    assert tools.events() == []


def test_same_date_revisions_and_old_newly_imported_bars_never_trigger(tools):
    # Latest available fixture bar is Nov 19, but creation is after Nov 20 close.
    for item in tools.markets.data.values():
        item["monitoring_history"].pop()
    tools.create_alert(price_alert(threshold=104))
    for symbol, price in (("SPY", 106), ("IWM", 50)):
        tools.markets.data[symbol]["monitoring_history"].append(bar("2026-11-20", price))
    assert tools.evaluate()["triggered"] == 0  # Market close predates creation.
    tools.markets.data["SPY"]["monitoring_history"][-1]["close"] = 103
    tools.evaluate()
    tools.markets.data["SPY"]["monitoring_history"][-1]["close"] = 107
    assert tools.evaluate()["triggered"] == 0  # Same date is a revision, not a crossing.
    assert tools.events() == []


def test_incomplete_next_session_keeps_prior_completed_baseline(tools):
    tools.create_alert(price_alert())
    tools.markets.advance("2026-11-23", 106, complete=False)
    assert tools.evaluate()["skipped"] == 1
    alert = tools.alerts()[0]
    assert alert["status"] == "incomplete"
    assert alert["baseline_pending"] is False
    assert alert["baseline_observation"] == "2026-11-20"
    tools.markets.data["SPY"]["monitoring_history"][-1]["complete"] = True
    assert tools.evaluate()["triggered"] == 1


def test_creation_during_partial_session_baselines_previous_completed_close(tools):
    tools.markets.advance("2026-11-23", 106, complete=False)
    tools.markets.now = datetime(2026, 11, 23, 20, tzinfo=timezone.utc)
    alert = tools.create_alert(price_alert())
    assert alert["baseline_observation"] == "2026-11-20"
    assert alert["baseline_pending"] is False
    tools.markets.now = datetime(2026, 11, 23, 22, tzinfo=timezone.utc)
    tools.markets.data["SPY"]["monitoring_history"][-1]["complete"] = True
    assert tools.evaluate()["triggered"] == 1


def test_concurrent_evaluators_insert_one_durable_event(tools):
    tools.create_alert(price_alert())
    other_worker = MarketTools(Store(tools.store.root), tools.markets)
    tools.markets.advance("2026-11-23", 106)
    with ThreadPoolExecutor(max_workers=2) as workers:
        results = list(workers.map(lambda worker: worker.evaluate(), [tools, other_worker]))
    assert sum(result["triggered"] for result in results) == 1
    assert len(tools.events()) == 1
    assert len([event for event in tools.store.events() if event["kind"] == "alert_triggered"]) == 1


def test_pair_spread_and_pair_zscore_alerts_are_observation_based(tools):
    spread = tools.create_alert({"name": "Pair spread", "metric": "pair_spread", "left": "SPY", "right": "IWM",
                                "direction": "above", "threshold": math.log(105 / 50), "window": 20})
    assert spread["status"] == "watching"  # Spread does not need z-score warm-up.
    zscore = tools.create_alert({"name": "Pair z", "metric": "pair_zscore", "left": "SPY", "right": "IWM",
                                "direction": "above", "threshold": 1.1, "window": 3})
    assert zscore["condition_state"] is False
    tools.markets.advance("2026-11-23", 200)
    result = tools.evaluate()
    assert result["triggered"] == 2
    assert {event["metric"] for event in result["events"]} == {"pair_spread", "pair_zscore"}
    tools.markets.data["IWM"]["monitoring_quality"]["missing_sessions"] = [DAYS[2]]
    assert tools.evaluate()["skipped"] == 2


def test_real_marketdata_adapter_provenance_hash_boundary_and_no_network(tmp_path):
    root = tmp_path / "terminal"
    archive = root.parent / "data/raw/yahoo_2011-01-01_2024-01-01"
    archive.mkdir(parents=True)
    for symbol, price in (("SPY", 100), ("IWM", 50)):
        raw = ("Date,Open,High,Low,Close,Volume\n" +
               f"2023-12-28,{price},{price},{price},{price},100\n" +
               f"2023-12-29,{price + 1},{price + 1},{price + 1},{price + 1},100\n").encode()
        (archive / (symbol + ".csv")).write_bytes(raw)
        (archive / (symbol + ".json")).write_text(json.dumps({"sha256": hashlib.sha256(raw).hexdigest(),
            "source_url": "https://example.test/archive", "downloaded_utc": "2026-11-20T22:00:00Z"}))
    fixture = FixtureMarkets()
    def refuse(*_):
        raise AssertionError("Pair and alert reads must not request provider data")
    markets = MarketData(root, clock=fixture.clock, transport=refuse)
    atomic_json(markets.cache / "etf-monitoring.json", fixture.data)
    tools = MarketTools(Store(root), markets)
    assert tools.pair(window=2)["status"] == "ready"
    assert tools.pair(mode="archive", window=2)["coverage"]["end"] == "2023-12-29"
    tools.create_alert(price_alert())
    assert tools.evaluate()["triggered"] == 0
    fixture.now = datetime(2026, 11, 21, 0, tzinfo=timezone.utc)
    assert tools.alerts()[0]["status"] == "stale"
    assert tools.evaluate()["skipped"] == 1


@pytest.mark.parametrize("limit", [0, -1, 501, 1.5, True, "nan"])
def test_event_limits_are_bounded(tools, limit):
    with pytest.raises(ValueError):
        tools.events(limit)
