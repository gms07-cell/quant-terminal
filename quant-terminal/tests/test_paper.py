"""Deterministic financial fixtures, not historical market-performance evidence."""
from datetime import datetime, timezone
from pathlib import Path
import sys

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from terminal.store import Store
from terminal.paper import PaperEngine
from test_queue import spec


class Feed:
    def __init__(self):
        self.rows = [{"date": "2026-11-20", "observed_at": "2026-11-20T21:00:00+00:00", "available_at": "2026-11-20T21:05:00+00:00", "complete": True, "close": 100.0, "dividend": 0, "split": 0}]
    def instrument(self, symbol):
        return {"symbol": symbol, "monitoring_history": self.rows, "stale": False, "status": "test fixture", "monitoring_quality": {"gap_check": "verified", "missing_sessions": []}}
    def add(self, day, price, dividend=0):
        self.rows.append({"date": day, "observed_at": f"{day}T21:00:00+00:00", "available_at": f"{day}T21:05:00+00:00", "complete": True, "close": price, "dividend": dividend, "split": 0})


def setup(tmp_path):
    store = Store(tmp_path)
    job = store.submit({"title": "Test only", "description": "Deterministic accounting fixture"})
    store.claim("researcher", "r")
    store.update_job(job["id"], "ready_to_build", {"spec": spec()}, "r")
    store.claim("builder", "b")
    code = tmp_path / "fixture.py"
    code.write_bytes((Path(__file__).resolve().parents[1] / "strategies/buy_hold/v1/strategy.py").read_bytes())
    version = store.add_version(job["id"], "b", code)
    store.update_job(job["id"], "validating", {}, "b")
    run = store.launch_run(version["id"], "b")
    store.finish_run(run["id"], {"software_checks": [{"name": "fixture", "passed": True}]})
    clock = [datetime(2026, 11, 23, 10, tzinfo=timezone.utc)]
    feed = Feed()
    engine = PaperEngine(store, feed, clock[0].isoformat(), lambda: clock[0])
    return store, version, feed, clock, engine


def test_forward_fill_costs_and_no_duplicate_fills(tmp_path):
    store, version, feed, clock, engine = setup(tmp_path)
    account = engine.create("Timing test", version["id"], 1000)
    assert account["positions"] == {}
    assert account["pending"]["recorded_at"] == clock[0].isoformat()
    feed.add("2026-11-23", 110)
    clock[0] = datetime(2026, 11, 23, 21, 5, tzinfo=timezone.utc)
    engine.tick()
    engine.tick()
    result = engine.account(account["id"])
    fills = [e for e in result["events"] if e["kind"] == "fill"]
    assert len(fills) == 1
    assert result["positions"]["SPY"] == 9
    assert result["cash"] == pytest.approx(1000 - 9*110 - 9*110*.0002)
    assert result["summary"]["equity"] == pytest.approx(1000 - 9*110*.0002)


def test_downtime_never_reconstructs_orders(tmp_path):
    store, version, feed, clock, engine = setup(tmp_path)
    account = engine.create("Downtime test", version["id"], 1000)
    feed.add("2026-11-23", 110)
    feed.add("2026-11-24", 120)
    clock[0] = datetime(2026, 11, 24, 22, tzinfo=timezone.utc)
    restarted = PaperEngine(store, feed, clock[0].isoformat(), lambda: clock[0])
    restarted.tick()
    result = restarted.account(account["id"])
    assert result["positions"] == {}
    assert result["cash"] == 1000
    assert not any(e["kind"] == "fill" for e in result["events"])
    assert any(e["kind"] == "missed_run" for e in result["events"])
    assert result["pending"]["recorded_at"] == clock[0].isoformat()


def test_accounts_independent_pause_stop_and_dividend_once(tmp_path):
    store, version, feed, clock, engine = setup(tmp_path)
    first = engine.create("One", version["id"], 1000)
    second = engine.create("Two", version["id"], 5000)
    engine.control(second["id"], "pause")
    feed.add("2026-11-23", 100)
    clock[0] = datetime(2026, 11, 23, 21, 10, tzinfo=timezone.utc)
    engine.tick()
    before = engine.account(first["id"])
    engine.control(first["id"], "pause")
    feed.add("2026-11-24", 101, dividend=1)
    clock[0] = datetime(2026, 11, 24, 21, 10, tzinfo=timezone.utc)
    engine.tick()
    engine.tick()
    after = engine.account(first["id"])
    assert after["cash"] == pytest.approx(before["cash"] + 9)
    assert engine.account(second["id"])["cash"] == 5000
    stopped = engine.control(first["id"], "stop")
    assert stopped["pending"] is None
    with pytest.raises(ValueError, match="immutable"):
        engine.control(first["id"], "start")


def test_data_gap_prevents_decision_and_fill(tmp_path):
    store, version, feed, clock, engine = setup(tmp_path)
    original = feed.instrument
    feed.instrument = lambda symbol: {**original(symbol), "monitoring_quality": {"missing_sessions": ["2026-11-19"]}}
    account = engine.create("Gap test", version["id"], 1000)
    assert account["pending"] is None
    assert account["cash"] == 1000
    assert any(e["kind"] == "data_gap" for e in account["events"])
