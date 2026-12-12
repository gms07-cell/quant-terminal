"""Synthetic fixtures verify data handling, never market performance."""
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path

import pytest

from terminal.markets import MarketData, WATCHLIST, atomic_json, iso, timestamp


NOW = datetime(2026, 11, 23, 0, 0, tzinfo=timezone.utc)


def archive(root, symbol="SPY", *, final="2023-12-29"):
    path = root.parent / "data/raw/yahoo_2011-01-01_2024-01-01"
    path.mkdir(parents=True, exist_ok=True)
    raw = ("Date,Open,High,Low,Close,Volume,Dividends,Stock Splits\n"
           "2023-12-28,99,101,98,100,10000,0,0\n"
           f"{final},100,103,99,102,12000,0,0\n").encode()
    (path / f"{symbol}.csv").write_bytes(raw)
    (path / f"{symbol}.json").write_text(json.dumps({"sha256": hashlib.sha256(raw).hexdigest(), "source_url": "https://example.test/archive", "downloaded_utc": iso(NOW)}))


def yahoo(symbol="SPY"):
    stamps = [int(datetime(2026, 11, d, 14, 30, tzinfo=timezone.utc).timestamp()) for d in (19, 20)]
    return {"chart": {"result": [{"meta": {"symbol": symbol, "exchangeTimezoneName": "America/New_York", "regularMarketTime": stamps[-1] + 23400, "regularMarketPrice": 103, "regularMarketVolume": 200},
        "timestamp": stamps, "indicators": {"quote": [{"close": [100, 103], "open": [99, 102], "high": [101, 104], "low": [98, 100], "volume": [100, 200]}]}}], "error": None}}


def test_archive_hash_boundary_and_no_network_on_reads(tmp_path):
    root = tmp_path / "terminal"
    archive(root)
    def refuse(*_):
        raise AssertionError("Read methods must not use network")
    m = MarketData(root, clock=lambda: NOW, transport=refuse)
    detail = m.instrument("SPY")
    assert detail["status"] == "historical"
    assert detail["research_history"][-1]["date"] == "2023-12-29"
    assert detail["monitoring_history"] == []
    csv_path = root.parent / "data/raw/yahoo_2011-01-01_2024-01-01/SPY.csv"
    csv_path.write_text(csv_path.read_text().replace("102", "999"))
    with pytest.raises(ValueError, match="hash mismatch"):
        MarketData(root).instrument("SPY")
    archive(root, final="2024-01-02")
    with pytest.raises(ValueError, match="holdout boundary"):
        MarketData(root).instrument("SPY")


def test_monitoring_remains_separate_and_records_availability(tmp_path):
    root = tmp_path / "terminal"
    archive(root)
    m = MarketData(root, clock=lambda: NOW)
    record = {"fetched_at": iso(NOW), "url": "https://example.test/quote"}
    monitor = m._parse_yahoo(yahoo(), record, "SPY")
    assert monitor["history"][0]["observed_at"] == "2026-11-19T21:00:00Z"
    assert monitor["history"][0]["available_at"] == iso(NOW)
    assert monitor["change_pct"] == pytest.approx(.03)
    atomic_json(m.cache / "etf-monitoring.json", {"SPY": monitor})
    detail = m.instrument("SPY")
    assert detail["research_history"][-1]["date"] == "2023-12-29"
    assert detail["monitoring_history"][0]["date"] == "2026-11-19"
    assert len(detail["history"]) == 2  # No interpolation through the sealed years.
    assert not detail["stale"]
    m.clock = lambda: NOW + timedelta(hours=2)
    assert m.instrument("SPY")["status"] == "stale"


def test_partial_bars_and_old_holdout_data_rejected(tmp_path):
    m = MarketData(tmp_path / "terminal", clock=lambda: datetime(2026, 11, 20, 18, tzinfo=timezone.utc))
    record = {"fetched_at": iso(NOW), "url": "https://example.test"}
    result = m._parse_yahoo(yahoo(), record, "SPY")
    assert result["history"][0]["complete"] is True
    assert result["history"][-1]["complete"] is False
    payload = yahoo()
    payload["chart"]["result"][0]["timestamp"] = [1704205800, 1704292200]
    with pytest.raises(ValueError, match="No current monitoring rows"):
        m._parse_yahoo(payload, record, "SPY")
    with pytest.raises(ValueError, match="different instrument"):
        m._parse_yahoo(yahoo("QQQ"), record, "SPY")


def test_orderbook_uses_actual_best_prices_not_provider_array_order(tmp_path):
    m = MarketData(tmp_path)
    book = m._normalise_book({"timestamp": str(int(NOW.timestamp() * 1000)),
        "bids": [{"price": ".1", "size": "100"}, {"price": ".4", "size": "10"}],
        "asks": [{"price": ".9", "size": "100"}, {"price": ".6", "size": "10"}]},
        {"fetched_at": iso(NOW), "url": "https://example.test/book"})
    assert book["best_bid"] == .4
    assert book["best_ask"] == .6
    assert book["observed_at"] == iso(NOW)


def test_failed_refresh_keeps_prior_good_data_and_throttles(tmp_path):
    root = tmp_path / "terminal"
    archive(root)
    calls = []
    def unavailable(url, provider):
        calls.append(url)
        raise RuntimeError("429 rate limited")
    m = MarketData(root, clock=lambda: NOW, transport=unavailable)
    existing = m._parse_yahoo(yahoo(), {"fetched_at": iso(NOW - timedelta(hours=1)), "url": "https://example.test"}, "SPY")
    atomic_json(m.cache / "etf-monitoring.json", {"SPY": existing})
    m.refresh()
    count = len(calls)
    assert count > 0
    result = m.refresh()
    assert len(calls) == count
    assert result["refresh_status"] == "idle"
    assert m.instrument("SPY")["price"] == 103
    assert "429" in m.instrument("SPY")["refresh_error"]
    assert m.instrument("SPY")["status"] == "stale"
    assert len(list((m.cache / "failures").glob("*.json"))) > 0
    json.dumps(result, allow_nan=False)


def test_raw_snapshots_are_hashed_and_do_not_overwrite(tmp_path):
    body = b'{"data":[1,2]}'
    m = MarketData(tmp_path, clock=lambda: NOW, transport=lambda *_: (body, {"date": "today"}))
    _, first = m._request("sample", "https://example.test", "catalogue")
    m.clock = lambda: NOW + timedelta(seconds=1)
    _, second = m._request("sample", "https://example.test", "catalogue")
    assert first["response_path"] != second["response_path"]
    assert first["sha256"] == hashlib.sha256(body).hexdigest()
    assert (m.cache / first["response_path"]).read_bytes() == body


def test_prediction_prices_are_not_called_validated_probabilities(tmp_path):
    market = {"id": "123", "active": True, "closed": False, "question": "A test outcome?", "outcomes": '["Yes", "No"]', "outcomePrices": '["0.45", "0.55"]', "updatedAt": iso(NOW), "version": "v1"}
    raw = json.dumps([market]).encode()
    m = MarketData(tmp_path, clock=lambda: NOW, transport=lambda *_: (raw, {}))
    m._refresh_polymarket()
    result = m.instrument("POLY:123")
    assert result["prices"] == [.45, .55]
    assert result["backtest_supported"] is False
    assert result["paper_supported"] is False
    assert len(result["history"]) == 1
    assert "not calibrated model probabilities" in " ".join(result["limitations"])


def test_monitoring_accumulates_observations_and_retains_revision_provenance(tmp_path, monkeypatch):
    import terminal.markets as module
    monkeypatch.setattr(module, "WATCHLIST", ["SPY"])
    root = tmp_path / "terminal"
    raw = json.dumps(yahoo()).encode()
    m = MarketData(root, clock=lambda: NOW, transport=lambda *_: (raw, {}))
    first_seen = "2026-10-20T00:00:00Z"
    old = {"date": "2026-10-19", "close": 99, "complete": True,
           "observed_at": "2026-10-19T20:00:00Z", "available_at": first_seen,
           "snapshot_sha256": "original-snapshot"}
    revision = {"date": "2026-11-19", "close": 99, "complete": True,
                "available_at": "2026-11-19T22:00:00Z", "snapshot_sha256": "prior-revision"}
    atomic_json(m.cache / "etf-monitoring.json", {"SPY": {"monitoring_history": [old, revision, {"date": "2025-12-30", "close": 100}], "provenance": {"sha256": "previous"}}})
    assert m._refresh_yahoo() == []
    saved = m._read("etf-monitoring")["SPY"]
    rows = saved["monitoring_history"]
    assert [r["date"] for r in rows] == ["2026-10-19", "2026-11-19", "2026-11-20"]
    assert rows[0]["available_at"] == first_seen
    assert rows[1]["close"] == 100
    assert rows[1]["first_seen_at"] == revision["available_at"]
    assert rows[1]["revision_recorded_at"] == iso(NOW)
    assert rows[1]["previous_snapshot_sha256"] == "prior-revision"
    assert saved["monitoring_quality"]["complete_bars"] == 3
    assert saved["monitoring_quality"]["warmup_60"] is False
    if saved["monitoring_quality"]["gap_check"] == "verified":
        assert saved["monitoring_quality"]["missing_sessions"]
        assert saved["monitoring_quality"]["status"] == "gap_detected"
