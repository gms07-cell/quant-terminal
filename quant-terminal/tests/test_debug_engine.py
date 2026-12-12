"""Adversarial spec/accounting cases; temporary fixtures are not market evidence."""
from copy import deepcopy
import json
from pathlib import Path
import sys

import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from terminal import engines


def test_native_full_long_target_does_not_sell_to_reserve_a_hypothetical_fee(tmp_path, synthetic_etf_root, lean_runtime):
    spec = engines.example_specs(synthetic_etf_root)[0]
    spec.update(initial_capital=1010, cost_bps=100, sensitivity_cost_bps=[])
    spec["evaluation"].update(start="2018-01-02", end="2018-01-05")
    days = pd.to_datetime(["2017-12-29", "2018-01-02", "2018-01-03", "2018-01-04", "2018-01-05"])
    frame = pd.DataFrame({"price": [100., 100., 100., 110., 110.], "distribution": 0., "volume": 100., "total_return": [100., 100., 100., 110., 110.]}, index=days)
    signals = pd.DataFrame({"weight": 1., "prediction": 0., "explanation": "Constant full-long fixture", "model_hash": "fixture",
                            "input_asof": [engines._close_timestamp(d) for d in days],
                            "available_at": [engines._close_timestamp(d, 5) for d in days],
                            "trained_through": "1970-01-01T21:05:00+00:00"}, index=days)
    rows, trades, checks = engines._run_native(ROOT, spec, frame, signals, tmp_path / "native")
    assert rows[0]["positions"]["SPY"]["quantity"] == 10
    assert rows[1]["positions"]["SPY"]["quantity"] == 10
    assert rows[2]["positions"]["SPY"]["quantity"] == 10
    assert len(trades) == 2  # Initial purchase and the predeclared terminal exit.
    assert rows[-1]["equity"] == pytest.approx(1089)
    assert all(c["passed"] for c in checks)


@pytest.mark.parametrize("change", [
    {"parameters": {"lookback": 40.9}}, {"parameters": {"lookback": True}},
    {"parameters": {"lookback": 60, "stop_loss": .05}},
    {"sensitivity_cost_bps": [float("nan")]}, {"sensitivity_cost_bps": [True]},
    {"sensitivity_cost_bps": [5, 5]}, {"sensitivity_lookbacks": [20.5]},
    {"sensitivity_lookbacks": [True]}, {"sensitivity_lookbacks": [20, 20]},
    {"cost_bps": True}, {"initial_capital": "100000"},
    {"evaluation": {"start": "2018-01-02T12:00:00", "end": "2023-12-29"}},
    {"evaluation": {"start": "20180102", "end": "2023-12-29"}},
    {"data": {"id": "parent_etf_2011_2023", "verified": True}},
])
def test_built_in_spec_rejects_silently_ignored_or_invalid_settings(change, synthetic_etf_root):
    spec = engines.example_specs(synthetic_etf_root)[1]
    spec["candidate_path"] = str(ROOT / "strategies/sma_trend/v1/strategy.py")
    spec.update(deepcopy(change))
    with pytest.raises(ValueError):
        engines.validate_spec(spec)


def test_declared_dataset_hash_must_match_execution_input(tmp_path, synthetic_etf_root, monkeypatch):
    spec = engines.example_specs(synthetic_etf_root)[0]
    # This mismatch must abort before the native program can be invoked.
    binaries = tmp_path / "binaries"
    binaries.mkdir()
    (binaries / "QuantConnect.Lean.Launcher.dll").touch()
    monkeypatch.setattr(engines, "_paths", lambda _: (synthetic_etf_root, binaries, Path(sys.executable)))
    spec["data"]["sha256"] = "0" * 64
    spec["sensitivity_cost_bps"] = []
    with pytest.raises(ValueError, match="declared|Declared|specification|Specification"):
        engines.run_experiment(synthetic_etf_root, spec, tmp_path / "mismatch")
    assert not (tmp_path / "mismatch/primary").exists()


@pytest.mark.parametrize("fault", ["position", "notional", "outside"])
def test_independent_ledger_rejects_false_positions_and_turnover(fault):
    frame = pd.DataFrame({"price": [10., 11.], "distribution": [0., 0.]}, index=pd.to_datetime(["2018-01-02", "2018-01-03"]))
    rows = [{"date": "2018-01-02", "cash": 90., "equity": 100., "positions": {"SPY": {"quantity": 1., "price": 10., "market_value": 10., "weight": .1}}},
            {"date": "2018-01-03", "cash": 101., "equity": 101., "positions": {"SPY": {"quantity": 0., "price": 11., "market_value": 0., "weight": 0.}}}]
    trades = [{"date": "2018-01-02", "signal_date": "2017-12-29", "quantity": 1., "price": 10., "notional": 10., "cost": 0., "reason": "fixture"},
              {"date": "2018-01-03", "signal_date": "2018-01-02", "quantity": -1., "price": 11., "notional": 11., "cost": 0., "reason": "terminal"}]
    assert all(check["passed"] for check in engines.verify_ledger(rows, trades, frame, 100, 0))
    if fault == "position": rows[0]["positions"]["SPY"]["quantity"] = 1000
    if fault == "notional": trades[0]["notional"] = 1e9
    if fault == "outside": trades[0]["date"] = "2018-01-01"
    with pytest.raises(ValueError, match="accounting"):
        engines.verify_ledger(rows, trades, frame, 100, 0)
