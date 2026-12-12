"""Accounting, causality and native-engine integration acceptance checks.

Synthetic numbers below are software fixtures only. Native execution uses the
real immutable development ETF snapshot, never the sealed holdout.
"""
import json
from pathlib import Path
import sys

import numpy as np
import pandas as pd
import pytest

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))
from terminal.engines import (example_specs, validate_spec, load_data, _signals,
    _run_native, run_experiment, verify_ledger, _hash, metrics)


def small_spec(kind=0, root=ROOT):
    spec=example_specs(root)[kind]
    spec["evaluation"]={"start":"2018-01-02","end":"2018-03-29"}
    spec["sensitivity_cost_bps"]=[]
    spec.pop("sensitivity_lookbacks",None)
    return spec


def test_holdout_and_unimplemented_parameters_rejected(synthetic_etf_root):
    spec=small_spec(root=synthetic_etf_root)
    spec["evaluation"]["end"]="2024-01-02"
    with pytest.raises(ValueError,match="sealed holdout"):validate_spec(spec)
    spec=small_spec(root=synthetic_etf_root); spec["parameters"]={"magic_stop":0.05}
    with pytest.raises(ValueError,match="Unsupported"):validate_spec(spec)
    spec=small_spec(root=synthetic_etf_root); spec["universe"]=["SPY","GLD"]
    with pytest.raises(ValueError,match="one cached ETF"):validate_spec(spec)


def test_vendor_hash_and_period_are_verified(spy_history):
    frame,provenance=load_data(ROOT,"SPY")
    assert len(frame)==3270
    assert str(frame.index[-1].date())=="2023-12-29"
    assert provenance["sealed_holdout_read"] is False
    assert _hash(provenance["path"])==provenance["sha256"]
    assert example_specs(ROOT)[0]["data"]["verified"] is True


def test_reference_accounting_catches_free_fees_and_double_dividend():
    # One share bought at 10 with 1% fee, $1 distribution, then sold at 11.
    frame=pd.DataFrame({"price":[10.,11.],"distribution":[0.,1.]},index=pd.to_datetime(["2018-01-02","2018-01-03"]))
    trades=[{"date":"2018-01-02","signal_date":"2017-12-29","quantity":1.,"price":10.,"cost":.1,"notional":10.,"reason":"buy"},
            {"date":"2018-01-03","signal_date":"2018-01-02","quantity":-1.,"price":11.,"cost":.11,"notional":11.,"reason":"terminal"}]
    rows=[{"date":"2018-01-02","cash":89.9,"equity":99.9,"positions":{"SPY":{"quantity":1.,"price":10.,"market_value":10.,"weight":10/99.9}}},
          {"date":"2018-01-03","cash":101.79,"equity":101.79,"positions":{"SPY":{"quantity":0.,"price":11.,"market_value":0.,"weight":0.}}}]
    assert all(x["passed"] for x in verify_ledger(rows,trades,frame,100,100))
    broken=[dict(r) for r in rows];broken[1]["cash"]+=1
    with pytest.raises(ValueError,match="accounting"):verify_ledger(broken,trades,frame,100,100)
    broken_trade=[dict(t) for t in trades];broken_trade[0]["cost"]=0
    with pytest.raises(ValueError,match="Fee accounting"):verify_ledger(rows,broken_trade,frame,100,100)


def test_isolated_rule_causality_and_source_snapshot(tmp_path, spy_history):
    spec=small_spec(1);frame,_=load_data(ROOT,"SPY")
    signals,checks,_=_signals(ROOT,spec,frame,tmp_path/"candidate")
    assert all(x["passed"] for x in checks)
    assert len(signals)==len(frame)
    assert signals.weight.between(0,1).all()
    assert (pd.to_datetime(signals.available_at)>pd.to_datetime(signals.input_asof)).all()
    assert (tmp_path/"candidate/strategy.py").exists()


def test_real_lean_execution_and_complete_manifest(tmp_path, spy_history, lean_runtime):
    spec=small_spec(1)
    source=ROOT/"strategies/sma_trend/v1/strategy.py"
    spec.update(candidate_path=str(source),candidate_sha256=_hash(source))
    result=run_experiment(ROOT,spec,tmp_path/"native")
    assert result["status"]=="completed"
    assert result["engine"]=="QuantConnect LEAN"
    assert result["metrics"]["trade_count"]>0
    assert result["benchmark"]["metrics"]["trade_count"]>0
    assert all(x["passed"] for x in result["software_checks"])
    rows=json.loads((tmp_path/"native/timeline.json").read_text())
    assert rows[-1]["positions"]["SPY"]["quantity"]==0
    assert rows[0]["fills"][0]["signal_date"]<rows[0]["date"]
    manifest=json.loads((tmp_path/"native/manifest.json").read_text())
    for name,digest in manifest["files"].items():assert _hash(tmp_path/"native"/name)==digest
    with pytest.raises(ValueError,match="immutable"):run_experiment(ROOT,spec,tmp_path/"native")


def test_lean_rejects_prediction_not_yet_available(tmp_path, spy_history, lean_runtime):
    spec=small_spec();frame,_=load_data(ROOT,"SPY")
    signals,_,_=_signals(ROOT,spec,frame,tmp_path/"candidate")
    signals.loc[pd.Timestamp("2017-12-29"),"available_at"]="2019-01-01T22:00:00+00:00"
    with pytest.raises(RuntimeError,match="LEAN did not complete|Child process failed"):
        _run_native(ROOT,spec,frame,signals,tmp_path/"invalid-native")
    assert "Prediction was unavailable" in (tmp_path/"invalid-native/lean.log").read_text()


def test_actual_qlib_train_predict_and_future_perturbation(tmp_path, spy_history, qlib_runtime):
    spec=small_spec(2);frame,_=load_data(ROOT,"SPY")
    first,checks,training=_signals(ROOT,spec,frame,tmp_path/"original")
    altered=frame.copy()
    after=altered.index>=pd.Timestamp("2018-03-01")
    altered.loc[after,["price","total_return","distribution"]]*=1.5
    altered.loc[after,"volume"]*=3
    second,_,other_training=_signals(ROOT,spec,altered,tmp_path/"perturbed")
    before=first.index<pd.Timestamp("2018-03-01")
    np.testing.assert_array_equal(first.loc[before,"prediction"],second.loc[before,"prediction"])
    assert training["folds"][0]["normalisation_mean"]==other_training["folds"][0]["normalisation_mean"]
    fold=training["folds"][0]
    assert fold["purged_sessions"]==2
    assert fold["trained_through"]<fold["prediction"][0]
    assert all(x["passed"] for x in checks)
