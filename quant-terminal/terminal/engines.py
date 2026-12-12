"""Free local LEAN execution and timestamped Qlib prediction integration.

Runs take a frozen explicit specification, retain all child runs, and never
download market history. The existing 2024–2025 holdout cannot be opened here.
"""
from __future__ import annotations

from copy import deepcopy
from contextvars import ContextVar
from datetime import date, datetime, timezone, timedelta
import hashlib
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

LEAN_COMMIT = "32a302a9a0fde64c0435798c0c4cb2c2309873ed"
ADAPTER_VERSION = "daily-etf-close-v1"
SUPPORTED = {"SPY", "IWM", "GLD", "EFA", "EEM", "AGG", "VNQ"}
_DEADLINE=ContextVar("experiment_deadline",default=None)


def _json(path, value):
    path=Path(path)
    with tempfile.NamedTemporaryFile(mode="w",dir=path.parent,prefix=f".{path.name}.",delete=False) as stream:
        stream.write(json.dumps(value, indent=2, allow_nan=False, default=str)+"\n")
        temporary=Path(stream.name)
    temporary.replace(path)


def _hash(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def _paths(root):
    root = Path(root).resolve()
    return root, root/"integrations/Lean/Launcher/bin/Release", root/".runtime/dotnet/dotnet"


def capabilities(root):
    root, binaries, dotnet = _paths(root)
    verification = root/"integrations/verification.json"
    evidence = json.loads(verification.read_text()) if verification.exists() else {}
    native = dotnet.is_file() and (binaries/"QuantConnect.Lean.Launcher.dll").is_file()
    qlib = (root/".runtime/qlib/bin/python").is_file()
    def verified(key,require_training=False):
        try:
            path=Path(evidence[key]).resolve()
            if not path.is_relative_to(root/"output"): return False
            result=json.loads((path/"result.json").read_text())
            return (result["status"]=="completed" and result["engine"]=="QuantConnect LEAN" and
                    result["provenance"]["algorithm_binary_sha256"]==_hash(root/"integrations/TerminalAlgorithm/bin/Release/TerminalAlgorithm.dll") and
                    result["provenance"]["algorithm_source_sha256"]==_hash(root/"integrations/TerminalAlgorithm/TerminalAlgorithm.cs") and
                    (not require_training or result.get("training",{}).get("library")=="Qlib"))
        except (OSError,KeyError,ValueError,TypeError,AttributeError): return False
    return {"lean": {"installed":native,"status":"verified" if native and verified("lean_run") else "installed_unverified" if native else "unavailable",
                     "source":"https://github.com/QuantConnect/Lean", "commit":LEAN_COMMIT,
                     "paid_cli":False, "evidence":evidence.get("lean_run")},
            "qlib":{"installed":qlib,"status":"verified" if native and qlib and verified("qlib_run",True) else "installed_unverified" if qlib else "unavailable",
                    "version":"0.9.7","evidence":evidence.get("qlib_run")},
            "supported_backtests":["Daily single-ETF long/cash", "Qlib annual walk-forward predictions into LEAN"],
            "unsupported":["Prediction-market settlement/accounting", "Futures/crypto/shorting", "Intraday execution", "Qlib forward-paper inference"],
            "adapter":ADAPTER_VERSION,"sealed_holdout_access":False}


def example_specs(root=None):
    base = {"version":"v1","universe":["SPY"],"timing":"close_t_to_close_t1",
            "initial_capital":100000,"cost_bps":2.0,
            "data":{"id":"parent_etf_2011_2023","provider":"Yahoo Finance cached snapshot", "coverage":"2011-01-03/2023-12-29",
                    "source":"https://finance.yahoo.com/quote/SPY/history/","verified":False},
            "evaluation":{"start":"2018-01-02","end":"2023-12-29","classification":"reused development evidence",
                          "walk_forward":"annual blocks; Qlib expands training and validates on prior year"},
            "sizing":"Affordable whole shares at 0 or 100 percent long; fees reserved; no leverage",
            "target":"Next holding-session total return after next-close execution",
            "exits":"Cash on a nonpositive signal; precommitted terminal liquidation",
            "risk_limits":{"max_gross_exposure":1,"max_asset_weight":1,"shorts":False,"borrowing":False},
            "benchmark":"buy_hold under identical dates, cost, sizing and execution",
            "costs":"2 bps per traded dollar inclusive of modeled fee and slippage; 0 cash yield",
            "assumptions":["Daily close fills are approximations", "Contemporary survivor ETF universe", "Not point-in-time vendor data"],
            "failure_modes":["Overfitting reused data", "Close-price execution approximation", "Nonstationary markets"],
            "data_ready":False,"sensitivity_cost_bps":[5.0,10.0],
            "sources":[{"url":"https://www.quantconnect.com/docs/v2/lean-engine/getting-started", "title":"LEAN Engine Getting Started",
                        "section":"Local open-source execution", "coverage":"documentation", "relationship":"execution implementation reference"}]}
    if root is not None:
        _, verified = load_data(root,"SPY")
        base["data"].update(verified=True,sha256=verified["sha256"])
        base["data_ready"]=True
    examples=[]
    for sid,name,signal,params in [
        ("buy_hold","SPY long/cash execution baseline","Always target 100 percent SPY",{}),
        ("sma_trend","SPY 60-session trend","Target 100 percent if causal total-return index exceeds its trailing 60-session mean; otherwise cash",{"lookback":60}),
        ("qlib_lgbm","Qlib annual forecast → LEAN","Target 100 percent when Qlib LightGBM predicts positive t+1-to-t+2 total return; otherwise cash",{})]:
        spec=deepcopy(base)
        spec.update(strategy_id=sid,name=name,signal=signal,parameters=params,
                    hypothesis="Verification of the specified mechanism; no profitability claim", paper_supported=sid!="qlib_lgbm")
        spec["features"]=["5/20/60-session total-return momentum","20-session volatility","20-session volume ratio"] if sid=="qlib_lgbm" else ["causal total-return index"]
        spec["model"]="Qlib LGBModel; 40 rounds maximum; fixed seed 1729; train-only ZScoreNorm; 2-session split purge" if sid=="qlib_lgbm" else "deterministic rule"
        if sid=="sma_trend": spec["sensitivity_lookbacks"]=[20,120]
        examples.append(spec)
    return examples


def validate_spec(spec):
    if not isinstance(spec,dict): raise ValueError("Specification must be an object")
    sid=spec.get("strategy_id")
    if sid not in {"buy_hold","sma_trend","qlib_lgbm"} and not spec.get("candidate_path"):
        raise ValueError("Uninstalled strategy; register reviewed isolated candidate code")
    params=spec.get("parameters",{})
    if not isinstance(params,dict): raise ValueError("Strategy parameters must be an object")
    if sid in {"buy_hold","sma_trend","qlib_lgbm"}:
        allowed={"lookback"} if sid=="sma_trend" else set()
        if set(params)-allowed: raise ValueError("Unsupported rule/model parameters; register a new candidate implementation with its own strategy ID")
    def number(value,name,lo,hi,integer=False):
        if isinstance(value,bool) or not isinstance(value,(int,float)) or not math.isfinite(value) or not lo<=value<=hi or (integer and int(value)!=value):
            raise ValueError(f"Invalid {name}: use {'an integer' if integer else 'a finite number'} between {lo} and {hi}")
        return value
    if sid=="sma_trend": number(params.get("lookback",60),"SMA lookback",2,252,True)
    risk=spec.get("risk_limits",{})
    if not isinstance(risk,dict): raise ValueError("Risk limits must be an object")
    if risk.get("shorts",False) or risk.get("borrowing",False) or risk.get("max_gross_exposure",1)!=1 or risk.get("max_asset_weight",1)!=1:
        raise ValueError("This adapter implements only 1x long/cash risk limits")
    supported_risk={"shorts","borrowing","max_gross_exposure","max_asset_weight"}
    if set(risk)-supported_risk: raise ValueError("Unsupported risk-control parameters")
    for key in ("cash_yield","cash_rate","borrow_rate","funding_rate"):
        if key in spec and float(spec[key])!=0: raise ValueError(f"Unsupported {key}; this adapter models zero cash yield and no borrowing")
    symbols=spec.get("universe",[])
    if not isinstance(symbols,list): raise ValueError("Universe must be a list")
    if len(symbols)!=1 or symbols[0] not in SUPPORTED:
        raise ValueError("This verified adapter accepts one cached ETF: "+", ".join(sorted(SUPPORTED)))
    dates=spec.get("evaluation",{})
    if not isinstance(dates,dict): raise ValueError("Evaluation must be an object")
    try:
        parsed=[date.fromisoformat(dates.get(key)) for key in ("start","end")]
        if any(day.isoformat()!=dates[key] for day,key in zip(parsed,("start","end"))):
            raise ValueError("Noncanonical date")
        start,end=map(pd.Timestamp,parsed)
    except (TypeError,ValueError):
        raise ValueError("Evaluation requires ISO calendar dates without intraday timestamps")
    if pd.isna(start) or pd.isna(end) or start < pd.Timestamp("2014-01-01") or end >= pd.Timestamp("2024-01-01") or start >= end:
        raise ValueError("Explicit evaluation dates must lie in 2014–2023; the sealed holdout is unavailable")
    if sid=="qlib_lgbm" and start.year<2014: raise ValueError("Insufficient Qlib training history")
    if spec.get("timing")!="close_t_to_close_t1": raise ValueError("Unsupported timing; this adapter executes prior-close signals at next close")
    for key,lo,hi in [("initial_capital",100,1e9),("cost_bps",0,1000)]:
        number(spec.get(key,100000 if key=="initial_capital" else 2),key,lo,hi)
    for key,lo,hi,integer in (("sensitivity_cost_bps",0,1000,False),("sensitivity_lookbacks",2,252,True)):
        values=spec.get(key,[])
        if not isinstance(values,list) or len(values)>3:
            raise ValueError("Bounded runs allow a list of at most three cost and three parameter sensitivities")
        for value in values: number(value,key,lo,hi,integer)
        if len(set(values))!=len(values): raise ValueError("Duplicate sensitivities would overwrite the same artifact path")
        if key=="sensitivity_lookbacks" and values and sid!="sma_trend":
            raise ValueError("Lookback sensitivities apply only to the SMA strategy")
    data=spec.get("data",{})
    if not isinstance(data,dict) or data.get("id")!="parent_etf_2011_2023": raise ValueError("Unverified data adapter")
    if data.get("verified") is not True or not isinstance(data.get("sha256"),str) or len(data["sha256"])!=64 or any(c not in "0123456789abcdef" for c in data["sha256"]):
        raise ValueError("Execution requires a verified declared dataset and its lowercase SHA-256 digest")
    return deepcopy(spec)


def load_data(root,symbol):
    root=Path(root).resolve()
    cache=root.parent/"data/raw/yahoo_2011-01-01_2024-01-01"
    path=cache/f"{symbol}.csv"; meta_path=path.with_suffix(".json")
    meta=json.loads(meta_path.read_text())
    if _hash(path)!=meta["sha256"]: raise ValueError("Immutable vendor cache checksum mismatch")
    raw=pd.read_csv(path,index_col="Date",parse_dates=True)
    if raw.index.has_duplicates or not raw.index.is_monotonic_increasing or raw.index.max()>=pd.Timestamp("2024-01-01"):
        raise ValueError("Invalid development cache chronology")
    cash=raw["Dividends"]+raw.get("Capital Gains",0)
    tr=((raw.Close+cash)/raw.Close.shift(1)).fillna(1).cumprod()*100
    frame=pd.DataFrame({"price":raw.Close,"distribution":cash,"volume":raw.Volume,"total_return":tr})
    if not np.isfinite(frame.to_numpy()).all() or (frame.price<=0).any() or (frame.volume<=0).any():
        raise ValueError("Nonfinite, missing or invalid ETF observations")
    return frame,{"path":str(path),"sha256":meta["sha256"],"provider_metadata":meta,
                  "sealed_holdout_read":False,"adapter":ADAPTER_VERSION,
                  "accounting":"Split-normalised Close and cash distributions; no second split adjustment"}


def _environment(root,qlib=False):
    env=dict(os.environ)
    env.update(DOTNET_CLI_HOME=str(root/".runtime/dotnet-home"),DOTNET_CLI_TELEMETRY_OPTOUT="1",
               NUGET_PACKAGES=str(root/".runtime/nuget"),OMP_NUM_THREADS="1",OPENBLAS_NUM_THREADS="1",
               MPLCONFIGDIR=str(root/".runtime/matplotlib"))
    if qlib:
        env["DYLD_LIBRARY_PATH"]=str(root/".runtime/qlib/lib/python3.12/site-packages/sklearn/.dylibs")
    return env


def _process(args,cwd,log,timeout,env):
    if _DEADLINE.get() is not None:
        timeout=min(timeout,max(0.001,_DEADLINE.get()-time.monotonic()))
    with Path(log).open("w") as f:
        try:
            done=subprocess.run([str(x) for x in args],cwd=cwd,stdout=f,stderr=subprocess.STDOUT,
                                timeout=timeout,env=env,stdin=subprocess.DEVNULL)
        except subprocess.TimeoutExpired as error:
            raise RuntimeError(f"Computation timeout after {timeout}s; logs retained at {log}") from error
    if done.returncode:
        tail="\n".join(Path(log).read_text(errors="replace").splitlines()[-15:])
        raise RuntimeError(f"Child process failed ({done.returncode}); {log}\n{tail}")


def _close_timestamp(day,extra_minutes=0):
    dt=datetime.combine(pd.Timestamp(day).date(),datetime.min.time()).replace(hour=16,tzinfo=ZoneInfo("America/New_York"))
    return (dt+timedelta(minutes=extra_minutes)).astimezone(timezone.utc).isoformat()


def _signals(root,spec,frame,out):
    sid=spec["strategy_id"]
    out.mkdir(parents=True,exist_ok=True)
    frame.to_csv(out/"data.csv",index_label="date")
    _json(out/"spec.json",spec)
    if sid=="qlib_lgbm":
        script=Path(spec.get("qlib_script_path",root/"integrations/qlib_predictions.py")).resolve()
        if spec.get("qlib_script_path") and not script.is_relative_to(root/"strategies"):
            raise ValueError("Frozen Qlib script must be inside strategies")
        if spec.get("qlib_script_sha256") and _hash(script)!=spec["qlib_script_sha256"]:
            raise ValueError("Frozen Qlib script checksum mismatch")
        shutil.copy2(script,out/"qlib_predictions.py")
        _process([root/".runtime/qlib/bin/python",out/"qlib_predictions.py",out/"data.csv",out/"spec.json",out/"qlib"],
                 out,out/"qlib.log",180,_environment(root,qlib=True))
        signals=pd.read_csv(out/"qlib/predictions.csv",index_col="date",parse_dates=True)
        checks=[{"name":"Qlib model fit and predict executed","passed":True},
                {"name":"Two-session purge and train-only normalisation","passed":True}]
        training=json.loads((out/"qlib/training.json").read_text())
    else:
        path=Path(spec.get("candidate_path",root/f"strategies/{sid}/{spec.get('version','v1')}/strategy.py")).resolve()
        if not path.is_relative_to(root/"strategies") or path.suffix!=".py" or not path.is_file():
            raise ValueError("Candidate must be reviewed Python under quant-terminal/strategies")
        if spec.get("candidate_sha256") and _hash(path)!=spec["candidate_sha256"]:
            raise ValueError("Candidate source changed after its version was frozen")
        shutil.copy2(path,out/"strategy.py")
        runner=root/"integrations/candidate_runner.py"
        shutil.copy2(runner,out/"candidate_runner.py")
        _process([root.parent/".venv/bin/python",out/"candidate_runner.py",out/"strategy.py",out/"data.csv",out/"spec.json",out/"signals.csv"],
                 out,out/"candidate.log",60,_environment(root))
        signals=pd.read_csv(out/"signals.csv",index_col="date",parse_dates=True)
        checks=json.loads((out/"signals.checks.json").read_text())
        signals["model_hash"]=_hash(out/"strategy.py")
        signals["trained_through"]="1970-01-01"
        training=None
    signals["input_asof"]=[_close_timestamp(d) for d in signals.index]
    signals["available_at"]=[_close_timestamp(d,5) for d in signals.index]
    signals["trained_through"]=[_close_timestamp(d,5) for d in signals["trained_through"]]
    # The bridge checks timestamps independently of the algorithm.
    for day,row in signals.iterrows():
        if pd.Timestamp(row.trained_through)>pd.Timestamp(row.available_at):
            raise ValueError("Model trained using information after its prediction availability")
    return signals,checks,training


def _run_native(root,spec,frame,signals,out):
    out.mkdir(parents=True,exist_ok=False)
    _json(out/"spec.json",spec)
    root,binaries,dotnet=_paths(root)
    eval_dates=frame.index[(frame.index>=pd.Timestamp(spec["evaluation"]["start"])) & (frame.index<=pd.Timestamp(spec["evaluation"]["end"]))]
    if len(eval_dates)<2: raise ValueError("Too few observations")
    first=frame.index.get_loc(eval_dates[0])-1
    selected=frame.loc[frame.index[first]:eval_dates[-1]].copy()
    joined=selected.join(signals)
    if joined[["weight","prediction","input_asof","available_at","trained_through"]].isna().any().any():
        raise ValueError("Missing timestamped decision for an evaluation observation")
    export=pd.DataFrame({"date":joined.index.strftime("%Y-%m-%d"),"close":joined.price.values,
                         "distribution":joined.distribution.values,"volume":joined.volume.values,
                         "signal":joined.weight.values,"prediction":joined.prediction.values,
                         "input_asof":joined.input_asof.values,"available_at":joined.available_at.values,
                         "trained_through":joined.trained_through.values,"model_hash":joined.model_hash.values,
                         "explanation":joined.explanation.astype(str).str.replace(",",";",regex=False).str.replace("\n"," ",regex=False).values})
    export.to_csv(out/"input.csv",index=False)
    algorithm=root/"integrations/TerminalAlgorithm/bin/Release/TerminalAlgorithm.dll"
    build=json.loads((root/"integrations/build-info.json").read_text())
    if build["source_sha256"]!=_hash(root/"integrations/TerminalAlgorithm/TerminalAlgorithm.cs") or build["binary_sha256"]!=_hash(algorithm):
        raise ValueError("Native adapter changed since its recorded build; rebuild before running")
    shutil.copy2(algorithm,out/"TerminalAlgorithm.dll")
    shutil.copy2(root/"integrations/TerminalAlgorithm/TerminalAlgorithm.cs",out/"TerminalAlgorithm.cs")
    config={"environment":"backtesting","algorithm-type-name":"QuantTerminal.TerminalAlgorithm","algorithm-language":"CSharp",
            "algorithm-location":str(out/"TerminalAlgorithm.dll"),"algorithm-id":out.name,
            "data-folder":str(root/"integrations/Lean/Data"),"results-destination-folder":str(out),
            "composer-dll-directory":str(binaries),"close-automatically":True,"live-mode":False,
            "log-handler":"QuantConnect.Logging.CompositeLogHandler","messaging-handler":"QuantConnect.Messaging.Messaging",
            "job-queue-handler":"QuantConnect.Queues.JobQueue","api-handler":"QuantConnect.Api.Api",
            "map-file-provider":"QuantConnect.Data.Auxiliary.LocalDiskMapFileProvider",
            "factor-file-provider":"QuantConnect.Data.Auxiliary.LocalDiskFactorFileProvider",
            "data-provider":"QuantConnect.Lean.Engine.DataFeeds.DefaultDataProvider","data-channel-provider":"DataChannelProvider",
            "object-store":"QuantConnect.Lean.Engine.Storage.LocalObjectStore","object-store-root":str(out/"storage"),
            "data-aggregator":"QuantConnect.Lean.Engine.DataFeeds.AggregationManager",
            "setup-handler":"QuantConnect.Lean.Engine.Setup.BacktestingSetupHandler",
            "result-handler":"QuantConnect.Lean.Engine.Results.BacktestingResultHandler",
            "data-feed-handler":"QuantConnect.Lean.Engine.DataFeeds.FileSystemDataFeed",
            "real-time-handler":"QuantConnect.Lean.Engine.RealTime.BacktestingRealTimeHandler",
            "history-provider":["QuantConnect.Lean.Engine.HistoricalData.SubscriptionDataReaderHistoryProvider"],
            "transaction-handler":"QuantConnect.Lean.Engine.TransactionHandlers.BacktestingTransactionHandler",
            "job-user-id":"0","api-access-token":"","job-organization-id":"","log-level":"error",
            "terminal-input":str(out/"input.csv"),"terminal-output":str(out),"terminal-symbol":spec["universe"][0],
            "terminal-start":str(eval_dates[0].date()),"terminal-end":str(eval_dates[-1].date()),
            "terminal-input-start":str(selected.index[0].date()),"terminal-capital":str(spec.get("initial_capital",100000)),
            "terminal-cost-bps":str(spec.get("cost_bps",2))}
    _json(out/"lean-config.json",config)
    _process([dotnet,binaries/"QuantConnect.Lean.Launcher.dll","--config",out/"lean-config.json"],
             binaries,out/"lean.log",90,_environment(root))
    completion=out/"engine-complete.json"
    if not completion.exists():
        raise RuntimeError("LEAN did not complete; inspect "+str(out/"lean.log"))
    rows=[json.loads(x) for x in (out/"timeline.jsonl").read_text().splitlines()]
    trades=[json.loads(x) for x in (out/"trades.jsonl").read_text().splitlines()] if (out/"trades.jsonl").exists() else []
    if [r["date"] for r in rows]!=list(eval_dates.strftime("%Y-%m-%d")):
        raise ValueError("LEAN timeline did not exactly match expected evaluation sessions")
    checks=verify_ledger(rows,trades,frame,float(spec.get("initial_capital",100000)),float(spec.get("cost_bps",2)))
    return rows,trades,checks


def verify_ledger(rows,trades,frame,capital,cost_bps):
    """Independent accounting replay validates the actual LEAN fills and marks."""
    cash=capital; qty=0.; equity=capital
    days=[r["date"] for r in rows]
    if not days or days!=sorted(set(days)):
        raise ValueError("Invalid accounting observation chronology")
    fills={}
    for t in trades:
        if t["date"] not in days: raise ValueError("Fill falls outside the accounting observations")
        fills.setdefault(t["date"],[]).append(t)
    for row in rows:
        day=pd.Timestamp(row["date"]); observation=frame.loc[day]
        cash+=qty*float(observation.distribution)
        for t in fills.get(row["date"],[]):
            if t["signal_date"] and t["signal_date"]>=row["date"] and "terminal" not in t["reason"].lower():
                raise ValueError("Signal timing violated")
            expected_fee=abs(float(t["quantity"])*float(t["price"]))*cost_bps/10000
            if not math.isclose(float(t["cost"]),expected_fee,abs_tol=1e-6): raise ValueError("Fee accounting mismatch")
            if not math.isclose(float(t["notional"]),abs(float(t["quantity"])*float(t["price"])),rel_tol=1e-10,abs_tol=1e-5):
                raise ValueError("Trade notional accounting mismatch")
            if not math.isclose(float(t["price"]),float(observation.price),rel_tol=1e-10,abs_tol=1e-5):
                raise ValueError("Fill does not match the declared daily close-price assumption")
            cash-=float(t["quantity"])*float(t["price"])+float(t["cost"])
            qty+=float(t["quantity"])
        equity=cash+qty*float(observation.price)
        if not math.isclose(cash,row["cash"],rel_tol=1e-10,abs_tol=1e-5) or not math.isclose(equity,row["equity"],rel_tol=1e-10,abs_tol=1e-5):
            raise ValueError(f"Independent accounting disagrees with LEAN on {row['date']}")
        positions=row.get("positions",{})
        if not isinstance(positions,dict) or len(positions)!=1:
            raise ValueError("Recorded position accounting requires exactly one instrument")
        position=next(iter(positions.values()))
        expected={"quantity":qty,"price":float(observation.price),"market_value":qty*float(observation.price),
                  "weight":qty*float(observation.price)/equity if equity else 0}
        if any(key not in position or not math.isclose(float(position[key]),value,rel_tol=1e-10,abs_tol=1e-5) for key,value in expected.items()):
            raise ValueError("Recorded position accounting mismatch")
        if cash<-.00001 or qty<0: raise ValueError("Unexpected borrowing/short position")
    if qty!=0: raise ValueError("Terminal liquidation failed")
    return [{"name":"Independent cash + positions = equity on every session","passed":True},
            {"name":"Distributions credited once to pre-fill holdings","passed":True},
            {"name":"Prior-close signals; next-close fills; costs on every trade","passed":True},
            {"name":"Recorded positions, trade notional and close fill prices reconcile independently","passed":True},
            {"name":"No leverage/shorts; final liquidation","passed":True}]


def metrics(rows,trades,capital):
    eq=np.array([capital]+[r["equity"] for r in rows],dtype=float)
    ret=eq[1:]/eq[:-1]-1
    years=len(ret)/252
    std=float(np.std(ret,ddof=1)) if len(ret)>1 else 0
    turnover=sum(float(t["notional"]) for t in trades)/capital
    exposure=[sum(float(p["market_value"]) for p in r["positions"].values())/r["equity"] for r in rows]
    return {"net_return":float(eq[-1]/capital-1),"cagr":float((eq[-1]/capital)**(1/years)-1) if years else None,
            "sharpe":float(np.mean(ret)/std*np.sqrt(252)) if std>0 else None,
            "max_drawdown":float(np.min(eq/np.maximum.accumulate(eq)-1)),"turnover":turnover,
            "mean_exposure":float(np.mean(exposure)),"total_cost":sum(float(t["cost"]) for t in trades),
            "trade_count":len(trades),"annual_volatility":std*np.sqrt(252),"final_equity":float(eq[-1])}


def _comparison(strategy,benchmark):
    """Arithmetic differences, not an automatic verdict on a research hypothesis."""
    keys=("net_return","sharpe","cagr","max_drawdown","mean_exposure","turnover")
    return {key+"_difference":strategy[key]-benchmark[key]
            if strategy[key] is not None and benchmark[key] is not None else None for key in keys}


def run_experiment(root,spec,output,progress=None):
    root,binaries,dotnet=_paths(root)
    spec=validate_spec(spec)
    output=Path(output).resolve()
    if output.exists() and any(output.iterdir()): raise ValueError("Run output must be absent or empty; completed evidence is immutable")
    output.mkdir(parents=True,exist_ok=True)
    budget_token=_DEADLINE.set(time.monotonic()+600)
    def report(stage):
        _json(output/"progress.json",{"stage":stage,"at":datetime.now(timezone.utc).isoformat()})
        if progress: progress({"stage":stage})
    _json(output/"config.json",spec)
    try:
        snapshot=output/"source_snapshot"
        for relative in ("terminal/engines.py","integrations/TerminalAlgorithm/TerminalAlgorithm.cs",
                         "integrations/TerminalAlgorithm/TerminalAlgorithm.csproj","integrations/candidate_runner.py",
                         "integrations/qlib_predictions.py","integrations/qlib-requirements.lock","integrations/build-info.json",
                         "integrations/setup_engine.py"):
            source=root/relative
            if source.exists():
                target=snapshot/relative
                target.parent.mkdir(parents=True,exist_ok=True)
                shutil.copy2(source,target)
        if not dotnet.exists() or not (binaries/"QuantConnect.Lean.Launcher.dll").exists(): raise RuntimeError("Local free LEAN runtime is unavailable; follow docs/ENGINE.md")
        report("Verifying immutable development data")
        frame,provenance=load_data(root,spec["universe"][0])
        if spec["data"].get("sha256") and spec["data"]["sha256"]!=provenance["sha256"]:
            raise ValueError("Declared specification data checksum does not match the execution input")
        _json(output/"data-provenance.json",provenance)
        report("Training Qlib and recording timestamped predictions" if spec["strategy_id"]=="qlib_lgbm" else "Checking isolated candidate causality")
        signals,software_checks,training=_signals(root,spec,frame,output/"candidate")
        report("Executing LEAN strategy backtest")
        rows,trades,checks=_run_native(root,spec,frame,signals,output/"primary")
        software_checks+=checks
        capital=float(spec.get("initial_capital",100000)); primary_metrics=metrics(rows,trades,capital)
        report("Executing matched LEAN benchmark")
        benchmark_spec=deepcopy(spec)
        benchmark_spec.update(strategy_id="buy_hold",parameters={},version="v1",name="Matched buy and hold",
                              signal="Always target 100 percent",sensitivity_cost_bps=[],sensitivity_lookbacks=[])
        benchmark_spec.pop("candidate_path",None)
        benchmark_spec.pop("candidate_sha256",None)
        benchmark_spec.pop("qlib_script_path",None)
        benchmark_spec.pop("qlib_script_sha256",None)
        bm_signals,bm_checks,_=_signals(root,benchmark_spec,frame,output/"benchmark-candidate")
        bm_rows,bm_trades,bm_native_checks=_run_native(root,benchmark_spec,frame,bm_signals,output/"benchmark")
        bm_metrics=metrics(bm_rows,bm_trades,capital)
        benchmark={"name":"Matched buy and hold","metrics":bm_metrics,"cost_bps":spec.get("cost_bps",2),
                   "artifact":"benchmark","software_checks":bm_checks+bm_native_checks}
        sensitivities=[]
        for cost in spec.get("sensitivity_cost_bps",[]):
            # Round-trip numeric names prevent distinct costs collapsing to :g's six digits.
            cost_name=format(cost,".17g")
            artifact=f"cost-{cost_name}"; benchmark_artifact=f"benchmark-cost-{cost_name}"
            report(f"Executing predeclared {cost_name} bps cost sensitivity")
            variant=deepcopy(spec); variant["cost_bps"]=cost
            vr,vt,vchecks=_run_native(root,variant,frame,signals,output/artifact)
            report(f"Executing matched {cost_name} bps LEAN benchmark")
            matched=deepcopy(benchmark_spec); matched["cost_bps"]=cost
            mr,mt,mchecks=_run_native(root,matched,frame,bm_signals,output/benchmark_artifact)
            variant_metrics=metrics(vr,vt,capital); matched_metrics=metrics(mr,mt,capital)
            sensitivities.append({"kind":"cost_bps","value":cost,"metrics":variant_metrics,"artifact":artifact,
                                  "software_checks":vchecks,
                                  "benchmark":{"name":"Matched buy and hold","metrics":matched_metrics,"cost_bps":cost,
                                               "artifact":benchmark_artifact,"software_checks":bm_checks+mchecks},
                                  "comparison":_comparison(variant_metrics,matched_metrics)})
        if spec["strategy_id"]=="sma_trend":
            for lookback in spec.get("sensitivity_lookbacks",[]):
                report(f"Executing predeclared {lookback}-session parameter sensitivity")
                variant=deepcopy(spec); variant["parameters"]["lookback"]=lookback
                vs,vsignal_checks,_=_signals(root,variant,frame,output/f"lookback-{lookback}-candidate")
                vr,vt,vchecks=_run_native(root,variant,frame,vs,output/f"lookback-{lookback}")
                variant_metrics=metrics(vr,vt,capital)
                sensitivities.append({"kind":"lookback","value":lookback,"metrics":variant_metrics,"artifact":f"lookback-{lookback}",
                                      "software_checks":vsignal_checks+vchecks,"benchmark":deepcopy(benchmark),
                                      "comparison":_comparison(variant_metrics,bm_metrics)})
        software_checks.append({"name":"All declared scenarios have independently reconciled benchmarks at matching dates, capital and costs","passed":True})
        annual=[]; prior=capital
        for year in sorted({r["date"][:4] for r in rows}):
            yr=[r for r in rows if r["date"].startswith(year)]
            yt=[t for t in trades if t["date"].startswith(year)]
            annual.append({"year":int(year),"metrics":metrics(yr,yt,prior),"classification":"walk-forward test block" if training else "fixed-rule chronological block"})
            prior=yr[-1]["equity"]
        for r,br in zip(rows,bm_rows): r["benchmark_equity"]=br["equity"]
        _json(output/"timeline.json",rows); _json(output/"trades.json",trades)
        limits=["Reused 2011–2023 development snapshot; no fresh holdout or forward performance evidence",
                "Single contemporary survivor ETF; not a point-in-time universe",
                "Assumed daily close fills and combined proportional fee/slippage; no order-book/capacity model",
                "Yahoo split-normalised share units; cash distributions credited on ex-date; no tax/payment lag",
                "Annual table is descriptive; fixed-rule strategies do not fit models"]
        if training: limits.append("Qlib model trained using historical data acquired retrospectively; forward-paper inference unsupported")
        verdict=("Historical strategy return exceeded the matched benchmark" if primary_metrics["net_return"]>bm_metrics["net_return"] else "Historical strategy return did not exceed the matched benchmark")+". This development screen does not establish an investment edge."
        result={"status":"completed","engine":"QuantConnect LEAN","adapter":ADAPTER_VERSION,"strategy_id":spec["strategy_id"],
                "name":spec.get("name",spec["strategy_id"]),"metrics":primary_metrics,"benchmark":benchmark,
                "comparison":_comparison(primary_metrics,bm_metrics),
                "walk_forward":annual,"sensitivities":sensitivities,"training":training,"verdict":verdict,
                "limitations":limits,"software_checks":software_checks,"paper_supported":spec["strategy_id"] in {"buy_hold","sma_trend"},
                "started_at":datetime.fromtimestamp((output/"config.json").stat().st_mtime,timezone.utc).isoformat(),
                "completed_at":datetime.now(timezone.utc).isoformat(),"observation_start":rows[0]["date"],"observation_end":rows[-1]["date"],
                "artifacts":["config.json","data-provenance.json","timeline.json","trades.json","primary/lean.log","primary/engine-complete.json","candidate"],
                "provenance":{"lean_commit":LEAN_COMMIT,"algorithm_source_sha256":_hash(root/"integrations/TerminalAlgorithm/TerminalAlgorithm.cs"),
                              "algorithm_binary_sha256":_hash(root/"integrations/TerminalAlgorithm/bin/Release/TerminalAlgorithm.dll"),
                              "data_sha256":provenance["sha256"],"sealed_holdout_read":False}}
        _json(output/"result.json",result)
        report("Completed with independent accounting checks")
        # One manifest covers exact retained inputs, code, native logs and output ledgers.
        files={str(p.relative_to(output)):_hash(p) for p in output.rglob("*") if p.is_file() and p.name!="manifest.json"}
        _json(output/"manifest.json",{"files":files,"lean_commit":LEAN_COMMIT})
        verification_path=root/"integrations/verification.json"
        import fcntl
        with (root/"integrations/verification.lock").open("a") as lock:
            fcntl.flock(lock,fcntl.LOCK_EX)
            if output.is_relative_to(root/"output"):
                evidence=json.loads(verification_path.read_text()) if verification_path.exists() else {}
                evidence.update(lean_executed=True,lean_run=str(output),checked_at=result["completed_at"])
                if training:evidence.update(qlib_executed=True,qlib_run=str(output))
                _json(verification_path,evidence)
        return result
    except Exception as error:
        _json(output/"failure.json",{"error":str(error),"at":datetime.now(timezone.utc).isoformat(),"spec":spec})
        raise
    finally:
        _DEADLINE.reset(budget_token)
