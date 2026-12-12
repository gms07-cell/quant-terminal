"""Chronological runs, immutable result directories, and a complete experiment log."""
from __future__ import annotations

from copy import deepcopy
from datetime import datetime, timezone
import importlib.metadata
import json
from pathlib import Path
import platform
import re
import shutil
import sys

import pandas as pd

from .backtest import simulate, trade_log
from .config import digest, read_json, sha256, validate_config, write_json
from .data import audit, cache_dir, load, matrices
from .evaluation import block_bootstrap, metrics
from .screening import screen_pairs
from .signals import make_targets


def source_hashes(root: Path) -> dict:
    files = sorted((root / "src").rglob("*.py")) + sorted((root / "tests").rglob("*.py"))
    return {str(p.relative_to(root)): sha256(p) for p in files}


def log_event(root: Path, event: dict) -> None:
    path = root / "experiments/ledger.jsonl"
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a") as f:
        f.write(json.dumps({"utc": datetime.now(timezone.utc).isoformat(), **event}, allow_nan=False) + "\n")


def provenance(root: Path, cfg: dict, universe: dict) -> dict:
    sources = source_hashes(root)
    data = {s: read_json(cache_dir(root, cfg) / f"{s}.json") for s in universe["etfs"]}
    return {"created_utc": datetime.now(timezone.utc).isoformat(), "python": sys.version,
            "platform": platform.platform(), "config_sha256": digest(cfg), "universe_sha256": digest(universe),
            "source_sha256": digest(sources), "source_files": sources,
            "data_sha256": digest({s: d["sha256"] for s, d in data.items()}), "data": data,
            "packages": {p: importlib.metadata.version(p) for p in
                         ["numpy", "pandas", "scipy", "statsmodels", "yfinance", "matplotlib", "exchange-calendars"]},
            "holdout": {"start": "2024-01-01", "end_exclusive": "2026-01-01", "downloaded": False, "evaluated": False}}


def evaluate_years(frames: dict, logs: pd.DataFrame, prices: pd.DataFrame, dividends: pd.DataFrame,
                   screens: dict, cfg: dict, universe: dict, years: list[int], dest: Path,
                   target_builder=make_targets) -> dict:
    dest.mkdir(parents=True, exist_ok=True)
    observed = pd.DataFrame({s: f["Volume"] > 0 for s, f in frames.items()})
    equity = cfg["initial_equity"]
    all_daily, all_trades, all_fills, all_decisions, all_contrib, all_positions, all_targets = [], [], [], [], [], [], []
    yearly, pair_year = [], []
    for year in years:
        targets, decisions = target_builder(logs, screens[year], cfg, year, observed)
        idx = targets.index
        prior = prices.index[prices.index < idx[0]][-1]
        result = simulate(prices.loc[idx], dividends.loc[idx], targets, equity, cfg["costs"],
                          cfg["risk"]["portfolio_gross_cap"], cfg["risk"]["asset_abs_cap"], observed.loc[idx], prior)
        trades = trade_log(result, universe["pairs"])
        if result.daily["gross_exposure"].iloc[-1] > 1e-10:
            raise AssertionError("Fold is not flat at its end")
        m = metrics(result.daily, trades, cfg["costs"]["cash_credit_annual"])
        yearly.append({"year": year, "selected_pairs": int(screens[year]["selected"].sum()), **m})
        for pair in universe["pairs"]:
            name = f"{pair['y']}-{pair['x']}"
            pnl = float(result.contributions[[pair["y"], pair["x"]]].to_numpy().sum())
            pt = trades.loc[trades["pair"] == name]
            pair_year.append({"year": year, "pair": name, "net_pnl_ex_cash_interest": pnl,
                              "contribution_to_year_return": pnl / equity, "round_trips": len(pt),
                              "mean_holding_sessions": float(pt["holding_sessions"].mean()) if len(pt) else None})
        equity = float(result.daily["equity"].iloc[-1])
        all_daily.append(result.daily); all_trades.append(trades); all_fills.append(result.fills)
        all_decisions.append(decisions); all_contrib.append(result.contributions)
        all_positions.append(result.positions); all_targets.append(targets)
    daily, trades = pd.concat(all_daily), pd.concat(all_trades, ignore_index=True)
    daily.to_csv(dest / "daily.csv", float_format="%.12g")
    trades.to_csv(dest / "trades.csv", index=False, float_format="%.12g")
    pd.concat(all_fills, ignore_index=True).to_csv(dest / "fills.csv", index=False, float_format="%.12g")
    pd.concat(all_decisions, ignore_index=True).to_csv(dest / "decisions.csv", index=False, float_format="%.12g")
    pd.concat(all_contrib).to_csv(dest / "asset_pnl.csv", float_format="%.12g")
    pd.concat(all_positions).to_csv(dest / "positions_split_basis.csv", float_format="%.12g")
    pd.concat(all_targets).to_csv(dest / "decision_weights.csv", float_format="%.12g")
    pd.DataFrame(yearly).to_csv(dest / "by_year.csv", index=False, float_format="%.12g")
    pd.DataFrame(pair_year).to_csv(dest / "by_pair_year.csv", index=False, float_format="%.12g")
    pd.concat([screens[y] for y in years], ignore_index=True).to_csv(dest / "screening.csv", index=False, float_format="%.12g")
    summary = metrics(daily, trades, cfg["costs"]["cash_credit_annual"])
    summary.update(first_session=str(daily.index.min().date()), last_session=str(daily.index.max().date()),
                   final_equity=equity, initial_equity=cfg["initial_equity"])
    write_json(dest / "summary.json", summary)
    return summary


def run(root: Path, cfg: dict, universe: dict, run_id: str, label: str = "baseline",
        prepared: tuple | None = None, include_validation: bool = True, bootstrap: bool = True,
        target_builder=None) -> Path:
    validate_config(cfg, universe)
    if not re.fullmatch(r"[A-Za-z0-9_-]+", run_id):
        raise ValueError("Run id must be a simple filename")
    dest = root / "experiments/runs" / run_id
    if dest.exists():
        raise FileExistsError(f"Run already exists, preserving it: {dest}. Choose a new run id.")
    dest.mkdir(parents=True)
    if target_builder is None:
        if cfg.get("variant", "A") != "A":
            from .adaptive import ModelBank
            target_builder = ModelBank(dest / "models").targets
        else:
            target_builder = make_targets
    log_event(root, {"run_id": run_id, "label": label, "status": "started", "config_sha256": digest(cfg)})
    try:
        audit(root, cfg, universe)
        if prepared is None:
            frames = load(root, cfg, universe)
            prices, dividends, logs = matrices(frames)
            screens = {year: screen_pairs(logs, frames, universe, cfg, year)
                       for year in [cfg["validation_year"]] + cfg["test_years"]}
        else:
            frames, prices, dividends, logs, screens = prepared
        write_json(dest / "config.json", cfg)
        write_json(dest / "universe.json", universe)
        manifest = provenance(root, cfg, universe)
        write_json(dest / "manifest.json", manifest)
        for relative in manifest["source_files"]:
            snapshot = dest / "source" / relative
            snapshot.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(root / relative, snapshot)
        if include_validation:
            evaluate_years(frames, logs, prices, dividends, screens, cfg, universe, [cfg["validation_year"]], dest / "validation", target_builder)
        summary = evaluate_years(frames, logs, prices, dividends, screens, cfg, universe, cfg["test_years"], dest / "walk_forward", target_builder)
        if bootstrap:
            daily = pd.read_csv(dest / "walk_forward/daily.csv")
            excess = daily["net_return"] - cfg["costs"]["cash_credit_annual"] * daily["elapsed_days"] / 365
            u = cfg["uncertainty"]
            intervals = [block_bootstrap(excess.to_numpy(), b, u["replications"], u["seed"]) for b in sorted({5, u["block_sessions"], 60})]
            write_json(dest / "walk_forward/uncertainty.json", {"excess_returns_over_configured_cash_rate": True, "intervals": intervals})
        write_json(dest / "status.json", {"status": "complete", "label": label})
        log_event(root, {"run_id": run_id, "label": label, "status": "complete", "summary": summary})
        print(f"complete {run_id}: net return {summary['total_return']:.3%}, round trips {summary['completed_round_trips']}", flush=True)
        return dest
    except Exception as exc:
        write_json(dest / "status.json", {"status": "failed", "error": str(exc)})
        log_event(root, {"run_id": run_id, "label": label, "status": "failed", "error": str(exc)})
        raise


def suite(root: Path, cfg: dict, universe: dict, prefix: str) -> Path:
    """Predeclared one-factor sensitivities, retaining all runs; no winner selection."""
    validate_config(cfg, universe)
    audit(root, cfg, universe)
    frames = load(root, cfg, universe)
    prices, dividends, logs = matrices(frames)
    screens = {year: screen_pairs(logs, frames, universe, cfg, year)
               for year in [cfg["validation_year"]] + cfg["test_years"]}
    prepared = frames, prices, dividends, logs, screens
    base = run(root, cfg, universe, prefix, prepared=prepared)
    scenarios = [("baseline", base)]
    changes = []
    for bps in cfg["sensitivity"]["one_way_total_cost_bps"]:
        if bps == cfg["costs"]["commission_bps"] + cfg["costs"]["slippage_bps"]:
            continue
        c = deepcopy(cfg); c["costs"]["slippage_bps"] = bps - c["costs"]["commission_bps"]
        changes.append((f"cost-{bps:g}bps", c))
    for borrow in cfg["sensitivity"]["borrow_annual"]:
        if borrow == cfg["costs"]["borrow_annual"]:
            continue
        c = deepcopy(cfg); c["costs"]["borrow_annual"] = borrow
        changes.append((f"borrow-{borrow * 100:g}pct", c))
    for key in ["lookback", "entry_z"]:
        for value in cfg["sensitivity"][key]:
            if value == cfg["signal"][key]:
                continue
            c = deepcopy(cfg); c["signal"][key] = value
            changes.append((f"{key}-{value:g}".replace(".", "p"), c))
    for label, scenario in changes:
        path = run(root, scenario, universe, f"{prefix}_{label}", label, prepared, False, False)
        scenarios.append((label, path))
    rows = []
    for label, path in scenarios:
        rows.append({"scenario": label, "run_id": path.name, **read_json(path / "walk_forward/summary.json")})
    pd.DataFrame(rows).to_csv(base / "sensitivities.csv", index=False, float_format="%.12g")
    return base
