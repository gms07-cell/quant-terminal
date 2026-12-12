"""Train-only screening; failed hypotheses remain in the test family and output."""
from __future__ import annotations

import warnings
from inspect import signature

import numpy as np
import pandas as pd
from statsmodels.stats.multitest import multipletests
from statsmodels.tsa.stattools import adfuller, coint

ADF_COMPAT = {"result_object": False} if "result_object" in signature(adfuller).parameters else {}


def fit_ols(y: np.ndarray, x: np.ndarray) -> tuple[float, float, np.ndarray]:
    design = np.column_stack([np.ones(len(x)), x])
    alpha, beta = np.linalg.lstsq(design, y, rcond=None)[0]
    return float(alpha), float(beta), y - alpha - beta * x


def half_life(residual: np.ndarray) -> float:
    _, phi, _ = fit_ols(residual[1:], residual[:-1])
    return float(-np.log(2) / np.log(phi)) if 0 < phi < 1 else float("inf")


def screen_pairs(logs: pd.DataFrame, frames: dict, universe: dict, cfg: dict, year: int) -> pd.DataFrame:
    start, end = pd.Timestamp(year - cfg["train_years"], 1, 1), pd.Timestamp(year, 1, 1)
    train = logs.loc[(logs.index >= start) & (logs.index < end)]
    if train.empty or train.index.max() >= end:
        raise ValueError("Invalid training boundary")
    settings, risk = cfg["screen"], cfg["risk"]
    rows = []
    for pair in universe["pairs"]:
        y, x = pair["y"], pair["x"]
        row = {"year": year, "pair": f"{y}-{x}", "y": y, "x": x,
               "train_start": str(train.index.min().date()), "train_end": str(train.index.max().date()),
               "n_train": len(train), "coint_p": 1.0, "selected": False, "reason": "", "warnings": ""}
        reasons = []
        if len(train) < settings["min_train_sessions"]:
            reasons.append("insufficient_training")
        try:
            yy, xx = train[y].to_numpy(), train[x].to_numpy()
            if not np.isfinite(np.column_stack([yy, xx])).all():
                raise ValueError("missing_training_observations")
            alpha, beta, residual = fit_ols(yy, xx)
            hl = half_life(residual)
            row.update(alpha=alpha, beta=beta, half_life=hl if np.isfinite(hl) else None)
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                stat, p, _ = coint(yy, xx, trend="c", maxlag=settings["adf_maxlag"], autolag="aic")
                row["warnings"] = "; ".join(str(w.message) for w in caught)
            row["coint_p"] = float(p) if np.isfinite(stat) and np.isfinite(p) else 1.0
            if not np.isfinite(stat) or np.std(residual) < 1e-8:
                reasons.append("degenerate_residual")
            for symbol in (y, x):
                values = train[symbol].to_numpy()
                row[f"level_adf_p_{symbol}"] = float(adfuller(values, maxlag=settings["adf_maxlag"], autolag="AIC", **ADF_COMPAT)[1])
                row[f"diff_adf_p_{symbol}"] = float(adfuller(np.diff(values), maxlag=settings["adf_maxlag"], autolag="AIC", **ADF_COMPAT)[1])
                if row[f"level_adf_p_{symbol}"] <= 0.05 or row[f"diff_adf_p_{symbol}"] >= 0.05:
                    reasons.append(f"I1_diagnostic_{symbol}")
                f = frames[symbol].loc[train.index]
                if (f["Volume"] <= 0).any():
                    reasons.append(f"unreliable_training_quote_{symbol}")
                row[f"adv_{symbol}"] = float((f["Close"] * f["Volume"]).median())
                if row[f"adv_{symbol}"] < settings["min_median_dollar_volume"]:
                    reasons.append(f"liquidity_{symbol}")
            if not settings["beta_min"] <= beta <= settings["beta_max"]:
                reasons.append("beta_bounds")
            if not settings["half_life_min"] <= hl <= settings["half_life_max"]:
                reasons.append("half_life_bounds")
            # Unit gross, long-spread simple leg returns; training information only.
            returns = np.expm1(train.diff()).dropna()
            unit_returns = (returns[y] - beta * returns[x]) / (1 + abs(beta))
            vol = float(unit_returns.std(ddof=1) * np.sqrt(252))
            row["unit_gross_vol"] = vol
            if beta <= 0 or vol <= 1e-10:
                row["gross_budget"] = 0.0
                reasons.append("invalid_sizing")
            else:
                row["gross_budget"] = float(min(
                    risk["pair_gross_cap"], risk["pair_vol_target"] / vol,
                    risk["asset_abs_cap"] * (1 + beta) / max(1, beta),
                    risk["adv_participation_cap"] * row[f"adv_{y}"] * (1 + beta) / cfg["initial_equity"],
                    risk["adv_participation_cap"] * row[f"adv_{x}"] * (1 + beta) / beta / cfg["initial_equity"]
                ))
        except (ValueError, np.linalg.LinAlgError) as exc:
            row["coint_p"] = 1.0
            reasons.append(f"fit_error:{exc}")
        row["reason"] = ";".join(reasons)
        rows.append(row)
    table = pd.DataFrame(rows)
    table["adjusted_p"] = multipletests(table["coint_p"].to_numpy(), alpha=settings["family_alpha"], method="holm")[1]
    for idx in table.index:
        if table.loc[idx, "adjusted_p"] > settings["family_alpha"]:
            table.loc[idx, "reason"] += ";holm_reject"
    eligible = table.loc[table["reason"] == ""].sort_values(["adjusted_p", "pair"])
    winners = eligible.head(settings["max_pairs"]).index
    table.loc[winners, "selected"] = True
    table.loc[winners, "reason"] = "selected"
    table.loc[eligible.index.difference(winners), "reason"] = "capacity_limit"
    return table
