"""Decisions are close-t information; the ledger alone applies execution delay."""
from __future__ import annotations

import numpy as np
import pandas as pd


def rolling_zscore(spread: pd.Series, lookback: int) -> pd.Series:
    past = spread.shift(1).rolling(lookback, min_periods=lookback)
    sigma = past.std(ddof=1)
    return (spread - past.mean()) / sigma.where(sigma > 1e-12)


def directions(z: pd.Series, settings: dict, liquidate_at_end: bool = True,
               allowed: pd.Series | None = None,
               blocked_reason: str | pd.Series = "risk_gate") -> pd.DataFrame:
    side, entered, cooldown = 0, -1, 0
    rows = []
    for i, (date, value) in enumerate(z.items()):
        reason = "hold" if side else "flat"
        # A scheduled year-end order is known in advance; submitted one close early.
        if liquidate_at_end and i >= len(z) - 2:
            side, reason = 0, "scheduled_year_end"
        elif allowed is not None and not bool(allowed.loc[date]):
            if side:
                side, cooldown = 0, settings["cooldown_sessions"]
            elif cooldown:
                cooldown -= 1
            reason = blocked_reason.loc[date] if isinstance(blocked_reason, pd.Series) else blocked_reason
        elif side:
            if not np.isfinite(value):
                side, cooldown, reason = 0, settings["cooldown_sessions"], "invalid_signal"
            elif abs(value) >= settings["stop_z"]:
                side, cooldown, reason = 0, settings["cooldown_sessions"], "z_stop"
            elif (side == 1 and value >= -settings["exit_z"]) or (side == -1 and value <= settings["exit_z"]):
                side, reason = 0, "convergence"
            elif i - entered >= settings["max_holding_sessions"]:
                side, cooldown, reason = 0, settings["cooldown_sessions"], "max_holding"
        elif cooldown:
            cooldown -= 1
            reason = "cooldown"
        elif np.isfinite(value) and settings["entry_z"] <= abs(value) < settings["stop_z"]:
            side, entered, reason = -int(np.sign(value)), i, "entry"
        rows.append({"date": date, "zscore": value, "direction": side, "reason": reason,
                     "decision_age": i - entered if side else 0})
    return pd.DataFrame(rows).set_index("date")


def make_targets(logs: pd.DataFrame, screen: pd.DataFrame, cfg: dict, year: int,
                 observed: pd.DataFrame | None = None) -> tuple[pd.DataFrame, pd.DataFrame]:
    dates = logs.index[logs.index.year == year]
    if len(dates) < 200:
        raise ValueError("Incomplete evaluation year")
    targets = pd.DataFrame(0.0, index=dates, columns=logs.columns)
    decisions = []
    for _, model in screen.loc[screen["selected"]].iterrows():
        y, x = model["y"], model["x"]
        history = logs.loc[logs.index <= dates[-1]]
        spread = history[y] - model["alpha"] - model["beta"] * history[x]
        z = rolling_zscore(spread, cfg["signal"]["lookback"]).loc[dates]
        if observed is not None:
            clean = observed[[y, x]].all(axis=1).astype(int)
            window = cfg["signal"]["lookback"] + 1
            valid = clean.rolling(window, min_periods=window).sum() == window
            z = z.where(valid.loc[dates])
        signal = directions(z, cfg["signal"])
        signal["pair"] = model["pair"]
        signal["beta"] = model["beta"]
        signal["spread"] = spread.loc[dates]
        base = model["gross_budget"] / (1 + model["beta"])
        targets[y] = signal["direction"] * base
        targets[x] = -signal["direction"] * base * model["beta"]
        decisions.append(signal.reset_index())
    if (targets.abs().sum(axis=1) > cfg["risk"]["portfolio_gross_cap"] + 1e-10).any():
        raise ValueError("Portfolio budget exceeds gross cap")
    if (targets.abs() > cfg["risk"]["asset_abs_cap"] + 1e-10).any().any():
        raise ValueError("ETF budget exceeds concentration cap")
    columns = ["date", "zscore", "direction", "reason", "decision_age", "pair", "beta", "spread"]
    return targets, pd.concat(decisions, ignore_index=True) if decisions else pd.DataFrame(columns=columns)
