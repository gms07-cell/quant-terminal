"""Self-financing signed-position ledger with explicit lagged close fills.

Targets formed at close t fill at close t+1. P&L that precedes that fill belongs
to the OLD position. Dividends are cash flows, not a second adjusted return.
"""
from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import pandas as pd


@dataclass
class BacktestResult:
    daily: pd.DataFrame
    fills: pd.DataFrame
    positions: pd.DataFrame
    contributions: pd.DataFrame


def simulate(prices: pd.DataFrame, distributions: pd.DataFrame, decisions: pd.DataFrame,
             initial_equity: float, costs: dict, gross_cap: float = 1.0,
             asset_cap: float = 1.0, observed: pd.DataFrame | None = None,
             initial_date: pd.Timestamp | None = None) -> BacktestResult:
    """At-fill target weights are fractions of post-cost equity, solved exactly.

    Short-sale proceeds are segregated, so interest-bearing free cash is cash
    less short market value. Financing/borrow use preceding close balances and
    actual elapsed calendar days / 365. No assumed short rebate.
    """
    if not prices.index.equals(distributions.index) or not prices.columns.equals(distributions.columns):
        raise ValueError("Price/distribution labels must match")
    if not prices.index.equals(decisions.index) or not prices.columns.equals(decisions.columns):
        raise ValueError("Decision labels must match price panel")
    if prices.index.has_duplicates or not prices.index.is_monotonic_increasing:
        raise ValueError("Unsorted or duplicate sessions")
    if not all(np.isfinite(df.to_numpy()).all() for df in (prices, distributions, decisions)):
        raise ValueError("Missing values cannot be silently filled")
    if (prices <= 0).any().any() or initial_equity <= 0 or (distributions < 0).any().any():
        raise ValueError("Invalid prices, distributions or capital")
    if any(v < 0 for v in costs.values()):
        raise ValueError("Costs cannot be negative")
    if (decisions.abs().sum(axis=1) > gross_cap + 1e-12).any() or (decisions.abs() > asset_cap + 1e-12).any().any():
        raise ValueError("Target risk limit violation")
    rate = (costs["commission_bps"] + costs["slippage_bps"]) / 10000
    if rate * gross_cap >= 1:
        raise ValueError("Unsolvable cost assumptions")
    cash, equity = float(initial_equity), float(initial_equity)
    q = np.zeros(len(prices.columns))
    if observed is None:
        observed = pd.DataFrame(True, index=prices.index, columns=prices.columns)
    if not observed.index.equals(prices.index) or not observed.columns.equals(prices.columns):
        raise ValueError("Observation flags must align")
    # Valuation only: an unobserved quote is marked at its last reliable close.
    # It is never a fill price and cannot generate a fresh trading signal.
    marks = prices.where(observed).ffill()
    if marks.isna().any().any():
        raise ValueError("Cannot value an asset without an initial valid quote")
    p = marks.to_numpy(dtype=float)
    div = distributions.to_numpy(dtype=float)
    target = decisions.to_numpy(dtype=float)
    records, fills, positions, contributions = [], [], [], []
    for i, date in enumerate(prices.index):
        old_equity = equity
        held = q.copy()
        prior_date = prices.index[i - 1] if i else initial_date
        dt = (date - prior_date).days / 365 if prior_date is not None else 0.0
        old_values = held * p[i - 1] if i else np.zeros_like(q)
        price_pnl = held * (p[i] - p[i - 1]) if i else np.zeros_like(q)
        dividend_pnl = held * div[i] if i else np.zeros_like(q)
        borrow_by_asset = np.maximum(-old_values, 0) * costs["borrow_annual"] * dt
        free_cash = cash - np.maximum(-old_values, 0).sum()
        interest = (max(free_cash, 0) * costs["cash_credit_annual"] - max(-free_cash, 0) * costs["debit_annual"]) * dt
        cash += dividend_pnl.sum() + interest - borrow_by_asset.sum()
        marked_values = held * p[i]
        pretrade_equity = cash + marked_values.sum()
        if pretrade_equity <= 0:
            raise ValueError("Insolvency; simulation stopped")
        # Only yesterday's decision is executable today, including scheduled exits.
        w = target[i - 1] if i else np.zeros_like(q)
        active = (np.abs(held) > 1e-12) | (np.abs(w) > 1e-12)
        blocked = bool((~observed.iloc[i].to_numpy(dtype=bool) & active).any())
        if blocked:
            # Freeze the whole book for this session to avoid a half-filled pair.
            # The next session considers the latest decision, not this stale order.
            w = marked_values / pretrade_equity
        post_equity = pretrade_equity
        for _ in range(100):
            new_equity = pretrade_equity - rate * np.abs(w * post_equity - marked_values).sum()
            if abs(new_equity - post_equity) < 1e-10:
                post_equity = new_equity
                break
            post_equity = new_equity
        if post_equity <= 0:
            raise ValueError("Trading costs caused insolvency")
        desired_values = w * post_equity
        delta = desired_values - marked_values
        asset_cost = np.abs(delta) * rate
        cash -= delta.sum() + asset_cost.sum()
        q = desired_values / p[i]
        equity = float(cash + desired_values.sum())
        if not np.isclose(equity, post_equity, rtol=1e-11, atol=1e-8):
            raise AssertionError("Cash/position ledger failed to reconcile")
        asset_pnl = price_pnl + dividend_pnl - borrow_by_asset - asset_cost
        if not np.isclose(equity - old_equity, asset_pnl.sum() + interest, atol=1e-7):
            raise AssertionError("P&L attribution failed to reconcile")
        for j, symbol in enumerate(prices.columns):
            if abs(delta[j]) > 1e-8:
                fills.append({"date": date, "decision_date": prices.index[i - 1], "symbol": symbol,
                              "price_split_basis": p[i, j], "quantity_change_split_basis": q[j] - held[j],
                              "signed_notional": delta[j], "commission": abs(delta[j]) * costs["commission_bps"] / 10000,
                              "slippage": abs(delta[j]) * costs["slippage_bps"] / 10000,
                              "target_weight": w[j]})
        short_value = np.maximum(-desired_values, 0).sum()
        records.append({"date": date, "equity": equity, "net_return": equity / old_equity - 1,
                        "price_pnl": price_pnl.sum(), "dividend_pnl": dividend_pnl.sum(),
                        "transaction_cost": asset_cost.sum(), "borrow_cost": borrow_by_asset.sum(),
                        "cash_interest": interest, "cash": cash, "short_collateral": short_value,
                        "gross_exposure": np.abs(desired_values).sum() / equity,
                        "net_exposure": desired_values.sum() / equity,
                        "max_asset_exposure": np.abs(desired_values).max() / equity,
                        "turnover": np.abs(delta).sum() / pretrade_equity,
                        "held_gross_exposure": np.abs(old_values).sum() / old_equity,
                        "pretrade_gross_exposure": np.abs(marked_values).sum() / pretrade_equity})
        records[-1].update(blocked_fill=blocked, stale_quotes=int((~observed.iloc[i]).sum()), elapsed_days=dt * 365)
        positions.append(q.copy())
        contributions.append(asset_pnl.copy())
    daily = pd.DataFrame(records).set_index("date")
    fill_cols = ["date", "decision_date", "symbol", "price_split_basis", "quantity_change_split_basis",
                 "signed_notional", "commission", "slippage", "target_weight"]
    return BacktestResult(daily, pd.DataFrame(fills, columns=fill_cols),
                          pd.DataFrame(positions, index=prices.index, columns=prices.columns),
                          pd.DataFrame(contributions, index=prices.index, columns=prices.columns))


def trade_log(result: BacktestResult, pairs: list[dict]) -> pd.DataFrame:
    """Round trips by actual executed position changes, including entry/exit costs."""
    rows = []
    for pair in pairs:
        y, x = pair["y"], pair["x"]
        side = np.sign(result.positions[y].to_numpy()).astype(int)
        entry = None
        for i, value in enumerate(side):
            prev = side[i - 1] if i else 0
            if value and not prev:
                entry = i
            if prev and (not value or value != prev):
                if entry is None:
                    raise AssertionError("Exit without an entry")
                dates = result.daily.index
                rows.append({"pair": f"{y}-{x}", "entry_date": dates[entry], "exit_date": dates[i],
                             "direction": int(prev), "holding_sessions": i - entry,
                             "holding_calendar_days": (dates[i] - dates[entry]).days,
                             "net_pnl_ex_cash_interest": float(result.contributions[[y, x]].iloc[entry:i + 1].to_numpy().sum())})
                entry = i if value else None
        if side[-1]:
            raise ValueError("Unclosed position: schedule liquidation before evaluating trades")
    return pd.DataFrame(rows, columns=["pair", "entry_date", "exit_date", "direction", "holding_sessions",
                                       "holding_calendar_days", "net_pnl_ex_cash_interest"])
