"""Performance summaries and dependence-aware descriptive uncertainty."""
from __future__ import annotations

import numpy as np
import pandas as pd


def metrics(daily: pd.DataFrame, trades: pd.DataFrame, cash_rate: float = 0.0) -> dict:
    r = daily["net_return"].to_numpy()
    growth = np.r_[1.0, np.cumprod(1 + r)]
    excess = r - cash_rate * daily["elapsed_days"].to_numpy() / 365
    sd = excess.std(ddof=1) if len(excess) > 1 else 0.0
    return {
        "sessions": len(r), "total_return": float(growth[-1] - 1),
        "cagr": float(growth[-1] ** (252 / len(r)) - 1),
        "annualized_mean_return": float(np.mean(r) * 252),
        "annualized_volatility": float(np.std(r, ddof=1) * np.sqrt(252)),
        "sharpe": float(excess.mean() / sd * np.sqrt(252)) if sd > 1e-14 else None,
        "max_drawdown": float(np.min(growth / np.maximum.accumulate(growth) - 1)),
        "mean_gross_exposure": float(daily["gross_exposure"].mean()),
        "max_gross_exposure": float(daily["gross_exposure"].max()),
        "mean_net_exposure": float(daily["net_exposure"].mean()),
        "max_asset_exposure": float(daily["max_asset_exposure"].max()),
        "max_pretrade_gross_exposure": float(daily["pretrade_gross_exposure"].max()),
        "fraction_sessions_in_market": float((daily["held_gross_exposure"] > 1e-10).mean()),
        "annualized_one_way_turnover": float(daily["turnover"].mean() * 252),
        "completed_round_trips": len(trades),
        "mean_holding_sessions": float(trades["holding_sessions"].mean()) if len(trades) else None,
        "max_holding_sessions": int(trades["holding_sessions"].max()) if len(trades) else None,
        "transaction_cost_dollars": float(daily["transaction_cost"].sum()),
        "borrow_cost_dollars": float(daily["borrow_cost"].sum()),
        "cash_interest_dollars": float(daily["cash_interest"].sum()),
        "dividend_pnl_dollars": float(daily["dividend_pnl"].sum()),
        "price_pnl_dollars": float(daily["price_pnl"].sum()),
        "blocked_fill_sessions": int(daily["blocked_fill"].sum())
    }


def block_bootstrap(returns: np.ndarray, block: int = 20, draws: int = 2000, seed: int = 1729) -> dict:
    """Circular moving blocks; no IID-resampling of individual observations."""
    r = np.asarray(returns, dtype=float)
    if r.ndim != 1 or not np.isfinite(r).all() or len(r) < 2 or block < 1 or draws < 2:
        raise ValueError("Invalid bootstrap input")
    rng = np.random.default_rng(seed)
    starts = rng.integers(0, len(r), size=(draws, int(np.ceil(len(r) / block))))
    indices = (starts[:, :, None] + np.arange(block)) % len(r)
    samples = r[indices.reshape(draws, -1)[:, :len(r)]]
    means = samples.mean(axis=1) * 252
    sigma = samples.std(axis=1, ddof=1) * np.sqrt(252)
    sharpe = np.divide(means, sigma, out=np.full(draws, np.nan), where=sigma > 1e-14)
    finite = sharpe[np.isfinite(sharpe)]
    return {"method": "circular_moving_block_percentile", "block_sessions": block,
            "replications": draws, "seed": seed, "confidence": 0.95,
            "annualized_mean_interval": [float(x) for x in np.quantile(means, [0.025, 0.975])],
            "sharpe_interval": [float(x) for x in np.quantile(finite, [0.025, 0.975])] if len(finite) else None,
            "undefined_sharpe_draws": int(np.isnan(sharpe).sum()),
            "interpretation": "Conditional descriptive interval; not selection-adjusted and not robust to arbitrary regime change."}


def paired_bootstrap(returns: pd.DataFrame, comparisons: list, block: int = 20,
                     draws: int = 2000, seed: int = 1729) -> dict:
    """Sample the same dates for every strategy; retain undefined Sharpe draws."""
    if len(returns) < 2 or not np.isfinite(returns.to_numpy()).all() or block < 1 or draws < 2:
        raise ValueError("Invalid paired bootstrap input")
    if not returns.index.is_unique or not returns.index.is_monotonic_increasing or not comparisons:
        raise ValueError("Paired returns require a common ordered unique calendar and comparisons")
    n = len(returns)
    rng = np.random.default_rng(seed)
    starts = rng.integers(0, n, (draws, int(np.ceil(n / block))))
    indices = ((starts[:, :, None] + np.arange(block)) % n).reshape(draws, -1)[:, :n]
    means, sharpes, point_sharpes = {}, {}, {}
    for name in returns:
        samples = returns[name].to_numpy()[indices]
        means[name] = samples.mean(axis=1) * 252
        sigma = samples.std(axis=1, ddof=1) * np.sqrt(252)
        sharpes[name] = np.divide(means[name], sigma, out=np.full(draws, np.nan), where=sigma > 1e-14)
        sd = returns[name].std(ddof=1)
        point_sharpes[name] = float(returns[name].mean() / sd * np.sqrt(252)) if sd > 1e-14 else None
    alpha = 0.05 / len(comparisons)

    def intervals(values):
        finite = values[np.isfinite(values)]
        return {"pointwise_95": np.quantile(finite, [.025, .975]).tolist() if len(finite) else None,
                "bonferroni": np.quantile(finite, [alpha / 2, 1 - alpha / 2]).tolist() if len(finite) else None,
                "undefined_draws": int(len(values) - len(finite))}

    results = []
    for left, right in comparisons:
        point_delta = (point_sharpes[left] - point_sharpes[right]
                       if point_sharpes[left] is not None and point_sharpes[right] is not None else None)
        results.append({"comparison": f"{left}-{right}",
                        "annualized_mean_difference": {"estimate": float((returns[left] - returns[right]).mean() * 252),
                                                       **intervals(means[left] - means[right])},
                        "sharpe_difference": {"estimate": point_delta, **intervals(sharpes[left] - sharpes[right])}})
    return {"method": "paired circular moving-block percentile", "block_sessions": block,
            "replications": draws, "seed": seed, "bonferroni_confidence_per_comparison": 1 - alpha,
            "comparisons": results,
            "interpretation": "Descriptive, conditional on this sparse development path; no correction for the full research process."}
