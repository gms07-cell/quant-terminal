"""Frozen daily capped inverse-variance SPY allocation; no fitted parameters."""
import numpy as np
import pandas as pd


def build_signals(frame, parameters):
    """Return close-t targets; the execution adapter alone applies the fill lag."""
    expected = {"lookback": 21, "reference_annual_vol": 0.1, "variance_floor": 1e-12}
    if dict(parameters) != expected:
        raise ValueError("Parameters must match the frozen inverse-variance specification")
    if not frame.index.is_monotonic_increasing or not frame.index.is_unique:
        raise ValueError("Input index must be ordered and unique")
    total_return = frame["total_return"].astype(float)
    if not np.isfinite(total_return.to_numpy()).all() or (total_return <= 0).any():
        raise ValueError("Total-return input must be finite and positive; no filling allowed")
    returns = total_return / total_return.shift(1) - 1.0
    variance = 252.0 * returns.rolling(window=21, min_periods=21).var(ddof=1)
    valid = variance.notna()
    prediction = variance.fillna(0.0)
    weight = (0.1 ** 2 / variance.clip(lower=1e-12)).clip(upper=1.0).fillna(0.0)
    explanation = pd.Series("Warm-up: fewer than 21 finite returns; cash", index=frame.index)
    explanation.loc[valid] = "Trailing 21-return annualised sample variance; capped inverse-variance target"
    return pd.DataFrame({"weight": weight, "prediction": prediction, "explanation": explanation}, index=frame.index)
