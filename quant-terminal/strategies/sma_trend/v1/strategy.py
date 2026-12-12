"""Frozen rule: 1x long if causal total-return index exceeds its trailing mean."""
def build_signals(frame, parameters):
    import pandas as pd
    lookback = int(parameters.get("lookback", 60))
    if not 2 <= lookback <= 252:
        raise ValueError("lookback must be 2..252 sessions")
    mean = frame["total_return"].rolling(lookback, min_periods=lookback).mean()
    ratio = frame["total_return"] / mean - 1
    return pd.DataFrame({"weight": (ratio > 0).astype(float),
                         "prediction": ratio.fillna(0),
                         "explanation": [f"Total-return index {'above' if x else 'at or below'} trailing {lookback}-session mean"
                                         for x in ratio > 0]}, index=frame.index)
