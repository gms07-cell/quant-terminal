"""Load reviewed strategy code in a bounded subprocess, never in the web service.

This is process isolation, not a security sandbox for untrusted Python. The Builder
must review the candidate and its data contract before registering the version.
"""
import importlib.util
import json
import sys
from pathlib import Path
import numpy as np
import pandas as pd

path, data, config, output = map(Path, sys.argv[1:5])
module_spec = importlib.util.spec_from_file_location("isolated_candidate", path)
module = importlib.util.module_from_spec(module_spec)
module_spec.loader.exec_module(module)
frame = pd.read_csv(data, index_col=0, parse_dates=True)
params = json.loads(config.read_text()).get("parameters", {})
signals = module.build_signals(frame.copy(deep=True), params)
if not isinstance(signals, pd.DataFrame) or not signals.index.equals(frame.index):
    raise ValueError("Candidate must return a DataFrame aligned exactly with the supplied dates")
for col in ("weight", "prediction", "explanation"):
    if col not in signals:
        raise ValueError(f"Missing candidate output column: {col}")
if not np.isfinite(signals[["weight", "prediction"]].to_numpy(dtype=float)).all():
    raise ValueError("Signals must be finite")
if not signals["weight"].between(0, 1).all():
    raise ValueError("Adapter supports long/cash weights in [0,1]")
# Two independent future perturbations expose common rolling/normalisation leaks.
# This is evidence about these perturbations, not a proof of arbitrary Python.
checks = []
for fraction in (0.55, 0.8):
    cut = int(len(frame) * fraction)
    altered = frame.copy(deep=True)
    for col in ("price", "total_return", "distribution"):
        altered.iloc[cut:, altered.columns.get_loc(col)] *= 1.7
    altered.iloc[cut:, altered.columns.get_loc("volume")] *= 3
    other = module.build_signals(altered, params)
    if not np.allclose(signals[["weight", "prediction"]].iloc[:cut],
                       other[["weight", "prediction"]].iloc[:cut], atol=1e-12, rtol=1e-12):
        raise ValueError("Causality check failed: future changes alter earlier decisions")
    truncated = module.build_signals(frame.iloc[:cut].copy(deep=True), params)
    if not np.allclose(signals[["weight", "prediction"]].iloc[:cut],
                       truncated[["weight", "prediction"]], atol=1e-12, rtol=1e-12):
        raise ValueError("Causality check failed: truncation changes earlier decisions")
    checks.append({"name": "future_perturbation_and_truncation", "through": str(frame.index[cut-1].date()), "passed": True})
signals.to_csv(output, index_label="date")
output.with_suffix(".checks.json").write_text(json.dumps(checks, indent=2))
