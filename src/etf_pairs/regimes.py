"""Two-state Gaussian HMM: training-only EM and a separate forward-only test API."""
from __future__ import annotations

import numpy as np
import pandas as pd
from scipy.special import logsumexp


def emissions(values: np.ndarray, means: np.ndarray, variances: np.ndarray) -> np.ndarray:
    return -0.5 * (np.log(2 * np.pi * variances)[None, :]
                   + (values[:, None] - means[None, :]) ** 2 / variances[None, :])


def forward(log_emission: np.ndarray, transition: np.ndarray,
            initial: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
    """Normalized forward probabilities and per-observation log likelihoods."""
    probabilities = np.empty_like(log_emission)
    likelihoods = np.empty(len(log_emission))
    previous = initial
    for t, emission in enumerate(log_emission):
        prediction = initial if t == 0 else previous @ transition
        log_joint = np.log(np.maximum(prediction, 1e-300)) + emission
        normalizer = logsumexp(log_joint)
        previous = np.exp(log_joint - normalizer)
        probabilities[t], likelihoods[t] = previous, normalizer
    return probabilities, likelihoods


def _training_expectations(values: np.ndarray, means: np.ndarray, variances: np.ndarray,
                           transition: np.ndarray, initial: np.ndarray) -> tuple:
    """Backward recursion exists ONLY here, inside training parameter estimation."""
    log_emission = emissions(values, means, variances)
    filtered, likelihoods = forward(log_emission, transition, initial)
    backward = np.zeros_like(log_emission)
    log_transition = np.log(transition)
    for t in range(len(values) - 2, -1, -1):
        backward[t] = logsumexp(log_transition + log_emission[t + 1][None, :]
                               + backward[t + 1][None, :], axis=1) - likelihoods[t + 1]
    log_gamma = np.log(np.maximum(filtered, 1e-300)) + backward
    gamma = np.exp(log_gamma - logsumexp(log_gamma, axis=1)[:, None])
    log_xi = (np.log(np.maximum(filtered[:-1], 1e-300))[:, :, None] + log_transition[None, :, :]
              + log_emission[1:, None, :] + backward[1:, None, :])
    log_xi -= logsumexp(log_xi, axis=(1, 2))[:, None, None]
    return gamma, np.exp(log_xi).sum(axis=0), float(likelihoods.sum()), filtered


def fit_hmm(train: pd.Series, settings: dict) -> dict:
    """Fit deterministic restarts; label states using fitted training risk only."""
    values = train.to_numpy(dtype=float)
    if len(values) < 200 or not np.isfinite(values).all() or values.std(ddof=1) < 1e-12:
        raise ValueError("Invalid HMM training features")
    center, scale = float(values.mean()), float(values.std(ddof=1))
    standardized = (values - center) / scale
    restarts, candidates = [], []
    floor = settings["probability_floor"]
    for quantile in settings["initial_partition_quantiles"]:
        high = np.abs(standardized) > np.quantile(np.abs(standardized), quantile)
        groups = [standardized[~high], standardized[high]]
        means = np.array([g.mean() for g in groups])
        variances = np.maximum([g.var() for g in groups], settings["variance_floor"])
        stay = settings["initial_stay_probability"]
        transition = np.array([[stay, 1 - stay], [1 - stay, stay]])
        initial = np.array([0.5, 0.5])
        previous, converged, trace = None, False, []
        for iteration in range(settings["max_iterations"] + 1):
            gamma, counts, ll, filtered = _training_expectations(standardized, means, variances, transition, initial)
            trace.append(ll)
            if previous is not None:
                change = ll - previous
                if change < -1e-6 * len(values):
                    break
                if abs(change) / len(values) < settings["tolerance_per_observation"]:
                    converged = True
                    break
            if iteration == settings["max_iterations"]:
                break
            weights = gamma.sum(axis=0)
            means = (gamma * standardized[:, None]).sum(axis=0) / weights
            variances = np.maximum((gamma * (standardized[:, None] - means) ** 2).sum(axis=0) / weights,
                                   settings["variance_floor"])
            transition = np.maximum(counts / counts.sum(axis=1)[:, None], floor)
            transition /= transition.sum(axis=1)[:, None]
            initial = np.maximum(gamma[0], floor); initial /= initial.sum()
            previous = ll
        risk = scale ** 2 * variances + (center + scale * means) ** 2
        order = np.argsort(risk, kind="stable")
        occupancy = gamma.mean(axis=0)[order]
        ratio = float(risk[order[1]] / max(risk[order[0]], 1e-30))
        reasons = []
        if not converged:
            reasons.append("not_converged")
        if occupancy.min() < settings["min_state_occupancy"]:
            reasons.append("collapsed_state")
        if ratio < settings["min_risk_ratio"]:
            reasons.append("insufficient_risk_separation")
        record = {"initial_partition_quantile": quantile, "training_log_likelihood": ll,
                  "iterations": iteration, "converged": converged, "occupancy": occupancy.tolist(),
                  "high_low_risk_ratio": ratio, "valid": not reasons, "reasons": reasons,
                  "likelihood_trace": trace}
        restarts.append(record)
        if not reasons:
            candidates.append({"means": means[order].tolist(), "variances": variances[order].tolist(),
                               "transition": transition[np.ix_(order, order)].tolist(),
                               "initial": initial[order].tolist(), "training_last_filtered": filtered[-1, order].tolist(),
                               "training_second_moments": risk[order].tolist(), **record})
    result = {"valid": bool(candidates), "center": center, "scale": scale,
              "fit_start": str(train.index[0].date()), "fit_end": str(train.index[-1].date()),
              "restarts": restarts, "label_rule": "state 1 has higher fitted training E[u^2]"}
    if candidates:
        result.update(max(candidates, key=lambda c: c["training_log_likelihood"]))
    else:
        result["reasons"] = ["no_valid_restart; gate stays closed"]
    return result


def filter_hmm(values: pd.Series, parameters: dict, previous: np.ndarray | None = None) -> pd.DataFrame:
    """Pure forward filtering. `previous` is posterior at the preceding close."""
    if not parameters["valid"]:
        return pd.DataFrame({"p_high": np.nan, "hmm_log_likelihood": np.nan}, index=values.index)
    p = parameters
    means, variances, transition = np.array(p["means"]), np.array(p["variances"]), np.array(p["transition"])
    probability = np.array(p["initial"]) if previous is None else np.array(previous)
    rows = []
    for i, (date, value) in enumerate(values.items()):
        prediction = probability if previous is None and i == 0 else probability @ transition
        if np.isfinite(value):
            standardized = (value - p["center"]) / p["scale"]
            log_joint = np.log(np.maximum(prediction, 1e-300)) + emissions(np.array([standardized]), means, variances)[0]
            normalizer = logsumexp(log_joint)
            probability = np.exp(log_joint - normalizer)
            # Convert standardized density to original feature units for diagnostics.
            ll = float(normalizer - np.log(p["scale"]))
        else:
            probability, ll = prediction, np.nan
        rows.append({"date": date, "p_high": float(probability[1]), "hmm_log_likelihood": ll})
    return pd.DataFrame(rows).set_index("date")


def hysteresis(values: pd.Series, suspend: float, resume: float, initial_open: bool = True) -> pd.Series:
    if not np.isfinite([suspend, resume]).all() or resume >= suspend:
        raise ValueError("Invalid hysteresis thresholds")
    opened, result = initial_open, []
    for value in values:
        if not np.isfinite(value) or value >= suspend:
            opened = False
        elif value <= resume:
            opened = True
        result.append(opened)
    return pd.Series(result, index=values.index, name="gate_open")


def volatility_thresholds(train: pd.Series, settings: dict) -> dict:
    rolling = train.rolling(settings["lookback"], min_periods=settings["lookback"]).std(ddof=1).dropna()
    if rolling.empty:
        raise ValueError("Insufficient volatility calibration")
    return {"suspend": float(rolling.quantile(settings["suspend_quantile"])),
            "resume": float(rolling.quantile(settings["resume_quantile"])),
            "fit_end": str(train.index[-1].date()), **settings}
