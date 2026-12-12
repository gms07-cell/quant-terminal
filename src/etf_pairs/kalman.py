"""Centered dynamic regression with chronological noise calibration and filtering."""
from __future__ import annotations

import numpy as np
import pandas as pd

from .screening import fit_ols


def update(theta: np.ndarray, covariance: np.ndarray, h: np.ndarray, y: float,
           q: np.ndarray, r: float) -> tuple[np.ndarray, np.ndarray, float, float]:
    """One random-walk prediction/measurement update, using Joseph covariance."""
    prior = covariance + q
    innovation = float(y - h @ theta)
    variance = float(h @ prior @ h + r)
    if not np.isfinite(variance) or variance <= 0:
        raise ValueError("Nonpositive Kalman predictive variance")
    gain = prior @ h / variance
    state = theta + gain * innovation
    correction = np.eye(len(theta)) - np.outer(gain, h)
    posterior = correction @ prior @ correction.T + np.outer(gain, gain) * r
    return state, (posterior + posterior.T) / 2, innovation, variance


def calibrate(train: pd.DataFrame, settings: dict, q: float) -> dict:
    """All scale estimates use this fitting window; initialization uses its prefix."""
    if list(train.columns) != ["y", "x"] or not np.isfinite(train.to_numpy()).all():
        raise ValueError("Kalman fitting requires finite y/x columns")
    n0 = settings["initial_sessions"]
    if len(train) < n0 + 60:
        raise ValueError("Insufficient Kalman calibration history")
    yy, xx = train.y.to_numpy(), train.x.to_numpy()
    center, scale = float(xx.mean()), float(xx.std(ddof=1))
    if scale < 1e-8 or q < 0:
        raise ValueError("Invalid Kalman regressor or process noise")
    _, _, residual = fit_ols(yy, xx)
    r = max(float(residual @ residual / (len(train) - 2)), settings["observation_variance_floor"])
    design = np.column_stack([np.ones(n0), xx[:n0] - center])
    theta = np.linalg.lstsq(design, yy[:n0], rcond=None)[0]
    covariance = r * np.linalg.pinv(design.T @ design)
    return {"center": center, "x_scale": scale, "R": r, "q": float(q),
            "Q": (q * r * np.diag([1.0, 1.0 / scale ** 2])).tolist(),
            "initial_theta": theta.tolist(), "initial_covariance": covariance.tolist(),
            "initial_sessions": n0, "fit_start": str(train.index[0].date()),
            "fit_end": str(train.index[-1].date())}


def filter_path(history: pd.DataFrame, parameters: dict,
                observed: pd.Series | None = None) -> pd.DataFrame:
    """Filter once in chronological order. Parameters must already be fitted."""
    p = parameters
    theta, covariance = np.array(p["initial_theta"]), np.array(p["initial_covariance"])
    q, r, center = np.array(p["Q"]), p["R"], p["center"]
    valid = pd.Series(True, index=history.index) if observed is None else observed.reindex(history.index).fillna(False)
    rows = []
    for i, (date, row) in enumerate(history.iterrows()):
        innovation, variance, nll = np.nan, np.nan, np.nan
        if i >= p["initial_sessions"]:
            if bool(valid.loc[date]) and np.isfinite(row.to_numpy()).all():
                h = np.array([1.0, row.x - center])
                theta, covariance, innovation, variance = update(theta, covariance, h, row.y, q, r)
                nll = 0.5 * (np.log(2 * np.pi * variance) + innovation ** 2 / variance)
            else:
                covariance = covariance + q
        rows.append({"date": date, "beta": float(theta[1]),
                     "alpha": float(theta[0] - theta[1] * center),
                     "innovation": innovation, "predictive_variance": variance, "nll": nll,
                     "beta_variance": float(covariance[1, 1]),
                     "covariance_min_eigenvalue": float(np.linalg.eigvalsh(covariance).min())})
    return pd.DataFrame(rows).set_index("date")


def fit(train: pd.DataFrame, settings: dict) -> dict:
    """Select q by last-training-year predictive likelihood; never trading P&L."""
    boundary = pd.Timestamp(train.index[-1].year, 1, 1)
    inner = train.loc[train.index < boundary]
    scores = []
    for q in sorted(settings["q_candidates"]):
        parameters = calibrate(inner, settings, q)
        path = filter_path(train, parameters)
        validation = path.loc[path.index >= boundary, "nll"]
        if validation.empty or not np.isfinite(validation).all():
            raise ValueError("Invalid chronological Kalman calibration score")
        scores.append({"q": float(q), "mean_validation_nll": float(validation.mean()),
                       "fit_end": parameters["fit_end"],
                       "validation_start": str(validation.index[0].date()),
                       "validation_end": str(validation.index[-1].date()), "sessions": len(validation)})
    chosen = min(scores, key=lambda s: (s["mean_validation_nll"], s["q"]))["q"]
    parameters = calibrate(train, settings, chosen * settings["q_multiplier"])
    parameters.update(chosen_q=chosen, q_multiplier=settings["q_multiplier"], candidate_scores=scores,
                      selection="minimum inner-validation predictive NLL, tie toward smaller q")
    return parameters
