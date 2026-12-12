"""Common fold models and risk-budgeted target builders for six declared variants."""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd

from . import kalman, regimes
from .config import digest, write_json
from .signals import directions, make_targets, rolling_zscore

VARIANTS = {"A": "Fixed OLS", "B": "Kalman", "C": "Fixed + HMM", "D": "Kalman + HMM",
            "V": "Fixed + volatility", "KV": "Kalman + volatility"}


class ModelBank:
    """Reuse deterministic fits, never returns, between controlled experiments."""

    def __init__(self, dest: Path | None = None):
        self.dest = dest
        self.paths: dict = {}
        self.regime_fits: dict = {}

    def prepare(self, logs: pd.DataFrame, model: pd.Series, cfg: dict, year: int,
                observed: pd.DataFrame | None) -> tuple[pd.DataFrame, dict, str]:
        start, end = pd.Timestamp(year - cfg["train_years"], 1, 1), pd.Timestamp(year + 1, 1, 1)
        boundary = pd.Timestamp(year, 1, 1)
        history = logs.loc[(logs.index >= start) & (logs.index < end), [model.y, model.x]].copy()
        history.columns = ["y", "x"]
        train = history.loc[history.index < boundary]
        if len(train) < cfg["screen"]["min_train_sessions"] or train.index[-1] >= boundary:
            raise ValueError("Invalid adaptive fold chronology")
        settings = cfg["adaptive"]
        clean = (pd.Series(True, index=history.index) if observed is None
                 else observed.loc[history.index, [model.y, model.x]].all(axis=1))
        if not clean.loc[train.index].all():
            raise ValueError("Selected model contains an unreliable training quote")
        # Include the observations in the cache identity: a changed data path cannot reuse a fit.
        data_hash = digest(pd.util.hash_pandas_object(history, index=True).tolist())
        valid_hash = digest(clean.tolist())
        hmm_settings = {k: v for k, v in settings["hmm"].items()
                        if k not in ("suspend_probability", "resume_probability")}
        regime_key = digest([year, model.pair, model.beta, data_hash, valid_hash, hmm_settings])
        key = digest([regime_key, settings["kalman"], settings["volatility"]])
        identifier = f"{year}_{model.pair}_{key[:12]}"
        if key in self.paths:
            path, parameters = self.paths[key]
            return path, parameters, identifier
        feature = (history.y.diff() - model.beta * history.x.diff()).where(clean & clean.shift(1, fill_value=False))
        feature.name = "relative_innovation"
        if regime_key not in self.regime_fits:
            hmm = regimes.fit_hmm(feature.loc[feature.index < boundary].dropna(), settings["hmm"])
            filtered = regimes.filter_hmm(feature.iloc[1:], hmm).reindex(feature.index)
            self.regime_fits[regime_key] = hmm, filtered
        hmm, filtered = self.regime_fits[regime_key]
        kp = kalman.fit(train, settings["kalman"])
        kpath = kalman.filter_path(history, kp, clean)
        vp = regimes.volatility_thresholds(feature.loc[feature.index < boundary], settings["volatility"])
        path = kpath.rename(columns={"innovation": "kalman_innovation"}).join(filtered)
        path["relative_innovation"] = feature
        path["relative_volatility"] = feature.rolling(settings["volatility"]["lookback"]).std(ddof=1)
        path["fixed_spread"] = history.y - model.alpha - model.beta * history.x
        path["quote_observed"] = clean
        path["is_training"] = path.index < boundary
        parameters = {"pair": model.pair, "test_year": year, "fit_end": str(train.index[-1].date()),
                      "fixed_alpha": model.alpha, "fixed_beta": model.beta, "gross_budget": model.gross_budget,
                      "kalman": kp, "hmm": hmm, "volatility": vp,
                      "path_data_sha256": data_hash, "observed_sha256": valid_hash,
                      "test_probabilities": "forward only; no backward pass or Viterbi decoding"}
        self.paths[key] = path, parameters
        if self.dest is not None:
            folder = self.dest / identifier
            folder.mkdir(parents=True, exist_ok=False)
            write_json(folder / "parameters.json", parameters)
            path.to_csv(folder / "filtered_path.csv", float_format="%.12g")
        return path, parameters, identifier

    def targets(self, logs: pd.DataFrame, screen: pd.DataFrame, cfg: dict, year: int,
                observed: pd.DataFrame | None = None) -> tuple[pd.DataFrame, pd.DataFrame]:
        variant = cfg["variant"]
        if variant == "A":
            return make_targets(logs, screen, cfg, year, observed)
        if variant not in VARIANTS:
            raise ValueError(f"Unknown adaptive variant {variant}")
        dates = logs.index[logs.index.year == year]
        if len(dates) < 200:
            raise ValueError("Incomplete evaluation year")
        targets = pd.DataFrame(0.0, index=dates, columns=logs.columns)
        decisions = []
        for _, model in screen.loc[screen.selected].iterrows():
            path, parameters, identifier = self.prepare(logs, model, cfg, year, observed)
            adaptive = variant in ("B", "D", "KV")
            spread = path.kalman_innovation if adaptive else path.fixed_spread
            beta = path.beta if adaptive else pd.Series(model.beta, index=path.index)
            z = rolling_zscore(spread, cfg["signal"]["lookback"]).loc[dates]
            window = cfg["signal"]["lookback"] + 1
            clean_window = path.quote_observed.astype(int).rolling(window).sum().eq(window)
            z = z.where(clean_window.loc[dates])
            gate = pd.Series(True, index=path.index)
            reason = "beta_bounds"
            if variant in ("C", "D"):
                s = cfg["adaptive"]["hmm"]
                # Predict-only probabilities on missing observations cannot authorize trading.
                values = path.p_high.where(path.relative_innovation.notna())
                gate = regimes.hysteresis(values, s["suspend_probability"], s["resume_probability"])
                reason = "regime_block"
            elif variant in ("V", "KV"):
                vp = parameters["volatility"]
                gate = regimes.hysteresis(path.relative_volatility, vp["suspend"], vp["resume"])
                reason = "volatility_block"
            valid_beta = beta.between(cfg["screen"]["beta_min"], cfg["screen"]["beta_max"])
            blocked_reason = pd.Series(reason, index=dates).where(valid_beta.loc[dates], "beta_bounds")
            allowed = (gate & valid_beta).loc[dates]
            signal = directions(z, cfg["signal"], allowed=allowed, blocked_reason=blocked_reason)
            b = beta.loc[dates]
            # Never increase the shared initial pair budget; shrink for changing-hedge caps.
            gross = pd.Series(model.gross_budget, index=dates)
            if adaptive:
                r = cfg["risk"]
                constraints = pd.DataFrame({"original": gross,
                    "concentration": r["asset_abs_cap"] * (1 + b) / np.maximum(1, b),
                    "adv_y": r["adv_participation_cap"] * model[f"adv_{model.y}"] * (1 + b) / cfg["initial_equity"],
                    "adv_x": r["adv_participation_cap"] * model[f"adv_{model.x}"] * (1 + b) / b.where(b > 0) / cfg["initial_equity"]})
                gross = constraints.min(axis=1).where(valid_beta.loc[dates], 0.0)
            unit_y, unit_x = 1 / (1 + b), -b / (1 + b)
            targets[model.y] = (signal.direction * gross * unit_y).where(signal.direction != 0, 0.0)
            targets[model.x] = (signal.direction * gross * unit_x).where(signal.direction != 0, 0.0)
            same_trade = signal.direction.ne(0) & signal.direction.eq(signal.direction.shift(1))
            beta_motion = gross * (unit_y.diff().abs() + unit_x.diff().abs())
            signal["pair"], signal["beta"], signal["spread"] = model.pair, b, spread.loc[dates]
            signal["gross_budget"] = gross
            signal["gate_open"], signal["beta_valid"] = gate.loc[dates], valid_beta.loc[dates]
            signal["p_high"] = path.p_high.loc[dates]
            signal["relative_volatility"] = path.relative_volatility.loc[dates]
            signal["beta_only_target_motion"] = beta_motion.where(same_trade, 0.0).fillna(0.0)
            signal["model_artifact"] = identifier
            decisions.append(signal.reset_index())
        if not np.isfinite(targets.to_numpy()).all():
            raise ValueError("Nonfinite adaptive targets")
        if targets.abs().sum(axis=1).max() > cfg["risk"]["portfolio_gross_cap"] + 1e-10:
            raise ValueError("Adaptive portfolio exceeds gross budget")
        if targets.abs().to_numpy().max() > cfg["risk"]["asset_abs_cap"] + 1e-10:
            raise ValueError("Adaptive hedge exceeds ETF concentration cap")
        columns = ["date", "zscore", "direction", "reason", "decision_age", "pair", "beta", "spread",
                   "gross_budget", "gate_open", "beta_valid", "p_high", "relative_volatility",
                   "beta_only_target_motion", "model_artifact"]
        return targets, pd.concat(decisions, ignore_index=True) if decisions else pd.DataFrame(columns=columns)
