from copy import deepcopy
from itertools import product
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from etf_pairs import kalman, regimes
from etf_pairs.adaptive import ModelBank
from etf_pairs.backtest import simulate
from etf_pairs.config import read_json
from etf_pairs.evaluation import paired_bootstrap
from etf_pairs.screening import fit_ols
from etf_pairs.signals import directions

ROOT = Path(__file__).resolve().parents[1]
BASE = read_json(ROOT / "configs/baseline.json")
ADAPTIVE = read_json(ROOT / "configs/adaptive.json")


def synthetic_history():
    rng = np.random.default_rng(711)
    dates = pd.bdate_range("2011-01-03", "2014-12-31")
    x = 4.6 + np.cumsum(rng.normal(0, .008, len(dates)))
    residual = np.zeros(len(dates))
    for i in range(1, len(dates)):
        scale = .0005 if (i // 60) % 2 else .004
        residual[i] = .85 * residual[i - 1] + rng.normal(0, scale)
    return pd.DataFrame({"y": .3 + 1.02 * x + residual, "x": x}, index=dates)


def test_kalman_hand_update_and_positive_covariance():
    theta, covariance, innovation, variance = kalman.update(
        np.array([0., 1.]), np.eye(2), np.array([1., 2.]), 3., np.zeros((2, 2)), 1.)
    assert innovation == 1 and variance == 6
    np.testing.assert_allclose(theta, [1 / 6, 4 / 3])
    np.testing.assert_allclose(covariance, [[5 / 6, -1 / 3], [-1 / 3, 1 / 3]])
    assert np.linalg.eigvalsh(covariance).min() > 0


def test_kalman_tuning_is_nested_and_path_is_forward_only():
    data = synthetic_history()
    train = data.loc[:"2013-12-31"]
    parameters = kalman.fit(train, ADAPTIVE["kalman"])
    assert parameters["fit_end"] == "2013-12-31"
    for score in parameters["candidate_scores"]:
        assert score["fit_end"] < "2013-01-01" <= score["validation_start"]
        assert score["validation_end"] < "2014-01-01"
    before = kalman.filter_path(data, parameters)
    changed = data.copy(); changed.loc["2014-09-01":, "y"] += 1
    after = kalman.filter_path(changed, parameters)
    pd.testing.assert_frame_equal(before.loc[:"2014-08-29"], after.loc[:"2014-08-29"])
    assert before.covariance_min_eigenvalue.min() >= -1e-14
    assert before.innovation.iloc[:63].isna().all()
    # The signal is the innovation before measurement assimilation, not the posterior residual.
    t = 64
    expected = data.y.iloc[t] - before.alpha.iloc[t - 1] - before.beta.iloc[t - 1] * data.x.iloc[t]
    assert before.innovation.iloc[t] == pytest.approx(expected)


def test_kalman_missing_observation_predicts_without_assimilation():
    data = synthetic_history()
    p = kalman.calibrate(data.loc[:"2013-12-31"], ADAPTIVE["kalman"], 1e-5)
    observed = pd.Series(True, index=data.index)
    observed.iloc[800] = False
    path = kalman.filter_path(data, p, observed)
    assert path.beta.iloc[800] == path.beta.iloc[799]
    assert np.isnan(path.innovation.iloc[800])
    assert path.beta_variance.iloc[800] > path.beta_variance.iloc[799]


def test_hmm_forward_probabilities_match_enumeration_and_chunking():
    values = pd.Series([-.8, .7, 1.3], index=pd.bdate_range("2014-01-01", periods=3))
    p = dict(valid=True, center=0., scale=1., means=[-1., 1.], variances=[1., 1.],
             transition=[[.8, .2], [.1, .9]], initial=[.6, .4])
    actual = regimes.filter_hmm(values, p)
    e = np.exp(regimes.emissions(values.to_numpy(), np.array(p["means"]), np.array(p["variances"])))
    for n in range(1, 4):
        masses = np.zeros(2)
        for states in product(range(2), repeat=n):
            probability = p["initial"][states[0]] * e[0, states[0]]
            for t in range(1, n):
                probability *= p["transition"][states[t - 1]][states[t]] * e[t, states[t]]
            masses[states[-1]] += probability
        assert actual.p_high.iloc[n - 1] == pytest.approx(masses[1] / masses.sum())
    prefix = regimes.filter_hmm(values.iloc[:2], p)
    last = prefix.p_high.iloc[-1]
    tail = regimes.filter_hmm(values.iloc[2:], p, previous=np.array([1 - last, last]))
    pd.testing.assert_frame_equal(actual.iloc[2:], tail)
    changed = values.copy(); changed.iloc[-1] = -100
    pd.testing.assert_frame_equal(actual.iloc[:2], regimes.filter_hmm(changed, p).iloc[:2])


def test_hmm_training_likelihood_and_state_risk_order():
    rng = np.random.default_rng(81)
    values = np.r_[rng.normal(0, .001, 120), rng.normal(.001, .01, 120), rng.normal(0, .001, 120)]
    train = pd.Series(values, index=pd.bdate_range("2011-01-01", periods=len(values)))
    settings = dict(ADAPTIVE["hmm"], initial_partition_quantiles=[.7])
    fit = regimes.fit_hmm(train, settings)
    assert fit["valid"] and fit["converged"]
    assert fit["training_second_moments"][1] > fit["training_second_moments"][0]
    assert min(fit["occupancy"]) >= settings["min_state_occupancy"]
    assert np.min(np.diff(fit["likelihood_trace"])) >= -1e-5
    np.testing.assert_allclose(np.array(fit["transition"]).sum(axis=1), 1)
    path = regimes.filter_hmm(train, fit)
    np.testing.assert_allclose([1 - path.p_high.iloc[-1], path.p_high.iloc[-1]], fit["training_last_filtered"])


def test_invalid_hmm_fails_closed_and_hysteresis_has_memory():
    index = pd.bdate_range("2014-01-01", periods=7)
    p = pd.Series([.2, .5, .7, .5, .3, np.nan, .5], index=index)
    assert regimes.hysteresis(p, .65, .35).tolist() == [True, True, False, False, True, False, False]
    invalid = regimes.filter_hmm(p, {"valid": False})
    assert not regimes.hysteresis(invalid.p_high, .65, .35).any()


def test_gate_closes_trade_state_and_enforces_cooldown():
    z = pd.Series([-3.] * 7)
    allowed = pd.Series([True, False, True, True, True, True, True])
    s = dict(BASE["signal"], cooldown_sessions=2)
    gated = directions(z, s, liquidate_at_end=False, allowed=allowed)
    assert gated.direction.tolist() == [1, 0, 0, 0, 1, 1, 1]
    assert gated.reason.iloc[1] == "risk_gate"
    assert gated.decision_age.iloc[4] == 0
    pd.testing.assert_frame_equal(directions(z, s), directions(z, s, allowed=pd.Series(True, index=z.index)))


def test_future_prices_do_not_change_adaptive_models_or_past_decisions():
    data = synthetic_history()
    logs = data.rename(columns={"y": "Y", "x": "X"})
    train = data.loc[:"2013-12-31"]
    alpha, beta, _ = fit_ols(train.y.to_numpy(), train.x.to_numpy())
    screen = pd.DataFrame([dict(y="Y", x="X", pair="Y-X", alpha=alpha, beta=beta, selected=True,
                                gross_budget=.25, adv_Y=1e8, adv_X=1e8)])
    cfg = deepcopy(BASE); cfg.update(variant="D", adaptive=deepcopy(ADAPTIVE))
    cfg["adaptive"]["hmm"]["initial_partition_quantiles"] = [.7]
    a = ModelBank()
    weights_a, decisions_a = a.targets(logs, screen, cfg, 2014)
    changed = logs.copy(); changed.loc["2014-09-01":, "Y"] += .5
    b = ModelBank()
    weights_b, decisions_b = b.targets(changed, screen, cfg, 2014)
    pd.testing.assert_frame_equal(weights_a.loc[:"2014-08-29"], weights_b.loc[:"2014-08-29"])
    cols = [c for c in decisions_a if c != "model_artifact"]
    pd.testing.assert_frame_equal(decisions_a.loc[decisions_a.date < "2014-09-01", cols],
                                  decisions_b.loc[decisions_b.date < "2014-09-01", cols])
    pa, pb = list(a.paths.values())[0][1], list(b.paths.values())[0][1]
    for key in ("kalman", "hmm", "volatility"):
        assert pa[key] == pb[key]
    assert weights_a.abs().to_numpy().max() <= cfg["risk"]["asset_abs_cap"]


def test_changing_hedge_on_flat_prices_causes_real_costs():
    index = pd.bdate_range("2020-01-01", periods=5)
    prices = pd.DataFrame(100., index=index, columns=["Y", "X"])
    weights = pd.DataFrame([[.125, -.125], [.1, -.15], [.1, -.15], [0., 0.], [0., 0.]], index=index, columns=prices.columns)
    cost = dict(BASE["costs"], borrow_annual=0., debit_annual=0., commission_bps=1., slippage_bps=0.)
    result = simulate(prices, prices * 0, weights, 100000, cost, gross_cap=1., asset_cap=.15)
    assert result.daily.price_pnl.sum() == 0
    assert result.daily.transaction_cost.iloc[2] > 0.49
    assert result.daily.equity.iloc[-1] < 100000
    assert np.isclose(100000 - result.daily.equity.iloc[-1], result.daily.transaction_cost.sum())


def test_paired_bootstrap_identical_paths_have_zero_difference():
    rng = np.random.default_rng(19)
    r = rng.normal(.0001, .002, 100)
    frame = pd.DataFrame({"A": r, "B": r})
    output = paired_bootstrap(frame, [["B", "A"]], block=10, draws=100)
    for key in ("annualized_mean_difference", "sharpe_difference"):
        values = output["comparisons"][0][key]
        assert values["estimate"] == 0
        assert values["pointwise_95"] == [0, 0]
        assert values["bonferroni"] == [0, 0]
