from copy import deepcopy
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from etf_pairs.config import guard_development_end, read_json, validate_config
from etf_pairs.screening import screen_pairs
from etf_pairs.signals import rolling_zscore, directions, make_targets

ROOT = Path(__file__).resolve().parents[1]
CFG = read_json(ROOT / "configs/baseline.json")


def test_holdout_is_locked_even_when_config_is_changed():
    with pytest.raises(ValueError, match="sealed"):
        guard_development_end("2024-01-02")
    cfg = deepcopy(CFG); cfg["holdout_start"] = "2025-01-01"
    with pytest.raises(ValueError, match="unlock"):
        validate_config(cfg, read_json(ROOT / "configs/universe.json"))


def test_rolling_statistics_exclude_current_observation_and_future():
    s = pd.Series([1., 2., 3., 4., 100., 6.])
    z = rolling_zscore(s, 3)
    assert z.iloc[3] == pytest.approx(2)
    assert z.iloc[4] == pytest.approx(97)
    altered = s.copy(); altered.iloc[5] = 1e9
    pd.testing.assert_series_equal(z.iloc[:5], rolling_zscore(altered, 3).iloc[:5])


def test_holding_limit_cooldown_and_no_reversal():
    s = dict(CFG["signal"], max_holding_sessions=2, cooldown_sessions=2)
    z = pd.Series([-3.] * 8, index=pd.bdate_range("2020-01-01", periods=8))
    out = directions(z, s, liquidate_at_end=False)
    assert out.direction.tolist() == [1, 1, 0, 0, 0, 1, 1, 0]
    assert out.reason.iloc[2] == "max_holding"
    crossed = directions(pd.Series([-3., 3., 3.]), s, liquidate_at_end=False)
    assert crossed.direction.tolist() == [1, 0, -1]


def test_untradeable_extremes_and_scheduled_exit():
    s = CFG["signal"]
    z = pd.Series([-5., -3., -3., -3., -3.])
    assert directions(z, s).direction.tolist() == [0, 1, 1, 0, 0]


def test_screening_and_targets_are_invariant_to_future_shock():
    rng = np.random.default_rng(7)
    idx = pd.bdate_range("2011-01-01", "2015-12-31")
    x = 4.6 + np.cumsum(rng.normal(0, .01, len(idx)))
    residual = np.zeros(len(idx))
    for i in range(1, len(idx)):
        residual[i] = .9 * residual[i - 1] + rng.normal(0, .002)
    logs = pd.DataFrame({"Y": .3 + x + residual, "X": x}, index=idx)
    frames = {s: pd.DataFrame({"Close": np.exp(logs[s]), "Volume": 1e7}, index=idx) for s in logs}
    uni = {"pairs": [{"y": "Y", "x": "X"}]}
    a = screen_pairs(logs, frames, uni, CFG, 2014)
    changed = logs.copy(); changed.loc[changed.index.year >= 2014, "Y"] += 10
    b = screen_pairs(changed, frames, uni, CFG, 2014)
    pd.testing.assert_frame_equal(a, b)
    # Force a selected model solely to exercise signal causality independently of a test p-value.
    model = a.copy(); model["selected"] = True; model["gross_budget"] = .2
    first, _ = make_targets(logs, model, CFG, 2014)
    shocked = logs.copy(); shocked.loc[shocked.index >= "2014-09-01", "Y"] += .5
    second, _ = make_targets(shocked, model, CFG, 2014)
    pd.testing.assert_frame_equal(first.loc[:"2014-08-29"], second.loc[:"2014-08-29"])


def test_bad_quote_invalidation_is_causal():
    rng = np.random.default_rng(9)
    idx = pd.bdate_range("2013-01-01", "2014-12-31")
    logs = pd.DataFrame(rng.normal(size=(len(idx), 2)).cumsum(axis=0) * .01, index=idx, columns=["Y", "X"])
    model = pd.DataFrame([dict(y="Y", x="X", pair="Y-X", alpha=0., beta=1., selected=True, gross_budget=.2)])
    valid = pd.DataFrame(True, index=idx, columns=logs.columns)
    _, before = make_targets(logs, model, CFG, 2014, valid)
    valid.loc["2014-06-02", "Y"] = False
    _, after = make_targets(logs, model, CFG, 2014, valid)
    pd.testing.assert_frame_equal(before.loc[before.date < "2014-06-02"], after.loc[after.date < "2014-06-02"])
    blocked = after.set_index("date").loc["2014-06-02":].iloc[:61]
    assert blocked.zscore.isna().all()
