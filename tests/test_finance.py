import numpy as np
import pandas as pd
import pytest

from etf_pairs.backtest import simulate, trade_log
from etf_pairs.data import total_return_index
from etf_pairs.evaluation import metrics, block_bootstrap

ZERO = dict(commission_bps=0.0, slippage_bps=0.0, borrow_annual=0.0, cash_credit_annual=0.0, debit_annual=0.0)


def panel(values, dates=None):
    return pd.DataFrame(values, index=pd.to_datetime(dates) if dates else pd.bdate_range("2020-01-01", periods=len(values)), columns=["Y", "X"], dtype=float)


def test_close_signal_has_two_close_delay_to_first_pnl():
    p = panel([[100, 100], [110, 100], [121, 100], [121, 100]])
    w = panel([[0.5, -0.5], [0.5, -0.5], [0, 0], [0, 0]])
    out = simulate(p, p * 0, w, 1000, ZERO)
    assert out.daily.equity.iloc[1] == 1000  # first day's 10% move is not captured
    assert out.daily.equity.iloc[2] == pytest.approx(1050)  # $500 * 10%
    assert (pd.to_datetime(out.fills.date) > pd.to_datetime(out.fills.decision_date)).all()
    assert out.positions.iloc[-1].eq(0).all()


def test_dividends_and_short_manufactured_payments_cancel_price_drops():
    p = panel([[100, 100], [100, 100], [98, 97], [98, 97]])
    d = panel([[0, 0], [0, 0], [2, 3], [0, 0]])
    w = panel([[0.5, -0.5], [0, 0], [0, 0], [0, 0]])
    out = simulate(p, d, w, 1000, ZERO)
    assert out.daily.dividend_pnl.iloc[2] == -5  # 5*2 - 5*3
    assert out.daily.price_pnl.iloc[2] == 5
    assert out.daily.equity.iloc[-1] == pytest.approx(1000)


def test_transaction_cost_solved_on_post_cost_nav_and_round_trip():
    p = panel([[100, 100]] * 3)
    w = panel([[0.5, -0.5], [0, 0], [0, 0]])
    out = simulate(p, p * 0, w, 1000, dict(ZERO, commission_bps=10))
    after_entry = 1000 / 1.001
    assert out.daily.equity.iloc[1] == pytest.approx(after_entry)
    assert out.daily.equity.iloc[2] == pytest.approx(after_entry * 0.999)
    trades = trade_log(out, [{"y": "Y", "x": "X"}])
    assert len(trades) == 1 and trades.holding_sessions.iloc[0] == 1
    assert trades.net_pnl_ex_cash_interest.iloc[0] == pytest.approx(out.daily.equity.iloc[-1] - 1000)


def test_borrow_uses_calendar_days_and_short_cash_is_segregated():
    p = panel([[100, 100]] * 3, ["2020-01-02", "2020-01-03", "2020-01-06"])
    w = p * 0; w.iloc[0] = [0.5, -0.5]
    out = simulate(p, p * 0, w, 1000, dict(ZERO, borrow_annual=0.365))
    assert out.daily.borrow_cost.iloc[2] == pytest.approx(1.5)
    assert out.daily.equity.iloc[-1] == pytest.approx(998.5)
    cash_test = simulate(p, p * 0, w, 1000, dict(ZERO, cash_credit_annual=0.365))
    # First Friday earns one day on $1,000; weekend earns on $500.50 free cash.
    assert cash_test.daily.cash_interest.iloc[2] == pytest.approx(1.5015)


def test_financing_charged_when_long_exceeds_equity():
    p = panel([[100, 100]] * 3)
    w = p * 0; w.iloc[0] = [1.5, 0]
    out = simulate(p, p * 0, w, 1000, dict(ZERO, debit_annual=0.365), gross_cap=2, asset_cap=2)
    assert out.daily.cash_interest.iloc[2] == pytest.approx(-0.5)


def test_split_normalized_units_are_invariant():
    p = panel([[100, 50], [100, 50], [101, 49], [102, 49]])
    d = p * 0; d.iloc[2] = [1, 0.5]
    w = panel([[0.5, -0.5], [0.5, -0.5], [0, 0], [0, 0]])
    a = simulate(p, d, w, 1000, dict(ZERO, slippage_bps=2))
    scale = pd.Series({"Y": 0.5, "X": 2.0})
    b = simulate(p * scale, d * scale, w, 1000, dict(ZERO, slippage_bps=2))
    np.testing.assert_allclose(a.daily.equity, b.daily.equity)
    np.testing.assert_allclose(a.positions / scale, b.positions)


def test_forward_index_is_not_yahoo_backward_adjustment():
    f = pd.DataFrame({"Close": [100, 99, 101], "Dividends": [0, 2, 0]})
    t = total_return_index(f)
    assert t.iloc[1] == pytest.approx(101)
    assert t.iloc[2] == pytest.approx(101 * 101 / 99)


def test_zero_volume_quote_never_fills_or_marks_at_unreliable_price():
    p = panel([[100, 100], [100, 100], [800, 100], [101, 100], [101, 100]])
    w = panel([[0.5, -0.5], [0, 0], [0, 0], [0, 0], [0, 0]])
    valid = p.astype(bool); valid.iloc[2, 0] = False
    out = simulate(p, p * 0, w, 1000, ZERO, observed=valid)
    assert out.daily.blocked_fill.iloc[2]
    assert out.daily.equity.iloc[2] == 1000
    assert not (out.fills.date == p.index[2]).any()
    assert out.daily.equity.iloc[3] == pytest.approx(1005)


def test_turnover_includes_rebalancing_drift():
    p = panel([[100, 100], [100, 100], [110, 100], [110, 100]])
    w = panel([[0.5, -0.5], [0.5, -0.5], [0, 0], [0, 0]])
    out = simulate(p, p * 0, w, 1000, ZERO)
    assert out.daily.turnover.iloc[2] == pytest.approx(50 / 1050)


def test_missing_quote_does_not_silently_fill():
    p = panel([[100, 100], [np.nan, 100]])
    with pytest.raises(ValueError, match="Missing"):
        simulate(p, p * 0, p * 0, 1000, ZERO)


def test_drawdown_includes_starting_equity_and_flat_sharpe_is_undefined():
    p = panel([[100, 100]] * 3)
    w = panel([[0.5, -0.5], [0, 0], [0, 0]])
    out = simulate(p, p * 0, w, 1000, dict(ZERO, commission_bps=10))
    m = metrics(out.daily, trade_log(out, [{"y": "Y", "x": "X"}]))
    assert m["max_drawdown"] == pytest.approx(out.daily.equity.iloc[-1] / 1000 - 1)
    flat = simulate(p, p * 0, p * 0, 1000, ZERO)
    assert metrics(flat.daily, pd.DataFrame())["sharpe"] is None


def test_bootstrap_is_seeded_and_degenerate_returns_are_honest():
    a = block_bootstrap(np.zeros(100), block=20, draws=100)
    assert a == block_bootstrap(np.zeros(100), block=20, draws=100)
    assert a["sharpe_interval"] is None and a["annualized_mean_interval"] == [0, 0]
