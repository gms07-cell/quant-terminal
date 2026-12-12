"""Regenerate a concise local report and standalone research figures from saved runs."""
from __future__ import annotations

import base64
import html
import os
from pathlib import Path

import numpy as np
import pandas as pd

from .config import read_json


def pct(value: float | None, digits: int = 3) -> str:
    return "undefined" if value is None else f"{value * 100:.{digits}f}%"


def number(value: float | None, digits: int = 2) -> str:
    return "undefined" if value is None else f"{value:.{digits}f}"


def generate(root: Path, run: Path) -> Path:
    os.environ.setdefault("MPLCONFIGDIR", str(root / ".cache/matplotlib"))
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.colors import ListedColormap
    from matplotlib.ticker import PercentFormatter

    report_dir = root / "reports" / run.name
    report_dir.mkdir(parents=True, exist_ok=True)
    folder = run / "walk_forward"
    s = read_json(folder / "summary.json")
    cfg, universe = read_json(run / "config.json"), read_json(run / "universe.json")
    if cfg.get("variant", "A") != "A":
        raise ValueError("Use comparison-report for adaptive models; this report describes the fixed-hedge baseline.")
    manifest = read_json(run / "manifest.json")
    quality = read_json(root / "data/quality_report.json")
    daily = pd.read_csv(folder / "daily.csv", index_col=0, parse_dates=True)
    yearly = pd.read_csv(folder / "by_year.csv")
    pair_year = pd.read_csv(folder / "by_pair_year.csv")
    screens = pd.read_csv(folder / "screening.csv")
    sensitivities = pd.read_csv(run / "sensitivities.csv") if (run / "sensitivities.csv").exists() else pd.DataFrame()
    ci_all = read_json(folder / "uncertainty.json")["intervals"]
    ci = next(x for x in ci_all if x["block_sessions"] == cfg["uncertainty"]["block_sessions"])
    val = read_json(run / "validation/summary.json") if (run / "validation/summary.json").exists() else None
    selected = screens.loc[screens.selected, ["year", "pair"]]
    selection_text = ", ".join(f"{r.pair} ({r.year})" for r in selected.itertuples()) or "none"
    years = f"{yearly.year.min()}–{yearly.year.max()}"
    costs, signal = cfg["costs"], cfg["signal"]
    block = cfg["uncertainty"]["block_sessions"]
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.spines.top": False,
                         "axes.spines.right": False, "axes.titleweight": "bold", "figure.facecolor": "white",
                         "axes.labelcolor": "#24333f", "text.color": "#24333f", "savefig.dpi": 170})
    navy, red, teal = "#183b56", "#b64545", "#168078"

    fig, axes = plt.subplots(3, 1, figsize=(11, 8), sharex=True, gridspec_kw={"height_ratios": [2, 1, 1]}, layout="constrained")
    equity = daily.equity / s["initial_equity"] * 100
    axes[0].plot(daily.index, equity, color=navy, lw=1.8, label="A · fixed hedge, net")
    axes[0].axhline(100, color="#8d989f", ls="--", lw=1, label="Starting equity")
    axes[0].set(ylabel="Wealth index (start = 100)", title="Wealth after trading and financing costs")
    axes[0].legend(loc="lower left", frameon=False)
    wealth = daily.equity / s["initial_equity"]
    dd = wealth / np.maximum.accumulate(np.r_[1., wealth])[1:] - 1
    axes[1].fill_between(daily.index, dd * 100, 0, color=red, alpha=.65)
    axes[1].set(ylabel="Drawdown (%)")
    axes[2].fill_between(daily.index, daily.gross_exposure * 100, color=teal, alpha=.6)
    axes[2].set(ylabel="Gross exposure (%)", xlabel=f"Walk-forward evaluation · {years} · holdout excluded")
    for ax in axes:
        ax.grid(axis="y", alpha=.15)
    fig.savefig(report_dir / "performance.png"); fig.savefig(report_dir / "performance.svg"); plt.close(fig)

    fig, axes = plt.subplots(1, 2, figsize=(11, 4.5), layout="constrained")
    axes[0].bar(yearly.year.astype(str), yearly.total_return * 100, color=[teal if r > 0 else red for r in yearly.total_return])
    axes[0].axhline(0, color="#aab2b8", lw=.8)
    axes[0].set(title="Every year, including flat years", ylabel="Net annual return (%)")
    by_pair = pair_year.groupby("pair").net_pnl_ex_cash_interest.sum().reindex([f"{p['y']}-{p['x']}" for p in universe["pairs"]])
    axes[1].barh(by_pair.index, by_pair, color=[teal if p > 0 else red for p in by_pair])
    axes[1].axvline(0, color="#aab2b8", lw=.8)
    axes[1].set(title="Pair contribution after costs", xlabel="Net P&L ($), excluding cash interest")
    fig.savefig(report_dir / "attribution.png"); plt.close(fig)

    fig, ax = plt.subplots(figsize=(11, 4), layout="constrained")
    grid = screens.pivot(index="pair", columns="year", values="selected").reindex(by_pair.index)
    ax.imshow(grid.to_numpy().astype(int), cmap=ListedColormap(["#e8edf0", teal]), vmin=0, vmax=1, aspect="auto")
    ax.set_xticks(range(len(grid.columns)), grid.columns)
    ax.set_yticks(range(len(grid.index)), grid.index)
    for i in range(len(grid.index)):
        for j in range(len(grid.columns)):
            ax.text(j, i, "selected" if grid.iloc[i, j] else "—", ha="center", va="center", fontsize=8,
                    color="white" if grid.iloc[i, j] else "#687681")
    ax.set(title=f"Pair selection by year ({len(selected)} of {len(screens)} selected)",
           xlabel=f"Test year · preceding {cfg['train_years']} years used for screening")
    fig.savefig(report_dir / "selection.png"); plt.close(fig)

    if not sensitivities.empty:
        fig, ax = plt.subplots(figsize=(11, 5), layout="constrained")
        ax.barh(sensitivities.scenario, sensitivities.total_return * 100,
                color=[navy if x == "baseline" else teal if r > 0 else red for x, r in zip(sensitivities.scenario, sensitivities.total_return)])
        ax.invert_yaxis(); ax.axvline(0, color="#7a8790", lw=.8)
        ax.set(title="Predeclared sensitivities · all outcomes retained", xlabel=f"Net total return, {years} (%) · one assumption changed at a time")
        fig.savefig(report_dir / "sensitivity.png"); plt.close(fig)

    def embed(name: str, alt: str) -> str:
        content = base64.b64encode((report_dir / name).read_bytes()).decode()
        return f'<figure><img src="data:image/png;base64,{content}" alt="{html.escape(alt)}"></figure>'

    yearly_table = yearly[["year", "selected_pairs", "total_return", "sharpe", "mean_gross_exposure", "completed_round_trips"]].copy()
    yearly_table["total_return"] = yearly_table.total_return.map(pct)
    yearly_table["mean_gross_exposure"] = yearly_table.mean_gross_exposure.map(pct)
    yearly_table["sharpe"] = yearly_table.sharpe.map(lambda x: "undefined" if pd.isna(x) else number(x))
    yearly_table.columns = ["Year", "Pairs", "Net return", "Sharpe", "Mean gross", "Round trips"]
    year_html = yearly_table.to_html(index=False, border=0, classes="table table-zebra", escape=True)
    ci_text = " to ".join(pct(x, 4) for x in ci["annualized_mean_interval"])
    ci_sharpe = "undefined" if ci["sharpe_interval"] is None else " to ".join(number(x) for x in ci["sharpe_interval"])
    warnings_text = "; ".join(f"{f['symbol']}: {', '.join(f['zero_volume_sessions'])}" for f in quality["funds"] if f["zero_volume_sessions"])
    if not warnings_text:
        warnings_text = "None"
    outcome = f"Net return of {pct(s['total_return'])} across {s['completed_round_trips']} completed round trips."
    if s["completed_round_trips"] < 30:
        outcome += " The trade sample is too small for a strong inference."
    points = [
        ("Total net return", pct(s["total_return"])), ("Daily Sharpe", number(s["sharpe"])),
        ("Maximum drawdown", pct(s["max_drawdown"])), ("Completed round trips", str(s["completed_round_trips"]))]
    stats_html = "".join(f'<div class="stat"><div class="stat-title">{title}</div><div class="stat-value">{value}</div></div>' for title, value in points)
    sensitivity_links = ""
    sensitivity_section = ""
    if not sensitivities.empty:
        sensitivity_links = " · [Sensitivity results](sensitivity.png)"
        sensitivity_section = embed("sensitivity.png", "One-factor sensitivity runs against the baseline")

    page = f'''<!doctype html>
<html lang="en" data-theme="corporate"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Regime-Aware ETF Pairs Trading · Baseline research</title>
<style>
*{{box-sizing:border-box}}body{{margin:0;background:#f5f7f9;color:#24333f;font:16px/1.6 system-ui,sans-serif}}
main{{max-width:1120px;margin:auto;padding:52px 28px}}header{{border-top:5px solid #183b56;padding-top:24px}}
h1{{font-size:clamp(2rem,5vw,3.3rem);line-height:1.13;margin:15px 0}}h2{{font-size:1.55rem;margin:0 0 16px}}
p{{max-width:90ch;margin:12px 0}}section{{margin-top:32px;background:white;padding:28px;border:1px solid #dfe5e9;border-radius:10px}}
.eyebrow{{font-size:12px;letter-spacing:.14em;text-transform:uppercase;color:#536875}}.lede{{font-size:1.3rem}}
.stats{{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));background:#fff;margin-top:28px;width:100%;border:1px solid #dfe5e9}}
.stat{{min-width:0;padding:20px}}.stat-title{{font-size:13px;color:#536875;white-space:normal}}.stat-value{{font-size:1.85rem;font-weight:650;white-space:normal}}
figure{{margin:20px 0}}img{{max-width:100%;height:auto}}a{{color:#126b85;text-decoration:underline}}.table-wrap{{overflow:auto}}
table{{width:100%;border-collapse:collapse;font-size:14px}}td,th{{text-align:left;padding:10px;border-bottom:1px solid #e3e8ec}}
th{{background:#f0f4f6}}.note{{padding:16px;border-left:3px solid #168078;background:#f1f8f7}}code{{overflow-wrap:anywhere;font-size:.9em}}
details{{margin:14px 0}}summary{{cursor:pointer;font-weight:600}}footer{{font-size:13px;color:#536875;margin-top:28px}}
@media(max-width:700px){{main{{padding:24px 16px}}section{{padding:18px}}.stats{{grid-template-columns:repeat(2,minmax(0,1fr))}}}}
@media print{{body{{background:white}}main{{padding:0}}section{{break-inside:avoid}}details>*{{display:block}}}}
</style></head><body><main>
<header><div class="eyebrow">Fixed-hedge baseline · {html.escape(manifest['created_utc'][:10])} · {html.escape(run.name)}</div>
<h1>Regime-Aware<br>ETF Pairs Trading</h1><p class="lede">{outcome}</p>
<p>{len(universe['etfs'])} ETFs, {len(universe['pairs'])} candidate pairs and annual walk-forward evaluation over {years}.</p>
<div class="note"><strong>Development sample only.</strong> The holdout begins on {html.escape(cfg['holdout_start'])}.</div></header>
<div class="stats">{stats_html}</div>
<section><h2>Portfolio performance</h2>
<p>The ${s['initial_equity']:,.2f} research portfolio ended at <strong>${s['final_equity']:,.2f}</strong>. Selected pair-years: <strong>{html.escape(selection_text)}</strong>.
Average gross exposure was {pct(s['mean_gross_exposure'])}; positions were held over {pct(s['fraction_sessions_in_market'], 2)} of sessions.
</p>
{embed('performance.png', 'Walk-forward net wealth, drawdown, and gross exposure, during evaluation')}
<p>Gross leg P&amp;L was ${s['price_pnl_dollars'] + s['dividend_pnl_dollars']:,.2f}; transaction costs were ${s['transaction_cost_dollars']:,.2f} and borrowing was ${s['borrow_cost_dollars']:,.2f}.
The assumed cash rate was {pct(costs['cash_credit_annual'], 2)}. Annual one-way turnover was {number(s['annualized_one_way_turnover'], 3)} times NAV; average holding duration was {number(s['mean_holding_sessions'], 1)} sessions.</p></section>
<section><h2>Pair selection</h2>
<p>{len(selected)} of {len(screens)} pair-years passed the screen. Each column uses only the training period preceding the year shown.</p>
{embed('selection.png', 'Pair eligibility matrix: rejected pair-years and selected pair-years')}
<div class="table-wrap">{year_html}</div>
<p>All years are included, even when no pair qualifies.</p>
{embed('attribution.png', 'Annual performance including flat years and net profit contribution by pair')}</section>
<section><h2>Uncertainty and sensitivity</h2>
<p>The 95% block-bootstrap interval for annualized mean excess return is <strong>{ci_text}</strong>; the Sharpe interval is <strong>{ci_sharpe}</strong> ({block}-session circular blocks, {cfg['uncertainty']['replications']:,} seeded draws).
The intervals describe this sample. They cannot account for changes in market conditions or for the choice of strategy.</p>
{sensitivity_section}</section>
<section><h2>What is verified, and what is assumed</h2>
<p>The local data audit covers {len(quality['funds'])} funds. The largest adjustment reconciliation difference was {max(f['max_adjustment_reconciliation_bps'] for f in quality['funds']):.3f} basis points.</p>
<p><strong>Quarantined quote:</strong> {html.escape(warnings_text)}. No fill uses an unreliable quote. Historical quality flags enter eligibility only when present in the training window. The original cache is retained.</p>
<p>Costs per traded dollar include {costs['commission_bps']:g} bps in commission and {costs['slippage_bps']:g} bps in slippage. Annual borrow is {pct(costs['borrow_annual'], 2)} and debit financing is {pct(costs['debit_annual'], 2)}. The model assumes shares are available to borrow and fills fractional orders at the next close.</p>
<details><summary>Maths and execution in plain language</summary>
<p>Fit log total-return index Y = α + β log total-return index X + residual on training data. A residual measures deviation from a historical relationship; it is not money in a trading account.</p>
<p>At close t, standardize the residual using the preceding {signal['lookback']} observations. Enter beyond ±{signal['entry_z']:g}, exit on convergence to ±{signal['exit_z']:g}, stop beyond ±{signal['stop_z']:g}, and cap holding at {signal['max_holding_sessions']} sessions. The order fills at close t+1, first earning returns over t+1 to t+2.</p>
<p>For gross allocation g and direction s, weights are s·g/(1+β) and −s·g·β/(1+β). Beta is a dollar hedge ratio. The ledger separately accounts for actual signed ETF positions, cash distributions, costs and daily rebalances.</p></details>
<details><summary>Limitations that change the interpretation</summary>
<p>The universe contains today's survivors and was chosen with current knowledge. Historical prices are a current vendor vintage, not archived point-in-time data. There is no reconstructed historical bid-ask spread, short inventory, order book, tax or dividend-payment calendar. Close-auction fills and costs are assumptions. Holm correction addresses the tests within each annual family, not all research decisions. Small realized exposure prevents a strong comparison of market conditions.</p></details></section>
<section><h2>Validation</h2>
<p>The {cfg['validation_year']} development validation return was {pct(val['total_return']) if val else 'not run'} and is excluded from every headline metric above.</p></section>
<footer><p>Sources: <a href="https://help.yahoo.com/kb/SLN28256.html">Yahoo adjustments</a> · <a href="https://ranaroussi.github.io/yfinance/">yfinance and personal research use</a> · <a href="https://www.statsmodels.org/stable/generated/statsmodels.tsa.stattools.coint.html">Engle–Granger test</a>. Issuer references are saved in the universe config.</p>
<p>Standalone local report. Charts and styles are embedded; no server or external scripts are required.</p>
<p>Config hash <code>{manifest['config_sha256']}</code><br>Data hash <code>{manifest['data_sha256']}</code></p></footer>
</main></body></html>'''
    (report_dir / "report.html").write_text(page)
    summary_text = f'''# Initial baseline findings

{outcome}

| Metric | Walk-forward {years} |
|---|---:|
| Net total return | {pct(s['total_return'])} |
| CAGR | {pct(s['cagr'], 4)} |
| Sharpe | {number(s['sharpe'])} |
| Maximum drawdown | {pct(s['max_drawdown'])} |
| Mean gross exposure | {pct(s['mean_gross_exposure'])} |
| Annual one-way turnover | {number(s['annualized_one_way_turnover'], 3)} × NAV |
| Completed round trips | {s['completed_round_trips']} |
| Mean holding period | {number(s['mean_holding_sessions'], 1)} sessions |

Selected pair-years: {selection_text}. Flat years remain in every aggregate metric. Gross leg P&L was ${s['price_pnl_dollars'] + s['dividend_pnl_dollars']:.2f}, transaction costs ${s['transaction_cost_dollars']:.2f}, and borrow ${s['borrow_cost_dollars']:.2f}. The {cfg['validation_year']} validation return ({pct(val['total_return']) if val else 'not run'}) is separate.

The {block}-session block-bootstrap 95% interval for the annualized mean is {ci_text}. The Sharpe interval is {ci_sharpe}. Both depend on the selected sample.

The local data audit flags these zero-volume quotes for review — {warnings_text}.

[Visual report](report.html) · [Performance](performance.png) · [Pair selection](selection.png) · [Attribution](attribution.png){sensitivity_links}
'''
    (report_dir / "findings.md").write_text(summary_text)
    return report_dir / "report.html"
