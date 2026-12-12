"""Offline comparison report, lightweight results explorer, and exportable figures."""
from __future__ import annotations

import base64
import html
import os
from pathlib import Path

import numpy as np
import pandas as pd

from .adaptive import VARIANTS
from .config import read_json

COLORS = dict(A="#253c52", B="#c45a43", C="#167b72", D="#79529a", V="#9b751e", KV="#347bab")


def generate(root: Path, comparison: Path) -> Path:
    if read_json(comparison / "status.json")["status"] != "complete":
        raise ValueError("Only completed comparisons can produce a report")
    os.environ.setdefault("MPLCONFIGDIR", str(root / ".cache/matplotlib"))
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.colors import TwoSlopeNorm

    out = root / "reports" / comparison.name
    out.mkdir(parents=True, exist_ok=True)
    names = list(VARIANTS)
    primary = pd.read_csv(comparison / "primary.csv").set_index("variant").loc[names]
    experiments = pd.read_csv(comparison / "all_experiments.csv")
    validation = pd.read_csv(comparison / "validation.csv")
    base = read_json(comparison / "baseline_config.json")
    adaptive = read_json(comparison / "adaptive_config.json")
    uncertainty = read_json(comparison / "paired_uncertainty.json")
    interval = next(x for x in uncertainty["intervals"] if x["block_sessions"] == base["uncertainty"]["block_sessions"])
    daily, decisions, yearly, pair_year = {}, {}, [], []
    for v, row in primary.iterrows():
        folder = root / "experiments/runs" / row.run_id / "walk_forward"
        daily[v] = pd.read_csv(folder / "daily.csv", index_col=0, parse_dates=True)
        decisions[v] = pd.read_csv(folder / "decisions.csv", parse_dates=["date"])
        yearly.append(pd.read_csv(folder / "by_year.csv").assign(variant=v))
        pair_year.append(pd.read_csv(folder / "by_pair_year.csv").assign(variant=v))
    yearly, pair_year = pd.concat(yearly, ignore_index=True), pd.concat(pair_year, ignore_index=True)
    yearly.to_csv(out / "by_year.csv", index=False, float_format="%.12g")
    pair_year.to_csv(out / "by_pair_year.csv", index=False, float_format="%.12g")
    screen = pd.read_csv(root / "experiments/runs" / primary.loc["A", "run_id"] / "walk_forward/screening.csv")
    selected = screen.loc[screen.selected]
    selection = ", ".join(f"{r.pair} ({r.year})" for r in selected.itertuples()) or "none"
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.spines.top": False,
                         "axes.spines.right": False, "axes.titleweight": "bold",
                         "figure.facecolor": "white", "text.color": "#253c52", "savefig.dpi": 170})

    def save(fig, name):
        fig.savefig(out / f"{name}.png")
        fig.savefig(out / f"{name}.svg")
        plt.close(fig)

    fig, axes = plt.subplots(3, 1, figsize=(11, 8), sharex=True, layout="constrained",
                             gridspec_kw={"height_ratios": [2, 1, 1]})
    for v, d in daily.items():
        wealth = d.equity / base["initial_equity"]
        axes[0].plot(d.index, (wealth - 1) * 100, label=f"{v} · {VARIANTS[v]}", color=COLORS[v],
                     lw=1.5, ls="--" if v in ("V", "KV") else "-")
        dd = wealth / np.maximum.accumulate(np.r_[1, wealth])[1:] - 1
        axes[1].plot(d.index, dd * 100, color=COLORS[v], lw=1)
        axes[2].plot(d.index, d.gross_exposure * 100, color=COLORS[v], lw=.8, alpha=.8)
    selection_label = "one eligible test pair-year" if len(selected) == 1 else f"{len(selected)} eligible test pair-years"
    axes[0].set(title=f"Six models, {selection_label}", ylabel="Cumulative net return (%)")
    axes[0].legend(ncol=3, fontsize=8, frameon=False, loc="lower left")
    axes[1].set(ylabel="Drawdown (%)")
    axes[2].set(ylabel="Gross exposure (%)", xlabel="2015–2023 development walk-forward · holdout excluded")
    axes[2].set_xlim(pd.Timestamp(daily["A"].index[0].year, 1, 1), daily["A"].index[-1])
    for ax in axes:
        ax.grid(axis="y", alpha=.15)
    save(fig, "comparison")

    fig, axes = plt.subplots(1, 3, figsize=(11, 4.3), layout="constrained")
    colors = [COLORS[v] for v in names]
    axes[0].bar(names, primary.mean_gross_exposure * 100, color=colors)
    axes[0].set(title="Different realized exposure", ylabel="Mean gross exposure (% of NAV)")
    axes[1].bar(names, primary.annualized_one_way_turnover, color=colors)
    axes[1].set(title="Actual trading is charged", ylabel="Annual one-way turnover (× NAV)")
    x, width = np.arange(len(names)), .25
    axes[2].bar(x - width, primary.price_pnl_dollars + primary.dividend_pnl_dollars, width, label="ETF P&L", color="#347bab")
    axes[2].bar(x, -primary.transaction_cost_dollars, width, label="Execution", color="#c45a43")
    axes[2].bar(x + width, -primary.borrow_cost_dollars, width, label="Borrow", color="#9b751e")
    axes[2].set_xticks(x, names)
    axes[2].axhline(0, color="#9ba8b0", lw=.8)
    axes[2].set(title="P&L and costs", ylabel="Dollars on initial 100,000")
    axes[2].legend(fontsize=8, frameon=False)
    save(fig, "exposure_costs")

    comparisons = interval["comparisons"]
    fig, ax = plt.subplots(figsize=(11, 4.6), layout="constrained")
    for i, result in enumerate(comparisons):
        m = result["annualized_mean_difference"]
        lo, hi = np.array(m["bonferroni"]) * 10000
        ax.plot([lo, hi], [i, i], color="#acb7c0", lw=2, label="Wider six-comparison interval" if i == 0 else None)
        lo, hi = np.array(m["pointwise_95"]) * 10000
        ax.plot([lo, hi], [i, i], color="#253c52", lw=5, label="Pointwise 95%" if i == 0 else None)
        ax.plot(m["estimate"] * 10000, i, "o", color="#167b72", ms=7, label="Observed difference" if i == 0 else None)
    ax.axvline(0, color="#b34f43", ls="--", lw=1)
    ax.set_yticks(range(len(comparisons)), [r["comparison"].replace("-", " − ") for r in comparisons])
    ax.set_ylim(len(comparisons) + .1, -.5)
    ax.set(title="Paired differences remain uncertain", xlabel="Annualized mean net-return difference (basis points)")
    ax.legend(ncol=3, fontsize=8, frameon=False, loc="lower left")
    save(fig, "paired_uncertainty")

    order = list(dict.fromkeys(experiments.scenario))
    pivot = experiments.pivot(index="scenario", columns="variant", values="total_return").reindex(index=order, columns=names) * 100
    bound = max(abs(pivot.min().min()), abs(pivot.max().max()), .0001)
    fig, ax = plt.subplots(figsize=(11, max(2.8, len(order) * .44 + 1)), layout="constrained")
    im = ax.imshow(pivot, cmap="RdYlGn", norm=TwoSlopeNorm(vmin=-bound, vcenter=0, vmax=bound), aspect="auto")
    ax.set_xticks(range(len(names)), names)
    ax.set_yticks(range(len(order)), order)
    for i in range(len(order)):
        for j in range(len(names)):
            value = pivot.iloc[i, j]
            ax.text(j, i, "—" if pd.isna(value) else f"{value:+.3f}%", ha="center", va="center", fontsize=9,
                    color="white" if abs(value) > .7 * bound else "#24333f")
    ax.set(title="Every prespecified experiment · no favorable setting promoted",
           xlabel="Total net return 2015–2023 · blank cells are inapplicable scenarios")
    fig.colorbar(im, ax=ax, shrink=.65, label="Total net return (%)")
    save(fig, "sensitivity")

    model_rows, model_images = [], []
    artifacts = list(dict.fromkeys(decisions["B"].get("model_artifact", pd.Series(dtype=str)).dropna()))
    for identifier in artifacts:
        folder = comparison / "models" / identifier
        parameters = read_json(folder / "parameters.json")
        path = pd.read_csv(folder / "filtered_path.csv", index_col=0, parse_dates=True)
        test = path.loc[~path.is_training]
        model_rows.append({"Pair": parameters["pair"], "Year": parameters["test_year"],
                           "Training ends": parameters["fit_end"], "Chosen q": parameters["kalman"]["chosen_q"],
                           "HMM valid": parameters["hmm"]["valid"],
                           "High/low E[u²]": round(parameters["hmm"].get("high_low_risk_ratio", np.nan), 2),
                           "Beta min": round(test.beta.min(), 4), "Beta max": round(test.beta.max(), 4)})
        fig, axes = plt.subplots(3, 1, figsize=(11, 8), sharex=True, layout="constrained")
        axes[0].plot(test.index, test.beta, color=COLORS["B"], label="Filtered Kalman β")
        axes[0].axhline(parameters["fixed_beta"], color=COLORS["A"], ls="--", label="Fixed OLS β")
        axes[0].set(title=f"{parameters['pair']} · {parameters['test_year']} · information available at each close",
                    ylabel="Dollar hedge ratio")
        axes[0].legend(frameon=False, fontsize=9)
        axes[1].plot(test.index, test.p_high, color=COLORS["C"], label="Filtered high-risk probability")
        axes[1].axhline(adaptive["hmm"]["suspend_probability"], color="#b34f43", ls="--", lw=.8, label="Suspend / resume")
        axes[1].axhline(adaptive["hmm"]["resume_probability"], color="#b34f43", ls="--", lw=.8)
        axes[1].set(ylabel="HMM probability", ylim=(-.03, 1.03))
        axes[1].legend(frameon=False, fontsize=9)
        axes[2].plot(test.index, test.relative_volatility * 10000, color=COLORS["V"], label="20-session relative volatility")
        vp = parameters["volatility"]
        axes[2].axhline(vp["suspend"] * 10000, color="#b34f43", ls="--", lw=.8, label="Training suspend / resume thresholds")
        axes[2].axhline(vp["resume"] * 10000, color="#b34f43", ls="--", lw=.8)
        axes[2].set(ylabel="Daily shock std (bps)", xlabel="Close-t features execute no earlier than the next close")
        axes[2].legend(frameon=False, fontsize=9)
        name = f"model_{parameters['test_year']}_{parameters['pair']}"
        save(fig, name)
        model_images.append((name, f"Filtered beta, HMM probability and volatility for {parameters['pair']}"))

    def pct(value):
        return "undefined" if pd.isna(value) else f"{value * 100:.3f}%"

    def num(value, digits=2):
        return "undefined" if pd.isna(value) else f"{value:.{digits}f}"

    def embed(name, alt):
        data = base64.b64encode((out / f"{name}.png").read_bytes()).decode()
        return f'<figure><img src="data:image/png;base64,{data}" alt="{html.escape(alt)}"></figure>'

    def table(frame, selectable=False):
        head = "".join(f'<th scope="col">{html.escape(str(c))}</th>' for c in frame)
        rows = []
        for _, row in frame.iterrows():
            attr = f' data-variant="{html.escape(str(row["Model"]), quote=True)}"' if selectable else ""
            rows.append(f'<tr{attr}>' + "".join(f"<td>{html.escape(str(row[c]))}</td>" for c in frame) + "</tr>")
        return f'<div class="table-wrap"><table><thead><tr>{head}</tr></thead><tbody>{"".join(rows)}</tbody></table></div>'

    summary = pd.DataFrame({"Model": primary.index, "Method": primary.description,
        "Net return": primary.total_return.map(pct), "Sharpe": primary.sharpe.map(num),
        "Max DD": primary.max_drawdown.map(pct), "Mean gross": primary.mean_gross_exposure.map(pct),
        "Turnover / yr": primary.annualized_one_way_turnover.map(lambda x: num(x, 3)),
        "Trades": primary.completed_round_trips.astype(int),
        "Mean hold": primary.mean_holding_sessions.map(lambda x: num(x, 1))}).reset_index(drop=True)
    year_table = pd.DataFrame({"Model": yearly.variant, "Year": yearly.year, "Selected pairs": yearly.selected_pairs,
        "Net return": yearly.total_return.map(pct), "Mean gross": yearly.mean_gross_exposure.map(pct),
        "Trades": yearly.completed_round_trips.astype(int)})
    scenario_table = pd.DataFrame({"Model": experiments.variant, "Scenario": experiments.scenario,
        "Net return": experiments.total_return.map(pct), "Sharpe": experiments.sharpe.map(num),
        "Mean gross": experiments.mean_gross_exposure.map(pct), "Trades": experiments.completed_round_trips.astype(int)})
    val_table = pd.DataFrame({"Model": validation.variant, "2014 net return": validation.total_return.map(pct),
                              "Trades": validation.completed_round_trips.astype(int)})
    positive = ", ".join(primary.loc[primary.total_return > 0].index) or "none"
    includes_zero = all(r["annualized_mean_difference"]["pointwise_95"][0] <= 0 <= r["annualized_mean_difference"]["pointwise_95"][1]
                        for r in comparisons)
    interval_text = ("Every declared return-difference interval includes zero." if includes_zero
                     else "Some conditional intervals exclude zero; they do not correct the full research process.")
    cv = next(r for r in comparisons if r["comparison"] == "C-V")["annualized_mean_difference"]
    cv_range = " to ".join(f"{v * 10000:+.3f}" for v in cv["pointwise_95"])
    options = '<option value="all">All models</option>' + "".join(f'<option value="{v}">{v} · {label}</option>' for v, label in VARIANTS.items())
    model_table = table(pd.DataFrame(model_rows)) if model_rows else "<p>No eligible test pairs.</p>"
    b = primary.loc["B"]
    original_ledger = root / "experiments/runs/baseline-v1/walk_forward/daily.csv"
    current_ledger = root / "experiments/runs" / primary.loc["A", "run_id"] / "walk_forward/daily.csv"
    baseline_statement = ("A reproduces the original baseline." if original_ledger.exists()
        and original_ledger.read_bytes() == current_ledger.read_bytes()
        else "A is the fixed-hedge control for this configuration.")
    negative_c = experiments.loc[(experiments.variant == "C") & experiments.scenario.str.startswith(("cost-", "borrow-"))
                                 & (experiments.total_return < 0), "scenario"].tolist()
    sensitivity_statement = (f"C is negative in these cost/borrow checks: {', '.join(negative_c)}. " if negative_c else "")
    sensitivity_statement += ("No favorable sensitivity replaces a primary parameter." if len(experiments) > 6
                              else "This comparison contains only primary runs; no sensitivities were evaluated here.")
    page = f'''<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>ETF pairs · Adaptive research comparison</title><style>
*{{box-sizing:border-box}}body{{margin:0;background:#f3f5f6;color:#24333f;font:16px/1.6 system-ui,sans-serif}}
main{{max-width:1180px;margin:auto;padding:48px 28px}}header{{border-top:5px solid #253c52;padding-top:22px}}
h1{{font-size:clamp(2rem,4.8vw,3.3rem);line-height:1.14;max-width:24ch;margin:14px 0 22px}}h2{{font-size:1.55rem;margin-top:0}}
.kicker{{text-transform:uppercase;font-size:12px;letter-spacing:.14em;color:#5c6e7a}}.lede{{font-size:1.25rem;max-width:75ch}}
section{{margin-top:28px;background:white;border:1px solid #dce3e7;border-radius:8px;padding:28px}}p{{max-width:95ch}}
.note{{padding:16px 20px;background:#e8f2ef;border-left:3px solid #167b72}}figure{{margin:22px 0}}img{{display:block;width:100%;height:auto}}
.table-wrap{{overflow-x:auto;margin:18px 0}}table{{border-collapse:collapse;width:100%;font-size:14px;font-variant-numeric:tabular-nums}}
th,td{{padding:11px 12px;text-align:right;border-bottom:1px solid #e2e7eb;white-space:nowrap}}th{{background:#edf1f4}}
th:first-child,td:first-child,th:nth-child(2),td:nth-child(2){{text-align:left}}tr[hidden]{{display:none}}tbody tr:hover{{background:#f5f8fa}}
select{{font:inherit;padding:8px 12px;border:1px solid #7f909d;border-radius:4px;background:white;max-width:100%}}label{{font-weight:600;margin-right:12px}}
details{{margin:20px 0}}summary{{font-weight:600;cursor:pointer;padding:8px 0}}a{{color:#146b83}}footer,.small{{color:#526773;font-size:14px}}
:focus-visible{{outline:3px solid #347bab;outline-offset:3px}}code{{overflow-wrap:anywhere}}
@media(max-width:700px){{main{{padding:24px 14px}}section{{padding:18px}}th,td{{padding:9px}}}}
@media print{{body{{background:white}}main{{padding:0}}section{{break-inside:avoid}}details>*{{display:block}}.controls{{display:none}}tr[hidden]{{display:table-row}}}}
</style></head><body><main>
<header><div class="kicker">Research note 02 · {html.escape(comparison.name)} · stages 3–5</div>
<h1>Adaptive models add complexity.<br>The evidence remains thin.</h1>
<p class="lede">The frozen comparison tests Kalman hedge ratios, HMM regime gates and simple volatility controls. {interval_text}</p>
<div class="note"><strong>Eligible test pair-years:</strong> {html.escape(selection)}.
Primary models completed {int(primary.completed_round_trips.min())}–{int(primary.completed_round_trips.max())} trades each.
The 2024–2025 holdout remains sealed and undownloaded.</div></header>
<section><h2>The six controlled comparisons</h2>
<p>Same pair selection, initial risk budgets, starting capital and next-close execution. Gates reduce exposure; results are not rescaled to equal realized volatility. Returns cover all nine development test years, 2015–2023, including flat years.</p>
{table(summary)}<p class="small">Return and drawdown are percentages of portfolio NAV. Turnover is absolute traded notional / NAV, annualized. Mean holding periods count trading-session intervals. V and KV are volatility controls.</p>
{embed('comparison', 'Six-model net return, drawdown and gross exposure, including flat years')}
<p>{baseline_statement} Positive primary total return: {positive}. A small positive estimate from a handful of trades does not establish an investable edge.</p></section>
<section><h2>What adaptation changed</h2>
<p>Kalman measures today's surprise using the prior state, then updates the hedge for tomorrow's order. Noise calibration uses a chronological inner training split and predictive likelihood, never trading profits. A changing model residual is never treated as a portfolio return.</p>
<p>HMM and volatility controls see the same fixed-OLS relative-return shock. Training scaling and HMM parameters stay fixed within each test year; probabilities use forward updates only. A high-risk state is a statistical label, not a diagnosis of broken cointegration.</p>
{model_table}{"".join(embed(*item) for item in model_images)}
<p>C's gate was open on {pct(primary.loc['C','fraction_selected_sessions_gate_open'])} of selected test sessions; V's on {pct(primary.loc['V','fraction_selected_sessions_gate_open'])}. Actual exposure also depends on z-score entries, exits and cooldowns.</p></section>
<section><h2>Exposure, turnover and real costs</h2>
{embed('exposure_costs', 'Average exposure, annual turnover, ETF profit and execution and borrow costs')}
<p>All quantity changes, including daily hedge rebalances, incur costs. B's annual one-way turnover was {b.annualized_one_way_turnover:.4f}× NAV versus A's {primary.loc['A','annualized_one_way_turnover']:.4f}×. Its execution costs were USD {b.transaction_cost_dollars:.2f} and borrowing USD {b.borrow_cost_dollars:.2f}.</p>
<p>Changes in β alone produced {b.beta_only_target_motion:.6f} of cumulative target-weight motion while B stayed in a trade. This is a target diagnostic, not an additive decomposition of actual traded dollars. Entry/exit changes also affect turnover.</p>
<p>Assumptions: 0.5 bp commission + 1.5 bp slippage per traded dollar, 1% annual borrow, 0% cash credit and 5% debit financing. Historical borrow availability and auction fills are not observed.</p></section>
<section><h2>Uncertainty exceeds the apparent gain</h2>
{embed('paired_uncertainty', 'Paired block-bootstrap intervals for all six prespecified model differences')}
<p>C minus V is {cv['estimate'] * 10000:+.3f} basis points per year, with a 95% interval of {cv_range} bps. This measures total-portfolio annualized mean net return, not returns conditional on trading.</p>
<p>All models use identical sampled date blocks: 2,000 draws, primary length 20 sessions, with 5/60-session checks saved. Wider intervals use a Bonferroni adjustment for six comparisons. These remain descriptive: sparse trades, development-set reuse and a survivor universe limit inference.</p></section>
<section><h2>Every sensitivity is retained</h2>
{embed('sensitivity', 'Every primary and one-factor sensitivity run; blank cells are inapplicable')}
<p>{html.escape(sensitivity_statement)} The full registered design covers execution costs, borrow, lookback, entry, process noise and gate thresholds. Results can change sign with only a few trades.</p></section>
<section id="explorer"><h2>Explore the saved evidence</h2>
<p>This lightweight viewer filters saved tables. It works offline; it does not refit models or change experiments.</p>
<div class="controls"><label for="model-filter">Model</label><select id="model-filter">{options}</select>
<p id="filter-status" class="small" aria-live="polite">Showing all models.</p></div>
<details open><summary>Calendar-year results, including inactive years</summary>{table(year_table, True)}</details>
<details><summary>All {len(experiments)} experiments</summary>{table(scenario_table, True)}</details>
<details><summary>Separate 2014 development validation</summary>{table(val_table, True)}</details>
<p>No model traded during 2020 or 2022: the common screen selected no pair. This is abstention, not evidence that a regime detector navigated either market. Download <a href="by_pair_year.csv">pair/year contributions</a> or <a href="by_year.csv">full annual metrics</a>.</p></section>
<section><h2>Research decision</h2>
<p>Preserve the primary specification and the failed hypotheses. This small development sample does not justify promoting an adaptive version. The 2024–2025 holdout remains unavailable to this version; its eventual release should be a separately registered evaluation of frozen comparisons.</p>
<p>The universe contains today's surviving funds. Data are a current vendor vintage; costs, short availability, dividend cash timing and fractional next-close fills are assumptions. Wide intervals do not remove these limitations.</p>
<p><a href="../../docs/adaptive-protocol.md">Registered model protocol</a> · <a href="../../experiments/comparisons/{comparison.name}/all_experiments.csv">Raw experiments</a> · <a href="../../notebooks/04_kalman_and_regimes.ipynb">Maths notebook</a> · <a href="../../notebooks/05_adaptive_comparison.ipynb">Comparison notebook</a></p></section>
<footer><p>Methods: <a href="https://www.cs.unc.edu/~welch/media/pdf/kalman_intro.pdf">Welch &amp; Bishop: Kalman filtering</a> · <a href="https://web.mit.edu/6.435/www/Rabiner89.pdf">Rabiner: hidden Markov models</a>. Data sources and original assumptions remain documented in the repository.</p>
<p>Generated from saved runs. Figures are also supplied as PNG/SVG. No server, external scripts or network connection is required.</p></footer>
</main><script>
const selector=document.getElementById('model-filter');
selector.addEventListener('change',()=>{{const value=selector.value;
document.querySelectorAll('tr[data-variant]').forEach(row=>{{row.hidden=value!=='all'&&row.dataset.variant!==value;}});
document.getElementById('filter-status').textContent=value==='all'?'Showing all models.':'Showing model '+value+'.';}});
</script></body></html>'''
    (out / "report.html").write_text(page)
    md_rows = "\n".join("| " + " | ".join(map(str, row)) + " |" for row in summary.to_numpy())
    (out / "findings.md").write_text(f"""# Adaptive comparison findings

The six-model comparison does not establish a reliable advantage. Only {selection} passed the unchanged screen in 2015–2023. {interval_text}

| Model | Method | Net return | Sharpe | Max DD | Mean gross | Turnover / yr | Trades | Mean hold |
|---|---|---:|---:|---:|---:|---:|---:|---:|
{md_rows}

Net total returns are A {pct(primary.loc['A','total_return'])}, B {pct(primary.loc['B','total_return'])}, C {pct(primary.loc['C','total_return'])}, D {pct(primary.loc['D','total_return'])}, V {pct(primary.loc['V','total_return'])}, and KV {pct(primary.loc['KV','total_return'])}. C−V is {cv['estimate'] * 10000:+.3f} bps annualized mean return with a 95% paired 20-session-block interval of [{cv_range}] bps. Exposure differs; this is not an equal-realized-risk comparison.

All {len(experiments)} runs are saved. {sensitivity_statement} Calendar-year and pair attribution retain inactivity, including 2020 and 2022.

Kalman uses a random-walk regression, nested predictive noise calibration, prior innovations for signals, posterior beta for next-close orders and costs on every rebalance. HMM scale/parameters are fitted on training data; test probabilities are filtered. States describe relative-return shocks, not proof of broken cointegration.

Paired bootstrap intervals use common date blocks, 2,000 seeded draws and 5/20/60-session lengths, with pointwise and six-comparison Bonferroni bands. They are descriptive and conditional on sparse reused development data. The 2014 validation is separate. The 2024–2025 holdout remains sealed and undownloaded.

Open the [offline report and results viewer](report.html), [registered protocol](../../docs/adaptive-protocol.md), [all experiments](../../experiments/comparisons/{comparison.name}/all_experiments.csv), and [paired uncertainty](../../experiments/comparisons/{comparison.name}/paired_uncertainty.json).
""")
    return out / "report.html"
