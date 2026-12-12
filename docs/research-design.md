# Research protocol — registered before the first performance run

**Question:** Can adaptive hedge ratios and information available at the time about market regimes improve a daily ETF pairs strategy after costs? A negative answer is useful. Version 0.1 implements A, the fixed-hedge baseline. B–D are future experiments, not results.

## Universe and chronology

Sixteen US-listed ETFs/commodity trusts, eight predetermined oriented pairs: SPY/IVV, VTI/ITOT, IWM/VTWO, EFA/VEA, EEM/VWO, AGG/BND, GLD/IAU, VNQ/IYR. Exact inception dates, issuer links and pair rationales are in `configs/universe.json`. The first symbol is always the regression dependent variable. We do not search both orientations or all 120 combinations.

The universe deliberately includes very close substitutes and looser economic relationships. Similar holdings do not guarantee a stationary spread or tradable profits. Historical index changes matter. Selection from surviving funds in November 2026 creates survivorship and researcher-selection bias; annual out-of-sample splits do not remove it. A later robustness study should reconstruct historical eligible and delisted funds where free evidence permits. Historical liquidity is checked using training observations, not current fund size.

- Download 2011-01-01 through 2023-12-31: 13 years, after every fund's inception.
- Validation: train 2011–2013, execute during 2014. This is a disclosed development period, not part of the headline result.
- Annual walk-forward tests: 2015–2023. Each test year uses only its preceding three calendar years to screen, fit and size; coefficients and budgets stay fixed within that year. Earlier test data can become later training data once historically available.
- Initial signal parameters are fixed without a performance search. Validation is reported, with no performance-based veto or parameter selection in v1.
- Final chronological holdout: 2024-01-01 through 2025-12-31. The downloader and evaluator reject it. No holdout price rows are downloaded. Releasing it requires a later version after the entire A–D design and primary comparisons are frozen.
- 2026 is excluded. Current issuer descriptions establish identity and inception, not a point-in-time universe.

## Screening and risk budget

Each annual training window has at least 700 sessions. Run one Engle–Granger test per prespecified pair, with a constant and AIC lag selection (maximum 10). Use Holm's family-wise correction at 5% across all eight candidate hypotheses, including p=1 for unusable tests. This accommodates arbitrary dependence within a screening family; it does not correct all repeated yearly or exploratory experiments. Require ADF level p-values > 0.05 and first-difference p-values < 0.05 as an I(1) diagnostic, not proof. Reject degenerate fits, slopes outside [0.5, 2], residual AR(1) half-lives outside [2, 60] sessions, and either leg's training median dollar volume below $1m. Select at most four eligible pairs by corrected p-value, ties by pair name. It is acceptable to select none.

Signals use **log forward total-return indices**. With split-normalized Yahoo close C and same-basis cash distribution D, R_t=(C_t+D_t)/C_(t-1)-1 and T_t=T_(t-1)(1+R_t), starting at 100. Regress log(T_y)=alpha+beta log(T_x)+epsilon. Backward-adjusted Close is retained only for quality checks. This avoids using later dividend adjustment factors to construct features; retrospective data corrections remain a limitation.

For gross allocation g and direction s, target weights are w_y=s*g/(1+beta), w_x=-s*g*beta/(1+beta). A log coefficient is a **dollar hedge ratio**, not a fixed share count. Quantities at fill are q_i=w_i*equity/C_i in the provider's split-normalized share basis. Dollar weights rebalance daily while active; every change costs money. Beta is fixed per year. Returns come from those quantities and cash, never from changes in epsilon. The hedge is a first-order log-return approximation and need not be exactly dollar neutral.

Each pair targets 1% annualized portfolio volatility using training daily leg total returns, capped at 25% gross NAV, 15% absolute NAV in one ETF, and 1% of training median daily dollar volume per leg at the starting $100,000 capital. Maximum total target gross exposure is 100%. These conservative caps can make returns very small. Unallocated capital stays cash; budgets are not redistributed when other pairs are inactive. Gross and concentration caps apply at fills; market drift can exceed them before the next fill. All variants must retain the same budget/cap rules; differences in realized exposure must be reported.

## Signals and execution

At close t, compute the spread z-score using the preceding 60 spread observations (mean and sample standard deviation exclude t). Enter long spread below -2 or short above +2, only inside the |z|<4 stop boundary. Exit on convergence to the same-side 0.5 threshold, crossing the mean, |z|>=4, invalid signal, or 20 held sessions. After a stop/timeout, wait five signal sessions. No same-day reversal.

The direction decided after close t fills at **close t+1**, then first earns price/dividend P&L over t+1 to t+2. Fractional, target-notional closing fills are an explicit approximation; close-auction impact and actual order-size determination are not reconstructed. Apply commission/slippage to each traded leg's notional, including daily rebalances and annual exits. Preannounce liquidation at the last close of each evaluation year; force a zero target on the penultimate decision day. Start each fold flat. Signals are not carried across a refit.

The cash-and-position ledger marks actual ETF close prices, accrues long distributions and short manufactured distributions on the ex-date, segregates short-sale collateral, charges borrowing and financing over calendar days, and reconciles cash plus signed positions to equity. Ex-date cash recognition approximates payable/receivable accounting; payment-date lags and taxes are not modeled. Close and dividends are already split normalized: do not apply split ratios again. This basis makes dollar P&L invariant to stock splits; quantities are not literal historical tape shares. Adjustment histories are not point-in-time vintages.

Costs are assumptions: 0.5 bp commission plus 1.5 bp slippage per traded dollar, 1% annual short borrow, 0% cash credit, 5% debit financing. Short proceeds receive no rebate. Assumed continuous borrow availability, no recalls, no taxes, no minimum commission, fractional shares. Fund expenses are already in market prices; do not subtract them twice. These are research assumptions, not measured historical execution costs.

## Evaluation and experiments

Report validation separately from concatenated 2015–2023 walk-forward tests. Report net total return, CAGR, annualized daily Sharpe against the configured cash rate, maximum drawdown including starting capital, exposure, turnover (one-way absolute traded notional / pretrade NAV), completed round trips, holding sessions, per-pair contribution and calendar-year results. Count annual forced exits and their costs. Never omit flat years.

Use seeded circular moving-block bootstrap intervals (20-session blocks, 2,000 draws) for annualized mean and Sharpe. Also show block-length sensitivity at 5 and 60 sessions. Intervals condition on the chosen strategy and observed path; they do not remove universe bias, selection bias or nonstationarity. Label them descriptive uncertainty estimates, not proof of alpha.

Run all predeclared one-way cost scenarios 1/2/5/10 bps, borrow rates 0/1/3%, and one-at-a-time lookbacks 40/60/90 and entry thresholds 1.5/2/2.5. Retain every result; do not select the best. Describe 2020 and 2022 by calendar year without selecting stress periods after viewing pair returns. Save config/data/code hashes, environment versions, daily ledger, fills, trades, screening rejections and experiment records.

## Milestones

1. **This delivery:** verified free-data access and adjustment audit, reproducible baseline, hand-checkable tests, notebooks, report, and sealed holdout.
2. **Kalman B:** estimate theta_t=(alpha_t,beta_t) as a random walk; observe y_t=[1,x_t]theta_t+noise. Estimate state/observation noise using past training/validation only, use causal filter updates, constrain pathological beta, cost every hedge adjustment. Match the baseline's signal, fill and risk rules.
3. **Regime C/D:** first implement a simple trailing-volatility gate as a control. Then compare a two-state HMM fitted on past standardized spread innovations/volatility. Freeze the scaler and fitted parameters within a test window; recurse filtered state probabilities only. State labels describe distributions and do not prove cointegration breakdown.
4. **Final comparison:** paired block-bootstrap differences for A/B/C/D and the volatility control, modest nested chronological parameter selection, complete experiment ledger, frozen primary endpoint and cost assumptions, then one holdout evaluation. A dashboard is deferred until this pipeline is trusted.

Sources: [Yahoo adjustment method](https://help.yahoo.com/kb/SLN28256.html), [yfinance history arguments](https://ranaroussi.github.io/yfinance/reference/yfinance.price_history.html), [personal research use](https://ranaroussi.github.io/yfinance/), [Engle–Granger implementation and assumptions](https://www.statsmodels.org/stable/generated/statsmodels.tsa.stattools.coint.html). Sources checked 2026-11-09.

## Data-quality amendment before performance evaluation

The initial audit found BND on 2018-07-26 with zero volume and all OHLC fields equal to the previous close. The source is not silently repaired or replaced. The following general rule was added before any performance result was computed: flag zero-volume quotes as unobserved; reject a pair if such a quote appears in its training window; invalidate its signal until the current and preceding lookback observations are reliable. If an active or requested leg has an unobserved execution quote, freeze all book trades for that session, accrue costs/distributions, and mark only the affected asset at its last reliable close. The next valid session uses the latest decision. This is an explicit stale-valuation approximation, not an observed fill. Report every flagged date and blocked fill. Scheduled exits must still complete; otherwise fail the run. No future quality flag can alter an earlier year's screening. Other missing/non-finite prices and calendar gaps remain fatal. This rule can delay exits and temporarily breach holding/exposure targets during unavailable markets.
