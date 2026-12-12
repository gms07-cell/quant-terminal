# Optional ETF experiments with LEAN and Qlib

The [main installation](../../README.md#run-the-demo) is enough for prediction market replay and daily ETF pairs. This extra setup is for the single-ETF engine. It has been tested on Apple Silicon and requires network access and several GB of free disk space.

The engine uses QuantConnect's free Apache-2.0 LEAN source at commit
`32a302a9a0fde64c0435798c0c4cb2c2309873ed`, compiled with .NET SDK 10.0.404
on the local machine. The adapter simulates orders locally.

Qlib 0.9.7 lives in `.runtime/qlib`, on isolated Python 3.12.16. The scientific
stack is pinned in `integrations/qlib-requirements.lock`. The app continues to
use the existing parent Python environment. LightGBM loads the packaged
OpenMP library from scikit-learn through a child-process environment variable;
no global system library is changed.

## Reproduction

Run from the repository root with the project environment activated. The SPY tests use the daily data cached by `etf-pairs fetch`.

```sh
.venv/bin/python quant-terminal/integrations/setup_engine.py
PYTHONPATH=quant-terminal .venv/bin/python -m pytest quant-terminal/tests/test_engines.py -q
```

The setup script checks the downloaded installer and LEAN archive against pinned
SHA-256 hashes. If an upstream file changes, review it before updating the pin.
The script installs missing local runtimes, restores pinned packages,
builds source, and writes `integrations/build-info.json`. New installation needs
network access. `--build-only` reuses the downloaded runtimes and source. A changed
native source or binary fails the run gate until its build is recorded. Source
archives and vendor/runtime folders are local dependencies, not authored app code.

The service uses `terminal.engines.run_experiment(root,spec,output,progress)`.
Output must be absent or empty. It returns only after an actual LEAN run and
independent ledger reconciliation. Failures retain `failure.json`, configuration,
source snapshots and logs. Completed evidence is never overwritten. Run `python quant-terminal/terminal.py --help` to list the available commands.

## Verified instrument contract

The first adapter supports one of SPY, IWM, GLD, EFA, EEM, AGG or VNQ: daily,
long/cash, USD, at most 1x gross, affordable whole shares, zero cash interest.
It uses the parent's checksum-verified 2011–2023 Yahoo snapshot. It never
downloads or opens the sealed 2024–2025 holdout. The present-day ETF universe
and retrospectively acquired vendor history are explicit limitations.

The LEAN custom-data security represents the underlying ETF's split-normalised
share units. Prices are raw `Close` in those units, not dividend-adjusted prices.
Cash distributions are credited once to shares held into the ex-date. No second
stock-split operation occurs. Features use a separately computed causal
total-return index. LEAN owns orders, fill events, positions, fees and portfolio
valuation; Python independently reconciles that output. This adapter is not a
prediction-market, futures or short-selling accounting model.

Signals at close t become available at 16:05 America/New_York on t. They execute
at close t+1, first earning the following holding-session price/distribution
return. Current-close prices are used for affordable target sizing; the target
was determined earlier. This is an explicit close-fill approximation, not an
auction-order implementation. A combined fee/slippage assumption is deducted
per traded dollar. Final liquidation is precommitted by the requested end date.
Native code checks availability timestamps before order submission and refuses
future predictions, non-chronological bars, shorts, borrowing or failed fills.

## Strategy and model versions

`buy_hold/v1` maintains 100% target exposure. `sma_trend/v1` uses a trailing
60-session total-return mean by default, cash when the index is at/below it.
Both are explicit code examples rather than claims of a reproduced paper.
Use `example_specs(root)` to obtain source-linked specifications with the
actual data checksum and verified flag.

Reviewed new Python candidates belong below `strategies/<id>/<version>/` and
implement `build_signals(frame,parameters)`. The frame has an ordered daily
index and price, distribution, volume and total_return columns. Return the same
index with finite weight (0..1), prediction and explanation columns. The
`candidate_path` and optional `candidate_sha256` bind a frozen specification.
The code is snapshotted and run in a subprocess with a 60-second timeout and
two future-perturbation/truncation checks. This is process isolation, not a
security sandbox for arbitrary untrusted Python. Review source before registration.

`qlib_lgbm` genuinely uses Qlib DatasetH, ZScoreNorm and LGBModel. Five causal
features describe 5/20/60-session momentum, 20-session volatility and relative
volume. Each year expands training from 2011, validates on the preceding year,
and predicts the subsequent block. The target is total-return[t+2]/[t+1]−1.
The last two feature rows are purged at split boundaries. Preprocessing fits
training only. Forty boosting rounds maximum, eight-round early stopping,
seven leaves, three levels, learning rate .03, one CPU thread and seed 1729 are
fixed, not selected from reported test performance. Native model text, fitted
normalisation values, ranges and model hashes are retained for each fold.

CSV prediction rows carry input-as-of, availability and latest training-outcome
timestamps. The native engine refuses a prediction whose data are not yet
available. Qlib's saved fold models are historical evidence; a frozen forward
inference/refit service is not deployed, so Qlib paper accounts are unsupported.

## Evidence and metrics

`timeline.json` contains each real evaluation session's equity, cash, prices,
positions, signals with availability, actual native order/fill records,
decision reasons, distributions and cumulative fees. Today's new signal becomes
available at its stated 16:05 timestamp, after the 16:00 fill of the prior signal.
Replay must respect this distinction. `trades.json` contains actual LEAN fills.
The matched benchmark runs the same native adapter, market data, capital, dates
and costs. Every declared cost sensitivity executes and retains both the strategy
and its own buy-and-hold benchmark, including native logs, configuration, input,
fills, ledger and completion marker. Lookback sensitivities retain their own
strategy runs and reuse the matching base-cost buy-and-hold benchmark. A missing
or failed required benchmark prevents a completed experiment; partial artifacts
and failure information remain available.

The result's `benchmark` object contains `metrics`, `cost_bps`, `artifact` and
`software_checks`. Each entry in `sensitivities` also contains that matched
benchmark object, its own `software_checks`, and `comparison`. The primary result
has `comparison` too. Differences are strategy minus benchmark for net return,
Sharpe, CAGR, maximum drawdown, average exposure and turnover, using keys such as
`sharpe_difference`; an undefined metric gives a null difference. These arithmetic
comparisons do not automatically interpret a proposal's free-text decision rule.
The Builder must report that rule against every declared comparison without
changing it after observing performance. Old saved results without these fields
remain historical evidence, not silently reconstructed matched-cost results.

Returns include all costs and terminal liquidation. Turnover is total traded
notional divided by starting capital, unhalved. Exposure is daily holdings value
divided by equity. Sharpe uses daily returns, 252 sessions/year and zero risk-free
rate. CAGR uses that same session-count convention. Annual fixed-rule rows are
chronological descriptive blocks; Qlib rows correspond to annual model tests.
Neither is a fresh held-out investment result. Software checks establish
accounting and tested causality properties, not profitability or general safety.

Each completed run includes logs, a completion marker, hashes and a manifest.

Primary sources: [LEAN source](https://github.com/QuantConnect/Lean),
[Qlib source](https://github.com/microsoft/qlib),
[LEAN local installation](https://www.quantconnect.com/docs/v2/lean-engine/getting-started).
