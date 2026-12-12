# Data source and quality decision

Access checked on **9 November 2026**. Yahoo Finance through **yfinance 1.8.0** successfully returned daily OHLC, split-adjusted Close, dividend-adjusted Close, volume and corporate actions for all 16 specified funds. There was no purchase, subscription or trading connection. Yahoo's website CSV-export subscription is separate from the public access that worked here; future availability is not guaranteed. The yfinance documentation describes personal research use and points to Yahoo's terms. Raw data are cached locally and excluded from Git; this repository does not grant redistribution rights.

Each series contains **3,270 observations**, from 2011-01-03 to 2023-12-29. All match the XNYS session calendar, including extraordinary closures. VTWO is the newest fund, with inception 2010-09-20, before the chosen start. No holdout price rows have been downloaded. Thirteen years of development data are available; adding the two-year holdout later would provide fifteen years total.

## Adjustment evidence

Yahoo labels Close as split adjusted and Adj Close as adjusted for splits and distributions. We retain both, with `auto_adjust=False`, `back_adjust=False`, `repair=False`, `actions=True`, and `keepna=True`. Every cached table has its retrieval time, options, library version and SHA-256 checksum.

The auditor checks that the ratio AdjClose/Close changes on ex dates by approximately `1 / (1 - distribution / previous_close)`. Maximum observed reconciliation error across the universe is below **0.019 basis points**, comfortably inside the declared 5 bp review threshold. Observed split dates in the sample include ITOT 2016-07-25 (2-for-1), VTWO 2021-04-20 (2-for-1), and IAU 2021-05-24 (1-for-2); Close returns have no corresponding artificial split jump. This supports using a consistent split-normalized price and distribution basis. It is internal consistency evidence, not independent verification of every price or cash distribution.

We build a **forward total-return index** from `(Close + distribution) / previous Close` for signals. That is slightly different from Yahoo's multiplicative backward dividend adjustment when the ex-date market return is nonzero. The largest one-day difference in this cache is about **6 bps**. This distinction can matter for very tight pairs. The ledger uses Close and cash distributions, not adjusted-close percentage returns, and therefore does not double-count dividends.

Historical splits after the requested period can rescale the provider's prior prices and quantities. Constant rescaling cancels in returns, log-regression residuals (with an intercept), dollar sizing and ledger P&L. Retroactive vendor corrections still prevent claiming a true point-in-time vintage. No claim is made that the precise historical quote, distribution or borrow information was available contemporaneously from this vendor.

## Stale quote discovered and retained

BND on **2018-07-26** has zero volume and Open=High=Low=Close=79.0299987793, matching the previous close. The unmodified row is preserved. An explicit policy amendment, recorded before any performance was computed, quarantines zero-volume quotes. It uses a last reliable price for valuation only, blocks fills involving an affected active/requested leg, invalidates its rolling signals, and excludes a pair when its past training window contains a bad quote. No later quality flag may alter earlier screening. No rows are silently deleted or repaired. The baseline never holds BND on this date, and its blocked-fill count is zero; the generic handling is still covered by tests.

Missing calendar observations, non-finite prices, invalid OHLC, negative distributions, extreme daily returns and unreconciled adjustments fail the pipeline. Review them before changing a threshold. The machine-readable record is `data/quality_report.json`.

## Sources

- [Yahoo: adjusted close methodology](https://help.yahoo.com/kb/SLN28256.html)
- [Yahoo: historical price field definitions](https://finance.yahoo.com/quote/BND/history/)
- [yfinance: history API arguments](https://ranaroussi.github.io/yfinance/reference/yfinance.price_history.html)
- [yfinance: research use and Yahoo terms](https://ranaroussi.github.io/yfinance/)
- Issuer product/fact-sheet links for all inception dates and economic exposures are in `configs/universe.json`.

Yahoo was chosen because access and required fields were actually validated. No unverified alternate source was silently substituted. Exact re-downloads are not guaranteed: preserve the original cache, and use a separate workspace/snapshot for a later vendor vintage.
