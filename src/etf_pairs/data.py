"""Cached provider snapshots, strict quality checks, and causal total-return indices.

Yahoo Close and distributions use the same split-normalized share basis. We do
not apply splits twice. Adj Close is retained for QA, never used for ledger P&L.
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import time

import exchange_calendars as xcals
import numpy as np
import pandas as pd

from .config import HOLDOUT_START, guard_development_end, read_json, sha256, write_json

REQUIRED = ["Open", "High", "Low", "Close", "Adj Close", "Volume", "Dividends", "Stock Splits"]


def sessions(start: str, end_exclusive: str) -> pd.DatetimeIndex:
    start_ts, end_ts = pd.Timestamp(start), pd.Timestamp(end_exclusive) - pd.Timedelta(days=1)
    cal = xcals.get_calendar("XNYS", start=start_ts - pd.Timedelta(days=10), end=end_ts + pd.Timedelta(days=10))
    return cal.sessions_in_range(start_ts, end_ts).tz_localize(None)


def cache_dir(root: Path, cfg: dict) -> Path:
    return root / "data/raw" / f"yahoo_{cfg['data_start']}_{cfg['development_end_exclusive']}"


def fetch(root: Path, cfg: dict, universe: dict) -> dict:
    """Download only development dates; never refresh an existing snapshot silently."""
    import yfinance as yf

    guard_development_end(cfg["development_end_exclusive"])
    dest = cache_dir(root, cfg)
    dest.mkdir(parents=True, exist_ok=True)
    provider_cache = root / "data/provider_cache"
    provider_cache.mkdir(parents=True, exist_ok=True)
    yf.set_tz_cache_location(str(provider_cache))
    for symbol, meta in universe["etfs"].items():
        csv_path, meta_path = dest / f"{symbol}.csv", dest / f"{symbol}.json"
        if csv_path.exists() and meta_path.exists():
            if sha256(csv_path) != read_json(meta_path)["sha256"]:
                raise ValueError(f"Cached {symbol} was altered.")
            print(f"cache {symbol}", flush=True)
            continue
        start = max(cfg["data_start"], meta["inception"])
        error = None
        for attempt in range(3):
            try:
                ticker = yf.Ticker(symbol)
                df = ticker.history(start=start, end=cfg["development_end_exclusive"], interval="1d",
                                    auto_adjust=False, back_adjust=False, actions=True, repair=False,
                                    keepna=True, raise_errors=True, timeout=30)
                if df.empty:
                    raise ValueError(f"No data for {symbol}")
                if df.index.tz is not None:
                    df.index = df.index.tz_convert("America/New_York").tz_localize(None)
                df.index = df.index.normalize()
                df.index.name = "Date"
                if df.index.max() >= HOLDOUT_START:
                    raise ValueError("Provider returned holdout rows; refusing to cache.")
                df.to_csv(csv_path, float_format="%.12g")
                write_json(meta_path, {
                    "symbol": symbol, "provider": "Yahoo Finance via yfinance", "yfinance_version": yf.__version__,
                    "downloaded_utc": datetime.now(timezone.utc).isoformat(),
                    "requested_start": start, "requested_end_exclusive": cfg["development_end_exclusive"],
                    "first_date": str(df.index.min().date()), "last_date": str(df.index.max().date()),
                    "rows": len(df), "sha256": sha256(csv_path),
                    "options": {"auto_adjust": False, "back_adjust": False, "actions": True, "repair": False, "keepna": True},
                    "source_url": f"https://finance.yahoo.com/quote/{symbol}/history/"
                })
                print(f"download {symbol}: {len(df)} sessions", flush=True)
                error = None
                break
            except Exception as exc:
                error = exc
                if attempt < 2:
                    time.sleep(2 ** attempt)
        if error is not None:
            raise RuntimeError(f"Download failed for {symbol}; no synthetic substitution") from error
    return audit(root, cfg, universe)


def load(root: Path, cfg: dict, universe: dict) -> dict[str, pd.DataFrame]:
    guard_development_end(cfg["development_end_exclusive"])
    out = {}
    for symbol in universe["etfs"]:
        path = cache_dir(root, cfg) / f"{symbol}.csv"
        meta = read_json(path.with_suffix(".json"))
        if sha256(path) != meta["sha256"]:
            raise ValueError(f"Checksum mismatch: {symbol}")
        df = pd.read_csv(path, index_col="Date", parse_dates=True)
        if df.index.max() >= HOLDOUT_START:
            raise ValueError("Holdout data present in development cache")
        if "Capital Gains" not in df:
            df["Capital Gains"] = 0.0
        out[symbol] = df
    return out


def distributions(df: pd.DataFrame) -> pd.Series:
    return df["Dividends"] + df.get("Capital Gains", 0.0)


def total_return_index(df: pd.DataFrame) -> pd.Series:
    """Forward-only wealth index, starting at 100; no future dividend multipliers."""
    close = df["Close"].where(df["Volume"] > 0).ffill() if "Volume" in df else df["Close"]
    if close.isna().any():
        raise ValueError("No initial reliable close for total-return construction")
    gross = (close + distributions(df)) / close.shift(1)
    gross.iloc[0] = 1.0
    return 100.0 * gross.cumprod()


def audit_frame(symbol: str, df: pd.DataFrame, expected: pd.DatetimeIndex, inception: str) -> dict:
    missing_columns = sorted(set(REQUIRED) - set(df.columns))
    if missing_columns:
        raise ValueError(f"{symbol}: missing columns {missing_columns}")
    missing = expected.difference(df.index)
    extra = df.index.difference(expected)
    errors, warnings = [], []
    if df.index.has_duplicates or not df.index.is_monotonic_increasing:
        errors.append("duplicate or unsorted dates")
    if len(missing) or len(extra):
        errors.append("calendar mismatch: no forward filling or silent row dropping permitted")
    if df.index.min() < pd.Timestamp(inception):
        errors.append("pre-inception observations")
    if not np.isfinite(df[REQUIRED].to_numpy(dtype=float)).all():
        errors.append("non-finite fields")
    if (df[["Open", "High", "Low", "Close", "Adj Close"]] <= 0).any().any():
        errors.append("nonpositive prices")
    if (df["Volume"] < 0).any():
        errors.append("negative volume")
    if (df["Volume"] == 0).any():
        warnings.append("zero-volume quote quarantined: no fills; stale valuation only; invalidate signal history")
    if ((df["High"] < df[["Open", "Close", "Low"]].max(axis=1) - 1e-7) |
        (df["Low"] > df[["Open", "Close", "High"]].min(axis=1) + 1e-7)).any():
        errors.append("inconsistent OHLC")
    if (distributions(df) < 0).any() or (df["Stock Splits"] < 0).any():
        errors.append("negative corporate action")
    r = (df["Close"] + distributions(df)) / df["Close"].shift() - 1
    if (r.abs() > 0.35).any():
        errors.append("daily total return exceeds 35%; manual review required")
    # A_t/A_(t-1) should increase by 1/(1-D_t/C_(t-1)) on ex dates.
    # Close is already split adjusted, so no second split multiplier appears.
    factor = df["Adj Close"] / df["Close"]
    observed = factor / factor.shift()
    predicted = 1 / (1 - distributions(df) / df["Close"].shift())
    adjustment_error = (observed / predicted - 1).abs()
    anomalies = adjustment_error[adjustment_error > 0.0005]
    if len(anomalies):
        errors.append("dividend-adjustment reconciliation exceeds 5 bps")
    split_rows = df.loc[df["Stock Splits"] != 0]
    # Reinvesment total returns and Yahoo's backward dividend adjustment need
    # not be exactly equal when the market also moves on the ex date.
    adj_diff = (r - df["Adj Close"].pct_change(fill_method=None)).abs()
    return {
        "symbol": symbol, "rows": len(df), "first_date": str(df.index.min().date()),
        "last_date": str(df.index.max().date()), "missing_sessions": [str(x.date()) for x in missing],
        "unexpected_sessions": [str(x.date()) for x in extra],
        "dividend_events": int((distributions(df) != 0).sum()),
        "split_events": [{"date": str(d.date()), "ratio": float(row["Stock Splits"]),
                          "close_return": float(df["Close"].pct_change(fill_method=None).loc[d])}
                         for d, row in split_rows.iterrows()],
        "max_adjustment_reconciliation_bps": float(adjustment_error.max() * 10000),
        "max_total_return_vs_adj_close_bps": float(adj_diff.max() * 10000),
        "median_daily_dollar_volume": float((df["Close"] * df["Volume"]).median()),
        "zero_volume_sessions": [str(d.date()) for d in df.index[df["Volume"] == 0]],
        "warnings": warnings, "errors": errors
    }


def audit(root: Path, cfg: dict, universe: dict) -> dict:
    frames = load(root, cfg, universe)
    rows = [audit_frame(s, df, sessions(max(cfg["data_start"], universe["etfs"][s]["inception"]),
                                      cfg["development_end_exclusive"]), universe["etfs"][s]["inception"])
            for s, df in frames.items()]
    report = {"provider": "Yahoo Finance via yfinance", "holdout_downloaded": False,
              "passed": not any(row["errors"] for row in rows),
              "status": "accepted_with_quarantined_quotes" if any(row["warnings"] for row in rows) else "passed",
              "funds": rows}
    write_json(root / "data/quality_report.json", report)
    if not report["passed"]:
        raise ValueError("Data audit failed; inspect data/quality_report.json. No performance run allowed.")
    return report


def matrices(frames: dict[str, pd.DataFrame]) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    prices = pd.DataFrame({s: df["Close"] for s, df in frames.items()})
    cash_distributions = pd.DataFrame({s: distributions(df) for s, df in frames.items()})
    logs = pd.DataFrame({s: np.log(total_return_index(df)) for s, df in frames.items()})
    if any(x.isna().any().any() for x in (prices, cash_distributions, logs)):
        raise ValueError("Unaligned universe; cannot silently fill missing observations.")
    return prices, cash_distributions, logs
