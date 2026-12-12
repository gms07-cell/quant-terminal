"""Read-only public market data, with immutable response provenance and stale caches.

No credentials, orders, brokerage integration or historical prediction-market
simulation live here. The 2011–2023 research cache is read and hash-checked only.
"""
from __future__ import annotations

import copy
import csv
from datetime import datetime, timedelta, timezone
import hashlib
import io
import json
import math
from pathlib import Path
import statistics
import threading
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen
import uuid
from zoneinfo import ZoneInfo


UTC = timezone.utc
NAMES = {
    "SPY": "S&P 500 · SPDR", "IVV": "S&P 500 · iShares",
    "VTI": "US total market · Vanguard", "ITOT": "US total market · iShares",
    "IWM": "Russell 2000 · iShares", "VTWO": "Russell 2000 · Vanguard",
    "EFA": "Developed markets · iShares", "VEA": "Developed markets · Vanguard",
    "EEM": "Emerging markets · iShares", "VWO": "Emerging markets · Vanguard",
    "AGG": "US aggregate bonds · iShares", "BND": "US total bonds · Vanguard",
    "GLD": "Gold · SPDR", "IAU": "Gold · iShares",
    "VNQ": "US real estate · Vanguard", "IYR": "US real estate · iShares",
}
WATCHLIST = ["SPY", "IWM", "EFA", "EEM", "AGG", "GLD", "VNQ", "VTI",
             "IVV", "ITOT", "VTWO", "VEA", "VWO", "BND", "IAU", "IYR"]
TTL = {"yahoo": 900, "polymarket": 300, "catalogue": 86400}
MAX_RESPONSE = 8_000_000


def utcnow() -> datetime:
    return datetime.now(UTC)


def iso(value: datetime | None = None) -> str:
    return (value or utcnow()).astimezone(UTC).isoformat().replace("+00:00", "Z")


def timestamp(value):
    if not value:
        return None
    try:
        if isinstance(value, (int, float)) or str(value).isdigit():
            v = float(value)
            return datetime.fromtimestamp(v / 1000 if v > 10**11 else v, UTC)
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)
    except (TypeError, ValueError, OverflowError, OSError):
        return None


def number(value):
    if isinstance(value, bool):
        return None
    try:
        n = float(value)
        return n if math.isfinite(n) else None
    except (TypeError, ValueError):
        return None


def sequence(value):
    if isinstance(value, list):
        return value
    try:
        parsed = json.loads(value)
        return parsed if isinstance(parsed, list) else []
    except (TypeError, ValueError):
        return []


def volatility(rows, sessions=252):
    closes = [r["close"] for r in rows[-22:] if number(r.get("close")) and r["close"] > 0]
    returns = [b / a - 1 for a, b in zip(closes, closes[1:])]
    return statistics.stdev(returns) * math.sqrt(sessions) if len(returns) >= 10 else None


def atomic_json(path: Path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + "." + uuid.uuid4().hex + ".tmp")
    tmp.write_text(json.dumps(value, allow_nan=False, separators=(",", ":")))
    tmp.replace(path)


class MarketData:
    """Provider cache reader. Calling overview/instrument never performs network I/O.

    Refresh is bounded, serialized and throttled even when the user presses refresh
    repeatedly. The service may call it in a background worker every five minutes.
    """

    def __init__(self, root: Path, *, clock=utcnow, transport=None):
        self.root = Path(root).resolve()
        self.cache = self.root / "cache" / "market-data"
        self.research = self.root.parent / "data/raw/yahoo_2011-01-01_2024-01-01"
        self.clock = clock
        self.transport = transport or self._download
        self._lock = threading.Lock()
        self._archive = {}
        self._archive_errors = {}

    @staticmethod
    def _download(url: str, provider: str):
        # yfinance already supplies curl_cffi in the parent environment. Its HTTP
        # client is required for Yahoo compatibility; a raw curl probe got 429.
        if provider == "yahoo":
            try:
                from curl_cffi import requests
                response = requests.get(url, impersonate="chrome", timeout=15)
                response.raise_for_status()
                raw = response.content
                headers = {"date": response.headers.get("date"),
                           "content-type": response.headers.get("content-type")}
                if len(raw) > MAX_RESPONSE:
                    raise ValueError("Provider response exceeds 8 MB safety limit")
                return raw, headers
            except ImportError:
                pass
        request = Request(url, headers={"User-Agent": "QuantTerminal/1.0 personal-research", "Accept": "application/json,text/csv"})
        # The parent environment has requests/certifi. Python.org's macOS
        # urllib trust-store may be empty; retain certificate verification.
        try:
            import requests
            response = requests.get(url, headers=dict(request.header_items()), timeout=15)
            if response.status_code >= 400:
                raise ValueError(f"HTTP {response.status_code}: {response.text[:500]}")
            raw = response.content
            if len(raw) > MAX_RESPONSE:
                raise ValueError("Provider response exceeds 8 MB safety limit")
            return raw, {"date": response.headers.get("date"), "content-type": response.headers.get("content-type")}
        except ImportError:
            pass
        with urlopen(request, timeout=15) as response:
            raw = response.read(MAX_RESPONSE + 1)
            headers = {"date": response.headers.get("date"),
                       "content-type": response.headers.get("content-type")}
        if len(raw) > MAX_RESPONSE:
            raise ValueError("Provider response exceeds 8 MB safety limit")
        return raw, headers

    def _read(self, name, default=None):
        try:
            return json.loads((self.cache / (name + ".json")).read_text())
        except (OSError, ValueError):
            return default

    def _request(self, key, url, provider, *, json_body=True):
        started = iso(self.clock())
        record = {"key": key, "url": url, "provider": provider, "requested_at": started}
        try:
            raw, headers = self.transport(url, provider)
            payload = json.loads(raw) if json_body else raw.decode("utf-8-sig")
            digest = hashlib.sha256(raw).hexdigest()
            stamp = self.clock().strftime("%Y%m%dT%H%M%S%fZ")
            relative = Path("responses") / provider / f"{stamp}-{key}-{digest[:12]}.body"
            path = self.cache / relative
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(raw)
            record.update({"status": "ok", "fetched_at": iso(self.clock()),
                           "sha256": digest, "response_path": str(relative), "bytes": len(raw), "headers": headers})
            atomic_json(path.with_suffix(".meta.json"), record)
            atomic_json(self.cache / "attempts" / (key + ".json"), record)
            return payload, record
        except Exception as exc:
            record.update({"status": "failed", "fetched_at": iso(self.clock()), "error": f"{type(exc).__name__}: {str(exc)[:350]}"})
            atomic_json(self.cache / "attempts" / (key + ".json"), record)
            stamp = self.clock().strftime("%Y%m%dT%H%M%S%fZ")
            atomic_json(self.cache / "failures" / f"{stamp}-{key}.json", record)
            raise

    def _due(self, provider):
        attempt = self._read("refresh-" + provider, {})
        previous = timestamp(attempt.get("attempted_at"))
        return previous is None or (self.clock() - previous).total_seconds() >= TTL[provider]

    def _archive_instrument(self, symbol):
        if symbol in self._archive:
            return copy.deepcopy(self._archive[symbol])
        csv_path = self.research / f"{symbol}.csv"
        metadata = json.loads(csv_path.with_suffix(".json").read_text())
        raw = csv_path.read_bytes()
        if hashlib.sha256(raw).hexdigest() != metadata["sha256"]:
            raise ValueError(f"{symbol} research cache hash mismatch; refusing altered data")
        rows = []
        for row in csv.DictReader(io.StringIO(raw.decode())):
            if row["Date"] >= "2024-01-01":
                raise ValueError("Sealed holdout boundary violation in archived data")
            close = number(row["Close"])
            if close is None or close <= 0:
                raise ValueError(f"Invalid archived close for {symbol}")
            rows.append({"date": row["Date"], "close": close,
                         "open": number(row["Open"]), "high": number(row["High"]),
                         "low": number(row["Low"]), "volume": number(row["Volume"]),
                         "dividend": number(row.get("Dividends")), "split": number(row.get("Stock Splits"))})
        if not rows:
            raise ValueError(f"No archived observations for {symbol}")
        latest = rows[-1]
        result = {"symbol": symbol, "name": NAMES.get(symbol, symbol), "kind": "ETF", "currency": "USD",
                  "price": latest["close"], "change_pct": latest["close"] / rows[-2]["close"] - 1,
                  "volume": latest["volume"], "volatility": volatility(rows),
                  "observed_at": latest["date"], "fetched_at": metadata.get("downloaded_utc"),
                  "source": metadata["source_url"], "source_name": "Yahoo Finance · verified research cache",
                  "status": "historical", "delay": "Archived daily data through 2023; not a current quote",
                  "history_mode": "research_archive", "history": rows[-252:],
                  "history_source": "Immutable 2011–2023 research archive", "research_history": rows,
                  "research_coverage": {"start": rows[0]["date"], "end": latest["date"], "rows": len(rows),
                                        "sha256": metadata["sha256"], "path": str(csv_path)},
                  "monitoring_history": [], "research_only": True,
                  "limitations": ["Present-day surviving ETF universe; retrospectively acquired vendor data.",
                                  "Close is split-adjusted; it is not a contemporaneous point-in-time quote."]}
        self._archive[symbol] = result
        return copy.deepcopy(result)

    def _parse_yahoo(self, payload, record, symbol):
        chart = payload.get("chart", {})
        if chart.get("error") or not chart.get("result"):
            raise ValueError(f"Yahoo chart error: {chart.get('error')}")
        data = chart["result"][0]
        meta = data["meta"]
        if meta.get("symbol") != symbol:
            raise ValueError("Provider returned a different instrument")
        quote = data["indicators"]["quote"][0]
        observed = timestamp(meta.get("regularMarketTime"))
        earliest = max("2026-01-01", (self.clock() - timedelta(days=41)).date().isoformat())
        rows = []
        tz = ZoneInfo(meta.get("exchangeTimezoneName", "America/New_York"))
        dividends = data.get("events", {}).get("dividends", {})
        splits = data.get("events", {}).get("splits", {})
        for i, stamp in enumerate(data.get("timestamp", [])):
            start = datetime.fromtimestamp(stamp, UTC).astimezone(tz)
            day = start.date().isoformat()
            if day < earliest:
                continue
            close = number(quote.get("close", [])[i])
            if close is None or close <= 0:
                continue
            # Historical daily stamps denote the open, not observation availability.
            # 16:00 is conservative on early-close sessions; the current point is
            # partial until this time and must never be treated as a completed bar.
            session_close = start.replace(hour=16, minute=0, second=0, microsecond=0).astimezone(UTC)
            complete = session_close <= self.clock()
            row = {"date": day, "close": close, "observed_at": iso(session_close if complete else observed or self.clock()),
                   "available_at": record["fetched_at"], "complete": complete,
                   "volume": number(quote.get("volume", [])[i]),
                   "open": number(quote.get("open", [])[i]), "high": number(quote.get("high", [])[i]),
                   "low": number(quote.get("low", [])[i]), "dividend": 0.0, "split": 0.0}
            for event in dividends.values():
                if datetime.fromtimestamp(event["date"], UTC).astimezone(tz).date().isoformat() == day:
                    row["dividend"] = number(event.get("amount")) or 0.0
            for event in splits.values():
                if datetime.fromtimestamp(event["date"], UTC).astimezone(tz).date().isoformat() == day:
                    row["split"] = number(event.get("numerator")) / number(event.get("denominator"))
            rows.append(row)
        if not rows:
            raise ValueError("No current monitoring rows; old holdouts were not imported")
        latest = rows[-1]
        price = number(meta.get("regularMarketPrice")) or latest["close"]
        previous = rows[-2]["close"] if len(rows) > 1 else None
        return {"symbol": symbol, "price": price,
                "change_pct": price / previous - 1 if previous else None,
                "volume": number(meta.get("regularMarketVolume")) or latest["volume"],
                "volatility": volatility([r for r in rows if r["complete"]]),
                "observed_at": iso(observed) if observed else latest["observed_at"],
                "fetched_at": record["fetched_at"], "source": record["url"],
                "source_name": "Yahoo Finance · current monitoring",
                "status": "delayed", "delay": "Public daily feed; exchange delay not guaranteed. Latest bar can be incomplete.",
                "history": rows, "monitoring_history": rows, "history_mode": "current_monitoring",
                "history_source": "Recent daily monitoring, separate from the sealed research archive",
                "research_only": False, "provenance": record,
                "price_basis": "vendor_split_adjusted",
                "observation_time_basis": "Provider regularMarketTime; historical daily bars conservatively available at 16:00 New York"}

    def _refresh_yahoo(self):
        errors = []
        current = self._read("etf-monitoring", {})
        for symbol in WATCHLIST:
            start = max(self.clock() - timedelta(days=35), datetime(2026, 1, 1, tzinfo=UTC))
            url = "https://query1.finance.yahoo.com/v8/finance/chart/" + symbol + "?" + urlencode({
                "period1": int(start.timestamp()), "period2": int(self.clock().timestamp()) + 60,
                "interval": "1d", "events": "div,splits"})
            try:
                payload, record = self._request("etf-" + symbol, url, "yahoo")
                fresh = self._parse_yahoo(payload, record, symbol)
                previous = current.get(symbol, {})
                merged = {r["date"]: dict(r) for r in previous.get("monitoring_history", []) if r.get("date", "") >= "2026-01-01"}
                fields = ("open", "high", "low", "close", "volume", "dividend", "split")
                for row in fresh["monitoring_history"]:
                    old = merged.get(row["date"])
                    row["first_seen_at"] = (old or {}).get("first_seen_at") or (old or {}).get("available_at") or row["available_at"]
                    row["snapshot_sha256"] = record["sha256"]
                    if old and any(old.get(k) != row.get(k) for k in fields):
                        row["revision_recorded_at"] = record["fetched_at"]
                        row["previous_snapshot_sha256"] = old.get("snapshot_sha256") or previous.get("provenance", {}).get("sha256")
                    elif old and old.get("complete") == row.get("complete"):
                        row["available_at"] = old.get("available_at", row["available_at"])
                    merged[row["date"]] = row
                history = sorted(merged.values(), key=lambda r: r["date"])[-260:]
                fresh["monitoring_history"] = history
                fresh["history"] = history
                fresh["history_source"] = "Accumulated current monitoring; no data from the sealed 2024–2025 interval"
                fresh["volatility"] = volatility([r for r in history if r.get("complete")])
                completed = [r for r in history if r.get("complete")]
                # Exchange calendars distinguish real missing sessions from weekends
                # and holidays. No synthetic bars are inserted to repair a gap.
                missing = []
                gap_check = "not_available"
                try:
                    import exchange_calendars as xcals
                    import pandas as pd
                    calendar = xcals.get_calendar("XNYS")
                    expected = calendar.sessions_in_range(pd.Timestamp(completed[0]["date"]), pd.Timestamp(completed[-1]["date"])) if completed else []
                    observed_dates = {r["date"] for r in completed}
                    missing = [d.date().isoformat() for d in expected if d.date().isoformat() not in observed_dates]
                    gap_check = "verified"
                except (ImportError, ValueError, IndexError):
                    pass
                fresh["monitoring_quality"] = {"complete_bars": len(completed), "retained_limit": 260,
                    "gap_check": gap_check, "missing_sessions": missing,
                    "warmup_60": len(completed) >= 60 and not missing,
                    "warmup_120": len(completed) >= 120 and not missing,
                    "status": "gap_detected" if missing else "warming_up" if len(completed) < 60 else "ready"}
                current[symbol] = fresh
            except Exception as exc:
                errors.append({"provider": "yahoo", "symbol": symbol, "error": str(exc)[:350]})
                # A 429 must not become sixteen further requests against a provider.
                if "429" in str(exc):
                    errors.append({"provider": "yahoo", "error": "Rate limit: skipped remaining ETF requests until next refresh window"})
                    break
            time.sleep(0.05)
        atomic_json(self.cache / "etf-monitoring.json", current)
        return errors

    def _normalise_book(self, payload, record):
        def levels(side):
            result = []
            for level in payload.get(side, []):
                price, size = number(level.get("price")), number(level.get("size"))
                if price is not None and size is not None and 0 <= price <= 1 and size >= 0:
                    result.append({"price": price, "size": size})
            return sorted(result, key=lambda r: r["price"], reverse=side == "bids")[:10]
        bids, asks = levels("bids"), levels("asks")
        observed = timestamp(payload.get("timestamp"))
        return {"bids": bids, "asks": asks, "best_bid": bids[0]["price"] if bids else None,
                "best_ask": asks[0]["price"] if asks else None,
                "observed_at": iso(observed) if observed else None, "fetched_at": record["fetched_at"],
                "hash": payload.get("hash"), "asset_id": payload.get("asset_id"),
                "source": record["url"], "provenance": record,
                "limitations": "One current book snapshot for the first outcome; no historical order-book archive."}

    def _refresh_polymarket(self):
        url = "https://gamma-api.polymarket.com/markets?" + urlencode({"active": "true", "closed": "false", "limit": 16,
                                                                    "order": "volume24hr", "ascending": "false"})
        payload, record = self._request("polymarket-markets", url, "polymarket")
        if not isinstance(payload, list):
            raise ValueError("Polymarket market list has an unexpected schema")
        old = {m["id"]: m for m in self._read("polymarket", [])}
        markets, errors = [], []
        for data in payload:
            if not data.get("active") or data.get("closed"):
                continue
            outcomes = sequence(data.get("outcomes"))
            prices = [number(p) for p in sequence(data.get("outcomePrices"))]
            if len(outcomes) != len(prices) or not outcomes or any(p is None or not 0 <= p <= 1 for p in prices):
                errors.append({"provider": "polymarket", "error": f"Invalid outcomes for market {data.get('id')}"})
                continue
            mid = str(data["id"])
            history = old.get(mid, {}).get("history", [])
            observed = timestamp(data.get("updatedAt"))
            observed_at = iso(observed) if observed else None
            if not history or history[-1].get("date") != observed_at:
                history = (history + [{"date": observed_at or record["fetched_at"], "close": prices[0],
                                       "prices": prices, "available_at": record["fetched_at"]}])[-288:]
            tokens = sequence(data.get("positionIds")) if data.get("version") == "v2" else sequence(data.get("clobTokenIds"))
            market = {"id": mid, "symbol": "POLY:" + mid, "question": data.get("question", mid),
                      "outcomes": outcomes, "prices": prices, "volume": number(data.get("volume24hr")),
                      "volume_basis": "24-hour traded volume, provider aggregate", "liquidity": number(data.get("liquidityNum")),
                      "observed_at": observed_at, "observation_time_basis": "Gamma market updatedAt, not a quote-by-quote execution timestamp",
                      "fetched_at": record["fetched_at"], "source": record["url"], "source_name": "Polymarket Gamma",
                      "url": "https://polymarket.com/market/" + data.get("slug", mid),
                      "status": "snapshot", "delay": "Polling snapshot; provider aggregation delay unknown",
                      "history": history, "history_mode": "forward_snapshots", "provenance": record,
                      "end_date": data.get("endDate"), "accepting_orders": data.get("acceptingOrders"),
                      "restricted": data.get("restricted"), "resolution_source": data.get("resolutionSource"),
                      "rules": data.get("description"), "fees": data.get("feeSchedule"), "fees_enabled": data.get("feesEnabled"),
                      "best_bid": number(data.get("bestBid")), "best_ask": number(data.get("bestAsk")),
                      "token_ids": tokens, "version": data.get("version", "v1"),
                      "backtest_supported": False, "paper_supported": False,
                      "limitations": ["Monitoring only. Fees, settlement, collateral and market-specific resolution need a validated adapter before backtesting.",
                                      "History begins when this terminal records snapshots. Current books are not historical book archives.",
                                      "Outcome prices are market prices, not calibrated model probabilities."]}
            # Keep refresh bounded: inspect three real books, not every outcome.
            if len(markets) < 3 and tokens:
                try:
                    book_url = "https://clob.polymarket.com/book?" + urlencode({"token_id": str(tokens[0])})
                    book, book_record = self._request("polymarket-book-" + mid, book_url, "polymarket")
                    market["order_book"] = self._normalise_book(book, book_record)
                except Exception as exc:
                    market["order_book_error"] = str(exc)[:250]
                    errors.append({"provider": "polymarket", "market": mid, "error": str(exc)[:250]})
            markets.append(market)
        if not markets:
            raise ValueError("No usable open prediction markets in provider response")
        atomic_json(self.cache / "polymarket.json", markets)
        return errors

    def _refresh_catalogue(self):
        now = self.clock()
        # These are explicitly bounded accessibility samples, not full adapters.
        end = now.replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=1)
        start = end - timedelta(hours=2)
        probes = [
            {"id": "kraken_spot", "name": "Crypto spot · Kraken", "source": "https://api.kraken.com/0/public/OHLC?pair=XBTUSD&interval=60",
             "documentation": "https://docs.kraken.com/api-reference/market-data/get-ohlc-data", "kind": "crypto_spot",
             "limitations": "Public OHLC endpoint returns a bounded recent window (about 720 intervals); the last candle is uncommitted. Actual row count is recorded. No full backtest adapter or historical depth archive."},
            {"id": "kraken_trades", "name": "Crypto trades · Kraken", "source": "https://api.kraken.com/0/public/Trades?pair=XBTUSD&count=20",
             "documentation": "https://docs.kraken.com/api-reference/market-data/get-recent-trades", "kind": "crypto_trades",
             "limitations": "Recent executed trades sample only; not a verified complete tick-history archive."},
            {"id": "binance_futures", "name": "Crypto futures · Binance", "source": "https://fapi.binance.com/fapi/v1/klines?symbol=BTCUSDT&interval=1h&limit=24",
             "documentation": "https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Kline-Candlestick-Data", "kind": "crypto_futures",
             "limitations": "Venue/region restrictions may apply. Only a recent sample is tested; margin, liquidation, rolls and fees are not implemented."},
            {"id": "binance_funding", "name": "Crypto funding · Binance", "source": "https://fapi.binance.com/fapi/v1/fundingRate?symbol=BTCUSDT&limit=12",
             "documentation": "https://developers.binance.com/docs/derivatives/usds-margined-futures/market-data/rest-api/Get-Funding-Rate-History", "kind": "funding",
             "limitations": "Latest 12 funding records only. Requires aligned contract prices, funding cash flows and liquidation accounting before backtesting."},
            {"id": "elexon", "name": "Electricity · Elexon", "source": "https://data.elexon.co.uk/bmrs/api/v1/demand/actual/total?" + urlencode({"from": iso(start), "to": iso(end), "format": "json"}),
             "documentation": "https://bmrs.elexon.co.uk/api-documentation/endpoint", "kind": "electricity",
             "limitations": "Two-hour GB demand sample with publication timestamps; demand observations are not tradable electricity contract prices. Revisions and publication delays matter."},
            {"id": "fred", "name": "Economics · FRED", "source": "https://fred.stlouisfed.org/graph/fredgraph.csv?id=DGS10&cosd=2023-12-01&coed=2023-12-29",
             "documentation": "https://fred.stlouisfed.org/docs/api/fred/", "kind": "economics",
             "limitations": "Public CSV sample of DGS10 from December 2023 is a latest-vintage series. Publication timestamps and historic revisions are not supplied by this CSV."},
            {"id": "alfred", "name": "Economic vintages · ALFRED", "source": "https://api.stlouisfed.org/fred/series/observations?series_id=GDP&realtime_start=2023-12-29&realtime_end=2023-12-29&file_type=json&limit=2",
             "documentation": "https://fred.stlouisfed.org/docs/api/fred/series_observations.html", "kind": "economic_vintages",
             "limitations": "API requires a free registered user key, which has not been supplied. No vintage history is connected; latest-vintage FRED CSV is not a substitute."},
        ]
        results = []
        for probe in probes:
            item = dict(probe, last_checked=iso(self.clock()), status="unverified", backtest_supported=False, coverage="Not verified")
            try:
                payload, record = self._request("catalogue-" + probe["id"], probe["source"], "catalogue", json_body=probe["id"] != "fred")
                dates, count = [], 0
                if probe["id"] in ("kraken_spot", "kraken_trades"):
                    if payload.get("error"):
                        raise ValueError(str(payload["error"]))
                    series = next(v for k, v in payload["result"].items() if k != "last")
                    count = len(series)
                    dates = [iso(timestamp(r[0] if probe["id"] == "kraken_spot" else r[2])) for r in series]
                elif probe["id"] == "binance_futures":
                    if not isinstance(payload, list):
                        raise ValueError(str(payload)[:250])
                    count = len(payload)
                    dates = [iso(timestamp(r[0])) for r in payload]
                elif probe["id"] == "binance_funding":
                    if not isinstance(payload, list):
                        raise ValueError(str(payload)[:250])
                    count = len(payload)
                    dates = [iso(timestamp(r["fundingTime"])) for r in payload]
                elif probe["id"] == "elexon":
                    series = payload.get("data", [])
                    count = len(series)
                    dates = [r["startTime"] for r in series]
                    item["publication_times"] = [r.get("publishTime") for r in series]
                elif probe["id"] == "fred":
                    series = list(csv.DictReader(io.StringIO(payload)))
                    count = len(series)
                    if not series or "DGS10" not in series[0]:
                        raise ValueError("FRED returned no DGS10 CSV rows")
                    dates = [r.get("DATE") or r.get("observation_date") for r in series]
                elif probe["id"] == "alfred":
                    if "error_message" in payload:
                        raise ValueError(payload["error_message"])
                if count == 0:
                    raise ValueError("Provider returned no sample observations")
                item.update(status="sample_verified", sample_rows=count, coverage={"start": min(dates), "end": max(dates), "rows": count}, provenance=record,
                            last_checked=record["fetched_at"])
            except Exception as exc:
                item.update(status="key_required" if probe["id"] == "alfred" and "api_key" in str(exc) else "unavailable", error=str(exc)[:350])
            results.append(item)
        atomic_json(self.cache / "catalogue.json", results)
        return [{"provider": x["id"], "error": x["error"]} for x in results if x.get("error")]

    def refresh(self, *, force=False, providers=None):
        """Refresh due providers; force is reserved for explicit diagnostics.

        No retries are automatic. A failed provider retains its previous good
        response and a recorded error. Catalogue probes run at most once daily.
        """
        if not self._lock.acquire(blocking=False):
            result = self.overview()
            result["refresh_status"] = "running"
            return result
        try:
            for name, action in (("yahoo", self._refresh_yahoo), ("polymarket", self._refresh_polymarket), ("catalogue", self._refresh_catalogue)):
                if providers is not None and name not in providers:
                    continue
                if not force and not self._due(name):
                    continue
                state = {"attempted_at": iso(self.clock()), "status": "running", "provider": name}
                atomic_json(self.cache / ("refresh-" + name + ".json"), state)
                try:
                    errors = action()
                    state.update(status="partial" if errors else "ok", errors=errors, completed_at=iso(self.clock()))
                except Exception as exc:
                    state.update(status="failed", errors=[{"provider": name, "error": str(exc)[:350]}], completed_at=iso(self.clock()))
                atomic_json(self.cache / ("refresh-" + name + ".json"), state)
            result = self.overview()
            result["refresh_status"] = "idle"
            return result
        finally:
            self._lock.release()

    def instrument(self, symbol):
        symbol = str(symbol).upper()
        if symbol.startswith("POLY:"):
            found = next((r for r in self.overview()["prediction_markets"] if r["symbol"] == symbol), None)
            if not found:
                raise KeyError("Prediction market not in current cached coverage")
            return found
        if symbol not in NAMES:
            raise KeyError("Instrument not in verified watchlist; add a documented adapter before use")
        current = self._read("etf-monitoring", {}).get(symbol)
        try:
            result = self._archive_instrument(symbol)
        except (OSError, ValueError, KeyError) as exc:
            if not current:
                raise
            # A missing historical research file must not hide an independently
            # available current feed. Historical capability remains explicitly blocked.
            result = {"symbol": symbol, "name": NAMES[symbol], "kind": "ETF", "currency": "USD",
                      "research_history": [], "research_coverage": {}, "research_error": str(exc)}
        if current:
            result.update(current)
            result["price_basis"] = current.get("price_basis", "vendor_split_adjusted")
            if any(row.get("split") not in {None, 0, 1} for row in current.get("monitoring_history", [])):
                quality = dict(result.get("monitoring_quality") or {})
                quality.update(split_basis="review_required", status="corporate_action_review",
                               warmup_60=False, warmup_120=False,
                               split_basis_note="Rolling vendor split adjustments can change older retained price units; execution and crossing alerts require a reviewed homogeneous basis")
                result["monitoring_quality"] = quality
            fetched = timestamp(current.get("fetched_at"))
            observed = timestamp(current.get("observed_at"))
            age = (self.clock() - fetched).total_seconds() if fetched else float("inf")
            result["cache_age_seconds"] = round(age) if math.isfinite(age) else None
            result["observation_age_seconds"] = round((self.clock() - observed).total_seconds()) if observed else None
            result["stale"] = age < 0 or age > 2 * TTL["yahoo"] or observed is None or observed > self.clock() or (self.clock() - observed) > timedelta(days=4)
            if result["stale"]:
                result["status"] = "stale"
        result["refresh"] = self._read("refresh-yahoo", {"status": "never_refreshed"})
        result["last_attempt"] = self._read("attempts/etf-" + symbol, {})
        if result["last_attempt"].get("status") == "failed":
            result["refresh_error"] = result["last_attempt"].get("error")
        return result

    def overview(self, refresh=False):
        if refresh:
            return self.refresh()
        instruments, errors = [], []
        for symbol in WATCHLIST:
            try:
                item = self.instrument(symbol)
                if item.get("research_error"):
                    errors.append({"provider": "research_archive", "symbol": symbol, "error": item["research_error"]})
                item.pop("research_history", None)
                instruments.append(item)
            except Exception as exc:
                errors.append({"provider": "research_archive", "symbol": symbol, "error": str(exc)[:350]})
        markets = self._read("polymarket", [])
        for market in markets:
            fetched = timestamp(market.get("fetched_at"))
            age = (self.clock() - fetched).total_seconds() if fetched else float("inf")
            market["cache_age_seconds"] = round(age) if math.isfinite(age) else None
            market["stale"] = age > 2 * TTL["polymarket"]
            if market["stale"]:
                market["status"] = "stale"
        refreshes = {name: self._read("refresh-" + name, {"status": "never_refreshed"}) for name in TTL}
        for state in refreshes.values():
            errors.extend(state.get("errors", []))
        verified_archives = sum(bool(i.get("research_coverage", {}).get("sha256")) for i in instruments)
        archived = {"id": "etf_archive", "name": "Daily ETFs · immutable development cache", "status": "verified_local" if verified_archives else "unavailable",
                    "source": "https://finance.yahoo.com/", "coverage": {"start": "2011-01-03", "end": "2023-12-29", "instruments": verified_archives},
                    "last_checked": iso(self.clock()), "backtest_supported": bool(verified_archives),
                    "limitations": "Retrospective, present-day survivor ETF universe. Original sealed 2024–2025 holdout remains untouched."}
        monitor = {"id": "etf_monitoring", "name": "Daily ETFs · current monitoring", "status": refreshes["yahoo"]["status"],
                   "source": "https://query1.finance.yahoo.com/", "last_checked": refreshes["yahoo"].get("completed_at"),
                   "coverage": "Recent 35 calendar days, kept separate from the development archive", "backtest_supported": False,
                   "limitations": "Public delayed feed; live observation delay unknown. Daily bars may be partial. No historical fills reconstructed after downtime."}
        prediction = {"id": "polymarket", "name": "Prediction markets · Polymarket", "status": refreshes["polymarket"]["status"],
                      "source": "https://docs.polymarket.com/market-data/discover-markets", "last_checked": refreshes["polymarket"].get("completed_at"),
                      "coverage": f"{len(markets)} open markets; first three outcome books; forward snapshots only", "backtest_supported": False,
                      "limitations": "Monitoring adapter only. Historical order-book, settlement, collateral and fee accounting not implemented."}
        return {"as_of": iso(self.clock()), "instruments": instruments, "prediction_markets": markets,
                "catalogue": [archived, monitor, prediction] + self._read("catalogue", []), "errors": errors,
                "refreshes": refreshes, "refresh_status": "running" if self._lock.locked() else "idle",
                "refresh_policy": {"yahoo_seconds": TTL["yahoo"], "polymarket_seconds": TTL["polymarket"], "catalogue_seconds": TTL["catalogue"]},
                "cache_root": str(self.cache), "sealed_holdout": "2024–2025 unchanged; no archive request crosses 2023"}
