"""Read-only pair diagnostics and deterministic, local daily-close alerts.

Pair calculations do not join the research archive to current monitoring. Alert
state is written through Store transactions; no provider requests happen here.
"""
from __future__ import annotations

from datetime import date
import json
import math
import statistics

from .markets import NAMES, iso, timestamp
from .store import dumps, uid


DEFINITION = "log(left_close) - beta * log(right_close)"
ZSCORE_DEFINITION = (
    "(spread - trailing mean) / trailing sample standard deviation (ddof=1); "
    "exactly window aligned complete observations through and including that date"
)
BOUNDARY = (
    "Current monitoring (2026 onward) and the immutable 2011–2023 research archive "
    "are separate. The sealed 2024–2025 interval is never read or spliced in."
)


def _finite(value, label):
    if isinstance(value, bool):
        raise ValueError(f"{label} must be a finite number")
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        raise ValueError(f"{label} must be a finite number") from None
    if not math.isfinite(result):
        raise ValueError(f"{label} must be a finite number")
    return result


def _symbol(value, label):
    if not isinstance(value, str) or value.strip().upper() not in NAMES:
        raise ValueError(f"{label} must be an instrument in the verified ETF watchlist")
    return value.strip().upper()


def _window(value):
    number = _finite(value, "Window")
    if not number.is_integer() or not 2 <= number <= 260:
        raise ValueError("Window must be an integer from 2 to 260 aligned observations")
    return int(number)


def _day(value):
    if not isinstance(value, str):
        return None
    try:
        parsed = date.fromisoformat(value)
        return value if parsed.isoformat() == value else None
    except ValueError:
        return None


class MarketTools:
    def __init__(self, store, markets):
        self.store = store
        self.markets = markets
        with self.store.tx() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS market_alerts (
                id TEXT PRIMARY KEY, name TEXT NOT NULL, state TEXT NOT NULL,
                config TEXT NOT NULL, runtime TEXT NOT NULL,
                created_at TEXT NOT NULL, updated_at TEXT NOT NULL)""")
            db.execute("""CREATE TABLE IF NOT EXISTS market_alert_events (
                seq INTEGER PRIMARY KEY AUTOINCREMENT, id TEXT UNIQUE NOT NULL,
                alert_id TEXT NOT NULL REFERENCES market_alerts(id),
                at TEXT NOT NULL, observation TEXT NOT NULL, payload TEXT NOT NULL,
                UNIQUE(alert_id, observation))""")

    def _now(self):
        return iso(self.markets.clock())

    def _instrument(self, symbol, mode):
        try:
            item = self.markets.instrument(symbol)
        except Exception as exc:
            return {}, {"symbol": symbol, "status": "unavailable", "stale": False,
                        "source_error": f"{type(exc).__name__}: {str(exc)[:350]}"}
        if mode == "archive":
            coverage = item.get("research_coverage", {})
            source = {"symbol": symbol, "status": "historical", "stale": False,
                      "source_name": "Yahoo Finance · verified research cache",
                      "source": coverage.get("path"), "provenance": coverage,
                      "source_error": None, "observed_at": coverage.get("end"),
                      "available_at": None,
                      "availability_note": "Retrospective archive; contemporaneous availability is unknown"}
        else:
            source = {key: item.get(key) for key in (
                "symbol", "status", "source_name", "source", "fetched_at", "observed_at",
                "cache_age_seconds", "observation_age_seconds", "provenance", "last_attempt",
                "monitoring_quality", "delay")}
            source["stale"] = bool(item.get("stale") or item.get("status") == "stale")
            source["source_error"] = item.get("refresh_error")
            if item.get("research_only") or not item.get("monitoring_history"):
                source["status"] = "unavailable"
                source["source_error"] = source["source_error"] or "No current monitoring bars; the research archive is not a fallback"
        return item, source

    def _rows(self, item, symbol, mode):
        raw = item.get("research_history" if mode == "archive" else "monitoring_history", [])
        rows, excluded, duplicates, seen = {}, [], set(), set()
        for original in raw:
            if not isinstance(original, dict):
                excluded.append({"symbol": symbol, "date": None, "reason": "Malformed bar"})
                continue
            day = _day(original.get("date"))
            reason = None
            if day is None:
                reason = "Invalid observation date"
            elif mode == "archive" and not "2011-01-01" <= day < "2024-01-01":
                reason = "Research boundary violation: expected immutable 2011–2023 data"
            elif mode == "current" and day < "2026-01-01":
                reason = "Current boundary violation: no sealed 2024–2025 or archive rows allowed"
            elif mode == "current" and day > self.markets.clock().date().isoformat():
                reason = "Future observation date"
            elif day in seen:
                duplicates.add(day)
                reason = "Duplicate observation date"
            if day:
                seen.add(day)
            try:
                close = _finite(original.get("close"), "Close")
                if close <= 0:
                    reason = reason or "Log spread requires a positive close"
            except ValueError:
                close = None
                reason = reason or "Missing or non-finite close"
            if mode == "current":
                available = timestamp(original.get("available_at"))
                observed = timestamp(original.get("observed_at"))
                if original.get("complete") is not True:
                    reason = reason or "Incomplete daily bar"
                elif not available or not observed:
                    reason = reason or "Missing actual availability or observation timestamp"
                elif available < observed:
                    reason = reason or "Completed bar availability precedes its observation time"
                elif available > self.markets.clock() or observed > self.markets.clock():
                    reason = reason or "Future availability or observation timestamp"
            if reason:
                excluded.append({"symbol": symbol, "date": original.get("date"), "reason": reason})
                continue
            rows[day] = dict(original, date=day, close=close)
        for day in duplicates:
            rows.pop(day, None)
        return rows, excluded

    @staticmethod
    def _blocked_status(sources, excluded, rows, quality):
        if any(s.get("source_error") for s in sources):
            return "source_error"
        if any(s.get("stale") for s in sources):
            return "stale"
        if not rows:
            return "missing_data"
        if any(s.get("status") != "historical" and (s.get("monitoring_quality") or {}).get("gap_check") != "verified" for s in sources):
            return "unverified"
        if any((s.get("monitoring_quality") or {}).get("split_basis") == "review_required" for s in sources):
            return "corporate_action_review"
        # A malformed/boundary-violating bar is not silently ignored by alerts.
        if any(e["reason"] != "Incomplete daily bar" for e in excluded):
            return "invalid_data"
        latest = rows[-1]["date"]
        if any(e.get("date") and e["date"] >= latest for e in excluded):
            return "incomplete"
        if quality.get("latest_aligned") is False:
            return "unaligned"
        if quality.get("missing_sessions") or quality.get("internal_unmatched_dates"):
            return "gapped"
        return None

    def pair(self, left="SPY", right="IWM", beta=1.0, window=20, mode="current"):
        left, right = _symbol(left, "Left leg"), _symbol(right, "Right leg")
        if left == right:
            raise ValueError("Pair legs must be different instruments")
        beta, window = _finite(beta, "Beta"), _window(window)
        aliases = {"current": "current", "current_monitoring": "current",
                   "archive": "archive", "research_archive": "archive"}
        if not isinstance(mode, str) or mode not in aliases:
            raise ValueError("Mode must be current or archive")
        mode = aliases[mode]
        a, source_a = self._instrument(left, mode)
        b, source_b = self._instrument(right, mode)
        left_rows, excluded_a = self._rows(a, left, mode)
        right_rows, excluded_b = self._rows(b, right, mode)
        dates = sorted(left_rows.keys() & right_rows.keys())
        rows, spreads, availabilities = [], [], []
        for day in dates:
            lrow, rrow = left_rows[day], right_rows[day]
            spread = math.log(lrow["close"]) - beta * math.log(rrow["close"])
            if not math.isfinite(spread):
                raise ValueError("Beta produces a non-finite spread")
            spreads.append(spread)
            zscore = None
            if len(spreads) >= window:
                trailing = spreads[-window:]
                # Rescale before summation: individually finite user coefficients
                # can otherwise overflow the trailing mean or sample variance.
                magnitude = max(abs(value) for value in trailing) or 1.0
                scaled = [value / magnitude for value in trailing]
                scale = statistics.stdev(scaled)
                if scale > 0:
                    zscore = (scaled[-1] - statistics.fmean(scaled)) / scale
            availability = spread_availability = observed_at = None
            if mode == "current":
                # A derived value exists only after BOTH input values are known.
                available = max(timestamp(lrow["available_at"]), timestamp(rrow["available_at"]))
                availabilities.append(available)
                spread_availability = iso(available)
                availability = iso(max(availabilities[-window:])) if zscore is not None else spread_availability
                observed_at = iso(max(timestamp(lrow["observed_at"]), timestamp(rrow["observed_at"])))
            rows.append({"date": day, "spread": spread, "zscore": zscore,
                         "left_close": lrow["close"], "right_close": rrow["close"],
                         "available_at": availability, "spread_available_at": spread_availability,
                         "zscore_available_at": availability if zscore is not None else None,
                         "observed_at": observed_at})
        unmatched = sorted(left_rows.keys() ^ right_rows.keys())
        internal = [day for day in unmatched if dates and dates[0] <= day <= dates[-1]]
        missing = sorted(set((source_a.get("monitoring_quality") or {}).get("missing_sessions", []) +
                             (source_b.get("monitoring_quality") or {}).get("missing_sessions", []))) if mode == "current" else []
        quality = {"left_bars": len(left_rows), "right_bars": len(right_rows), "aligned_rows": len(rows),
                   "left_only_dates": sorted(left_rows.keys() - right_rows.keys()),
                   "right_only_dates": sorted(right_rows.keys() - left_rows.keys()),
                   "internal_unmatched_dates": internal, "missing_sessions": missing,
                   "excluded_rows": excluded_a + excluded_b,
                   "latest_aligned": bool(dates and dates[-1] == max(left_rows) == max(right_rows)),
                   "zscore_ready": bool(rows and rows[-1]["zscore"] is not None),
                   "zscore_status": "insufficient_history" if len(rows) < window else "ready" if rows[-1]["zscore"] is not None else "zero_variance",
                   "window": window, "window_basis": "aligned complete observations; no gap filling"}
        blocked = self._blocked_status([source_a, source_b], quality["excluded_rows"], rows, quality)
        status = blocked or ("historical" if mode == "archive" else "ready" if quality["zscore_ready"] else "warming_up")
        errors = [f"{s['symbol']}: {s['source_error']}" for s in (source_a, source_b) if s.get("source_error")]
        return {"left": left, "right": right, "beta": beta, "window": window, "mode": mode,
                "definition": DEFINITION, "zscore_definition": ZSCORE_DEFINITION,
                "status": status, "source_error": "; ".join(errors) or None,
                "rows": rows, "latest": rows[-1] if rows else None,
                "coverage": {"start": dates[0] if dates else None, "end": dates[-1] if dates else None, "rows": len(rows)},
                "quality": quality, "sources": {"left": source_a, "right": source_b},
                "data_boundary": BOUNDARY,
                "limitations": ["Diagnostic log-price spread; beta is user supplied, not fitted or a trading recommendation.",
                                "Z-scores count aligned observations, including the current completed observation; missing dates are not filled.",
                                "Split-adjusted closes exclude dividend reinvestment. No stationarity, profitability or execution claim."]}

    @staticmethod
    def _config(payload):
        if not isinstance(payload, dict):
            raise ValueError("Alert must be a JSON object")
        allowed = {"name", "metric", "left", "right", "beta", "window", "direction", "threshold"}
        if set(payload) - allowed:
            raise ValueError("Unknown alert fields: " + ", ".join(sorted(set(payload) - allowed)))
        name = payload.get("name")
        if not isinstance(name, str) or not name.strip() or len(name.strip()) > 120:
            raise ValueError("Alert name must contain 1 to 120 characters")
        metric, direction = payload.get("metric"), payload.get("direction")
        if not isinstance(metric, str) or metric not in {"price", "pair_spread", "pair_zscore"}:
            raise ValueError("Metric must be price, pair_spread or pair_zscore")
        if not isinstance(direction, str) or direction not in {"above", "below"}:
            raise ValueError("Direction must be above or below")
        left = _symbol(payload.get("left"), "Left leg")
        threshold = _finite(payload.get("threshold"), "Threshold")
        beta = _finite(payload.get("beta", 1.0), "Beta")
        window = _window(payload.get("window", 20))
        if metric == "price":
            if payload.get("right") is not None:
                raise ValueError("Price alerts have one instrument; omit the right leg")
            if threshold <= 0:
                raise ValueError("Price threshold must be positive")
            right = None
        else:
            right = _symbol(payload.get("right"), "Right leg")
            if left == right:
                raise ValueError("Pair legs must be different instruments")
        return {"name": name.strip(), "metric": metric, "left": left, "right": right,
                "beta": beta, "window": window, "direction": direction, "threshold": threshold}

    def _observe(self, config):
        if config["metric"] != "price":
            pair = self.pair(config["left"], config["right"], config["beta"], config["window"])
            latest = pair["latest"] or {}
            value = latest.get("spread" if config["metric"] == "pair_spread" else "zscore")
            status = pair["status"]
            if status == "warming_up" and config["metric"] == "pair_spread":
                status = "ready"
            source = {"sources": pair["sources"], "quality": pair["quality"],
                      "definition": pair["definition"], "zscore_definition": pair["zscore_definition"]}
            error = pair["source_error"]
        else:
            item, metadata = self._instrument(config["left"], "current")
            by_date, excluded = self._rows(item, config["left"], "current")
            rows = [by_date[day] for day in sorted(by_date)]
            latest = rows[-1] if rows else {}
            quality = {"excluded_rows": excluded,
                       "missing_sessions": (metadata.get("monitoring_quality") or {}).get("missing_sessions", [])}
            status = self._blocked_status([metadata], excluded, rows, quality) or "ready"
            source, error, value = {"instrument": metadata, "quality": quality}, metadata.get("source_error"), latest.get("close")
        valid = status == "ready" and value is not None
        # A newer incomplete bar is normal during a session. The previously
        # completed value remains a valid baseline, but cannot emit a new event.
        baseline_valid = status in {"ready", "incomplete"} and value is not None
        condition = (value > config["threshold"] if config["direction"] == "above" else value < config["threshold"]) if baseline_valid else None
        available_at = latest.get("spread_available_at") if config["metric"] == "pair_spread" else latest.get("available_at")
        return {"data_status": status, "valid": valid, "baseline_valid": baseline_valid, "value": value,
                "observation": latest.get("date"), "observed_at": latest.get("observed_at"), "available_at": available_at,
                "condition_state": condition, "source_error": error, "source": source}

    def _runtime(self, observation, previous=None, *, baseline=False):
        previous = previous or {}
        runtime = dict(previous)
        runtime.update(observation, last_evaluated_at=self._now())
        runtime["last_triggered_at"] = previous.get("last_triggered_at")
        if baseline:
            runtime["armed_at"] = self._now()
        if not observation["valid"]:
            runtime["status"] = observation["data_status"]
            if observation["baseline_valid"]:
                # Preserve yesterday's baseline while today's bar is partial;
                # otherwise an intraday worker would suppress every close alert.
                if baseline or not previous.get("baseline_observation"):
                    runtime.update(baseline_pending=False, baseline_observation=observation["observation"],
                                   baseline_condition=observation["condition_state"])
                elif previous.get("baseline_observation") == observation["observation"]:
                    runtime["baseline_condition"] = observation["condition_state"]
            else:
                runtime.update(baseline_pending=True, baseline_condition=None)
        elif baseline or previous.get("baseline_pending", True):
            runtime.update(status="watching", baseline_pending=False,
                           baseline_observation=observation["observation"],
                           baseline_condition=observation["condition_state"])
        else:
            runtime["status"] = "watching"
        return runtime

    @staticmethod
    def _result(row):
        row = dict(row)
        config, runtime = json.loads(row.pop("config")), json.loads(row.pop("runtime"))
        result = dict(config, **row)
        result.update(runtime)
        result.pop("valid", None)
        result.pop("baseline_valid", None)
        if row["state"] != "active":
            result["status"] = row["state"]
        return result

    def _get(self, alert_id):
        rows = self.store.rows("SELECT * FROM market_alerts WHERE id=?", (alert_id,))
        if not rows:
            raise KeyError("Unknown alert")
        return self._result(rows[0])

    def create_alert(self, payload):
        config = self._config(payload)
        observed = self._observe(config)
        runtime = self._runtime(observed, baseline=True)
        alert_id, at = uid("alert"), self._now()
        with self.store.tx() as db:
            db.execute("INSERT INTO market_alerts VALUES(?,?,'active',?,?,?,?)",
                       (alert_id, config["name"], dumps(config), dumps(runtime), at, at))
            self.store.event(db, "alert_created", alert_id, config["name"],
                             {"config": config, "baseline": observed, "local_only": True})
        return self._get(alert_id)

    def control_alert(self, alert_id, action="pause"):
        if not isinstance(action, str) or action not in {"pause", "resume", "delete"}:
            raise ValueError("Alert action must be pause, resume or delete")
        with self.store.tx() as db:
            row = db.execute("SELECT * FROM market_alerts WHERE id=?", (alert_id,)).fetchone()
            if not row:
                raise KeyError("Unknown alert")
            if row["state"] == "archived" and action != "delete":
                raise ValueError("Archived alerts cannot be resumed or paused; create a new alert")
            state = {"pause": "paused", "resume": "active", "delete": "archived"}[action]
            if state != row["state"]:
                runtime = json.loads(row["runtime"])
                if action == "resume":
                    runtime = self._runtime(self._observe(json.loads(row["config"])), runtime, baseline=True)
                db.execute("UPDATE market_alerts SET state=?,runtime=?,updated_at=? WHERE id=?",
                           (state, dumps(runtime), self._now(), alert_id))
                self.store.event(db, "alert_" + state, alert_id, f"{row['name']}: {state}", {"local_only": True})
        return self._get(alert_id)

    def alerts(self):
        result, observations = [], {}
        for row in self.store.rows("SELECT * FROM market_alerts ORDER BY created_at DESC,id"):
            alert = self._result(row)
            if row["state"] != "archived":
                # Read-time freshness must not label a stopped worker's last good
                # evaluation as current. This is a read only; no crossing is run.
                key = row["config"]
                if key not in observations:
                    observations[key] = self._observe(json.loads(key))
                current = observations[key]
                alert.update(data_status=current["data_status"], source_error=current["source_error"], source=current["source"])
                if row["state"] == "active" and not current["valid"]:
                    alert["status"] = current["data_status"]
                alert["current_value"] = current["value"]
                alert["current_observation"] = current["observation"]
            result.append(alert)
        return result

    def events(self, limit=100):
        number = _finite(limit, "Event limit")
        if not number.is_integer() or not 1 <= number <= 500:
            raise ValueError("Event limit must be an integer from 1 to 500")
        rows = self.store.rows("SELECT * FROM market_alert_events ORDER BY seq DESC LIMIT ?", (int(number),))
        return [dict(json.loads(row["payload"]), seq=row["seq"], id=row["id"], alert_id=row["alert_id"],
                     at=row["at"], observation=row["observation"]) for row in rows]

    def evaluate(self):
        """Evaluate the latest complete observation once; never replay missed dates."""
        candidates = self.store.rows("SELECT id,config FROM market_alerts WHERE state='active' ORDER BY id")
        snapshots = {}
        for candidate in candidates:
            key = candidate["config"]
            if key not in snapshots:
                snapshots[key] = self._observe(json.loads(key))
        result = {"evaluated": 0, "triggered": 0, "skipped": 0, "events": []}
        for candidate in candidates:
            with self.store.tx() as db:
                row = db.execute("SELECT * FROM market_alerts WHERE id=? AND state='active'", (candidate["id"],)).fetchone()
                if not row:
                    continue
                config = json.loads(row["config"])
                previous = json.loads(row["runtime"])
                observed = snapshots[candidate["config"]]
                runtime = self._runtime(observed, previous)
                result["evaluated"] += 1
                if not observed["valid"]:
                    result["skipped"] += 1
                elif previous.get("baseline_pending", True):
                    # The first usable observation, including after an outage,
                    # sets the baseline. There is no known intervening crossing.
                    pass
                else:
                    day, prior_day = observed["observation"], previous.get("baseline_observation")
                    if prior_day and day < prior_day:
                        runtime.update(status="out_of_order", baseline_pending=True, baseline_condition=None)
                        result["skipped"] += 1
                    else:
                        market_time, armed_at = timestamp(observed.get("observed_at")), timestamp(previous.get("armed_at"))
                        crossed = bool(prior_day and day > prior_day and market_time and armed_at and market_time > armed_at and
                                       previous.get("baseline_condition") is False and observed["condition_state"] is True)
                        if crossed:
                            at, event_id = self._now(), uid("alert_event")
                            payload = {"name": config["name"], "metric": config["metric"], "left": config["left"],
                                       "right": config["right"], "beta": config["beta"], "window": config["window"],
                                       "direction": config["direction"], "threshold": config["threshold"],
                                       "value": observed["value"], "previous_value": previous.get("value"),
                                       "previous_observation": prior_day, "available_at": observed["available_at"],
                                       "source": observed["source"], "local_only": True,
                                       "message": f"{config['name']}: {observed['value']:.6g} crossed {config['direction']} {config['threshold']:.6g}"}
                            changed = db.execute("INSERT OR IGNORE INTO market_alert_events(id,alert_id,at,observation,payload) VALUES(?,?,?,?,?)",
                                                 (event_id, row["id"], at, day, dumps(payload))).rowcount
                            if changed:
                                runtime["last_triggered_at"] = at
                                self.store.event(db, "alert_triggered", row["id"], payload["message"],
                                                 dict(payload, alert_event_id=event_id, observation=day))
                                result["triggered"] += 1
                                result["events"].append(dict(payload, id=event_id, alert_id=row["id"], at=at, observation=day))
                        # Same-date vendor corrections reset the baseline without
                        # being represented as an independently observed crossing.
                        runtime.update(baseline_observation=day, baseline_condition=observed["condition_state"])
                db.execute("UPDATE market_alerts SET runtime=?,updated_at=? WHERE id=?",
                           (dumps(runtime), self._now(), row["id"]))
        return result
