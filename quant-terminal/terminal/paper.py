"""Deterministic forward-only paper execution. No LLM and no brokerage."""
from __future__ import annotations

from datetime import datetime, timezone
import json
import math

from .store import dumps, now, uid, digest

PAPER_RULE_HASHES = {
    "buy_hold": "68d0633a4986a6af00af36b0c1ae90e9dc54ddadf9c74ada587184db709c8c3d",
    "sma_trend": "3aabb190ec5653dcd83a6d7f48fbbb5e3c5fcf1d47fc8e36dd5ac30309239589",
}

def parsed(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def passed_checks(result):
    checks = result.get("software_checks")
    if isinstance(checks, bool):
        return checks
    if isinstance(checks, dict):
        if "passed" in checks:
            return checks["passed"] is True
        return bool(checks) and all(v is True or isinstance(v, dict) and v.get("passed") is True for v in checks.values())
    if isinstance(checks, list):
        return bool(checks) and all(isinstance(v, dict) and (v.get("passed") is True or v.get("status") == "passed") for v in checks)
    return False


class PaperEngine:
    def __init__(self, store, markets, service_started=None, clock=None):
        self.store = store
        self.markets = markets
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.service_started = service_started or self.clock().isoformat()

    def create(self, name, version_id, capital):
        capital = float(capital)
        if not math.isfinite(capital) or not 100 <= capital <= 1e9:
            raise ValueError("Virtual capital must be between $100 and $1 billion")
        if not isinstance(name, str) or not name.strip() or len(name.strip()) > 100:
            raise ValueError("Provide an account name up to 100 characters")
        name = name.strip()
        version = self.store.verify_version(version_id)
        spec = version["payload"]["spec"]
        if spec.get("strategy_id") not in {"buy_hold", "sma_trend"} or len(spec["universe"]) != 1 or spec.get("candidate_path"):
            raise ValueError("Forward paper supports the frozen single-ETF buy-hold and SMA rules only; other adapters are not validated")
        if version["code_hash"] != PAPER_RULE_HASHES[spec["strategy_id"]]:
            raise ValueError("This source version has no matching deterministic forward adapter; its strategy name alone is insufficient")
        verified = [r for r in self.store.runs() if r["version_id"] == version_id and r["status"] == "completed" and passed_checks(r["result"] or {})]
        if not verified:
            raise ValueError("A completed actual backtest with passing software checks is required")
        account_id = uid("paper")
        config = {"spec": spec, "version_id": version_id, "spec_hash": version["spec_hash"], "code_hash": version["code_hash"], "validation_run": verified[0]["id"],
                  "cost_bps": float(spec.get("cost_bps", 2)), "fill_assumption": "Whole shares at the next completed observed daily close, with proportional costs. No historical fills after downtime.",
                  "performance_evidence": "Forward paper only; no claim of profitability", "marks": {}}
        with self.store.tx() as db:
            db.execute("INSERT INTO accounts VALUES(?,?,?,'running',?,?,?,'null',?,?,?,NULL)", (account_id, name, version_id, capital, capital, dumps({}), dumps(config), now(), now()))
            self._event(db, account_id, None, "started", {"capital": capital, "version_id": version_id, "classification": "forward", "message": "Manual paper deployment; waiting for a future tradable observation"})
            self.store.event(db, "paper_started", account_id, name)
        self.tick(account_id)
        return self.account(account_id)

    def _event(self, db, account_id, observation, kind, payload):
        return db.execute("INSERT OR IGNORE INTO paper_events(account_id,at,observation,kind,payload) VALUES(?,?,?,?,?)", (account_id, self.clock().isoformat(), observation, kind, dumps(payload))).rowcount

    def accounts(self):
        rows = self.store.rows("SELECT * FROM accounts ORDER BY created_at DESC")
        for row in rows:
            for key in ("positions", "pending", "config"):
                row[key] = json.loads(row[key])
            marks = row["config"].get("marks", {})
            equity = row["cash"] + sum(qty * marks.get(symbol, 0) for symbol, qty in row["positions"].items())
            fees = self.store.rows("SELECT payload FROM paper_events WHERE account_id=? AND kind='fill'", (row["id"],))
            costs = sum(json.loads(e["payload"]).get("cost", 0) for e in fees)
            row["summary"] = {"equity": equity, "net_return": equity / row["capital"] - 1, "costs": costs, "status": row["config"].get("execution_status", "Waiting for observations"), "as_of": row["last_observation"], "classification": "forward paper, approximate fills"}
        return rows

    def account(self, account_id):
        matches = [a for a in self.accounts() if a["id"] == account_id]
        if not matches:
            raise KeyError("Unknown paper account")
        account = matches[0]
        events = self.store.rows("SELECT * FROM paper_events WHERE account_id=? ORDER BY seq", (account_id,))
        for event in events:
            event["payload"] = json.loads(event["payload"])
        account["events"] = events
        return account

    def control(self, account_id, action):
        if action not in {"start", "pause", "stop"}:
            raise ValueError("Choose start, pause or stop")
        state = {"start": "running", "pause": "paused", "stop": "stopped"}[action]
        with self.store.tx() as db:
            account = db.execute("SELECT * FROM accounts WHERE id=?", (account_id,)).fetchone()
            if not account:
                raise KeyError("Unknown paper account")
            if account["state"] == "stopped":
                raise ValueError("Stopped accounts are immutable; start a new independent account")
            if account["state"] == state:
                return self.account(account_id)
            config = json.loads(account["config"])
            config["execution_status"] = {"running": "Waiting for a new forward decision", "paused": "Strategy paused; existing positions continue to be marked", "stopped": "Ledger frozen; pending orders cancelled. No liquidation is assumed."}[state]
            if action == "start":
                config["resumed_at"] = self.clock().isoformat()
            db.execute("UPDATE accounts SET state=?,pending='null',updated_at=?,config=? WHERE id=?", (state, now(), dumps(config), account_id))
            self._event(db, account_id, None, action, {"message": config["execution_status"]})
            self.store.event(db, "paper_" + action, account_id, config["execution_status"])
        if action == "start":
            self.tick(account_id)
        return self.account(account_id)

    def tick(self, account_id=None):
        active = self.store.rows("SELECT * FROM accounts WHERE state IN ('running','paused')" + (" AND id=?" if account_id else ""), (account_id,) if account_id else ())
        for raw in active:
            try:
                self.store.verify_version(raw["version_id"])
                spec = json.loads(raw["config"])["spec"]
                symbol = spec["universe"][0]
                instrument = self.markets.instrument(symbol)
                history = self._history(instrument)
                self._tick_account(raw["id"], symbol, history, instrument)
            except Exception as exc:
                with self.store.tx() as db:
                    current = db.execute("SELECT config,state FROM accounts WHERE id=?", (raw["id"],)).fetchone()
                    if not current or current["state"] == "stopped":
                        continue
                    config = json.loads(current[0])
                    config["execution_status"] = "Blocked: " + str(exc)
                    db.execute("UPDATE accounts SET config=? WHERE id=?", (dumps(config), raw["id"]))
                    self._event(db, raw["id"], self.clock().date().isoformat(), "error", {"error": str(exc)})

    def _history(self, instrument):
        """Validate every completed input before any ledger mutation."""
        if instrument.get("stale") or instrument.get("status") in {"stale", "unavailable", "failed"} or instrument.get("refresh_error"):
            raise ValueError("Current source is stale, unavailable or has a refresh error; no decision or fill recorded")
        rows, seen = [], set()
        for original in instrument.get("monitoring_history", []):
            if original.get("complete") is not True:
                continue
            row = dict(original)
            observed, available = parsed(row["observed_at"]), parsed(row["available_at"])
            if observed.tzinfo is None or available.tzinfo is None or not observed <= available <= self.clock():
                raise ValueError("Completed paper input has invalid or future availability")
            row["observed_at"] = observed.astimezone(timezone.utc).isoformat()
            row["available_at"] = available.astimezone(timezone.utc).isoformat()
            if row.get("date") in seen or (rows and observed <= parsed(rows[-1]["observed_at"])):
                raise ValueError("Paper input dates must be unique and chronological")
            if not isinstance(row.get("date"), str) or not "2026-01-01" <= row["date"] <= self.clock().date().isoformat():
                raise ValueError("Paper input is outside the current monitoring boundary")
            seen.add(row["date"])
            for key, default in (("close", None), ("dividend", 0), ("split", 0)):
                value = row.get(key, default)
                if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
                    raise ValueError("Invalid completed paper input: " + key)
                if (key == "close" and value <= 0) or (key != "close" and value < 0):
                    raise ValueError("Invalid completed paper input: " + key)
                row[key] = float(value)
            rows.append(row)
        return rows

    def _tick_account(self, account_id, symbol, history, instrument):
        with self.store.tx() as db:
            account = dict(db.execute("SELECT * FROM accounts WHERE id=?", (account_id,)).fetchone())
            if account["state"] == "stopped":
                return
            config = json.loads(account["config"])
            spec = config["spec"]
            if not history:
                config["execution_status"] = "Blocked: no completed current monitoring bars"
                db.execute("UPDATE accounts SET config=? WHERE id=?", (dumps(config), account_id))
                return
            quality = instrument.get("monitoring_quality", {})
            if quality.get("missing_sessions") or quality.get("gap_check") != "verified":
                config["execution_status"] = "Blocked: monitoring history has missing or unverified sessions; ledger retained until data reconciles"
                db.execute("UPDATE accounts SET config=? WHERE id=?", (dumps(config), account_id))
                self._event(db, account_id, self.clock().date().isoformat(), "data_gap", {"quality": quality, "message": config["execution_status"]})
                return
            positions = json.loads(account["positions"])
            pending = json.loads(account["pending"])
            latest = history[-1]
            cash = account["cash"]
            latest_stamp = latest["observed_at"]
            if account["last_observation"] and parsed(latest_stamp) < parsed(account["last_observation"]):
                config["execution_status"] = "Provider observation moved backwards; retained previous ledger and mark"
                db.execute("UPDATE accounts SET config=? WHERE id=?", (dumps(config), account_id))
                self._event(db, account_id, latest_stamp, "provider_rollback", {"retained_observation": account["last_observation"]})
                return
            if account["last_observation"] and not any(parsed(row["observed_at"]) == parsed(account["last_observation"]) for row in history):
                raise ValueError("Monitoring history no longer covers this account's last observation; the missing interval requires a verified corporate-action bridge before marking or trading")
            is_new = not account["last_observation"] or parsed(latest_stamp) > parsed(account["last_observation"])
            after = [r for r in history if account["last_observation"] and parsed(r["observed_at"]) > parsed(account["last_observation"])]
            # A correction to a consumed bar cannot silently rewrite cash or its
            # recorded equity mark. Preserve the ledger for explicit reconciliation.
            fingerprints = config.get("consumed_observations", {})
            changes = [r["date"] for r in history if r["date"] in fingerprints and fingerprints[r["date"]] != self._bar_hash(r)]
            if changes:
                raise ValueError("Consumed paper observations were revised (" + ", ".join(changes[:5]) + "); retained ledger requires explicit reconciliation")
            # Yahoo's downloaded history is split-normalised. A rolling refresh
            # cannot establish a homogeneous basis across older retained bars or
            # reverse-split cash-in-lieu. Do not guess those adjustments.
            if instrument.get("price_basis") == "vendor_split_adjusted" and any(r["split"] not in {0, 1} for r in history):
                raise ValueError("Vendor split-adjusted monitoring needs an explicit split-basis adapter before paper execution")
            # Passive corporate actions are reconciled, not confused with new order fills.
            for row in after:
                qty = positions.get(symbol, 0)
                if row.get("split") and row["split"] != 1:
                    qty *= row["split"]
                    if qty != math.floor(qty):
                        raise ValueError("Fractional reverse-split entitlement requires a cash-in-lieu adapter; ledger retained")
                income = qty * row.get("dividend", 0)
                if income or row.get("split"):
                    inserted = self._event(db, account_id, row["observed_at"], "corporate_action", {"symbol": symbol, "income": income, "split": row.get("split"), "classification": "passive reconciliation; not a fill"})
                    if inserted:
                        positions[symbol] = qty
                        cash += income
            if is_new and pending:
                eligible = [r for r in history if parsed(r["observed_at"]) > parsed(pending["recorded_at"])]
                if eligible:
                    first = eligible[0]
                    age = (self.clock() - parsed(first["observed_at"])).total_seconds()
                    forward = len(eligible) == 1 and parsed(first["observed_at"]) >= parsed(self.service_started) and 0 <= age <= 5400
                    if forward and account["state"] == "running" and not instrument.get("stale", False):
                        price = first["close"]
                        qty = positions.get(symbol, 0)
                        equity = cash + qty * price
                        rate = config["cost_bps"] / 10000
                        target = qty + math.floor(max(0, cash) / (price * (1 + rate))) if pending["target_weight"] else 0
                        delta = target - qty
                        if delta:
                            cost = abs(delta * price) * rate
                            cash -= delta * price + cost
                            if cash < -1e-7:
                                raise ValueError("Paper accounting attempted to borrow")
                            positions[symbol] = target
                            self._event(db, account_id, first["observed_at"], "fill", {"symbol": symbol, "shares": delta, "price": price, "notional": abs(delta * price), "cost": cost, "decision": pending, "classification": "forward simulated fill", "assumption": config["fill_assumption"]})
                    else:
                        self._event(db, account_id, first["observed_at"], "missed_run", {"decision": pending, "unseen_sessions": len(eligible), "message": "Outcome arrived outside the active observation window. Pending order cancelled; no retrospective fill."})
                    pending = None
            config.setdefault("marks", {})[symbol] = latest["close"]
            equity = cash + sum(qty * config["marks"].get(s, 0) for s, qty in positions.items())
            if is_new:
                self._event(db, account_id, latest_stamp, "mark", {"equity": equity, "cash": cash, "positions": positions, "price": latest["close"], "net_return": equity / account["capital"] - 1, "classification": "observed mark; missing past sessions not reconstructed"})
            can_decide = account["state"] == "running" and pending is None and (is_new or config.get("resumed_at"))
            if can_decide:
                weight = 1
                lookback = int(spec.get("parameters", {}).get("lookback", 60))
                reason = "Frozen buy-and-hold rule targets full long exposure"
                warm = True
                if spec["strategy_id"] == "sma_trend":
                    warm = len(history) >= lookback
                    if warm:
                        # Raw prices alone do not reproduce the frozen total-return rule.
                        total = [100.0]
                        for previous, row in zip(history, history[1:]):
                            total.append(total[-1] * (row["close"] + row.get("dividend", 0)) * (row.get("split") or 1) / previous["close"])
                        average = sum(total[-lookback:]) / lookback
                        weight = int(total[-1] > average)
                        reason = f"Total-return index {total[-1]:.6f} {'above' if weight else 'at/below'} its {lookback}-session mean {average:.6f}"
                    else:
                        config["execution_status"] = f"Warming up: {len(history)}/{lookback} completed monitoring bars; no order"
                if warm:
                    pending = {"symbol": symbol, "target_weight": weight, "input_date": latest["date"], "input_observed_at": latest_stamp, "input_available_at": latest["available_at"], "recorded_at": self.clock().isoformat(), "reason": reason, "version_id": account["version_id"], "code_hash": config["code_hash"],
                               "input_sha256": digest(history), "source_provenance": instrument.get("provenance", {})}
                    event_stamp = latest_stamp + ("/resume/" + config["resumed_at"] if config.get("resumed_at") else "")
                    self._event(db, account_id, event_stamp, "decision", pending)
                    config["execution_status"] = "Decision recorded; awaiting a future completed close"
                config.pop("resumed_at", None)
            if account["state"] == "paused":
                config["execution_status"] = "Paused; existing holdings marked, no new orders"
            config["source_status"] = instrument.get("status")
            config["fetched_at"] = instrument.get("fetched_at")
            config["consumed_observations"] = {r["date"]: self._bar_hash(r) for r in history}
            db.execute("UPDATE accounts SET cash=?,positions=?,pending=?,config=?,updated_at=?,last_observation=? WHERE id=?", (cash, dumps(positions), dumps(pending), dumps(config), now(), latest_stamp, account_id))

    @staticmethod
    def _bar_hash(row):
        return digest({key: row.get(key) for key in ("date", "observed_at", "close", "dividend", "split")})
