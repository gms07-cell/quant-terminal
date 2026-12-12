"""Freeze user-selected experiment settings without rewriting prior evidence."""
from copy import deepcopy
from datetime import date
import fcntl
import hashlib
import math

from .engines import validate_spec
from .store import MAX_ROLE_ATTEMPTS, check_spec, digest, dumps, now, uid


class ExperimentBusy(ValueError):
    pass


class ExperimentConfigurator:
    def __init__(self, store):
        self.store = store

    def _source(self, version_id):
        version = self.store.verify_version(version_id)
        sid = version["payload"]["spec"].get("strategy_id")
        known = {"buy_hold": "strategies/buy_hold/v1/strategy.py",
                 "sma_trend": "strategies/sma_trend/v1/strategy.py",
                 "qlib_lgbm": "integrations/qlib_predictions.py"}
        if sid not in known:
            raise ValueError("Custom implementations need a separately reviewed research specification")
        path = self.store.root / known[sid]
        if not path.is_file() or hashlib.sha256(path.read_bytes()).hexdigest() != version["code_hash"]:
            raise ValueError("Only the exact reviewed built-in source can use this configurator")
        completed = [r for r in self.store.runs() if r["version_id"] == version_id and r["status"] == "completed"]
        passing = lambda r: bool(r.get("result", {}).get("software_checks")) and all(
            c.get("passed") is True for c in r["result"]["software_checks"])
        if not any(passing(r) for r in completed):
            raise ValueError("Configure a version with a completed backtest and passing correctness checks")
        return version

    def options(self, version_id):
        v = self._source(version_id)
        s = v["payload"]["spec"]
        return {"version_id": version_id, "strategy_id": s["strategy_id"],
                "defaults": {"name": v["payload"]["name"] + " · configured",
                             "initial_capital": s.get("initial_capital", 100000), "cost_bps": s.get("cost_bps", 2),
                             "start": s["evaluation"]["start"], "end": s["evaluation"]["end"],
                             "parameters": s.get("parameters", {})},
                "bounds": {"start": "2014-01-01", "end": "2023-12-31", "initial_capital": [100, 1e9],
                           "cost_bps": [0, 1000], "lookback": [2, 252]},
                "classification": "Exploratory configuration on reused development data; not untouched evaluation"}

    def specification(self, payload):
        allowed = {"version_id", "name", "initial_capital", "cost_bps", "start", "end", "parameters"}
        if set(payload) - allowed:
            raise ValueError("Unsupported configuration fields: " + ", ".join(sorted(set(payload) - allowed)))
        parent = self._source(payload["version_id"])
        spec = deepcopy(parent["payload"]["spec"])
        name = str(payload.get("name", parent["payload"]["name"] + " · configured")).strip()
        if not name or len(name) > 200:
            raise ValueError("Experiment name must contain 1–200 characters")
        for field, lo, hi in (("initial_capital", 100, 1e9), ("cost_bps", 0, 1000)):
            value = payload.get(field, spec.get(field, 100000 if field == "initial_capital" else 2))
            if isinstance(value, bool):
                raise ValueError("Invalid " + field)
            number = float(value)
            if not math.isfinite(number) or not lo <= number <= hi:
                raise ValueError(f"{field} must lie between {lo} and {hi}")
            spec[field] = number
        for field in ("start", "end"):
            value = payload.get(field, spec["evaluation"][field])
            try:
                parsed = date.fromisoformat(value)
            except (TypeError, ValueError):
                raise ValueError("Use an ISO date for " + field)
            spec["evaluation"][field] = parsed.isoformat()
        params = payload.get("parameters", spec.get("parameters", {}))
        if not isinstance(params, dict):
            raise ValueError("Parameters must be an object")
        permitted = {"lookback"} if spec["strategy_id"] == "sma_trend" else set()
        if set(params) - permitted:
            raise ValueError("Changing model/rule parameters requires a new reviewed implementation")
        spec["parameters"] = deepcopy(spec.get("parameters", {}))
        if "lookback" in params:
            value = params["lookback"]
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or int(value) != value or not 2 <= value <= 252:
                raise ValueError("SMA lookback must be an integer from 2 to 252")
            spec["parameters"]["lookback"] = int(value)
            spec["signal"] = f"Target 100 percent if causal total-return index exceeds its trailing {int(value)}-session mean; otherwise cash"
        spec["name"] = name
        spec["costs"] = f"{spec['cost_bps']:g} bps per traded dollar inclusive of modeled fee and slippage; 0 cash yield"
        spec["evaluation"]["classification"] = "User-configured exploratory experiment on reused development data; not untouched evaluation"
        spec["configuration_parent"] = parent["id"]
        check_spec(spec)
        validate_spec(spec)
        return parent, spec, name

    def prepare(self, payload):
        parent, spec, name = self.specification(payload)
        # Serialize repeated UI submissions; separate builder/engine fences remain
        # authoritative across manual, scheduled and CLI execution paths.
        lock_path = self.store.root / "state/experiment-configuration.lock"
        with lock_path.open("a+") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            self.store.recover()
            active = self.store.rows("SELECT id FROM jobs WHERE state IN ('building','validating','backtesting') AND owner IS NOT NULL AND lease_until>=?", (now(),))
            if active:
                raise ExperimentBusy("Another builder owns an experiment. Retry after it finishes; the current form has not changed existing work.")
            description = "User configuration of " + parent["id"] + ": " + dumps({k: spec[k] for k in ("initial_capital", "cost_bps", "parameters", "evaluation")})
            job = self.store.submit({"title": name, "description": description, "priority": 60,
                                     "origin": "user_configuration", "parent_version_id": parent["id"]})
            job = self.store.get_job(job["id"])
            existing = [v for v in self.store.versions() if v["job_id"] == job["id"]]
            if existing:
                runs = [r for r in self.store.runs() if r["version_id"] == existing[0]["id"]]
                retained = next((r for r in runs if r["status"] in {"queued", "running", "completed"}), None)
                if retained:
                    return {"job": job, "version": existing[0], "run": retained, "duplicate": True}
            if job["state"] == "failed":
                attempts = sum(a["role"] == "builder" for a in job["attempt_history"])
                if attempts >= MAX_ROLE_ATTEMPTS:
                    raise ValueError("The initial build and two repair attempts are exhausted. Inspect retained failures before creating a separately reviewed proposal.")
                job = self.store.update_job(job["id"], "ready_to_build", {"retry_reason": "User explicitly resubmitted the same frozen configuration"})
            owner = uid("configuration")
            try:
                if job["state"] == "submitted":
                    claim = self.store.claim("researcher", owner, job["id"])
                    if not claim["job"]:
                        raise ExperimentBusy("This configuration is already being processed")
                    self.store.update_job(job["id"], "ready_to_build", {
                        "spec": spec, "sources": spec.get("sources", []),
                        "digest": "A user-selected configuration of reviewed code. All prior results remain unchanged.",
                        "adaptation": "New capital/cost/date/parameter settings, linked to " + parent["id"],
                        "assumptions": ["Same reviewed implementation and adapter", "Reused development data"],
                        "questions": [], "blockers": []}, owner)
                claim = self.store.claim("builder", owner, job["id"])
                if not claim["job"]:
                    raise ExperimentBusy("Configuration saved ready to build; another worker currently owns the build slot")
                review = {"kind": "reviewed_source_configuration", "parent_version": parent["id"],
                          "source_sha256": parent["code_hash"], "specification_sha256": digest(spec),
                          "checks": ["Exact reviewed source hash", "Strict bounds and unchanged instrument/timing/risk/model", "Engine accounting and causality gates remain mandatory"],
                          "classification": "Exploratory; software checks do not establish profitability"}
                registered = self.store.add_version(job["id"], owner, self.store.root / parent["path"] / "strategy.py", review)
                version = self.store.version(registered["id"])
                self.store.update_job(job["id"], "validating", {"review": review}, owner)
                run = self.store.launch_run(version["id"], owner)
                return {"job": self.store.get_job(job["id"]), "version": version, "run": run}
            except Exception as exc:
                current = self.store.get_job(job["id"])
                if current.get("owner") == owner:
                    self.store.update_job(job["id"], "failed", {"error": str(exc)}, owner)
                raise
