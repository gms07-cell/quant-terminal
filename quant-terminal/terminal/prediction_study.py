"""Immutable, offline coarse-price studies. This is not an execution adapter."""
from __future__ import annotations

from collections import Counter, defaultdict
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import random
import statistics
import time
import types
import uuid


FROZEN_SPEC_SHA256 = "5eaa5fdcde5ee7c79ef7f9deffaf14a012d9308e1340c6bfa1e5f28e944dcb24"
FROZEN_SOURCE_SHA256 = "357832ff1aa50f5fee50344f8fc0207bab251028d57f40dbd72f729cc375aacf"
MAX_STUDY_SECONDS = 900
SOURCE = Path("research/prediction-2026-11-23/strategy.py")


def sha256(value):
    return hashlib.sha256(value).hexdigest()


def write_json(path, value):
    path.write_text(json.dumps(value, indent=2, ensure_ascii=False, allow_nan=False) + "\n")


def source_module(path):
    # Execute the reviewed frozen bytes, never a stale or unmanifested .pyc cache.
    path = Path(path)
    module = types.ModuleType("frozen_prediction_candidate")
    module.__file__ = str(path)
    exec(compile(path.read_bytes(), str(path), "exec"), module.__dict__)
    return module


def mean(values):
    return statistics.fmean(values) if values else None


def percentile(values, probability):
    ordered = sorted(values)
    position = (len(ordered) - 1) * probability
    lo, hi = math.floor(position), math.ceil(position)
    return ordered[lo] + (ordered[hi] - ordered[lo]) * (position - lo)


def summarize(rows, strategy, split, cost, spec):
    rows = [x for x in rows if x["strategy"] == strategy and x["cost_per_share"] == cost
            and (split == "all" or x["split"] == split)]
    counts = Counter(x["status"] for x in rows)
    by_event = defaultdict(list)
    for row in rows:
        by_event[row["event_id"]].append(row)
    fields = ("return_lower", "return_upper", "benchmark_lower", "benchmark_upper", "excess_lower", "excess_upper")
    result = {"strategy": strategy, "split": split, "cost_per_share": cost, "signals": len(rows),
              "filled": counts["completed"]+counts["censored"], "completed": counts["completed"],
              "censored": counts["censored"], "unfilled": counts["unfilled"],
              "markets": len({x["market_id"] for x in rows}), "events": len(by_event),
              "cash_return": 0.0,
              "benchmark_censored_legs": sum(leg["status"] == "censored" for x in rows for leg in x["benchmark_legs"]),
              "benchmark_unfilled_legs": sum(leg["status"] == "unfilled" for x in rows for leg in x["benchmark_legs"]),
              "completed_case_mean_return": mean([x["return_lower"] for x in rows if x["status"] == "completed"]),
              "completed_case_warning": "Conditional on an available exit; selection-biased diagnostic, not the headline result.",
              "mean_holding_hours": mean([x["strategy_leg"]["holding_seconds"]/3600 for x in rows if x["status"] == "completed"])}
    for field in fields:
        key = "mean_"+field if field.startswith("return") else field
        result[key] = mean([x[field] for x in rows])
    events = [{field: mean([x[field] for x in group]) for field in fields}
              for _, group in sorted(by_event.items())]
    for field in fields:
        result["event_mean_"+field] = mean([event[field] for event in events])
    inference = spec["inference"]
    result["event_cluster_interval"] = None
    if len(events) >= inference["min_independent_events"]:
        rng = random.Random(inference["seed"])
        lower, upper = [], []
        for _ in range(inference["bootstrap_repetitions"]):
            sample = rng.choices(events, k=len(events))
            lower.append(mean([x["excess_lower"] for x in sample]))
            upper.append(mean([x["excess_upper"] for x in sample]))
        alpha = (1-inference["confidence"])/2
        result["event_cluster_interval"] = {"lower": percentile(lower, alpha), "upper": percentile(upper, 1-alpha),
                                             "confidence": inference["confidence"], "repetitions": inference["bootstrap_repetitions"],
                                             "target": "Event-weighted excess-return bounds vs matched basket",
                                             "warning": "Exploratory percentile bootstrap, not multiple-testing-adjusted confirmation."}
    return result


def correctness_checks(candidate, spec):
    """Independent analytic examples run before any real dataset evaluation."""
    timing = spec["timing"]
    base = 1770000000
    rows = [{"timestamp": base+i*10800, "available_at": base+i*10800, "price": .5, "resolution_seconds": 10800}
            for i in range(20)]
    series = {"asset_id": "fixture", "points": rows, "times": [x["available_at"] for x in rows]}
    checks = []
    out = candidate.leg(series, base, base+300000, 1.0, .01, timing)
    checks.append({"name": "strictly_later_entry", "passed": out["entry"]["available_at"] > base})
    checks.append({"name": "strictly_later_exit", "passed": out["exit"]["available_at"] > out["exit_due_at"]})
    checks.append({"name": "cash_and_two_sided_costs", "passed": math.isclose(out["return_lower"], -.02/.52, abs_tol=1e-12)})
    zero = {**series, "points": [dict(x, price=0 if x["available_at"] > out["exit_due_at"] else x["price"]) for x in rows]}
    lost = candidate.leg(zero, base, base+300000, 1.0, .01, timing)
    checks.append({"name": "zero_exit_limited_liability", "passed": lost["status"] == "completed" and lost["cash_after_exit"] == 0 and lost["return_lower"] == -1})
    censored = candidate.leg({**series, "points": rows[:3], "times": series["times"][:3]}, base, base+300000, 1.0, .01, timing)
    checks.append({"name": "missing_exit_retained_in_bounds", "passed": censored["status"] == "censored" and censored["return_lower"] == -1 and censored["return_upper"] > 0})
    empty = candidate.leg(series, base+300000, base+400000, 1.0, .01, timing)
    checks.append({"name": "unfilled_capital_stays_cash", "passed": empty["status"] == "unfilled" and empty["return_lower"] == 0})
    # A later observation cannot change an already available quote or its signal.
    cutoff = base+5*10800
    old = candidate.asof(series, cutoff, timing["max_quote_age_seconds"])
    changed = {**series, "points": [dict(x, price=1-x["price"]+.1 if x["available_at"] > cutoff else x["price"]) for x in rows]}
    checks.append({"name": "future_perturbation_past_quote", "passed": old == candidate.asof(changed, cutoff, timing["max_quote_age_seconds"])})
    return checks


def verify_dataset_path(root, dataset_path):
    from .prediction_data import load_dataset
    root = Path(root).resolve()
    value = Path(dataset_path)
    if not value.is_absolute():
        value = root / value
    directory = value.parent if value.name == "dataset.json" else value
    directory = directory.resolve()
    base = (root / "cache/prediction-research").resolve()
    if directory.parent != base:
        raise ValueError("Dataset must be a frozen acquisition under cache/prediction-research")
    data = load_dataset(root, directory.name, verify=True)
    return directory, data, json.loads((directory / "manifest.json").read_text())


def run_study(root, dataset_path, spec_path):
    """Use through terminal.py. Retain successful and failed attempts separately."""
    root = Path(root).resolve()
    deadline = time.monotonic() + MAX_STUDY_SECONDS

    def budget_check():
        if time.monotonic() >= deadline:
            raise TimeoutError("Prediction study exceeded its 15-minute execution budget")

    created = datetime.now(timezone.utc)
    run_id = "prediction-"+created.strftime("%Y%m%dT%H%M%S")+"-"+uuid.uuid4().hex[:8]
    output = root / "output/prediction-research" / run_id
    output.mkdir(parents=True, exist_ok=False)
    report = {"schema_version": 1, "run_id": run_id, "created_at": created.isoformat(),
              "status": "running", "classification": "Exploratory coarse-price event study; not executable performance",
              "sources": [], "summaries": [], "limitations": [], "checks": []}
    try:
        budget_check()
        spec_path = Path(spec_path)
        if not spec_path.is_absolute():
            spec_path = root / spec_path
        raw_spec = spec_path.read_bytes()
        if sha256(raw_spec) != FROZEN_SPEC_SHA256:
            raise ValueError("Study specification differs from the preregistered frozen design; create a new reviewed study instead")
        spec = json.loads(raw_spec)
        directory, dataset, manifest = verify_dataset_path(root, dataset_path)
        budget_check()
        source_path = root / SOURCE
        raw_source = source_path.read_bytes()
        if sha256(raw_source) != FROZEN_SOURCE_SHA256:
            raise ValueError("Candidate source differs from the reviewed frozen code; refusing execution")
        (output / "study-spec.json").write_bytes(raw_spec)
        (output / "strategy.py").write_bytes(raw_source)
        (output / "runner.py").write_bytes(Path(__file__).read_bytes())
        (output / "dataset.json").write_bytes((directory / "dataset.json").read_bytes())
        write_json(output / "data-manifest.json", manifest)
        candidate = source_module(output / "strategy.py")
        checks = correctness_checks(candidate, spec)
        budget_check()
        if not all(x["passed"] for x in checks):
            raise ValueError("Candidate failed pre-performance accounting/causality gates")
        report.update(dataset_id=dataset["dataset_id"], dataset=dataset.get("summary", {}),
                      dataset_path=str(directory), dataset_sha256=manifest["dataset_sha256"],
                      spec={"id": spec["study_id"], "frozen_at": spec["frozen_at"], "sha256": sha256(raw_spec),
                            "source_sha256": sha256(raw_source), "classification": spec["classification"]},
                      sources=spec["sources"], limitations=spec["limitations"]+dataset.get("limitations", []), checks=checks)
        ids = [str(x["market_id"]) for x in dataset["markets"]]
        if len(ids) != len(set(ids)):
            raise ValueError("Duplicate market identities would overweight the study")
        trades, rejected = [], []
        for market in dataset["markets"]:
            budget_check()
            try:
                trades.extend(candidate.evaluate_market(market, spec))
            except (ValueError, KeyError, TypeError) as exc:
                rejected.append({"market_id": market.get("market_id"), "reason": str(exc)})
        with (output / "trades.jsonl").open("w") as handle:
            for row in trades:
                handle.write(json.dumps(row, allow_nan=False, ensure_ascii=False)+"\n")
        write_json(output / "excluded-markets.json", rejected)
        report["summaries"] = []
        for rule in spec["rules"]:
            for cost in spec["accounting"]["cost_per_share_per_side"]:
                for split in [x["name"] for x in spec["splits"]]+["all"]:
                    budget_check()
                    report["summaries"].append(summarize(trades, rule["id"], split, cost, spec))
        budget_check()
        report.update(status="completed", markets_received=len(ids), markets_rejected=len(rejected),
                      rows=len(trades), markets_with_signals=len({x["market_id"] for x in trades}),
                      eligible_market_count=len(ids)-len(rejected), finished_at=datetime.now(timezone.utc).isoformat(),
                      verdict="No profitability claim: examine all scenarios, censoring bounds, independent event counts and execution limitations.")
        if not trades:
            report["verdict"] = "No eligible signal episodes in the verified sample. No performance estimate is available."
    except Exception as exc:
        report.update(status="failed", error=str(exc), error_type=type(exc).__name__,
                      finished_at=datetime.now(timezone.utc).isoformat())
    write_json(output / "report.json", report)
    artifacts = {str(p.relative_to(output)): sha256(p.read_bytes()) for p in sorted(output.rglob("*"))
                 if p.is_file() and "__pycache__" not in p.parts}
    write_json(output / "manifest.json", {"schema_version": 1, "run_id": run_id, "status": report["status"],
                                         "created_at": report["created_at"], "artifacts": artifacts})
    return {"run_id": run_id, "status": report["status"], "path": str(output),
            "report_path": str(output / "report.json"), "dataset_id": report.get("dataset_id"),
            "summaries": report["summaries"], "checks": report["checks"], "error": report.get("error")}
