"""Prespecified six-model comparison, retaining every one-factor experiment."""
from __future__ import annotations

from copy import deepcopy
from pathlib import Path
import re
import shutil

import pandas as pd

from .adaptive import ModelBank, VARIANTS
from .config import digest, read_json, sha256, validate_config, write_json
from .data import audit, load, matrices
from .evaluation import paired_bootstrap
from .pipeline import log_event, provenance, run
from .screening import screen_pairs


def scenarios(base: dict, adaptive: dict, include_sensitivities: bool = True) -> list:
    changes = [("primary", deepcopy(base), deepcopy(adaptive), list(VARIANTS))]
    if not include_sensitivities:
        return changes
    for key in ("one_way_total_cost_bps", "borrow_annual", "lookback", "entry_z"):
        for value in base["sensitivity"][key]:
            cfg = deepcopy(base)
            if key == "one_way_total_cost_bps":
                original = base["costs"]["commission_bps"] + base["costs"]["slippage_bps"]
                cfg["costs"]["slippage_bps"] = value - cfg["costs"]["commission_bps"]
                label = f"cost-{value:g}bps"
            elif key == "borrow_annual":
                original = base["costs"][key]; cfg["costs"][key] = value
                label = f"borrow-{100 * value:g}pct"
            else:
                original = base["signal"][key]; cfg["signal"][key] = value
                label = f"{key}-{value:g}"
            if value != original:
                changes.append((label.replace(".", "p"), cfg, deepcopy(adaptive), list(VARIANTS)))
    for multiplier in adaptive["sensitivity"]["q_multipliers"]:
        a = deepcopy(adaptive); a["kalman"]["q_multiplier"] = multiplier
        changes.append((f"q-times-{multiplier:g}".replace(".", "p"), deepcopy(base), a, ["B", "D", "KV"]))
    for suspend, resume in adaptive["sensitivity"]["hmm_probability_bands"]:
        a = deepcopy(adaptive)
        a["hmm"].update(suspend_probability=suspend, resume_probability=resume)
        changes.append((f"hmm-{suspend:g}-{resume:g}".replace(".", "p"), deepcopy(base), a, ["C", "D"]))
    for suspend, resume in adaptive["sensitivity"]["volatility_quantile_bands"]:
        a = deepcopy(adaptive)
        a["volatility"].update(suspend_quantile=suspend, resume_quantile=resume)
        changes.append((f"vol-{suspend:g}-{resume:g}".replace(".", "p"), deepcopy(base), a, ["V", "KV"]))
    return changes


def compare(root: Path, base: dict, universe: dict, adaptive: dict, prefix: str,
            include_sensitivities: bool = True) -> Path:
    validate_config(base, universe)
    if not re.fullmatch(r"[A-Za-z0-9_-]+", prefix):
        raise ValueError("Comparison id must be a simple filename")
    if adaptive["variants"] != list(VARIANTS):
        raise ValueError("The declared comparison requires all six variants")
    dest = root / "experiments/comparisons" / prefix
    if dest.exists():
        raise FileExistsError(f"Preserving existing comparison: {dest}")
    plan = scenarios(base, adaptive, include_sensitivities)
    for label, _, _, variants in plan:
        for variant in variants:
            if (root / "experiments/runs" / f"{prefix}_{label}_{variant}").exists():
                raise FileExistsError("A planned run id already exists; choose another comparison id")
    dest.mkdir(parents=True)
    write_json(dest / "baseline_config.json", base)
    write_json(dest / "adaptive_config.json", adaptive)
    write_json(dest / "experiment_plan.json", [
        {"scenario": label, "baseline": c, "adaptive": a, "variants": vs} for label, c, a, vs in plan])
    registration = root / "experiments/adaptive-protocol-registration.json"
    if registration.exists():
        shutil.copyfile(registration, dest / registration.name)
    log_event(root, {"comparison": prefix, "status": "started", "adaptive_config_sha256": digest(adaptive),
                     "planned_runs": sum(len(vs) for _, _, _, vs in plan)})
    try:
        audit(root, base, universe)
        frames = load(root, base, universe)
        prices, dividends, logs = matrices(frames)
        screens = {y: screen_pairs(logs, frames, universe, base, y)
                   for y in [base["validation_year"]] + base["test_years"]}
        prepared = frames, prices, dividends, logs, screens
        manifest = provenance(root, base, universe)
        manifest["adaptive_config_sha256"] = digest(adaptive)
        write_json(dest / "manifest.json", manifest)
        bank = ModelBank(dest / "models")
        rows, validation_rows = [], []
        for label, cfg, settings, variants in plan:
            for variant in variants:
                current = deepcopy(cfg)
                current.update(name=f"{variant}_{settings['protocol']}", variant=variant, adaptive=settings)
                path = run(root, current, universe, f"{prefix}_{label}_{variant}", f"{label}:{variant}",
                           prepared, label == "primary", label == "primary", bank.targets)
                row = {"scenario": label, "variant": variant, "description": VARIANTS[variant], "run_id": path.name,
                       **read_json(path / "walk_forward/summary.json")}
                decisions = pd.read_csv(path / "walk_forward/decisions.csv")
                row["beta_only_target_motion"] = float(decisions.get("beta_only_target_motion", pd.Series(dtype=float)).sum())
                row["fraction_selected_sessions_gate_open"] = (float(decisions.gate_open.mean())
                    if "gate_open" in decisions and len(decisions) else (1.0 if len(decisions) else None))
                rows.append(row)
                pd.DataFrame(rows).to_csv(dest / "all_experiments.csv", index=False, float_format="%.12g")
                if label == "primary":
                    validation_rows.append({"variant": variant, **read_json(path / "validation/summary.json")})
        primary = pd.DataFrame(rows).query("scenario == 'primary'")
        primary.to_csv(dest / "primary.csv", index=False, float_format="%.12g")
        pd.DataFrame(validation_rows).to_csv(dest / "validation.csv", index=False, float_format="%.12g")
        returns = {}
        common_index = None
        for row in primary.itertuples():
            daily = pd.read_csv(root / "experiments/runs" / row.run_id / "walk_forward/daily.csv", index_col=0, parse_dates=True)
            if common_index is not None and not common_index.equals(daily.index):
                raise AssertionError("Paired comparison calendars differ")
            common_index = daily.index
            returns[row.variant] = daily.net_return - base["costs"]["cash_credit_annual"] * daily.elapsed_days / 365
        returns = pd.DataFrame(returns)
        returns.to_csv(dest / "paired_daily_returns.csv", float_format="%.12g")
        u = base["uncertainty"]
        write_json(dest / "paired_uncertainty.json", {"excess_returns_over_configured_cash_rate": True,
            "intervals": [paired_bootstrap(returns, adaptive["primary_comparisons"], b, u["replications"], u["seed"])
                          for b in sorted({5, u["block_sessions"], 60})]})
        # Hash every numerical/model artifact; source snapshots live in each immutable run.
        outputs = {str(p.relative_to(dest)): sha256(p) for p in sorted(dest.rglob("*"))
                   if p.is_file() and p.name not in ("manifest.json", "status.json", "output_hashes.json")}
        write_json(dest / "output_hashes.json", outputs)
        write_json(dest / "status.json", {"status": "complete", "runs": len(rows), "holdout_evaluated": False})
        log_event(root, {"comparison": prefix, "status": "complete", "runs": len(rows)})
        return dest
    except Exception as exc:
        write_json(dest / "status.json", {"status": "failed", "error": str(exc)})
        log_event(root, {"comparison": prefix, "status": "failed", "error": str(exc)})
        raise
