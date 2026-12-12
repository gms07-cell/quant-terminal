"""Configuration, provenance, and a deliberately closed final holdout."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pandas as pd

HOLDOUT_START = pd.Timestamp("2024-01-01")


def read_json(path: str | Path) -> dict:
    return json.loads(Path(path).read_text())


def write_json(path: str | Path, value: object) -> None:
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    Path(path).write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")


def sha256(path: str | Path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def digest(value: object) -> str:
    return hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def guard_development_end(end_exclusive: str) -> None:
    if pd.Timestamp(end_exclusive) > HOLDOUT_START:
        raise ValueError("Final holdout is sealed: this version cannot fetch or evaluate dates >= 2024-01-01.")


def validate_config(cfg: dict, universe: dict) -> None:
    guard_development_end(cfg["development_end_exclusive"])
    if pd.Timestamp(cfg["holdout_start"]) != HOLDOUT_START:
        raise ValueError("Changing a config cannot unlock the final holdout.")
    if max(cfg["test_years"] + [cfg["validation_year"]]) >= HOLDOUT_START.year:
        raise ValueError("Requested evaluation overlaps the sealed holdout.")
    s, r, c = cfg["signal"], cfg["risk"], cfg["costs"]
    if not 0 <= s["exit_z"] < s["entry_z"] < s["stop_z"]:
        raise ValueError("Require 0 <= exit < entry < stop.")
    if s["lookback"] < 2 or s["max_holding_sessions"] < 1 or s["cooldown_sessions"] < 0:
        raise ValueError("Invalid signal horizons.")
    if any(v < 0 for v in c.values()) or not 0 < r["portfolio_gross_cap"] <= 1:
        raise ValueError("Invalid costs or gross cap.")
    if not 0 < r["asset_abs_cap"] <= r["pair_gross_cap"] <= r["portfolio_gross_cap"]:
        raise ValueError("Invalid concentration caps.")
    symbols = [p[k] for p in universe["pairs"] for k in ("y", "x")]
    if len(symbols) != len(set(symbols)):
        raise ValueError("Version 1 requires disjoint candidate pairs for transparent attribution.")
    if set(symbols) != set(universe["etfs"]):
        raise ValueError("Universe and pairs disagree.")
