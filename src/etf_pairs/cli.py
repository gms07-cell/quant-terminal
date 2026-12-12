"""Small explicit commands. Network access only in fetch."""
from __future__ import annotations

import argparse
from pathlib import Path

from .config import read_json, validate_config


def main() -> None:
    parser = argparse.ArgumentParser(description="Regime-Aware ETF Pairs Trading research")
    parser.add_argument("command", choices=["fetch", "audit", "run", "suite", "report", "compare", "comparison-report"])
    parser.add_argument("--root", type=Path, default=Path.cwd())
    parser.add_argument("--config", default="configs/baseline.json")
    parser.add_argument("--run-id", default="baseline-v1")
    parser.add_argument("--adaptive-config", default="configs/adaptive.json")
    parser.add_argument("--primary-only", action="store_true", help="Compare six primary variants without sensitivity runs")
    args = parser.parse_args()
    root = args.root.resolve()
    cfg = read_json(root / args.config)
    universe = read_json(root / "configs/universe.json")
    validate_config(cfg, universe)
    if args.command in ("fetch", "audit"):
        from . import data
        report = getattr(data, args.command)(root, cfg, universe)
        print(f"Data audit: {report['status']}; {len(report['funds'])} ETFs; holdout sealed.")
    elif args.command in ("run", "suite"):
        from . import pipeline
        print(getattr(pipeline, args.command)(root, cfg, universe, args.run_id))
    elif args.command == "compare":
        from .comparison import compare
        print(compare(root, cfg, universe, read_json(root / args.adaptive_config), args.run_id,
                      include_sensitivities=not args.primary_only))
    elif args.command == "comparison-report":
        from .comparison_report import generate
        print(generate(root, root / "experiments/comparisons" / args.run_id))
    else:
        from .report import generate
        print(generate(root, root / "experiments/runs" / args.run_id))


if __name__ == "__main__":
    main()
