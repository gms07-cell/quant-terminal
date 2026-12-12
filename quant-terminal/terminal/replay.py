"""Read-only feature reconstruction from checksum-verified frozen run inputs."""
import hashlib
import json
import math

import pandas as pd

from .store import digest


def verify_run_artifacts(record, folder, root):
    """Check frozen evidence before the API parses or presents a completed run.

    Historical execution compatibility is intentionally irrelevant: an older
    runtime can retain valid evidence even though it may not run again.
    """
    if record.get("status") != "completed":
        return {"status": "unavailable", "message": "A completed, checksum-verified run is required for replay", "files": []}
    checked = []
    try:
        version = record["version"]
        if digest(version["payload"]["spec"]) != version["spec_hash"]:
            raise ValueError("Registered specification checksum failed")
        frozen = (root / version["path"] / "strategy.py").resolve()
        if not frozen.is_relative_to((root / "strategies").resolve()) or hashlib.sha256(frozen.read_bytes()).hexdigest() != version["code_hash"]:
            raise ValueError("Registered frozen strategy checksum failed")
        manifest = json.loads((folder / "manifest.json").read_text())["files"]
        if not isinstance(manifest, dict):
            raise ValueError("Invalid artifact manifest")
        source = "candidate/qlib_predictions.py" if version["payload"]["spec"]["strategy_id"] == "qlib_lgbm" else "candidate/strategy.py"
        required = {"timeline.json", "trades.json", "primary/input.csv", "config.json", "candidate/data.csv", source, "result.json"}
        if not required.issubset(manifest):
            raise ValueError("Required run artifacts missing from manifest: " + ", ".join(sorted(required - manifest.keys())))
        # The API also presents benchmarks and sensitivities. Their supporting
        # ledgers and configs must pass the same gate as the primary replay.
        for name, expected in manifest.items():
            if not isinstance(name, str) or not isinstance(expected, str) or len(expected) != 64:
                raise ValueError("Invalid artifact manifest entry")
            path = (folder / name).resolve()
            if not path.is_relative_to(folder.resolve()) or expected != hashlib.sha256(path.read_bytes()).hexdigest():
                raise ValueError("Run artifact checksum failed: " + name)
            checked.append(name)
        if manifest[source] != version["code_hash"]:
            raise ValueError("Executed candidate differs from the frozen version")
        return {"status": "verified", "message": "Frozen source, specification and replay artifacts match their saved checksums", "files": checked}
    except (OSError, ValueError, KeyError, TypeError) as exc:
        return {"status": "failed", "message": str(exc), "files": checked}


def feature_frame(frame, spec):
    tr = frame.total_return
    if spec["strategy_id"] == "qlib_lgbm":
        return pd.DataFrame({"momentum_5": tr.pct_change(5), "momentum_20": tr.pct_change(20),
                             "momentum_60": tr.pct_change(60), "volatility_20": tr.pct_change().rolling(20).std(),
                             "volume_ratio": frame.volume / frame.volume.rolling(20).mean() - 1})
    if spec["strategy_id"] == "sma_trend":
        mean = tr.rolling(int(spec.get("parameters", {}).get("lookback", 60))).mean()
        return pd.DataFrame({"total_return_index": tr, "trailing_mean": mean, "distance_to_mean": tr / mean - 1})
    return frame[["price", "total_return"]].rename(columns={"total_return": "total_return_index"})


def add_features(record, folder, root):
    spec = record["version"]["payload"]["spec"]
    known = {"qlib_lgbm": "integrations/qlib_predictions.py", "sma_trend": "strategies/sma_trend/v1/strategy.py",
             "buy_hold": "strategies/buy_hold/v1/strategy.py"}
    sid = spec["strategy_id"]
    try:
        if sid not in known:
            raise ValueError("No reviewed feature decoder for this custom implementation")
        digest = lambda path: hashlib.sha256(path.read_bytes()).hexdigest()
        if digest(root / known[sid]) != record["version"]["code_hash"]:
            raise ValueError("The frozen implementation needs its own reviewed feature decoder")
        manifest = json.loads((folder / "manifest.json").read_text())["files"]
        source = "candidate/qlib_predictions.py" if sid == "qlib_lgbm" else "candidate/strategy.py"
        for name in ("candidate/data.csv", source, "primary/input.csv"):
            if manifest.get(name) != digest(folder / name):
                raise ValueError("Frozen feature artifact checksum failed: " + name)
        if digest(folder / source) != record["version"]["code_hash"]:
            raise ValueError("Frozen candidate does not match the registered implementation")
        frame = pd.read_csv(folder / "candidate/data.csv", index_col=0, parse_dates=True)
        values = feature_frame(frame, spec)
        for row in record["timeline"]:
            signal = next(iter(row.get("executed_signals", [])), None)
            if not signal:
                row["feature_source"] = {"status": "unavailable", "note": "No eligible recorded input at this observation"}
                continue
            day = pd.Timestamp(row["execution_signal_date"])
            if day not in values.index:
                continue
            row["features"] = {key: float(value) if math.isfinite(value) else None for key, value in values.loc[day].items()}
            row["feature_source"] = {"status": "verified_reconstruction", "artifact": "candidate/data.csv",
                                     "sha256": manifest["candidate/data.csv"], "input_asof": signal["input_asof"],
                                     "available_at": signal["available_at"],
                                     "note": "Raw features recomputed from checksum-verified frozen inputs using the reviewed causal formula" + ("; before train-only Qlib normalisation" if sid == "qlib_lgbm" else "")}
    except (OSError, ValueError, KeyError) as exc:
        record["feature_error"] = str(exc)
        for row in record["timeline"]:
            row["feature_source"] = {"status": "unavailable", "note": str(exc)}
    return record
