"""Bounded public reward capture and immutable, offline quote/hedge studies.

No authentication, orders, wallet or execution path exists in this module.
Every analysis uses the specification frozen before its observation window.
"""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import gzip
import hashlib
import io
import json
from pathlib import Path
import re
import shutil
import uuid

POOL = "output/prediction-rewards"
POOL_CAP = 128_000_000
CAPTURE_RESERVE = 36_000_000
RUN_RESERVE = 16_000_000
CONTROL_CAP = 3_000_000
MANIFEST_CAP = 500_000
MAX_REPORT_RAW = 64_000_000
SOURCES = ("reward_sources.py", "reward_simulator.py", "reward_study.py", "acquisition_sources.py")
CAPTURE_SPEC = {"duration_seconds": 360, "book_interval_seconds": 2,
                "settings_interval_seconds": 30, "max_bytes": 32_000_000}


def encoded(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False) + "\n").encode()


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def safe_path(path):
    path = Path(path)
    if any(p.is_symlink() for p in (path, *path.parents)):
        raise ValueError("Symlink evidence paths are unsupported")
    return path


def read_bytes(path, limit=RUN_RESERVE):
    with safe_path(path).open("rb") as handle:
        raw = handle.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("Evidence exceeds its byte limit")
    return raw


def read_json(path, limit=RUN_RESERVE):
    raw = read_bytes(path, limit)
    return json.loads(raw), raw


def write_bytes(path, raw, limit=RUN_RESERVE):
    if len(raw) > limit:
        raise ValueError("Artifact exceeds its byte limit")
    path = safe_path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("xb") as handle:
        handle.write(raw)
    return sha(raw)


def write_json(path, value, limit=RUN_RESERVE):
    return write_bytes(path, encoded(value), limit)


def report_bytes(report):
    raw = encoded(report)
    if len(raw) > MAX_REPORT_RAW:
        raise ValueError("Uncompressed scenario report exceeds limit")
    compressed = gzip.compress(raw, compresslevel=6, mtime=0)
    index = {key: report[key] for key in ("run_id", "capture_id", "status", "real_orders", "actual_fills", "paid_services")}
    index.update(schema="prediction-lab/reward-report-index-v1", full_report="report.json.gz",
                 uncompressed_bytes=len(raw), uncompressed_sha256=sha(raw),
                 summary=report["result"].get("summary"), error=report["result"].get("error"))
    return compressed, encoded(index)


def load_report(folder):
    index, _ = read_json(folder / "report.json")
    if index.get("schema") != "prediction-lab/reward-report-index-v1" or index.get("full_report") != "report.json.gz":
        raise ValueError("Unexpected compressed reward report index")
    size = index.get("uncompressed_bytes")
    if type(size) is not int or not 0 < size <= MAX_REPORT_RAW:
        raise ValueError("Uncompressed scenario report exceeds limit")
    compressed = read_bytes(folder / "report.json.gz")
    with gzip.GzipFile(fileobj=io.BytesIO(compressed), mode="rb") as handle:
        raw = handle.read(MAX_REPORT_RAW + 1)
    if len(raw) != size or sha(raw) != index.get("uncompressed_sha256"):
        raise ValueError("Uncompressed report size/hash mismatch")
    report = json.loads(raw)
    if any(report.get(k) != index.get(k) for k in ("run_id", "capture_id", "status")):
        raise ValueError("Report/index identity mismatch")
    return report


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", value):
        raise ValueError("Invalid reward capture/run identifier")
    return value


def relative_name(value):
    path = Path(value)
    if not isinstance(value, str) or not path.parts or path.is_absolute() or '..' in path.parts or str(path) != value:
        raise ValueError("Invalid evidence path")
    return path


def file_roster(base):
    safe_path(base)
    files = {}
    for path in base.rglob("*"):
        if path.is_symlink():
            raise ValueError("Reward pool contains a symlink")
        if path.is_file():
            files[str(path.relative_to(base))] = path.stat().st_size
        if len(files) > 20_000:
            raise ValueError("Reward pool file limit exceeded")
    return files


@contextmanager
def writing(root, reserve):
    base = safe_path(Path(root) / POOL)
    base.mkdir(parents=True, exist_ok=True)
    with (base / ".writer.lock").open("a+b") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError("Another reward writer holds the pool") from exc
        if not 0 < reserve <= POOL_CAP or sum(file_roster(base).values()) + reserve > POOL_CAP:
            raise ValueError("Reward pool cannot reserve operation; no evidence is deleted")
        if shutil.disk_usage(base).free - reserve < 5_000_000_000:
            raise ValueError("Reward operation would cross the 5GB free-space floor")
        yield base
        if sum(file_roster(base).values()) > POOL_CAP:
            raise ValueError("Reward pool exceeded capacity; artifacts retained")


def validate_spec(spec):
    if spec.get("schema") != "prediction-lab/reward-hedge-spec-v1":
        raise ValueError("Unrecognized reward specification")
    if spec.get("capture") != CAPTURE_SPEC:
        raise ValueError("This pilot requires the frozen bounded capture settings")
    if not isinstance(spec.get("simulation"), dict) or not spec["simulation"]:
        raise ValueError("A simulation specification must be frozen before capture")
    if len(encoded(spec)) > 500_000:
        raise ValueError("Reward specification exceeds limit")
    for ref in [spec.get("selection", {}), *spec.get("evidence", [])]:
        relative_name(ref.get("path", ""))
        if not re.fullmatch(r"[0-9a-f]{64}", ref.get("sha256", "")):
            raise ValueError("Evidence reference requires a SHA-256")
    return spec


def freeze_sources(folder):
    for name in SOURCES:
        write_bytes(folder / "source" / name, read_bytes(Path(__file__).parent / name, 500_000), 500_000)


def source_unchanged(folder, names=SOURCES):
    for name in names:
        if read_bytes(folder / "source" / name, 500_000) != read_bytes(Path(__file__).parent / name, 500_000):
            raise ValueError("Implementation changed; create a separately identified run")


def seal(folder, kind, identity, status):
    files = file_roster(folder)
    cap = CAPTURE_RESERVE if kind == "capture" else RUN_RESERVE
    if sum(files.values()) + MANIFEST_CAP > cap:
        raise ValueError("Reward artifact reservation exhausted; evidence retained")
    artifacts = {name: {"sha256": sha(read_bytes(folder / name, cap)), "bytes": size}
                 for name, size in sorted(files.items())}
    manifest = {"schema": "prediction-lab/reward-" + kind + "-manifest-v1",
                "id": identity, "status": status, "artifacts": artifacts,
                "real_orders": 0, "paid_services": False}
    write_json(folder / "manifest.json", manifest, MANIFEST_CAP)
    return manifest


def verify(folder, kind, identity):
    manifest, raw = read_json(folder / "manifest.json", MANIFEST_CAP)
    if manifest.get("schema") != "prediction-lab/reward-" + kind + "-manifest-v1" or manifest.get("id") != identity:
        raise ValueError("Reward manifest identity mismatch")
    artifacts = manifest.get("artifacts", {})
    required = {"spec.json", "report.json", *("source/" + name for name in SOURCES)}
    required.add("selection.json" if kind == "capture" else "capture-manifest.json")
    if kind == "run":
        required.add("report.json.gz")
    if not required.issubset(artifacts):
        raise ValueError("Reward artifact roster is incomplete")
    current = file_roster(folder)
    if set(current) != set(artifacts) | {"manifest.json"}:
        raise ValueError("Reward artifact roster changed")
    cap = CAPTURE_RESERVE if kind == "capture" else RUN_RESERVE
    if sum(current.values()) > cap:
        raise ValueError("Reward artifact reservation exceeded")
    for name, expected in artifacts.items():
        relative_name(name)
        body = read_bytes(folder / name, cap)
        if sha(body) != expected.get("sha256") or len(body) != expected.get("bytes"):
            raise ValueError("Reward artifact hash mismatch: " + name)
    return manifest, raw


def collect(root, capture_id, spec):
    from . import reward_sources
    validate_spec(spec)
    spec = json.loads(encoded(spec))
    identifier(capture_id)
    reference = spec["selection"]
    selection, selection_raw = read_json(Path(root) / relative_name(reference["path"]), 500_000)
    if sha(selection_raw) != reference["sha256"]:
        raise ValueError("Frozen selection checksum mismatch")
    if not 1 <= len(selection.get("markets", [])) <= 3:
        raise ValueError("Pilot requires one to three frozen markets")
    evidence = {}
    for ref in spec.get("evidence", []):
        raw = read_bytes(Path(root) / relative_name(ref["path"]), CONTROL_CAP)
        if sha(raw) != ref["sha256"]:
            raise ValueError("Source evidence checksum mismatch")
        evidence[ref["sha256"]] = raw
    if sum(map(len, evidence.values())) + len(encoded(spec)) + len(selection_raw) > CONTROL_CAP - 500_000:
        raise ValueError("Frozen control/evidence reservation exhausted")
    with writing(root, CAPTURE_RESERVE) as base:
        folder = base / "captures" / capture_id
        if folder.exists():
            raise ValueError("Capture already exists; old evidence is immutable")
        folder.mkdir(parents=True)
        write_json(folder / "spec.json", spec)
        write_bytes(folder / "selection.json", selection_raw)
        freeze_sources(folder)
        for digest, raw in evidence.items():
            write_bytes(folder / "evidence" / (digest + ".bin"), raw, CONTROL_CAP)
        try:
            result = reward_sources.capture(folder / "tape", selection, spec["capture"])
            source_unchanged(folder, ("reward_sources.py", "reward_study.py", "acquisition_sources.py"))
            status = "completed" if result.get("status") in {"completed", "complete"} else result.get("status", "failed")
        except Exception as exc:
            status, result = "failed", {"error": str(exc)}
        report = {"schema": "prediction-lab/reward-capture-v1", "capture_id": capture_id,
                  "status": status, "result": result, "real_orders": 0, "paid_services": False}
        write_json(folder / "report.json", report, 500_000)
        seal(folder, "capture", capture_id, status)
        return {**report, "output": str(folder)}


def scan(root, capture_id):
    from . import reward_sources
    folder = Path(root) / POOL / "captures" / identifier(capture_id)
    verify(folder, "capture", capture_id)
    selection, _ = read_json(folder / "selection.json", 500_000)
    return {"capture_id": capture_id, "matches": reward_sources.scan_hedges(selection),
            "real_orders": 0, "classification": "rule_based_candidate_audit_not_arbitrage_proof"}


def analyze(root, capture_id):
    from . import reward_sources, reward_simulator
    folder = Path(root) / POOL / "captures" / identifier(capture_id)
    manifest, manifest_raw = verify(folder, "capture", capture_id)
    spec, _ = read_json(folder / "spec.json", 500_000)
    validate_spec(spec)
    with writing(root, RUN_RESERVE) as base:
        run_id = "reward-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
        run = base / "runs" / run_id
        run.mkdir(parents=True)
        write_json(run / "spec.json", spec)
        write_bytes(run / "capture-manifest.json", manifest_raw)
        freeze_sources(run)
        try:
            capture = reward_sources.load_capture(folder / "tape")
            result = reward_simulator.simulate_capture(capture, spec["simulation"])
            source_unchanged(run)
            _, final_raw = verify(folder, "capture", capture_id)
            if final_raw != manifest_raw:
                raise ValueError("Capture manifest changed during analysis")
            status = "completed"
        except Exception as exc:
            status, result = "failed", {"error": str(exc), "profitability_established": False}
        report = {"schema": "prediction-lab/reward-hedge-run-v1", "run_id": run_id,
                  "capture_id": capture_id, "capture_status": manifest["status"],
                  "status": status, "result": result, "real_orders": 0, "actual_fills": 0,
                  "paid_services": False, "classification": "conditional_quote_and_hedge_scenarios"}
        try:
            compressed, index = report_bytes(report)
            if sum(file_roster(run).values()) + len(compressed) + len(index) + MANIFEST_CAP > RUN_RESERVE:
                raise ValueError("Derived run reservation exhausted")
        except ValueError as exc:
            report.update(status="failed", result={"error": "Derived run reservation exhausted", "profitability_established": False})
            report["result"]["error"] = str(exc)
            compressed, index = report_bytes(report)
        write_bytes(run / "report.json.gz", compressed)
        write_bytes(run / "report.json", index)
        seal(run, "run", run_id, report["status"])
        return {"run_id": run_id, "capture_id": capture_id, "status": report["status"],
                "output": str(run), "summary": report["result"].get("summary"),
                "error": report["result"].get("error"), "real_orders": 0}


def inspect(root, identity):
    identifier(identity)
    base = Path(root) / POOL
    kind = "capture" if (base / "captures" / identity).exists() else "run"
    folder = base / ("captures" if kind == "capture" else "runs") / identity
    verify(folder, kind, identity)
    report = load_report(folder) if kind == "run" else read_json(folder / "report.json")[0]
    if report.get("capture_id" if kind == "capture" else "run_id") != identity:
        raise ValueError("Reward report identity mismatch")
    return {**report, "artifact_integrity": "verified"}


def reproduce(root, run_id):
    """Use current trusted implementation; frozen source is evidence, not executed."""
    from . import reward_sources, reward_simulator
    report = inspect(root, run_id)
    if report.get("status") != "completed" or report.get("run_id") != run_id:
        raise ValueError("Only completed reward analyses can be reproduced")
    run = Path(root) / POOL / "runs" / run_id
    source_unchanged(run)
    spec, _ = read_json(run / "spec.json", 500_000)
    folder = Path(root) / POOL / "captures" / identifier(report["capture_id"])
    _, current = verify(folder, "capture", report["capture_id"])
    if current != read_bytes(run / "capture-manifest.json", MANIFEST_CAP):
        raise ValueError("Pinned capture manifest changed")
    capture = reward_sources.load_capture(folder / "tape")
    result = reward_simulator.simulate_capture(capture, spec["simulation"])
    _, final_raw = verify(folder, "capture", report["capture_id"])
    if final_raw != current:
        raise ValueError("Capture changed during reproduction")
    source_unchanged(run)
    return {"run_id": run_id, "reproduced": encoded(result) == encoded(report["result"]),
            "result_sha256": sha(encoded(result)), "expected_sha256": sha(encoded(report["result"])),
            "real_orders": 0, "independent_validation": False,
            "classification": "same-code deterministic reproduction"}
