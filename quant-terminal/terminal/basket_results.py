"""Read-only basket result access; no network, candidate imports or execution."""
from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path
import re

COMPLETED_FILES = {"strategy.py", "spec.json", "reviewed.json", "runner.py", "universe.json",
                   "snapshots.jsonl", "data-manifest.json", "evaluation.json", "rows.jsonl",
                   "report.json", "worker.stdout.log", "worker.stderr.log"}


def _bytes(path, limit):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > limit:
        raise ValueError("Missing or oversized basket metadata")
    with path.open("rb") as handle:
        raw = handle.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("Missing or oversized basket metadata")
    return raw


def _json(path, limit=4_000_000, expected=None):
    raw = _bytes(path, limit)
    if expected is not None and hashlib.sha256(raw).hexdigest() != expected:
        raise ValueError("Basket artifact checksum mismatch: " + path.name)
    def invalid(value):
        raise ValueError("Nonfinite basket metadata: " + value)
    def finite(value):
        number = float(value)
        if not math.isfinite(number):
            invalid(value)
        return number
    try:
        return json.loads(raw, parse_constant=invalid, parse_float=finite)
    except RecursionError as exc:
        raise ValueError("Basket metadata nesting exceeds parser limit") from exc


def _folder(root, run_id):
    if not isinstance(run_id, str) or not re.fullmatch(r"basket-[A-Za-z0-9_-]{1,100}", run_id):
        raise ValueError("Invalid basket research identifier")
    root = Path(root).resolve()
    base = root / "output/basket-research"
    path = base / run_id
    if any(p.is_symlink() for p in [path, base, root / "output"]) or path.resolve().parent != base or not path.is_dir():
        raise ValueError("Unknown basket research run")
    return path


def _manifest(folder, run_id):
    manifest = _json(folder / "manifest.json")
    files = manifest.get("artifacts")
    if manifest.get("run_id") != run_id or not isinstance(files, dict) or "report.json" not in files:
        raise ValueError("Basket manifest identity or artifacts are missing")
    for name, checksum in files.items():
        if not isinstance(name, str) or Path(name).name != name or name in {".", ".."}:
            raise ValueError("Invalid basket artifact name")
        path = folder / name
        if path.is_symlink() or not path.is_file() or not re.fullmatch(r"[a-f0-9]{64}", str(checksum)):
            raise ValueError("Basket artifact missing or checksum invalid")
    return files


def _verify(path, expected):
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    if digest.hexdigest() != expected:
        raise ValueError("Basket artifact checksum mismatch: " + path.name)


def study(root, run_id, verify_all=False):
    folder = _folder(root, run_id)
    files = _manifest(folder, run_id)
    report = _json(folder / "report.json", expected=files["report.json"])
    if verify_all:
        for name in files:
            if name != "report.json":
                _verify(folder / name, files[name])
    if report.get("run_id") != run_id:
        raise ValueError("Basket report identity mismatch")
    if report.get("status") == "completed" and not COMPLETED_FILES.issubset(files):
        raise ValueError("Completed basket run is missing required provenance artifacts")
    return {**report, "paper_eligible": False, "artifact_files": sorted(files),
            "integrity": "verified" if verify_all else "summary_verified",
            "integrity_scope": "All declared artifacts" if verify_all else "Report checksum; open full report to verify all artifacts"}


def overview(root):
    base = Path(root) / "output/basket-research"
    studies = []
    for path in sorted(base.glob("basket-*"), key=lambda p: p.name, reverse=True)[:12]:
        try:
            studies.append(study(root, path.name))
        except (OSError, ValueError, TypeError, AttributeError) as exc:
            studies.append({"run_id": path.name, "status": "unavailable", "integrity": "failed", "error": str(exc)})
    return {"studies": studies, "classification": "Read-only basket screening; no live trades or realized returns"}


def artifact(root, run_id, name):
    """Validated local inspection path; HTTP downloads use artifact_bytes."""
    folder = _folder(root, run_id)
    files = _manifest(folder, run_id)
    if name not in files:
        raise ValueError("Unknown basket research artifact")
    path = folder / name
    if path.stat().st_size > 100_000_000:
        raise ValueError("Artifact exceeds browser download limit; inspect the local run directory")
    _verify(path, files[name])
    return path


def artifact_bytes(root, run_id, name):
    folder = _folder(root, run_id)
    files = _manifest(folder, run_id)
    if name not in files:
        raise ValueError("Unknown basket research artifact")
    path = folder / name
    raw = _bytes(path, 100_000_000)
    if hashlib.sha256(raw).hexdigest() != files[name]:
        raise ValueError("Basket artifact checksum mismatch: " + path.name)
    return raw
