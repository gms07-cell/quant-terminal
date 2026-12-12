"""Read-only weather research evidence. Never imports or runs a candidate."""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
import re

STUDY_ID = "weather-engine-20261126"
BASE = Path("research") / STUDY_ID


def _inside(base, relative):
    relative = Path(relative)
    if relative.is_absolute() or not relative.parts or any(p in {".", ".."} for p in relative.parts):
        raise ValueError("Invalid weather evidence path")
    path = base
    if base.is_symlink():
        raise ValueError("Linked weather study is not accepted")
    for part in relative.parts:
        path = path / part
        if path.is_symlink():
            raise ValueError("Linked weather evidence is not accepted")
    if not path.resolve().is_relative_to(base.resolve()):
        raise ValueError("Weather evidence escaped study")
    return path


def _bytes(path, limit=2_000_000):
    if path.is_symlink() or not path.is_file() or path.stat().st_size > limit:
        raise ValueError("Weather evidence missing or too large")
    # Bound the actual read as well as the earlier stat: the file can grow.
    with path.open("rb") as handle:
        raw = handle.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("Weather evidence too large")
    return raw


def _decode(raw):
    def invalid(value):
        raise ValueError("Nonfinite weather evidence: " + value)

    def finite(value):
        parsed = float(value)
        if not math.isfinite(parsed):
            invalid(value)
        return parsed

    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate weather evidence field: " + key)
            result[key] = value
        return result

    try:
        value = json.loads(raw, parse_constant=invalid, parse_float=finite,
                           object_pairs_hook=unique)
    except RecursionError as exc:
        raise ValueError("Weather evidence nesting exceeds parser limit") from exc
    if not isinstance(value, dict):
        raise ValueError("Weather evidence must be an object")
    pending = [(value, 0)]
    while pending:
        item, depth = pending.pop()
        if isinstance(item, (dict, list)):
            if depth > 64:
                raise ValueError("Weather evidence nesting exceeds safe response limit")
            pending.extend((child, depth + 1) for child in (item.values() if isinstance(item, dict) else item))
    return value


def _read(path, limit=2_000_000):
    raw = _bytes(path, limit)
    return _decode(raw), hashlib.sha256(raw).hexdigest()


def _base(root):
    root = Path(root).resolve()
    return _inside(root, BASE)


def active_study_root(root):
    """Resolve only the reviewed local version; never import candidate code."""
    parent = _base(root)
    pointer_path = _inside(parent, "active-version.json")
    if not pointer_path.exists():
        return parent
    pointer, _ = _read(pointer_path, 4096)
    if pointer.get("schema_version") != 1 or pointer.get("version_path") != "repairs/002":
        raise ValueError("Invalid active weather version")
    version = _inside(parent, pointer["version_path"])
    freeze, freeze_digest = _read(_inside(version, "freeze.json"), 64_000)
    review, review_digest = _read(_inside(version, "review/FINAL-REVIEW.json"), 128_000)
    binding, _ = _read(_inside(version, "reviewed.json"), 16_000)
    if (freeze.get("study_id") != STUDY_ID or review.get("study_id") != STUDY_ID
            or pointer.get("freeze_sha256") != freeze_digest
            or pointer.get("review_sha256") != review_digest
            or review.get("status") != "approved"
            or review.get("independent_review") is not True
            or review.get("freeze_sha256") != freeze_digest
            or binding.get("status") != "approved"
            or binding.get("independent_review") is not True
            or binding.get("freeze_sha256") != freeze_digest
            or binding.get("review_sha256") != review_digest):
        raise ValueError("Active weather version is not bound to its independent approval")
    return version


def _report_base(root, report_id):
    if report_id is None:
        return active_study_root(root)
    if not isinstance(report_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", report_id):
        raise ValueError("Invalid weather report identifier")
    parent = _base(root)
    parent_folder = _inside(parent, Path("reports") / report_id)
    try:
        active = active_study_root(root)
    except (OSError, ValueError):
        # An invalid new-version pointer cannot erase independent parent evidence.
        if parent_folder.is_dir():
            return parent
        raise
    if active == parent:
        return parent
    active_folder = _inside(active, Path("reports") / report_id)
    matches = [base for base, folder in ((parent, parent_folder), (active, active_folder)) if folder.is_dir()]
    if len(matches) != 1:
        raise ValueError("Unknown or ambiguous weather report identifier")
    return matches[0]


def _manifest(root, report_id=None):
    base = _report_base(root, report_id)
    try:
        pointer, _ = _read(_inside(base, "current-report.json"), 4096)
    except (OSError, ValueError):
        if report_id is None:
            raise
        pointer = {}
    selected = report_id if report_id is not None else pointer.get("report_id")
    if not isinstance(selected, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", selected):
        raise ValueError("Invalid weather report identifier")
    folder = _inside(base, Path("reports") / selected)
    manifest, digest = _read(_inside(folder, "manifest.json"), 64_000)
    if selected == pointer.get("report_id") and digest != pointer.get("manifest_sha256"):
        raise ValueError("Weather report manifest checksum mismatch")
    if manifest.get("study_id") != STUDY_ID or manifest.get("report_id") != selected:
        raise ValueError("Weather report study identity mismatch")
    files = manifest.get("artifacts")
    if not isinstance(files, dict) or "report.json" not in files or len(files) > 32:
        raise ValueError("Weather report artifacts missing")
    for name, checksum in files.items():
        if (not re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,119}", name)
                or not isinstance(checksum, str) or not re.fullmatch(r"[a-f0-9]{64}", checksum)):
            raise ValueError("Invalid weather artifact declaration")
        _inside(folder, name)
    return folder, selected, files


def _validate_report(result):
    if result.get("study_id") != STUDY_ID:
        raise ValueError("Weather report identity mismatch")
    if not isinstance(result.get("status"), str):
        raise ValueError("Weather report status must be text")
    for key in ("counts", "evaluation", "exclusions", "storage"):
        if key in result and not isinstance(result[key], dict):
            raise ValueError("Weather report " + key + " must be an object")
    for key in ("cities", "opportunities", "related_contracts"):
        if key not in result:
            continue
        rows = result[key]
        if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
            raise ValueError("Weather report " + key + " must contain objects")
        for row in rows:
            if "legs" in row and (not isinstance(row["legs"], list)
                                  or any(not isinstance(leg, dict) for leg in row["legs"])):
                raise ValueError("Weather opportunity legs must contain objects")
            if "limitations" in row and not isinstance(row["limitations"], list):
                raise ValueError("Weather row limitations must be a list")
    if "limitations" in result and not isinstance(result["limitations"], list):
        raise ValueError("Weather report limitations must be a list")


def _verified(root, report_id=None, artifact_name=None):
    folder, selected, files = _manifest(root, report_id)
    if artifact_name is not None and artifact_name not in files:
        raise ValueError("Unknown weather report artifact")
    result = None
    artifact_raw = None
    for name, expected in files.items():
        path = _inside(folder, name)
        raw = _bytes(path)
        if hashlib.sha256(raw).hexdigest() != expected:
            raise ValueError("Weather artifact checksum mismatch: " + name)
        if name == "report.json":
            result = _decode(raw)
        if name == artifact_name:
            artifact_raw = raw
    _validate_report(result)
    return ({**result, "report_id": selected, "integrity": "verified",
            "integrity_scope": "All declared report artifacts; market fills are not verified",
            "artifact_files": sorted(files), "paper_eligible": False, "no_orders": True}, artifact_raw)


def report(root, report_id=None):
    return _verified(root, report_id)[0]


def _runtime(root):
    try:
        value, _ = _read(_inside(active_study_root(root), "status.json"), 70_000)
        if not isinstance(value.get("status"), str) or not isinstance(value.get("storage", {}), dict):
            raise ValueError("Malformed weather collector status")
        stamp = value.get("heartbeat_at") or value.get("updated_at")
        if isinstance(stamp, dict):
            stamp = stamp.get("utc")
        age = (datetime.now(timezone.utc) - datetime.fromisoformat(stamp.replace("Z", "+00:00"))).total_seconds()
        if age < -2:
            raise ValueError("Runtime heartbeat is in the future")
        return {"status": value.get("status", "unknown"), "heartbeat_at": stamp,
                "age_seconds": round(age, 1), "fresh": age <= 120,
                "storage": value.get("storage", {}), "reason": value.get("reason") or value.get("error") or value.get("last_error") or value.get("stop_reason"),
                "evidence": "Recorded collector heartbeat; not a live process probe"}
    except (OSError, ValueError, TypeError, AttributeError) as exc:
        return {"status": "unknown", "fresh": False, "reason": str(exc)}


def overview(root):
    try:
        base = _base(root)
        if not base.exists():
            return {"status": "not_installed"}
        result = report(root)
    except (OSError, ValueError, TypeError, AttributeError) as exc:
        result = {"study_id": STUDY_ID, "status": "unavailable", "integrity": "failed",
                  "error": str(exc), "no_orders": True, "paper_eligible": False}
    return {**result, "runtime": _runtime(root)}


def artifact(root, report_id, name):
    """Return a validated local path for inspection; downloads use artifact_bytes."""
    folder, _, files = _manifest(root, report_id)
    if name not in files:
        raise ValueError("Unknown weather report artifact")
    report(root, report_id)
    return _inside(folder, name)


def artifact_bytes(root, report_id, name):
    """Return exactly the bounded artifact snapshot whose checksum was checked."""
    if not isinstance(name, str) or not name:
        raise ValueError("Unknown weather report artifact")
    return _verified(root, report_id, artifact_name=name)[1]
