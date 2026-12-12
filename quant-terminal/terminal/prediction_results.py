"""Read-only access to isolated prediction-market research artifacts.

This module never imports candidate strategies or launches an experiment. The
ordinary ETF execution and paper-account eligibility rules remain separate.
"""
from __future__ import annotations

import hashlib
import json
import math
from pathlib import Path
import re


def _bytes(path, maximum):
    if not path.is_file() or path.stat().st_size > maximum:
        raise ValueError("Research metadata exceeds its size limit")
    with path.open("rb") as handle:
        raw = handle.read(maximum + 1)
    if len(raw) > maximum:
        raise ValueError("Research metadata exceeds its size limit")
    return raw


def _json(path, maximum=2_000_000, expected=None):
    raw = _bytes(path, maximum)
    if expected is not None and hashlib.sha256(raw).hexdigest() != expected:
        raise ValueError("Research artifact checksum mismatch: " + path.name)
    def invalid_constant(value):
        raise ValueError("Nonfinite research metadata: " + value)
    def finite(value):
        number = float(value)
        if not math.isfinite(number):
            invalid_constant(value)
        return number
    try:
        return json.loads(raw, parse_constant=invalid_constant, parse_float=finite)
    except RecursionError as exc:
        raise ValueError("Research metadata nesting exceeds parser limit") from exc


def _folder(root, run_id):
    if not isinstance(run_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,120}", run_id):
        raise ValueError("Invalid prediction research identifier")
    base = (Path(root) / "output/prediction-research").resolve()
    folder = (base / run_id).resolve()
    if not folder.is_relative_to(base) or not folder.is_dir():
        raise ValueError("Unknown prediction research run")
    return folder


def _artifacts(folder):
    manifest = _json(folder / "manifest.json")
    if not isinstance(manifest, dict):
        raise ValueError("Research manifest must be an object")
    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, dict) or not artifacts:
        raise ValueError("Research artifact manifest is missing")
    for name, checksum in artifacts.items():
        if not isinstance(name, str):
            raise ValueError("Research artifact name must be text")
        target = (folder / name).resolve()
        if not target.is_relative_to(folder) or not target.is_file():
            raise ValueError("Research artifact is missing or outside its run")
        if not isinstance(checksum, str) or not re.fullmatch(r"[a-f0-9]{64}", checksum):
            raise ValueError("Invalid research artifact checksum")
    if "report.json" not in artifacts:
        raise ValueError("Final report is not in the artifact manifest")
    return artifacts


def _verify(path, expected):
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    if digest.hexdigest() != expected:
        raise ValueError("Research artifact checksum mismatch: " + path.name)


def study(root, run_id, verify_all=False):
    folder = _folder(root, run_id)
    artifacts = _artifacts(folder)
    report = _json(folder / "report.json", expected=artifacts["report.json"])
    if verify_all:
        for name in artifacts:
            if name != "report.json":
                _verify(folder / name, artifacts[name])
    if not isinstance(report, dict):
        raise ValueError("Research report must be an object")
    if report.get("run_id") != run_id:
        raise ValueError("Research report identifier does not match its directory")
    try:
        notes = _json(Path(root) / "research/prediction-2026-11-23/run-reviews.json")
        review = notes.get(run_id, {}) if isinstance(notes, dict) else {}
    except (ValueError, OSError):
        review = {}
    return {**report, "artifact_files": sorted(artifacts), "subsequent_review": review,
            "integrity": "verified" if verify_all else "summary_verified",
            "integrity_scope": "All declared artifacts" if verify_all else "Report checksum; full artifacts are checked when opened",
            "paper_eligible": False}


def overview(root):
    base = Path(root) / "output/prediction-research"
    reports = []
    folders = sorted((p for p in base.glob("*") if p.is_dir()), key=lambda p: p.name, reverse=True)
    for folder in folders[:20]:
        try:
            reports.append(study(root, folder.name))
        except (ValueError, OSError, TypeError) as exc:
            reports.append({"run_id": folder.name, "status": "unavailable", "integrity": "failed", "error": str(exc), "paper_eligible": False})
    source_path = Path(root) / "research/prediction-2026-11-23/papers/sources.json"
    try:
        sources = _json(source_path)
        if isinstance(sources, dict):
            sources = sources.get("papers", sources.get("sources", []))
        if not isinstance(sources, list):
            sources = []
    except (ValueError, OSError):
        sources = []
    return {"studies": reports, "sources": sources,
            "classification": "Exploratory historical event studies; no live execution or paper deployment"}


def artifact(root, run_id, name):
    """Validated local inspection path; HTTP downloads use artifact_bytes."""
    folder = _folder(root, run_id)
    artifacts = _artifacts(folder)
    if name not in artifacts:
        raise ValueError("Unknown prediction research artifact")
    target = (folder / name).resolve()
    _verify(target, artifacts[name])
    return target


def artifact_bytes(root, run_id, name):
    folder = _folder(root, run_id)
    artifacts = _artifacts(folder)
    if name not in artifacts:
        raise ValueError("Unknown prediction research artifact")
    target = (folder / name).resolve()
    raw = _bytes(target, 100_000_000)
    if hashlib.sha256(raw).hexdigest() != artifacts[name]:
        raise ValueError("Research artifact checksum mismatch: " + target.name)
    return raw
