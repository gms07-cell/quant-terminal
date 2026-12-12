"""Offline bounded storage accounting, content objects and verified episode export.

No garbage collection, deletion, old-reservation release, rolling collector or
72-hour uptime claim is implemented here. Logical bytes count sparse reserves.
The old recorder pool is inventoried read-only, never silently re-budgeted.
"""
from __future__ import annotations

from contextlib import contextmanager
import fcntl
import gzip
import hashlib
import io
import os
from pathlib import Path
import re
import tarfile
import zlib

from .episodes import (MAX_COMPRESSED, MAX_MANIFEST, _path, bounded_json, digest,
                       encoded, load_manifest, decode)

DEFAULT_BUDGET = 64_000_000
MAX_OBJECT_RAW = 2_500_000
FAILURE_RESERVE = 4096


def storage_ledger(roots, cap_bytes=None):
    """Count distinct contained paths once, including reservations and temp files."""
    resolved = sorted({_path(root) for root in roots}, key=lambda p: (len(p.parts), str(p)))
    selected = []
    for path in resolved:
        if not any(path.is_relative_to(parent) for parent in selected):
            selected.append(path)
    categories = {"retained": 0, "reservations": 0, "temporary": 0, "archives": 0}
    files = 0
    for root in selected:
        if not root.exists():
            continue
        paths = [root] if root.is_file() else root.rglob("*")
        for path in paths:
            if path.is_symlink():
                raise ValueError("storage ledger refuses symlinks")
            if path.is_file():
                files += 1
                if files > 100_000:
                    raise ValueError("storage inventory file bound")
                name = path.name
                category = "reservations" if name.endswith(".reserve") else "temporary" if name.endswith((".tmp", ".partial")) else "archives" if name.endswith((".tar", ".tar.gz", ".tgz")) else "retained"
                categories[category] += path.stat().st_size
    used = sum(categories.values())
    if cap_bytes is not None and (isinstance(cap_bytes, bool) or not isinstance(cap_bytes, int) or cap_bytes < 0):
        raise ValueError("invalid storage cap")
    return {"accounting": "logical file bytes; nested roots counted once; sparse reservations included",
            "roots": [str(path) for path in selected], "files": files, "categories": categories,
            "used_bytes": used, "cap_bytes": cap_bytes,
            "headroom_bytes": None if cap_bytes is None else cap_bytes - used,
            "over_budget": cap_bytes is not None and used > cap_bytes,
            "deletions": 0, "old_evidence_mutated": False}


def capacity_projection(observed_bytes, observed_seconds, days, existing_bytes=0, reserve_bytes=0, cap_bytes=DEFAULT_BUDGET):
    """A measured-rate planning scenario; not a guarantee or permission to delete."""
    from decimal import Decimal, ROUND_CEILING
    inputs = [Decimal(str(v)) for v in (observed_bytes, observed_seconds, days, existing_bytes, reserve_bytes, cap_bytes)]
    if any(not v.is_finite() or v < 0 for v in inputs) or inputs[1] <= 0:
        raise ValueError("capacity inputs must be finite and nonnegative; duration positive")
    traffic, seconds, duration, existing, reserve, cap = inputs
    projected = int((traffic / seconds * duration * 86400).to_integral_value(rounding=ROUND_CEILING))
    total = int(existing + reserve) + projected
    return {"projected_new_bytes": projected, "projected_total_bytes": total,
            "cap_bytes": int(cap), "fits": total <= cap,
            "days": str(duration), "measured_bytes_per_second": str(traffic / seconds),
            "basis": "constant observed rate scenario; future traffic and compression may differ"}


@contextmanager
def _lock(root):
    root = _path(root)
    root.mkdir(parents=True, exist_ok=True)
    lock_path = _path(root / ".storage.lock")
    with lock_path.open("a+b") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        yield root
        fcntl.flock(handle, fcntl.LOCK_UN)


def _capacity(root, incoming, cap_bytes):
    ledger = storage_ledger([root], cap_bytes)
    if ledger["used_bytes"] + incoming > cap_bytes:
        raise ValueError("storage budget exceeded")


def put_object(root, raw, cap_bytes=DEFAULT_BUDGET):
    """Deduplicate exact raw bytes; callers retain each distinct receipt separately."""
    if not isinstance(raw, bytes) or len(raw) > MAX_OBJECT_RAW:
        raise ValueError("object raw byte bound")
    sha = hashlib.sha256(raw).hexdigest()
    buffer = io.BytesIO()
    with gzip.GzipFile(filename="", mode="wb", fileobj=buffer, mtime=0, compresslevel=6) as zipped:
        zipped.write(raw)
    packed = buffer.getvalue()
    with _lock(root) as folder:
        objects = _path(folder / "objects")
        objects.mkdir(exist_ok=True)
        target = _path(objects / (sha + ".gz"))
        if target.exists():
            read_object(folder, sha)
            duplicate = True
        else:
            _capacity(folder, len(packed), cap_bytes)
            temporary = _path(objects / (sha + ".partial"))
            with temporary.open("xb") as output:
                output.write(packed)
                output.flush()
                os.fsync(output.fileno())
            temporary.rename(target)
            duplicate = False
        return {"sha256": sha, "raw_bytes": len(raw), "stored_bytes": target.stat().st_size,
                "path": str(target.relative_to(folder)), "deduplicated": duplicate}


def read_object(root, sha):
    if not isinstance(sha, str) or not re.fullmatch(r"[a-f0-9]{64}", sha):
        raise ValueError("invalid object digest")
    path = _path(_path(root) / "objects" / (sha + ".gz"))
    if path.stat().st_size > MAX_OBJECT_RAW + 10000:
        raise ValueError("compressed object bound")
    try:
        with gzip.open(path, "rb") as source:
            raw = source.read(MAX_OBJECT_RAW + 1)
    except (EOFError, gzip.BadGzipFile, zlib.error) as exc:
        raise ValueError("corrupt content object") from exc
    if len(raw) > MAX_OBJECT_RAW or hashlib.sha256(raw).hexdigest() != sha:
        raise ValueError("content object integrity mismatch")
    return raw


def append_receipt(root, receipt, cap_bytes=DEFAULT_BUDGET):
    """Preserve every observation even when its body object deduplicates.

    Receipt IDs must be unique; reusing an ID is rejected, never overwritten.
    Body references are checked before a durable receipt is published.
    """
    if not isinstance(receipt, dict) or not re.fullmatch(r"[A-Za-z0-9_-]{1,120}", str(receipt.get("id", ""))):
        raise ValueError("receipt id required")
    raw = encoded(receipt)
    if len(raw) > 100_000:
        raise ValueError("receipt size bound")
    with _lock(root) as folder:
        read_object(folder, receipt["body_sha256"])
        receipts = _path(folder / "receipts")
        receipts.mkdir(exist_ok=True)
        target = _path(receipts / (receipt["id"] + ".json"))
        if target.exists():
            raise ValueError("duplicate receipt id")
        _capacity(folder, len(raw), cap_bytes)
        temporary = _path(receipts / (receipt["id"] + ".partial"))
        with temporary.open("xb") as output:
            output.write(raw)
            output.flush()
            os.fsync(output.fileno())
        temporary.rename(target)
    return {"path": str(target), "bytes": len(raw), "sha256": hashlib.sha256(raw).hexdigest()}


def archive_episode(episode, destination, cap_bytes=DEFAULT_BUDGET):
    """Write deterministic normalized-only tar. No raw evidence is removed."""
    episode = _path(episode)
    manifest = load_manifest(episode)
    destination = _path(destination)
    if destination.exists():
        raise ValueError("archive destination exists")
    # Archive contains only declared normalized artifacts plus the exact manifest.
    names = ["manifest.json", "records.jsonl.gz"]
    contents = {}
    for name in names:
        path = _path(episode / name)
        maximum = MAX_MANIFEST if name == "manifest.json" else MAX_COMPRESSED
        with path.open("rb") as source:
            raw = source.read(maximum + 1)
        if len(raw) > maximum:
            raise ValueError("archive member size bound")
        contents[name] = raw
    # Bind both exact immutable byte snapshots to the validated manifest.
    if decode(contents["manifest.json"]) != manifest:
        raise ValueError("manifest changed while archiving")
    if hashlib.sha256(contents["records.jsonl.gz"]).hexdigest() != manifest["artifacts"]["records.jsonl.gz"]["sha256"]:
        raise ValueError("episode changed while archiving")
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:", format=tarfile.USTAR_FORMAT) as archive:
        for name in names:
            info = tarfile.TarInfo(name)
            info.size = len(contents[name])
            info.mtime = 0
            info.mode = 0o444
            archive.addfile(info, io.BytesIO(contents[name]))
    raw = buffer.getvalue()
    with _lock(destination.parent) as parent:
        _capacity(parent, len(raw), cap_bytes)
        with destination.open("xb") as output:
            output.write(raw)
            output.flush()
            os.fsync(output.fileno())
    return {"path": str(destination), "sha256": hashlib.sha256(raw).hexdigest(), "bytes": len(raw),
            "episode_id": manifest["episode_id"], "scope": "normalized_episode_only",
            "external_raw_evidence_included": False, "source_deleted": False}


def restore_episode(archive, destination, cap_bytes=DEFAULT_BUDGET):
    """Restore only two regular whitelisted members; no extractall or overwrite."""
    archive, destination = _path(archive), _path(destination)
    if destination.exists():
        raise ValueError("restore destination exists")
    if archive.stat().st_size > MAX_COMPRESSED + MAX_MANIFEST + 20_000:
        raise ValueError("archive size bound")
    payloads = {}
    with tarfile.open(archive, "r:") as source:
        for member in source:
            if len(payloads) >= 2 or member.name not in {"manifest.json", "records.jsonl.gz"} or member.name in payloads or not member.isfile():
                raise ValueError("unexpected or unsafe archive member")
            limit = MAX_MANIFEST if member.name == "manifest.json" else MAX_COMPRESSED
            if member.size > limit or member.size < 0:
                raise ValueError("archive member size bound")
            handle = source.extractfile(member)
            raw = handle.read(limit + 1)
            if len(raw) != member.size:
                raise ValueError("archive member truncated")
            payloads[member.name] = raw
    if set(payloads) != {"manifest.json", "records.jsonl.gz"}:
        raise ValueError("archive incomplete")
    with _lock(destination.parent) as parent:
        _capacity(parent, sum(map(len, payloads.values())) + FAILURE_RESERVE, cap_bytes)
        destination.mkdir()
        try:
            for name in ("records.jsonl.gz", "manifest.json"):
                with (destination / name).open("xb") as output:
                    output.write(payloads[name])
                    output.flush()
                    os.fsync(output.fileno())
            manifest = load_manifest(destination)
        except BaseException as exc:
            if (destination / "manifest.json").exists():
                (destination / "manifest.json").rename(destination / "invalid-manifest.json")
            (destination / "FAILURE.json").write_bytes(encoded({"status": "failed", "error": str(exc)[:256]}))
            raise
    return {"episode_id": manifest["episode_id"], "path": str(destination), "integrity": "verified",
            "scope": "normalized_episode_only", "raw_source_authenticity_rechecked": False,
            "archive_sha256": digest(archive)}
