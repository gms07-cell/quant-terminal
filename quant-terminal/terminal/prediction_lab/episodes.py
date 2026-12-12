"""Versioned, bounded, deterministic event episodes; data, never executable code.

SHA checks provide integrity relative to a manifest, not external authenticity.
External provenance is checked separately by importers. Reading verifies the
same immutable compressed byte snapshot that is parsed.
"""
from __future__ import annotations

from collections import Counter
from decimal import Decimal, InvalidOperation
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import re
import struct
import zlib

SCHEMA = "prediction-lab/episode-v1"
KINDS = {"contract", "book", "fee", "source", "event", "settlement", "gap"}
MAX_MANIFEST = 2_000_000
MAX_COMPRESSED = 64_000_000
MAX_EXPANDED = 512_000_000
MAX_RECORD = 2_500_000
MAX_RECORDS = 200_000
DEFAULT_OUTPUT_BUDGET = 64_000_000
FAILURE_RESERVE = 4096


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def digest(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as source:
        for block in iter(lambda: source.read(1_048_576), b""):
            h.update(block)
    return h.hexdigest()


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def decode(raw):
    def invalid(value):
        raise ValueError("nonfinite JSON value: " + value)
    def finite(value):
        result = float(value)
        if not __import__("math").isfinite(result):
            invalid(value)
        return result
    try:
        return json.loads(raw, object_pairs_hook=_pairs, parse_constant=invalid, parse_float=finite)
    except (RecursionError, UnicodeError) as exc:
        raise ValueError("invalid or excessive JSON") from exc


def _path(path):
    path = Path(path).absolute()
    # macOS standard temporary-directory aliases are not evidence symlinks.
    if str(path).startswith(("/var/", "/tmp/")) and Path("/private").is_dir():
        path = Path("/private") / path.relative_to("/")
    # No symlinked directories/artifacts, even if their current target is inside.
    for parent in (path, *path.parents):
        if parent.is_symlink():
            raise ValueError("symlink paths are not episode evidence")
    return path


def _folder(path):
    path = _path(path)
    if path.name == "manifest.json":
        path = path.parent
    if not path.is_dir():
        raise ValueError("episode directory missing")
    return path


def bounded_json(path, maximum=MAX_MANIFEST):
    path = _path(path)
    with path.open("rb") as source:
        raw = source.read(maximum + 1)
    if len(raw) > maximum:
        raise ValueError("metadata size limit exceeded")
    return decode(raw)


def integer(value, name):
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise ValueError(name + " must be a nonnegative integer")
    return value


def _decimal(value):
    if isinstance(value, bool) or value is None:
        raise ValueError("invalid decimal")
    try:
        number = Decimal(str(value))
    except InvalidOperation as exc:
        raise ValueError("invalid decimal") from exc
    if not number.is_finite():
        raise ValueError("nonfinite decimal")
    return number


def validate_record(row):
    if not isinstance(row, dict) or row.get("kind") not in KINDS:
        raise ValueError("unknown episode record kind")
    if not isinstance(row.get("id"), str) or not row["id"] or len(row["id"]) > 300:
        raise ValueError("record id required")
    integer(row.get("available_ns"), "available_ns")
    if "received_ns" in row:
        integer(row["received_ns"], "received_ns")
        if row["received_ns"] > row["available_ns"]:
            raise ValueError("record available before receipt")
    if row["kind"] in {"contract", "book", "settlement"}:
        if not isinstance(row.get("token_id"), str) or not row["token_id"]:
            raise ValueError("token_id required")
    if row["kind"] in {"contract", "book", "fee"}:
        if not isinstance(row.get("market_id"), str) or not row["market_id"]:
            raise ValueError("market_id required")
    if row["kind"] == "contract":
        if not isinstance(row.get("rules"), str) or hashlib.sha256(row["rules"].encode()).hexdigest() != row.get("rules_sha256"):
            raise ValueError("contract rules checksum mismatch")
        if row.get("outcome") not in {"YES", "NO"}:
            raise ValueError("binary outcome required")
    if row["kind"] == "book":
        if not isinstance(row.get("valid"), bool):
            raise ValueError("book validity required")
        for side in ("bids", "asks"):
            if not isinstance(row.get(side), list):
                raise ValueError("book depth must be a list")
            if row["valid"]:
                prices = set()
                for level in row[side]:
                    p, q = _decimal(level["price"]), _decimal(level["size"])
                    if not 0 <= p <= 1 or q <= 0 or p in prices:
                        raise ValueError("invalid positive book depth")
                    prices.add(p)
    # Reject all nonfinite JSON values even in optional descriptive fields.
    encoded(row)
    return row


def _validate_manifest(obj):
    if not isinstance(obj, dict) or obj.get("schema") != SCHEMA:
        raise ValueError("unsupported episode schema")
    if not isinstance(obj.get("episode_id"), str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,120}", obj["episode_id"]):
        raise ValueError("invalid episode id")
    if obj.get("data_kind") not in {"recorded", "synthetic"}:
        raise ValueError("invalid data kind")
    event = obj.get("independent_event_id")
    if event is not None and (not isinstance(event, str) or not event):
        raise ValueError("invalid independent event identity")
    artifacts = obj.get("artifacts")
    if not isinstance(artifacts, dict) or set(artifacts) != {"records.jsonl.gz"}:
        raise ValueError("episode requires exactly records.jsonl.gz")
    artifact = artifacts["records.jsonl.gz"]
    if not isinstance(artifact, dict) or not re.fullmatch(r"[a-f0-9]{64}", str(artifact.get("sha256", ""))):
        raise ValueError("invalid artifact checksum")
    for key, bound in (("bytes", MAX_COMPRESSED), ("expanded_bytes", MAX_EXPANDED)):
        if integer(artifact.get(key), key) > bound:
            raise ValueError("artifact size bound exceeded")
    if not isinstance(obj.get("counts"), dict) or set(obj["counts"]) - KINDS:
        raise ValueError("invalid episode counts")
    for value in obj["counts"].values():
        integer(value, "count")
    if sum(obj["counts"].values()) > MAX_RECORDS:
        raise ValueError("record count limit exceeded")
    for key in ("provenance", "claims"):
        if not isinstance(obj.get(key), dict):
            raise ValueError(key + " must be an object")
    if not isinstance(obj.get("limitations"), list):
        raise ValueError("limitations must be a list")
    return obj


def _manifest(path):
    folder = _folder(path)
    return folder, _validate_manifest(bounded_json(folder / "manifest.json"))


def _records(folder, manifest, verify):
    path = _path(folder / "records.jsonl.gz")
    artifact = manifest["artifacts"][path.name]
    with path.open("rb") as source:
        if os.fstat(source.fileno()).st_size != artifact["bytes"]:
            raise ValueError("episode artifact size mismatch")
        # Parse the same immutable byte snapshot that was hashed. A file descriptor
        # alone does not protect against in-place writes by another process.
        packed = source.read(MAX_COMPRESSED + 1)
        if len(packed) != artifact["bytes"]:
            raise ValueError("episode artifact size changed while reading")
        if verify and hashlib.sha256(packed).hexdigest() != artifact["sha256"]:
            raise ValueError("episode artifact checksum mismatch")
        snapshot = io.BytesIO(packed)
        counts, seen, expanded, last = Counter(), set(), 0, -1
        try:
            with gzip.GzipFile(fileobj=snapshot, mode="rb") as zipped:
                while True:
                    line = zipped.readline(MAX_RECORD + 1)
                    if not line:
                        break
                    expanded += len(line)
                    if len(line) > MAX_RECORD or expanded > MAX_EXPANDED or len(seen) >= MAX_RECORDS:
                        raise ValueError("episode expansion limit exceeded")
                    if not line.endswith(b"\n"):
                        raise ValueError("unterminated episode record")
                    row = validate_record(decode(line))
                    if row["id"] in seen:
                        raise ValueError("duplicate record id")
                    if row["available_ns"] < last:
                        raise ValueError("records must be ordered by availability")
                    last = row["available_ns"]
                    seen.add(row["id"])
                    counts[row["kind"]] += 1
                    yield row
        except (EOFError, gzip.BadGzipFile, zlib.error) as exc:
            raise ValueError("corrupt episode compression") from exc
        if expanded != artifact["expanded_bytes"] or dict(counts) != manifest["counts"]:
            raise ValueError("episode counts or expanded size mismatch")
        if counts["event"] == 0 and manifest["independent_event_id"] is not None:
            raise ValueError("no-event episode cannot claim independent event")


def load_manifest(path, verify=True):
    """Read metadata; verify=True validates every normalized record and checksum."""
    folder, manifest = _manifest(path)
    if verify:
        for _ in _records(folder, manifest, True):
            pass
    return manifest


def iter_records(path, verify=True, expected_manifest=None):
    """Stream records from checked bytes. Exhaust to verify final counts."""
    folder, manifest = _manifest(path)
    if expected_manifest is not None and manifest != expected_manifest:
        raise ValueError("episode manifest changed before record read")
    yield from _records(folder, manifest, verify)


class _BoundedWriter:
    """Check compressed chunks before they reach disk, including gzip flushes."""
    def __init__(self, output, maximum):
        self.output, self.maximum = output, maximum
    def write(self, raw):
        if self.output.tell() + len(raw) > self.maximum:
            raise ValueError("episode output budget exceeded")
        return self.output.write(raw)
    def tell(self):
        return self.output.tell()
    def flush(self):
        return self.output.flush()


class _GzipWriter:
    """Deterministic streaming gzip without a buffered finalizer after disk errors."""
    def __init__(self, output):
        self.output = output
        self.compressor = zlib.compressobj(6, zlib.DEFLATED, -zlib.MAX_WBITS)
        self.crc, self.length = 0, 0
    def __enter__(self):
        self.output.write(b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x00\xff")
        return self
    def write(self, raw):
        self.crc = zlib.crc32(raw, self.crc)
        self.length += len(raw)
        self.output.write(self.compressor.compress(raw))
    def __exit__(self, exc_type, exc_value, traceback):
        if exc_type is None:
            self.output.write(self.compressor.flush())
            self.output.write(struct.pack("<II", self.crc & 0xffffffff, self.length & 0xffffffff))


def write_episode(destination, metadata, records, max_output_bytes=DEFAULT_OUTPUT_BUDGET):
    """Create an immutable-by-convention episode; never overwrite an old attempt.

    Failed writes retain a FAILURE.json and any partial bytes for diagnosis.
    The manifest is published last only after a full consistency check.
    """
    integer(max_output_bytes, "max_output_bytes")
    # Reserve the full metadata allowance plus a bounded failure marker before
    # accepting compressed bytes. Failed attempts remain inside this same budget.
    compressed_budget = min(MAX_COMPRESSED, max_output_bytes - MAX_MANIFEST - FAILURE_RESERVE)
    if compressed_budget < 32:
        raise ValueError("episode output budget must reserve metadata and failure bytes")
    destination = _path(destination)
    if destination.exists():
        raise ValueError("episode destination already exists")
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.mkdir()
    target = destination / "records.jsonl.gz"
    counts, seen, expanded, last = Counter(), set(), 0, -1
    try:
        with target.open("xb") as output:
            bounded_output = _BoundedWriter(output, compressed_budget)
            with _GzipWriter(bounded_output) as zipped:
                for row in records:
                    validate_record(row)
                    if row["id"] in seen or row["available_ns"] < last:
                        raise ValueError("duplicate record or nonmonotonic availability")
                    last = row["available_ns"]
                    seen.add(row["id"])
                    raw = encoded(row) + b"\n"
                    expanded += len(raw)
                    if len(raw) > MAX_RECORD or expanded > MAX_EXPANDED or len(seen) > MAX_RECORDS:
                        raise ValueError("episode expansion limit exceeded")
                    zipped.write(raw)
                    counts[row["kind"]] += 1
                    if output.tell() > MAX_COMPRESSED:
                        raise ValueError("episode compressed size limit exceeded")
            output.flush()
            os.fsync(output.fileno())
        if target.stat().st_size > MAX_COMPRESSED:
            raise ValueError("episode compressed size limit exceeded")
        manifest = {**metadata, "schema": SCHEMA, "counts": dict(counts),
                    "artifacts": {target.name: {"sha256": digest(target), "bytes": target.stat().st_size,
                                               "expanded_bytes": expanded}}}
        manifest.setdefault("independent_event_id", None)
        manifest.setdefault("provenance", {})
        manifest.setdefault("limitations", [])
        manifest.setdefault("claims", {})
        raw = encoded(manifest)
        if len(raw) > MAX_MANIFEST:
            raise ValueError("manifest size limit exceeded")
        # Validate all bytes before atomically publishing the completion marker.
        _validate_manifest(manifest)
        for _ in _records(destination, manifest, True):
            pass
        temporary = destination / "manifest.partial"
        with temporary.open("xb") as output:
            output.write(raw)
            output.flush()
            os.fsync(output.fileno())
        temporary.rename(destination / "manifest.json")
        return manifest
    except BaseException as exc:
        if (destination / "manifest.json").exists():
            (destination / "manifest.json").rename(destination / "invalid-manifest.json")
        (destination / "FAILURE.json").write_bytes(encoded({"status": "failed", "error": str(exc)[:256], "records_written": dict(counts)}))
        raise
