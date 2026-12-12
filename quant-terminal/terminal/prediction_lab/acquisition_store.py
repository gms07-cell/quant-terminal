"""Durable bounded acquisition segments; no network, orders or old-data deletion.

Each independently compressed frame commits its original record and exact HTTP
body, a sequence number, a previous-frame hash and a payload hash. An incomplete
last frame is preserved in place and explicitly sealed by a recovery annotation.
Complete-frame corruption is never silently skipped. Only fsynced frames count
as successful appends. This store retains all admitted observations; it does not
select retention according to prices, signals or eventual returns.
"""
from __future__ import annotations

import fcntl
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import struct
import uuid
import zlib

SCHEMA = "prediction-lab/acquisition-store-v1"
CAP_BYTES = 512_000_000
RESERVE_BYTES = 8_000_000
SEGMENT_BYTES = 8_000_000
DISK_FLOOR_BYTES = 5_000_000_000
MAX_BODY = 4_000_000
MAX_RECORD = 1_000_000
MAX_PAYLOAD = MAX_BODY + MAX_RECORD + 10_000
MAX_PACKED = MAX_PAYLOAD + 100_000
MAX_FILES = 20_000
MAX_FRAMES = 1_000_000
HEADER = struct.Struct("!4sQQI32s32s")
ZERO = bytes(32)
MAGIC = b"PMA1"
SEGMENT_RE = re.compile(r"segment-(\d{6})\.pma\Z")
IDENTIFIER = re.compile(r"[A-Za-z0-9_.:-]{1,200}\Z")


class StorageFull(ValueError):
    """Admission failed; no successful acquisition should be counted."""


class StoreCorrupt(ValueError):
    """Committed evidence or recovery metadata failed its integrity contract."""


def _encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _decode(raw):
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise StoreCorrupt("duplicate JSON key")
            result[key] = value
        return result
    def invalid(value):
        raise StoreCorrupt("nonfinite JSON")
    try:
        return json.loads(raw, object_pairs_hook=pairs, parse_constant=invalid)
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise StoreCorrupt("invalid record JSON") from exc


def _path(path):
    path = Path(path).absolute()
    if str(path).startswith(("/tmp/", "/var/")) and Path("/private").is_dir():
        path = Path("/private") / path.relative_to("/")
    for parent in (path, *path.parents):
        if parent.is_symlink():
            raise StoreCorrupt("symlink paths are not acquisition evidence")
    return path


def _regular(fd):
    info = os.fstat(fd)
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise StoreCorrupt("acquisition file must be regular and have one link")
    return info


def _open(path, flags, mode=0o600):
    path = _path(path)
    fd = os.open(path, flags | getattr(os, "O_NOFOLLOW", 0), mode)
    try:
        _regular(fd)
    except BaseException:
        os.close(fd)
        raise
    return fd


def _read(path, maximum):
    fd = _open(path, os.O_RDONLY)
    with os.fdopen(fd, "rb") as source:
        if os.fstat(source.fileno()).st_size > maximum:
            raise StoreCorrupt("file size bound")
        result = source.read(maximum + 1)
    if len(result) > maximum:
        raise StoreCorrupt("file grew beyond bound")
    return result


def _sync_directory(path):
    fd = os.open(_path(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _digest(data):
    return hashlib.sha256(data).hexdigest()


def _unpack(packed, expected_size):
    if not 0 <= expected_size <= MAX_PAYLOAD or len(packed) > MAX_PACKED:
        raise StoreCorrupt("compression bounds")
    try:
        unpacker = zlib.decompressobj(31)
        raw = unpacker.decompress(packed, expected_size + 1)
        if (len(raw) != expected_size or not unpacker.eof or
                unpacker.unconsumed_tail or unpacker.unused_data):
            raise StoreCorrupt("compressed frame size or termination mismatch")
    except zlib.error as exc:
        raise StoreCorrupt("corrupt gzip frame") from exc
    return raw


def _inventory(root):
    root = _path(root)
    total, files = 0, 0
    if not root.exists():
        return 0, 0
    for path in root.rglob("*"):
        _path(path)
        info = path.stat()
        if stat.S_ISDIR(info.st_mode):
            continue
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise StoreCorrupt("nonregular or hardlinked acquisition file")
        files += 1
        if files > MAX_FILES:
            raise StorageFull("acquisition file count bound")
        total += info.st_size
    return total, files


def stats(path, cap_bytes=None):
    """Read-only inventory includes status, temp, recovery and orphan object bytes."""
    root = _path(path)
    used, files = _inventory(root)
    config_path = root / "store.json"
    config = _decode(_read(config_path, 20_000)) if config_path.exists() else {}
    cap = config.get("cap_bytes", CAP_BYTES) if cap_bytes is None else cap_bytes
    reserve = config.get("reserve_bytes", RESERVE_BYTES)
    return {"schema": SCHEMA, "root": str(root), "used_bytes": used,
            "cap_bytes": cap, "diagnostic_reserve_bytes": reserve,
            "normal_admission_headroom_bytes": max(0, cap - reserve - used),
            "headroom_bytes": cap - used, "files": files, "over_budget": used > cap,
            "deletions": 0, "accounting": "all logical file bytes below acquisition root"}


def _segments(root):
    folder = _path(root / "segments")
    if not folder.exists():
        return []
    found = []
    for path in folder.iterdir():
        match = SEGMENT_RE.fullmatch(path.name)
        if not match:
            raise StoreCorrupt("unexpected file in segments")
        found.append((int(match.group(1)), _path(path)))
    found.sort()
    if [number for number, _ in found] != list(range(1, len(found) + 1)):
        raise StoreCorrupt("missing or reordered segment")
    return [path for _, path in found]


def _body(root, envelope, inline, object_cache=None):
    mode = envelope.get("body_mode")
    size, sha = envelope.get("body_bytes"), envelope.get("body_sha256")
    if type(size) is not int or not 0 <= size <= MAX_BODY:
        raise StoreCorrupt("body size bound")
    if mode == "none":
        if size or sha is not None or inline:
            raise StoreCorrupt("invalid absent body")
        return None
    if not isinstance(sha, str) or not re.fullmatch(r"[a-f0-9]{64}", sha):
        raise StoreCorrupt("invalid body digest")
    if mode == "object":
        if inline:
            raise StoreCorrupt("object reference has trailing body")
        cached = object_cache.get(sha) if object_cache is not None else None
        if cached is not None:
            raw = cached
        else:
            packed = _read(root / "objects" / (sha + ".gz"), MAX_PACKED)
            raw = _unpack(packed, size)
    elif mode == "inline":
        raw = inline
    else:
        raise StoreCorrupt("unknown body mode")
    if len(raw) != size or _digest(raw) != sha:
        raise StoreCorrupt("raw response identity mismatch")
    if mode == "object" and object_cache is not None and sha not in object_cache:
        if len(object_cache) >= 8:
            object_cache.pop(next(iter(object_cache)))
        object_cache[sha] = raw
    return raw


def _payload(root, raw, include_body=True, object_cache=None):
    if len(raw) < 4:
        raise StoreCorrupt("short payload")
    size = struct.unpack("!I", raw[:4])[0]
    if size > MAX_RECORD + 4096 or 4 + size > len(raw):
        raise StoreCorrupt("envelope size bound")
    envelope = _decode(raw[4:4 + size])
    if not isinstance(envelope, dict) or set(envelope) != {"record", "body_mode", "body_sha256", "body_bytes"}:
        raise StoreCorrupt("invalid frame envelope")
    _validate_record(envelope["record"])
    body = _body(root, envelope, raw[4 + size:], object_cache)
    return {"record": envelope["record"], "raw_body": body if include_body else None}


def _validate_record(record):
    if not isinstance(record, dict) or not isinstance(record.get("id"), str) or not IDENTIFIER.fullmatch(record["id"]):
        raise ValueError("record needs a bounded unique id")
    if len(_encode(record)) > MAX_RECORD:
        raise ValueError("record byte bound")
    if "slot" in record:
        if (type(record["slot"]) is not int or record["slot"] < 0 or
                not isinstance(record.get("stream"), str) or not IDENTIFIER.fullmatch(record["stream"])):
            raise ValueError("slot needs a nonnegative integer and bounded stream")


def _recovery(root, segment, raw):
    path = root / "recoveries" / (segment.name + ".json")
    if not path.exists():
        return None
    result = _decode(_read(path, 20_000))
    expected = {"schema", "segment", "committed_bytes", "tail_bytes", "tail_sha256", "segment_sha256", "gap_id"}
    if (not isinstance(result, dict) or set(result) != expected or
            result["schema"] != SCHEMA + "/recovery" or result["segment"] != segment.name or
            type(result["committed_bytes"]) is not int or
            not 0 <= result["committed_bytes"] < len(raw) or
            result["tail_bytes"] != len(raw) - result["committed_bytes"] or
            result["segment_sha256"] != _digest(raw) or
            result["tail_sha256"] != _digest(raw[result["committed_bytes"]:])):
        raise StoreCorrupt("recovery annotation mismatch")
    if result["gap_id"] != "storage-recovery-" + result["segment_sha256"]:
        raise StoreCorrupt("recovery identity mismatch")
    return result


def _scan(root, permit_partial=False, include_body=True):
    paths = _segments(root)
    sequence, previous = 0, ZERO
    ids, slots = set(), {}
    object_cache = {}
    for segment_index, path in enumerate(paths):
        # One segment is bounded, so checksum and parsed bytes are the same read.
        raw = _read(path, max(SEGMENT_BYTES, MAX_PACKED + HEADER.size) + MAX_PACKED + HEADER.size)
        recovery = _recovery(root, path, raw)
        limit = recovery["committed_bytes"] if recovery else len(raw)
        offset = 0
        while offset < limit:
            remaining = limit - offset
            header = raw[offset:offset + HEADER.size]
            incomplete = remaining < HEADER.size
            if not incomplete:
                magic, number, expanded, packed_size, prev, expected = HEADER.unpack(header)
                if magic != MAGIC or expanded > MAX_PAYLOAD or packed_size > MAX_PACKED:
                    raise StoreCorrupt("invalid complete frame header")
                if number != sequence + 1 or prev != previous:
                    raise StoreCorrupt("frame chain mismatch")
                incomplete = remaining < HEADER.size + packed_size
            if incomplete:
                if recovery or segment_index != len(paths) - 1 or not permit_partial:
                    raise StoreCorrupt("unsealed incomplete frame")
                yield {"partial": {"segment": path.name, "committed_bytes": offset,
                                  "tail_bytes": len(raw) - offset, "tail_sha256": _digest(raw[offset:]),
                                  "segment_sha256": _digest(raw)}}
                break
            packed = raw[offset + HEADER.size:offset + HEADER.size + packed_size]
            payload = _unpack(packed, expanded)
            if number != sequence + 1 or prev != previous or hashlib.sha256(payload).digest() != expected:
                raise StoreCorrupt("frame chain or payload checksum mismatch")
            decoded = _payload(root, payload, include_body, object_cache)
            record = decoded["record"]
            if record["id"] in ids:
                raise StoreCorrupt("duplicate committed record id")
            ids.add(record["id"])
            if "slot" in record:
                stream, slot = record["stream"], record["slot"]
                if slot <= slots.get(stream, -1):
                    raise StoreCorrupt("duplicate or reordered committed slot")
                slots[stream] = slot
            sequence += 1
            if sequence > MAX_FRAMES:
                raise StoreCorrupt("record count bound")
            previous = hashlib.sha256(header + packed).digest()
            yield {**decoded, "sequence": sequence, "frame_sha256": previous.hex(),
                   "segment": path.name, "offset": offset, "stored_bytes": HEADER.size + packed_size}
            offset += HEADER.size + packed_size
        if recovery and offset != limit:
            raise StoreCorrupt("recovery cutoff not on complete frame boundary")
        if recovery:
            tail = raw[limit:]
            if len(tail) >= HEADER.size:
                magic, number, expanded, packed_size, prev, expected = HEADER.unpack(tail[:HEADER.size])
                if (magic != MAGIC or number != sequence + 1 or prev != previous or
                        expanded > MAX_PAYLOAD or packed_size > MAX_PACKED or
                        len(tail) >= HEADER.size + packed_size):
                    raise StoreCorrupt("recovery annotation cannot hide a complete or invalid frame")


def iter_records(path, include_body=True):
    """Verify and iterate committed frames. Requires a closed writer for certainty.

    Concurrent readers may see the live partial tail and fail rather than treating
    it as committed. Use the collector's atomic status for live health checks.
    """
    yield from _scan(_path(path), permit_partial=False, include_body=include_body)


class SegmentStore:
    """Exclusive writer with durable acknowledgments and bounded crash recovery."""

    def __init__(self, path, *, cap_bytes=CAP_BYTES, reserve_bytes=RESERVE_BYTES,
                 disk_floor_bytes=DISK_FLOOR_BYTES, segment_bytes=SEGMENT_BYTES):
        for name, value in (("cap", cap_bytes), ("reserve", reserve_bytes),
                            ("disk floor", disk_floor_bytes), ("segment", segment_bytes)):
            if type(value) is not int or value < 0:
                raise ValueError("invalid " + name)
        if not 4096 <= cap_bytes or not 1024 <= reserve_bytes < cap_bytes or not 1024 <= segment_bytes <= SEGMENT_BYTES:
            raise ValueError("invalid storage bounds")
        self.root = _path(path)
        self.root.mkdir(parents=True, exist_ok=True)
        self.cap_bytes, self.reserve_bytes = cap_bytes, reserve_bytes
        self.disk_floor_bytes, self.segment_bytes = disk_floor_bytes, segment_bytes
        self._lock_fd = _open(self.root / ".acquisition.lock", os.O_RDWR | os.O_CREAT)
        self.closed, self.poisoned = False, False
        try:
            fcntl.flock(self._lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self._initialize()
        except BaseException:
            self.close()
            raise

    def _admit(self, incoming, diagnostic=False):
        used, _ = _inventory(self.root)
        ceiling = self.cap_bytes if diagnostic else self.cap_bytes - self.reserve_bytes
        if used + incoming > ceiling:
            raise StorageFull("acquisition byte cap; diagnostic reserve protected")
        if shutil.disk_usage(self.root).free - incoming < self.disk_floor_bytes:
            raise StorageFull("acquisition disk free floor")

    def _new_file(self, path, raw, diagnostic=False):
        self._admit(len(raw), diagnostic)
        fd = _open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL)
        try:
            with os.fdopen(fd, "wb") as output:
                output.write(raw)
                output.flush()
                os.fsync(output.fileno())
            _sync_directory(path.parent)
        except BaseException:
            self.poisoned = True
            raise

    def _initialize(self):
        for name in ("segments", "objects", "recoveries"):
            _path(self.root / name).mkdir(exist_ok=True)
        config = {"schema": SCHEMA, "cap_bytes": self.cap_bytes,
                  "reserve_bytes": self.reserve_bytes, "disk_floor_bytes": self.disk_floor_bytes,
                  "segment_bytes": self.segment_bytes, "max_body_bytes": MAX_BODY,
                  "max_record_bytes": MAX_RECORD, "retention": "all admitted frames; no deletion"}
        if (self.root / "store.json").exists():
            if _decode(_read(self.root / "store.json", 20_000)) != config:
                raise StoreCorrupt("storage policy changed across restart")
        else:
            if _segments(self.root):
                raise StoreCorrupt("segments exist without storage policy")
            self._new_file(self.root / "store.json", _encode(config), diagnostic=True)
        # An object is published only after its own fsync. A crash before the
        # rename leaves an unreferenced .partial body, retained as diagnostic
        # bytes rather than overwritten on the next observation of that body.
        for path in sorted((self.root / "objects").glob("*.partial")):
            if not re.fullmatch(r"[a-f0-9]{64}\.partial", path.name):
                raise StoreCorrupt("unexpected partial object name")
            _read(path, MAX_PACKED)
            target = self.root / "recoveries" / ("object-" + uuid.uuid4().hex + ".partial")
            os.rename(path, target)
            _sync_directory(path.parent)
            _sync_directory(target.parent)
        for path in sorted((self.root / "recoveries").glob("object-*.partial")):
            raw = _read(path, MAX_PACKED)
            annotation_path = path.with_suffix(".json")
            annotation = {"schema": SCHEMA + "/orphan-object", "retained_path": path.name,
                          "bytes": len(raw), "sha256": _digest(raw),
                          "gap_id": "storage-recovery-" + path.stem}
            if annotation_path.exists():
                if _decode(_read(annotation_path, 20_000)) != annotation:
                    raise StoreCorrupt("partial object recovery annotation mismatch")
            else:
                self._new_file(annotation_path, _encode(annotation), diagnostic=True)
        self.ids, self.slots = set(), {}
        self.sequence, self.previous = 0, ZERO
        partials = []
        for item in _scan(self.root, permit_partial=True, include_body=False):
            if "partial" in item:
                partials.append(item["partial"])
                continue
            self.sequence, self.previous = item["sequence"], bytes.fromhex(item["frame_sha256"])
            record = item["record"]
            self.ids.add(record["id"])
            if "slot" in record:
                self.slots[record["stream"]] = record["slot"]
        for partial in partials:
            annotation = {"schema": SCHEMA + "/recovery", **partial,
                          "gap_id": "storage-recovery-" + partial["segment_sha256"]}
            self._new_file(self.root / "recoveries" / (partial["segment"] + ".json"),
                           _encode(annotation), diagnostic=True)
        segments = _segments(self.root)
        self.segment_number = len(segments) or 1
        self.segment = self.root / "segments" / f"segment-{self.segment_number:06d}.pma"
        if self.segment.exists() and (self.root / "recoveries" / (self.segment.name + ".json")).exists():
            self.segment_number += 1
            self.segment = self.root / "segments" / f"segment-{self.segment_number:06d}.pma"
        self.recovery_events = []
        for path in sorted((self.root / "recoveries").glob("*.json")):
            annotation = _decode(_read(path, 20_000))
            if annotation["gap_id"] not in self.ids:
                record = {"id": annotation["gap_id"], "kind": "storage_gap",
                          "reason": "incomplete tail preserved; availability of uncommitted response unknown",
                          "recovery": annotation}
                self.append(record, diagnostic=True)
                self.recovery_events.append(record)
        self._admit(0, diagnostic=True)

    def append(self, record, raw_body=None, *, deduplicate=False, diagnostic=False):
        if self.closed or self.poisoned:
            raise RuntimeError("store is closed or requires recovery after failed write")
        _validate_record(record)
        if record["id"] in self.ids:
            raise ValueError("duplicate record id")
        if "slot" in record and record["slot"] <= self.slots.get(record["stream"], -1):
            raise ValueError("duplicate or reordered slot")
        if raw_body is not None and (not isinstance(raw_body, bytes) or len(raw_body) > MAX_BODY):
            raise ValueError("raw body must be bounded bytes")
        if self.sequence >= MAX_FRAMES:
            raise StorageFull("record count bound")
        body_sha = None if raw_body is None else _digest(raw_body)
        mode = "none" if raw_body is None else "object" if deduplicate else "inline"
        envelope = {"record": record, "body_mode": mode, "body_sha256": body_sha,
                    "body_bytes": 0 if raw_body is None else len(raw_body)}
        metadata = _encode(envelope)
        payload = struct.pack("!I", len(metadata)) + metadata + (raw_body if mode == "inline" else b"")
        packed = gzip.compress(payload, mtime=0, compresslevel=6)
        header = HEADER.pack(MAGIC, self.sequence + 1, len(payload), len(packed),
                             self.previous, hashlib.sha256(payload).digest())
        frame = header + packed
        object_packed, object_path = None, None
        if mode == "object":
            object_path = self.root / "objects" / (body_sha + ".gz")
            if object_path.exists():
                if _unpack(_read(object_path, MAX_PACKED), len(raw_body)) != raw_body:
                    raise StoreCorrupt("existing object contents changed")
            else:
                object_packed = gzip.compress(raw_body, mtime=0, compresslevel=6)
        self._admit(len(frame) + (len(object_packed) if object_packed else 0), diagnostic)
        if object_packed is not None:
            temporary = object_path.with_suffix(".partial")
            self._new_file(temporary, object_packed, diagnostic)
            try:
                os.rename(temporary, object_path)
                _sync_directory(object_path.parent)
            except BaseException:
                self.poisoned = True
                raise
        if self.segment.exists() and self.segment.stat().st_size + len(frame) > self.segment_bytes and self.segment.stat().st_size:
            self.segment_number += 1
            self.segment = self.root / "segments" / f"segment-{self.segment_number:06d}.pma"
        created = not self.segment.exists()
        fd = _open(self.segment, os.O_WRONLY | os.O_CREAT | os.O_APPEND)
        offset = os.fstat(fd).st_size
        try:
            with os.fdopen(fd, "ab") as output:
                output.write(frame)
                output.flush()
                os.fsync(output.fileno())
            if created:
                _sync_directory(self.segment.parent)
        except BaseException:
            self.poisoned = True
            raise
        self.sequence += 1
        self.previous = hashlib.sha256(frame).digest()
        self.ids.add(record["id"])
        if "slot" in record:
            self.slots[record["stream"]] = record["slot"]
        return {"durable": True, "sequence": self.sequence,
                "frame_sha256": self.previous.hex(), "segment": self.segment.name,
                "offset": offset, "stored_bytes": len(frame), "body_sha256": body_sha,
                "object_bytes_added": len(object_packed) if object_packed else 0}

    def status(self):
        return {**stats(self.root), "committed_records": self.sequence,
                "last_frame_sha256": self.previous.hex(), "recovery_events": self.recovery_events,
                "closed": self.closed, "poisoned": self.poisoned}

    def close(self):
        if not self.closed:
            fcntl.flock(self._lock_fd, fcntl.LOCK_UN)
            os.close(self._lock_fd)
            self.closed = True

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()
