"""Bounded, read-only Pendulum v3.1 acquisition and causal diagnostic replay.

This module never creates venue orders or assumes a displayed quote was filled.
Parquet support is lazy: run imports with the existing Qlib Python environment.
The published opening_state is deliberately excluded because it may look ahead.
"""
from __future__ import annotations

import collections
import copy
import datetime as dt
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
from decimal import Decimal, InvalidOperation
from urllib.parse import urlparse


SCHEMA = "prediction-lab/pendulum-v1"
DEFAULT_MAX_BYTES = 256_000_000
MAX_METADATA_BYTES = 2_000_000
MAX_HOURS = 12
MAX_EVENTS = 1_000_000
MAX_SELECTED_FILES = 128
EVENT_TYPES = {"book", "price_change", "best_bid_ask", "last_trade_price",
               "new_market", "market_resolved", "tick_size_change"}
MIRROR_TYPES = {"book", "price_change", "best_bid_ask"}
LIMITATIONS = ["capture_continuity_unverified", "clock_accuracy_unmeasured",
               "quotes_are_not_fills", "opening_state_not_used",
               "archive_token_map_not_downloaded_external_token_pairs_used"]


class PendulumError(ValueError):
    """Invalid, unsupported, corrupt, or over-budget archive evidence."""


def _utc_now():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def _sha(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for block in iter(lambda: f.read(1024 * 1024), b""):
            h.update(block)
    return h.hexdigest()


def _read_bytes(path, limit, *, expected_sha=None, expected_size=None):
    """Return the exact bounded bytes that were checked, avoiding hash/reopen races."""
    path = _no_symlink(path)
    if type(limit) is not int or limit < 0:
        raise PendulumError("invalid read ceiling")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags)
    with os.fdopen(fd, "rb") as f:
        stat = os.fstat(f.fileno())
        if stat.st_size > limit or (expected_size is not None and stat.st_size != expected_size):
            raise PendulumError("file size exceeds or differs from pinned bound")
        raw = f.read(limit + 1)
    if len(raw) > limit or (expected_size is not None and len(raw) != expected_size):
        raise PendulumError("file changed size during bounded read")
    if expected_sha is not None and hashlib.sha256(raw).hexdigest() != expected_sha:
        raise PendulumError("file checksum mismatch")
    return raw


def _json_bytes(value):
    return (json.dumps(value, indent=2, sort_keys=True, allow_nan=False) + "\n").encode()


def _write_new(path, value):
    raw = _json_bytes(value)
    with Path(path).open("xb") as f:
        f.write(raw)
        f.flush()
        os.fsync(f.fileno())


def _tree_bytes(root):
    total = 0
    for path in Path(root).rglob("*"):
        if path.is_symlink():
            raise PendulumError("symlink inside evidence directory")
        if path.is_file():
            total += path.stat().st_size
    return total


def _budget_json(root, path, value, cap):
    if _tree_bytes(root) + len(_json_bytes(value)) > cap:
        raise PendulumError("control artifact would exceed total evidence budget")
    _write_new(path, value)


def _no_symlink(path):
    path = Path(path).absolute()
    if any(p.is_symlink() for p in (path, *path.parents)):
        raise PendulumError("symlink path refused")
    return path


def _safe_path(root, relative):
    if not isinstance(relative, str) or len(relative) > 240:
        raise PendulumError("invalid relative path")
    rel = PurePosixPath(relative)
    if rel.is_absolute() or any(x in ("..", ".", "") for x in rel.parts) or "\\" in relative:
        raise PendulumError("unsafe relative path")
    path = _no_symlink(Path(root) / str(rel))
    if not path.is_relative_to(Path(root).absolute()):
        raise PendulumError("path escapes bundle")
    return path


def _hour(hour):
    if not isinstance(hour, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}/\d{2}", hour):
        raise PendulumError("hour must be YYYY-MM-DD/HH")
    try:
        parsed = dt.datetime.strptime(hour, "%Y-%m-%d/%H").replace(tzinfo=dt.timezone.utc)
    except ValueError as exc:
        raise PendulumError("invalid UTC hour") from exc
    return parsed


def _market(value):
    if isinstance(value, bytes):
        if len(value) != 32:
            raise PendulumError("market must be 32 bytes")
        return "0x" + value.hex()
    if not isinstance(value, str) or not re.fullmatch(r"(?:0x)?[0-9a-fA-F]{64}", value):
        raise PendulumError("market must be a 32-byte hex condition id")
    return "0x" + value.removeprefix("0x").lower()


def _token(value):
    if isinstance(value, bytes):
        if len(value) != 32:
            raise PendulumError("token must be 32 bytes")
        return str(int.from_bytes(value, "big"))
    if isinstance(value, bool) or not re.fullmatch(r"\d{1,78}", str(value)):
        raise PendulumError("token must be an unsigned decimal id")
    number = int(value)
    if not 0 <= number < 2 ** 256:
        raise PendulumError("token out of uint256 range")
    return str(number)


def validate_token_pairs(token_pairs):
    if not isinstance(token_pairs, dict) or not 1 <= len(token_pairs) <= 200:
        raise PendulumError("one to 200 explicit token pairs required")
    result, owners = {}, {}
    for market, pair in token_pairs.items():
        market = _market(market)
        if market in result or not isinstance(pair, (list, tuple)) or len(pair) != 2:
            raise PendulumError("duplicate market or invalid binary pair")
        pair = [_token(x) for x in pair]
        if pair[0] == pair[1]:
            raise PendulumError("binary pair must contain distinct tokens")
        for token in pair:
            if token in owners:
                raise PendulumError("token assigned to more than one market")
            owners[token] = market
        result[market] = pair
    return result


def _valid_url(url):
    u = urlparse(url)
    if (u.scheme != "https" or u.hostname not in {"archive.pendulumflow.com", "dl.pendulumflow.com"}
            or u.port not in (None, 443) or u.username or u.password or u.query or u.fragment
            or not u.path.startswith("/v3.1/") or ".." in u.path or "%" in u.path):
        raise PendulumError("download URL outside read-only archive allowlist")
    return url


def _selected_files(manifest, hour, categories):
    """Check every declared category/sub-tag part, not merely each pair present."""
    if manifest.get("hour") != hour or manifest.get("layout_version") not in {"v3.1-pair-3", "v3.1-pair-4"}:
        raise PendulumError("unsupported manifest hour/layout")
    if not isinstance(manifest.get("generation"), str) or not manifest["generation"]:
        raise PendulumError("manifest generation missing")
    if not isinstance(manifest.get("primary_witness"), str) or not manifest["primary_witness"]:
        raise PendulumError("manifest primary recorder missing")
    files = manifest.get("files")
    if not isinstance(files, list) or len(files) > 2000 or any(not isinstance(x, dict) for x in files):
        raise PendulumError("invalid manifest file roster")
    names = [x.get("file") for x in files]
    if any(not isinstance(x, str) for x in names) or len(set(names)) != len(names):
        raise PendulumError("duplicate manifest file names")
    selected = [x for x in files if x.get("category") in categories and x.get("role") in ("lean", "provenance")]
    if not selected or len(selected) > MAX_SELECTED_FILES:
        raise PendulumError("empty/excessive selected file roster")
    parts = manifest.get("layout_split", {}).get("parts")
    if not isinstance(parts, dict):
        raise PendulumError("declared layout parts missing")
    declared = {}
    for key, n in parts.items():
        if not isinstance(key, str) or key.split(".")[0] not in categories:
            continue
        if type(n) is not int or not 1 <= n <= 64:
            raise PendulumError("invalid declared part count")
        declared[key] = n
    seen = collections.defaultdict(set)
    stamp = hour.replace("/", "T")
    for item in selected:
        filename = item.get("file")
        if not re.fullmatch(re.escape(stamp) + r"\.[a-zA-Z0-9_.-]+\.parquet", filename):
            raise PendulumError("unsafe manifest file name")
        category, tag = item["category"], item.get("sub_tag")
        if tag is not None and (not isinstance(tag, str) or not re.fullmatch(r"[a-z0-9_]+(?:-[a-z0-9_]+)*", tag)):
            raise PendulumError("invalid sub-tag")
        key = category + ("." + tag if tag else "")
        n = declared.get(key)
        part = item.get("part")
        if n is None or (n == 1 and part is not None) or (n != 1 and (type(part) is not int or not 1 <= part <= n)):
            raise PendulumError("file part differs from declared layout")
        pair_key = (part, item["role"])
        if pair_key in seen[key]:
            raise PendulumError("duplicate category-part role")
        seen[key].add(pair_key)
        if type(item.get("size")) is not int or not 0 < item["size"] <= DEFAULT_MAX_BYTES:
            raise PendulumError("invalid/oversize manifest file")
        if type(item.get("rows")) is not int or item["rows"] < 0:
            raise PendulumError("invalid declared row count")
        if not re.fullmatch(r"[0-9a-f]{64}", str(item.get("sha256", ""))):
            raise PendulumError("manifest file checksum missing")
    for key, n in declared.items():
        expected = {(p, r) for p in ([None] if n == 1 else range(1, n + 1)) for r in ("lean", "provenance")}
        if seen.get(key) != expected:
            raise PendulumError("declared category part absent/incomplete")
    if set(categories) - {key.split(".")[0] for key in declared}:
        raise PendulumError("requested category missing from layout")
    return selected


def _download(session, url, path, *, limit, expected_size=None, expected_sha=None):
    """No redirects outside the explicit allowlist; incomplete bytes are retained."""
    _valid_url(url)
    if expected_size is not None and (type(expected_size) is not int or not 0 < expected_size <= limit):
        raise PendulumError("declared file exceeds byte limit")
    if expected_sha is not None and not re.fullmatch(r"[0-9a-f]{64}", expected_sha):
        raise PendulumError("invalid declared checksum")
    receipt = {"url": url, "started_utc": _utc_now(), "bytes": 0, "complete": False}
    for redirect in range(4):
        with session.get(url, stream=True, timeout=(8, 30), allow_redirects=False,
                         headers={"Accept-Encoding": "identity"}) as response:
            receipt["status_code"] = response.status_code
            if response.status_code in (301, 302, 303, 307, 308):
                url = _valid_url(response.headers.get("Location", ""))
                continue
            response.raise_for_status()
            length = response.headers.get("Content-Length")
            if length is not None and (not str(length).isdigit() or int(length) > limit):
                raise PendulumError("response exceeds byte limit")
            digest = hashlib.sha256()
            with Path(path).open("xb") as f:
                for block in response.iter_content(64 * 1024):
                    if not block:
                        continue
                    if receipt["bytes"] + len(block) > limit:
                        raise PendulumError("response exceeded streaming byte limit")
                    if expected_size is not None and receipt["bytes"] + len(block) > expected_size:
                        raise PendulumError("response exceeds declared size")
                    f.write(block)
                    digest.update(block)
                    receipt["bytes"] += len(block)
                f.flush()
                os.fsync(f.fileno())
            receipt.update(sha256=digest.hexdigest(), finished_utc=_utc_now(), final_url=url)
            if expected_size is not None and receipt["bytes"] != expected_size:
                raise PendulumError("download size mismatch")
            if expected_sha is not None and receipt["sha256"] != expected_sha:
                raise PendulumError("download checksum mismatch")
            receipt["complete"] = True
            return receipt
    raise PendulumError("too many redirects")


def download_bundle(destination, hours, categories, *, token_pairs, max_bytes=DEFAULT_MAX_BYTES,
                    session=None, token_pair_evidence=None):
    """Acquire selected category pairs, with immutable receipts and no opening state.

    Caller must have pinned token pairs from market metadata. Their mapping is recorded
    separately from the archive's giant daily map, whose checksum is only referenced.
    On failure all bytes and a failure record remain; use a new destination to retry.
    """
    if type(max_bytes) is not int or not 100_000 <= max_bytes <= DEFAULT_MAX_BYTES:
        raise PendulumError("max_bytes outside 100KB..256MB")
    if not isinstance(hours, list) or not 1 <= len(hours) <= MAX_HOURS or len(set(hours)) != len(hours):
        raise PendulumError("one to twelve distinct hours required")
    hours = sorted(hours)
    for hour in hours:
        _hour(hour)
    if (not isinstance(categories, list) or not 1 <= len(categories) <= 8
            or len(set(categories)) != len(categories)
            or any(not isinstance(x, str) or not re.fullmatch(r"[a-z0-9_]+(?:-[a-z0-9_]+)*", x) for x in categories)):
        raise PendulumError("invalid bounded category selection")
    token_pairs = validate_token_pairs(token_pairs)
    control_reserve = min(2_000_000, max_bytes // 4)
    if len(_json_bytes(token_pairs)) + len(_json_bytes(token_pair_evidence)) > control_reserve // 2:
        raise PendulumError("mapping metadata exceeds control reservation")
    root = _no_symlink(destination)
    if root.exists():
        raise PendulumError("destination already exists; evidence is immutable")
    root.mkdir(parents=True)
    record = {"schema": SCHEMA, "status": "acquiring", "started_utc": _utc_now(),
              "max_bytes": max_bytes, "categories": sorted(categories), "hours": [],
              "token_pairs": token_pairs, "token_pairs_sha256": hashlib.sha256(_json_bytes(token_pairs)).hexdigest(),
              "token_pair_evidence": token_pair_evidence,
              "licence": "Pendulum data CC BY-NC 4.0; attribution; commercial use requires separate licence",
              "attribution": "Pendulum Flow, https://archive.pendulumflow.com",
              "limitations": LIMITATIONS, "real_orders": 0, "paid_services": False}
    receipts = []
    owned_session = session is None
    if session is None:
        import requests
        session = requests.Session()
        session.trust_env = False
    # Retain metadata/error room so failure cannot overshoot the evidence budget.
    data_budget = max_bytes - control_reserve
    used = 0
    try:
        plans = []
        for hour in hours:
            directory = root / hour
            directory.mkdir(parents=True)
            stamp = hour.replace("/", "T")
            manifest_name = stamp + ".manifest.json"
            path = directory / manifest_name
            receipt = _download(session, "https://archive.pendulumflow.com/v3.1/" + hour + "/" + manifest_name,
                                path, limit=min(MAX_METADATA_BYTES, data_budget - _tree_bytes(root)))
            used += receipt["bytes"]
            receipt["path"] = str(path.relative_to(root)); receipts.append(receipt)
            _budget_json(root, root / ("receipt-%03d.json" % len(receipts)), receipt, max_bytes)
            manifest = json.loads(path.read_text())
            selected = _selected_files(manifest, hour, categories)
            hour_record = {"hour": hour, "manifest": str(path.relative_to(root)),
                           "manifest_sha256": receipt["sha256"], "generation": manifest["generation"],
                           "layout_version": manifest["layout_version"], "primary_witness": manifest["primary_witness"],
                           "archive_token_map_reference": manifest.get("canonical_token_map"),
                           "absent_fields": manifest.get("absent_fields"), "companions": manifest.get("companions"),
                           "files": []}
            record["hours"].append(hour_record)
            plans.append((hour_record, manifest, selected))
        planned = sum(x["size"] for _, _, selected in plans for x in selected)
        if sum(len(selected) for _, _, selected in plans) > MAX_SELECTED_FILES:
            raise PendulumError("too many selected files across bundle")
        if _tree_bytes(root) + planned + len(plans) * 100_000 > data_budget:
            raise PendulumError("selected category files exceed bundle budget before data download")
        for hour_record, manifest, selected in plans:
            hour = hour_record["hour"]
            for item in selected:
                path = root / hour / item["file"]
                receipt = _download(session, "https://dl.pendulumflow.com/v3.1/" + hour + "/" + item["file"],
                                    path, limit=data_budget - _tree_bytes(root), expected_size=item["size"], expected_sha=item["sha256"])
                used += receipt["bytes"]
                receipt["path"] = str(path.relative_to(root)); receipts.append(receipt)
                _budget_json(root, root / ("receipt-%03d.json" % len(receipts)), receipt, max_bytes)
                hour_record["files"].append({**item, "path": str(path.relative_to(root))})
            verify_name = hour.replace("/", "T") + ".verify_report.json"
            path = root / hour / verify_name
            # Failure to retrieve a publisher report is retained; it does not erase raw files.
            try:
                receipt = _download(session, "https://archive.pendulumflow.com/v3.1/" + hour + "/" + verify_name,
                                    path, limit=min(100_000, data_budget - _tree_bytes(root)))
                used += receipt["bytes"]
                receipt["path"] = str(path.relative_to(root)); receipts.append(receipt)
                _budget_json(root, root / ("receipt-%03d.json" % len(receipts)), receipt, max_bytes)
                verify = json.loads(path.read_text())
                hour_record["publisher_verification"] = {
                    "path": str(path.relative_to(root)), "sha256": receipt["sha256"],
                    "ok": verify.get("ok"), "skipped": verify.get("skipped", []),
                    "names_manifest_sha256": verify.get("manifest_sha256") == hour_record["manifest_sha256"],
                    "generation_matches": verify.get("generation") == hour_record["generation"],
                    "whole_feed_coverage_proven": False}
            except Exception as exc:
                hour_record["publisher_verification"] = {"error": type(exc).__name__ + ": " + str(exc)[:400], "whole_feed_coverage_proven": False}
        record.update(status="complete", completed_utc=_utc_now(), downloaded_bytes=used)
        _budget_json(root, root / "bundle.json", record, max_bytes)
        return record
    except Exception as exc:
        failure = {**record, "status": "failed", "finished_utc": _utc_now(),
                   "error": type(exc).__name__ + ": " + str(exc)[:500], "completed_receipts": receipts}
        _budget_json(root, root / "failure.json", failure, max_bytes)
        raise
    finally:
        if owned_session:
            session.close()


def _number(value, *, size=False, nullable=False):
    if value is None and nullable:
        return None
    if isinstance(value, bool):
        raise PendulumError("boolean is not a price/size")
    try:
        n = Decimal(str(value))
    except (InvalidOperation, ValueError) as exc:
        raise PendulumError("invalid decimal") from exc
    if not n.is_finite() or n < 0 or (not size and n > 1):
        raise PendulumError("price/size out of range")
    return str(n)


def _integer(value, name):
    if type(value) is not int:
        raise PendulumError(name + " must be an integer")
    return value


def _timestamp_ms(value):
    if type(value) is int:
        return value
    if isinstance(value, dt.datetime) and value.tzinfo is not None:
        delta = value.astimezone(dt.timezone.utc) - dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
        if delta.microseconds % 1000:
            raise PendulumError("exchange timestamp exceeds declared ms precision")
        return delta.days * 86_400_000 + delta.seconds * 1000 + delta.microseconds // 1000
    raise PendulumError("timestamp must be UTC-aware datetime or integer milliseconds")


def _levels(value):
    if value is None:
        return None
    if not isinstance(value, list) or len(value) > 20_000:
        raise PendulumError("invalid/excessive depth levels")
    result, seen = [], set()
    for level in value:
        if isinstance(level, dict):
            price, size = level.get("price"), level.get("size")
        elif isinstance(level, (list, tuple)) and len(level) == 2:
            price, size = level
        else:
            raise PendulumError("invalid level")
        price, size = _number(price), _number(size, size=True)
        if Decimal(price) in seen:
            raise PendulumError("duplicate price level")
        seen.add(Decimal(price))
        if Decimal(size) > 0:
            result.append([price, size])
    return result


def normalize_row(row, provenance, token_pairs, hour):
    """Expand one primary recorder row, retaining the mirror's own arrival time."""
    _hour(hour)
    if row.get("row_ordinal") != provenance.get("row_ordinal"):
        raise PendulumError("lean/provenance ordinal mismatch")
    if type(provenance.get("is_primary_copy")) is not bool:
        raise PendulumError("primary-copy flag missing")
    if not provenance["is_primary_copy"]:
        return []
    kind = row.get("event_type")
    if kind not in EVENT_TYPES:
        raise PendulumError("unsupported event type")
    if row.get("asset_id") is None:
        # Market-level creation/resolution messages are retained in raw evidence but
        # cannot initialize a token order book, and are not fabricated into a fill.
        if kind in ("new_market", "market_resolved"):
            return []
        raise PendulumError("token missing on book/quote/trade event")
    market, token = _market(row["market"]), _token(row["asset_id"])
    if market not in token_pairs or token not in token_pairs[market]:
        raise PendulumError("event token does not belong to pinned market pair")
    exchange = _timestamp_ms(row["timestamp"])
    received = exchange + _integer(row.get("recv_lag_ms"), "recv_lag_ms")
    sequence = _integer(provenance.get("sequence"), "sequence")
    ordinal = _integer(row.get("row_ordinal"), "row_ordinal")
    if sequence < 0 or ordinal < 0 or not isinstance(provenance.get("source_witness"), str):
        raise PendulumError("invalid sequence/ordinal/witness")
    event = {"id": f"{hour}:{ordinal}:stored", "hour": hour, "market_id": market, "token_id": token,
             "event_type": kind, "exchange_ms": exchange, "received_ms": received,
             "available_ms": received + 1, "sequence": sequence, "row_ordinal": ordinal,
             "source_witness": provenance["source_witness"], "derived_mirror": False,
             "best_bid": _number(row.get("best_bid"), nullable=True),
             "best_ask": _number(row.get("best_ask"), nullable=True),
             "price": _number(row.get("price"), nullable=True),
             "size": _number(row.get("size"), size=True, nullable=True), "side": row.get("side"),
             "bids": _levels(row.get("bids")), "asks": _levels(row.get("asks")),
             "fee_rate_bps": row.get("fee_rate_bps"),
             "transaction_hash": row.get("transaction_hash").hex() if isinstance(row.get("transaction_hash"), bytes) else row.get("transaction_hash")}
    if kind == "book" and (event["bids"] is None or event["asks"] is None):
        raise PendulumError("book lacks full sides")
    if kind == "price_change" and (event["price"] is None or event["size"] is None or event["side"] not in ("BUY", "SELL")):
        raise PendulumError("price change lacks absolute size/side/price")
    mirror = row.get("mirror_dropped")
    if type(mirror) is not bool:
        raise PendulumError("mirror marker missing")
    result = [event]
    if mirror:
        if kind not in MIRROR_TYPES:
            raise PendulumError("non-book event incorrectly mirror-marked")
        delta_ns = _integer(provenance.get("twin_recv_delta_ns"), "twin_recv_delta_ns")
        delta_seq = _integer(provenance.get("twin_seq_delta"), "twin_seq_delta")
        if delta_ns % 1_000_000:
            raise PendulumError("twin receipt delta violates millisecond format")
        twin = copy.deepcopy(event)
        twin.update(id=f"{hour}:{ordinal}:mirror", token_id=next(x for x in token_pairs[market] if x != token),
                    derived_mirror=True, received_ms=received + delta_ns // 1_000_000,
                    available_ms=received + delta_ns // 1_000_000 + 1, sequence=sequence + delta_seq)
        if twin["sequence"] < 0:
            raise PendulumError("negative reconstructed sequence")
        complement = lambda x: None if x is None else str(Decimal(1) - Decimal(x))
        twin["best_bid"], twin["best_ask"] = complement(event["best_ask"]), complement(event["best_bid"])
        if kind == "price_change":
            twin["price"] = complement(event["price"])
            twin["side"] = "SELL" if event["side"] == "BUY" else "BUY"
        if kind == "book":
            twin["bids"] = [[complement(x), y] for x, y in event["asks"]]
            twin["asks"] = [[complement(x), y] for x, y in event["bids"]]
        result.append(twin)
    return result


def load_bundle_events(bundle, *, market_ids=None, token_ids=None, max_events=MAX_EVENTS):
    """Verify pinned local files, filter before Python materialization, and expand twins."""
    try:
        import pyarrow as pa
        import pyarrow.compute as pc
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise PendulumError("Parquet runtime missing; use .runtime/qlib/bin/python") from exc
    root = _no_symlink(bundle)
    if root.is_file():
        if root.name != "bundle.json":
            raise PendulumError("expected bundle directory or bundle.json")
        root = root.parent
    descriptor = _safe_path(root, "bundle.json")
    info = json.loads(_read_bytes(descriptor, MAX_METADATA_BYTES))
    if info.get("schema") != SCHEMA or info.get("status") != "complete":
        raise PendulumError("bundle is incomplete or unsupported")
    if type(info.get("max_bytes")) is not int or not 100_000 <= info["max_bytes"] <= DEFAULT_MAX_BYTES:
        raise PendulumError("invalid bundle byte ceiling")
    if _tree_bytes(root) > info["max_bytes"]:
        raise PendulumError("total bundle bytes exceed ceiling")
    hours = info.get("hours")
    if (not isinstance(hours, list) or not 1 <= len(hours) <= MAX_HOURS
            or len({x.get("hour") for x in hours}) != len(hours)):
        raise PendulumError("invalid/duplicate bundle hours")
    pairs = validate_token_pairs(info.get("token_pairs"))
    if hashlib.sha256(_json_bytes(pairs)).hexdigest() != info.get("token_pairs_sha256"):
        raise PendulumError("token pair hash mismatch")
    chosen_markets = set(pairs) if market_ids is None else {_market(x) for x in market_ids}
    if not chosen_markets or not chosen_markets <= set(pairs):
        raise PendulumError("selected market lacks pinned pair")
    chosen_tokens = None if token_ids is None else {_token(x) for x in token_ids}
    if chosen_tokens is not None and not chosen_tokens <= {x for m in chosen_markets for x in pairs[m]}:
        raise PendulumError("selected token not in selected market pairs")
    if type(max_events) is not int or not 1 <= max_events <= MAX_EVENTS:
        raise PendulumError("event count limit invalid")
    byte_markets = pa.array([bytes.fromhex(x[2:]) for x in chosen_markets], type=pa.binary())
    events, counts, hour_quality = [], collections.Counter(), []
    all_event_ids = set()
    total_read = 0
    for hr in info.get("hours", []):
        hour = hr["hour"]; _hour(hour)
        manifest_path = _safe_path(root, hr["manifest"])
        manifest_bytes = _read_bytes(manifest_path, MAX_METADATA_BYTES, expected_sha=hr["manifest_sha256"])
        manifest = json.loads(manifest_bytes)
        declared_selected = _selected_files(manifest, hour, info["categories"])
        if (manifest.get("hour") != hour or manifest.get("generation") != hr["generation"]
                or manifest.get("primary_witness") != hr["primary_witness"]):
            raise PendulumError("manifest identity mismatch")
        listed = {x["file"]: x for x in manifest["files"]}
        declared_names = {x["file"] for x in declared_selected}
        supplied_names = [x["file"] for x in hr["files"]]
        if len(set(supplied_names)) != len(supplied_names) or set(supplied_names) != declared_names:
            raise PendulumError("bundle does not contain the complete selected manifest roster")
        units = collections.defaultdict(dict)
        for file in hr["files"]:
            expected = listed.get(file["file"])
            if expected is None or any(file.get(k) != expected.get(k) for k in ("size", "sha256", "rows", "role", "category", "sub_tag", "part")):
                raise PendulumError("bundle file not bound to manifest")
            path = _safe_path(root, file["path"])
            total_read += file["size"]
            if total_read > info["max_bytes"]:
                raise PendulumError("Parquet budget mismatch")
            verified_bytes = _read_bytes(path, info["max_bytes"], expected_sha=file["sha256"], expected_size=file["size"])
            pf = pq.ParquetFile(pa.BufferReader(verified_bytes))
            if pf.metadata.num_rows != file["rows"]:
                raise PendulumError("Parquet row count mismatch")
            key = (file["category"], file.get("sub_tag"), file.get("part"))
            if file["role"] in units[key]:
                raise PendulumError("duplicate unit role")
            units[key][file["role"]] = pf
        seen_ordinals = set()
        for unit in units.values():
            if set(unit) != {"lean", "provenance"}:
                raise PendulumError("missing pair")
            selected = {}
            for batch in unit["lean"].iter_batches(batch_size=50_000):
                col = batch.column(batch.schema.get_field_index("market"))
                if pa.types.is_dictionary(col.type):
                    col = pc.cast(col, pa.binary())
                batch = batch.filter(pc.is_in(col, value_set=byte_markets))
                for row in batch.to_pylist():
                    ordinal = row["row_ordinal"]
                    if ordinal in selected or ordinal in seen_ordinals:
                        raise PendulumError("duplicate selected row ordinal")
                    selected[ordinal] = row
                    if len(selected) + len(events) > max_events:
                        raise PendulumError("selected event budget exceeded")
            if not selected:
                continue
            ordinals = pa.array(list(selected), type=pa.int64())
            matched = set()
            for batch in unit["provenance"].iter_batches(batch_size=50_000):
                col = batch.column(batch.schema.get_field_index("row_ordinal"))
                batch = batch.filter(pc.is_in(col, value_set=ordinals))
                for provenance in batch.to_pylist():
                    ordinal = provenance["row_ordinal"]
                    if ordinal in matched:
                        raise PendulumError("duplicate selected provenance ordinal")
                    matched.add(ordinal)
                    if provenance.get("is_primary_copy") != (provenance.get("source_witness") == hr["primary_witness"]):
                        raise PendulumError("primary recorder flag mismatch")
                    counts["stored_rows_selected"] += 1
                    if not provenance.get("is_primary_copy"):
                        counts["secondary_rows_excluded"] += 1
                    for event in normalize_row(selected[ordinal], provenance, pairs, hour):
                        if chosen_tokens is not None and event["token_id"] not in chosen_tokens:
                            continue
                        if event["id"] in all_event_ids:
                            raise PendulumError("duplicate event id")
                        all_event_ids.add(event["id"])
                        events.append(event)
                        counts[event["event_type"]] += 1
                        counts["mirrors_expanded"] += int(event["derived_mirror"])
                        if len(events) > max_events:
                            raise PendulumError("expanded event budget exceeded")
            if matched != set(selected):
                raise PendulumError("selected lean/provenance rows do not match")
            seen_ordinals.update(selected)
        publisher = _publisher_verification(root, hr, manifest)
        hour_quality.append({"hour": hour, "generation": hr["generation"],
                             "primary_witness": hr["primary_witness"],
                             "publisher_verification": publisher,
                             "absent_fields": hr.get("absent_fields"), "coverage_verified": False})
    events.sort(key=_event_order)
    return {"events": events, "quality": {"schema": SCHEMA, "counts": dict(counts),
            "hours": hour_quality, "markets_requested": sorted(chosen_markets),
            "tokens_observed": sorted({x["token_id"] for x in events}),
            "coverage_verified": False, "external_token_pairs": True,
            "token_pair_evidence": info.get("token_pair_evidence"), "limitations": LIMITATIONS}}


def _publisher_verification(root, hour_record, manifest):
    """A publisher's passing report is useful only if it binds this generation."""
    saved = hour_record.get("publisher_verification") or {}
    if not saved.get("path") or not saved.get("sha256"):
        return {"status": "publisher_report_unavailable", "ok": None,
                "error": saved.get("error"), "whole_feed_coverage_proven": False}
    raw = _read_bytes(_safe_path(root, saved["path"]), 100_000, expected_sha=saved["sha256"])
    report = json.loads(raw)
    generation_matches = report.get("generation") == hour_record["generation"]
    names_manifest = report.get("manifest_sha256") == hour_record["manifest_sha256"]
    embedded = [manifest.get(field, {}).get("verify_check_id") for field in ("mirror_audit", "book_audit")]
    report_hash = hashlib.sha256(raw).hexdigest()
    hash_bound = report_hash in embedded
    bound = generation_matches and (names_manifest or hash_bound)
    status = ("bound_publisher_report_pass" if report.get("ok") is True else "bound_publisher_report_failure") if bound else "unbound_publisher_report"
    checks = report.get("checks") or {}
    skipped = report.get("skipped", [key for key, value in checks.items() if value.get("skipped")])
    return {"status": status, "ok": report.get("ok") if bound else None,
            "publisher_claimed_ok": report.get("ok"), "path": saved["path"], "sha256": report_hash,
            "generation_matches": generation_matches, "report_generation": report.get("generation"),
            "names_manifest_sha256": names_manifest, "manifest_embedded_report_hash_matches": hash_bound,
            "skipped": skipped, "whole_feed_coverage_proven": False,
            "explanation": "A passing bound report covers only checks that ran, not completeness of the venue feed."}


def _event_order(event):
    return (event["available_ms"], event["sequence"], event["row_ordinal"],
            int(event.get("derived_mirror", False)), event.get("id", ""))


def _new_state(token):
    return {"token_id": token, "market_id": None, "best_bid": None, "best_ask": None,
            "quote_received_ms": None, "quote_available_ms": None,
            "depth_initialized": False, "initial_snapshot_received_ms": None,
            "last_depth_received_ms": None, "last_event_received_ms": None,
            "source_witness": None, "hour": None, "last_exchange_ms": None,
            "bids": {}, "asks": {}, "depth_failure": None,
            "quote_failure": None, "last_order_key": None, "diagnostics": set()}


def _top(levels, side):
    return (max(levels) if side == "bids" else min(levels)) if levels else None


def _quote_consistent(state):
    return (state["best_bid"] == _top(state["bids"], "bids")
            and state["best_ask"] == _top(state["asks"], "asks"))


def _apply(state, event):
    received = _integer(event["received_ms"], "received_ms")
    available = _integer(event["available_ms"], "available_ms")
    if available != received + 1:
        raise PendulumError("event availability violates millisecond flooring")
    exchange = _integer(event["exchange_ms"], "exchange_ms")
    kind = event["event_type"]
    if kind not in EVENT_TYPES:
        raise PendulumError("unsupported replay event type")
    if state["market_id"] not in (None, event["market_id"]):
        raise PendulumError("token changed market identity")
    reset_reason = None
    if state["source_witness"] not in (None, event["source_witness"]):
        reset_reason = "recorder_changed_state_reset"
    elif state["hour"] and event["hour"] != state["hour"]:
        separation = (_hour(event["hour"]) - _hour(state["hour"])).total_seconds()
        if separation != 3600:
            reset_reason = "noncontiguous_hour_state_reset"
    if reset_reason:
        token = state["token_id"]
        state.clear(); state.update(_new_state(token))
        state["diagnostics"].add(reset_reason)
    state.update(market_id=event["market_id"], source_witness=event["source_witness"],
                 hour=event["hour"], last_event_received_ms=received)
    previous_exchange = state["last_exchange_ms"]
    if previous_exchange is not None and exchange < previous_exchange:
        state["depth_failure"] = "exchange_time_regression_requires_snapshot"
        state["quote_failure"] = "exchange_time_regression"
        state["diagnostics"].add("exchange_time_regression")
        return
    state["last_exchange_ms"] = exchange
    order_key = (available, event["sequence"], event["row_ordinal"])
    if state["last_order_key"] == order_key:
        raise PendulumError("ambiguous repeated token event order key")
    state["last_order_key"] = order_key
    if kind == "book":
        bids, asks = _levels(event.get("bids")), _levels(event.get("asks"))
        if bids is None or asks is None:
            raise PendulumError("incomplete book")
        state["bids"] = {Decimal(p): Decimal(q) for p, q in bids}
        state["asks"] = {Decimal(p): Decimal(q) for p, q in asks}
        state.update(depth_initialized=True, initial_snapshot_received_ms=received,
                     last_depth_received_ms=received, depth_failure=None, quote_failure=None,
                     quote_received_ms=received, quote_available_ms=available)
        state["best_bid"] = _top(state["bids"], "bids")
        state["best_ask"] = _top(state["asks"], "asks")
    elif kind == "price_change":
        price = Decimal(_number(event.get("price")))
        size = Decimal(_number(event.get("size"), size=True))
        side = event.get("side")
        if side not in ("BUY", "SELL"):
            raise PendulumError("price change side missing")
        if state["depth_initialized"]:
            levels = state["bids" if side == "BUY" else "asks"]
            if size == 0:
                levels.pop(price, None)
            else:
                levels[price] = size  # absolute outstanding quantity, NOT a delta
            state["last_depth_received_ms"] = received
        # Venue BBA carried by the update is independently usable quote evidence.
        for field in ("best_bid", "best_ask"):
            value = _number(event.get(field), nullable=True)
            state[field] = None if value is None else Decimal(value)
        state.update(quote_received_ms=received, quote_available_ms=available, quote_failure=None)
        if state["depth_initialized"] and not _quote_consistent(state):
            state["depth_failure"] = "quote_depth_mismatch_requires_snapshot"
    elif kind == "best_bid_ask":
        for field in ("best_bid", "best_ask"):
            value = _number(event.get(field), nullable=True)
            state[field] = None if value is None else Decimal(value)
        state.update(quote_received_ms=received, quote_available_ms=available, quote_failure=None)
        if state["depth_initialized"] and not _quote_consistent(state):
            state["depth_failure"] = "quote_depth_mismatch_requires_snapshot"
    # Trades/metadata never fabricate a quote or liquidity level.


def _snapshot(state, cutoff, quote_age, depth_age):
    result = {k: v for k, v in state.items() if k not in {"bids", "asks", "last_order_key", "diagnostics"}}
    reasons = list(sorted(state["diagnostics"])) + ["capture_continuity_unverified", "clock_accuracy_unmeasured"]
    bid, ask = state["best_bid"], state["best_ask"]
    qage = None if state["quote_received_ms"] is None else cutoff - state["quote_received_ms"]
    dage = None if state["last_depth_received_ms"] is None else cutoff - state["last_depth_received_ms"]
    quote_valid = True
    if bid is None or ask is None:
        reasons.append("missing_two_sided_quote"); quote_valid = False
    elif not (0 < bid < ask < 1):
        reasons.append("crossed_or_boundary_quote"); quote_valid = False
    if qage is None or qage > quote_age:
        reasons.append("missing_or_stale_quote"); quote_valid = False
    if state["quote_failure"]:
        reasons.append(state["quote_failure"]); quote_valid = False
    depth_valid = quote_valid and state["depth_initialized"]
    if not state["depth_initialized"]:
        reasons.append("no_observed_full_snapshot")
    if dage is None or dage > depth_age:
        reasons.append("missing_or_stale_depth"); depth_valid = False
    if state["depth_failure"]:
        reasons.append(state["depth_failure"]); depth_valid = False
    if state["depth_initialized"] and not _quote_consistent(state):
        reasons.append("quote_depth_mismatch"); depth_valid = False
    result.update(best_bid=None if bid is None else str(bid), best_ask=None if ask is None else str(ask),
                  quote_age_ms=qage, depth_age_ms=dage, quote_valid=quote_valid, depth_valid=depth_valid,
                  coverage_verified=False, executable_fill_proven=False,
                  bids=[[str(p), str(q)] for p, q in sorted(state["bids"].items(), reverse=True)],
                  asks=[[str(p), str(q)] for p, q in sorted(state["asks"].items())],
                  reasons=sorted(set(reasons)))
    return result


def replay_cutoffs(events, cutoffs_ms, *, token_ids=None, max_quote_age_ms=60_000, max_depth_age_ms=60_000):
    """Receipt-ordered states at cutoff instants; all depth is conditional on capture.

    Events rounded down to a millisecond become available at the *next* millisecond.
    No later event is inspected to repair an earlier state. Missing snapshots,
    witness changes, gaps between supplied hours, and regressions are explicit.
    """
    if (type(max_quote_age_ms) is not int or type(max_depth_age_ms) is not int
            or not 0 < max_quote_age_ms <= 3_600_000 or not 0 < max_depth_age_ms <= 3_600_000):
        raise PendulumError("invalid state-age bounds")
    cutoffs = sorted(set(cutoffs_ms))
    if len(cutoffs) > 10_000 or any(type(x) is not int for x in cutoffs):
        raise PendulumError("invalid cutoff list")
    if len(events) > MAX_EVENTS:
        raise PendulumError("event count exceeds replay budget")
    tokens = ({_token(x) for x in token_ids} if token_ids is not None else {x["token_id"] for x in events})
    state = {x: _new_state(x) for x in tokens}
    ordered = sorted(events, key=_event_order)
    result, at, seen_ids = [], 0, set()
    for cutoff in cutoffs:
        while at < len(ordered) and ordered[at]["available_ms"] <= cutoff:
            event = ordered[at]; at += 1
            if event["id"] in seen_ids:
                raise PendulumError("duplicate replay event id")
            seen_ids.add(event["id"])
            if event["token_id"] in state:
                _apply(state[event["token_id"]], event)
        result.append({"cutoff_ms": cutoff, "tokens": {token: _snapshot(value, cutoff, max_quote_age_ms, max_depth_age_ms)
                                                       for token, value in sorted(state.items())}})
    return result
