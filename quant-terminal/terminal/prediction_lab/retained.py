"""Read-only compatibility import for the audited repair1 WJR capture.

This adapter reads bytes and independently checks framing/source bindings. It
never imports or executes any retained collector, parser or analysis source.
It is intentionally specific to the audited capture, not a general WJR claim.
"""
from __future__ import annotations

from collections import Counter, OrderedDict
from decimal import Decimal
import base64
import hashlib
import os
from pathlib import Path
import struct
import zlib

from .episodes import bounded_json, decode, digest, encoded, write_episode, integer

AUDIT_SHA = "829174eabadfc351771be4b461da42d8714e3dd8682507359c2a617976b85a51"
JOURNAL_SHA = "6101818e1becdde6b5c392cbd031da965491dffd7d2af3192db56ccca3a700a0"
FREEZE_SHA = "449b461dacbfe0111a4bc3c089b99b789cc96e5dcae27872b0793b5ae52a685e"
MAX_FRAME = 2_500_000
MAX_EXPANDED = 300_000_000


def _contained(root, path):
    path = Path(os.path.normpath(Path(path).absolute()))
    if not path.is_relative_to(root):
        raise ValueError("retained path outside project")
    for candidate in (path, *path.parents):
        if candidate.is_symlink():
            raise ValueError("retained symlink rejected")
    return path


def _stamp(value):
    return integer(value["monotonic_ns"], "monotonic_ns")


def read_wjr(path, expected_header=None):
    """Yield checked refs/objects from a read-only descriptor with bounded decode."""
    path = Path(path)
    with path.open("rb") as source:
        size = path.stat().st_size
        valid = []
        for slot in (0, 1):
            source.seek(slot * 4096)
            try:
                obj = decode(source.read(4096).rstrip(b"\0 "))
                h = obj["value"]
                if hashlib.sha256(encoded(h)).hexdigest() != obj["sha256"]:
                    continue
                for key in ("generation", "end", "count", "capacity"):
                    integer(h[key], key)
                if h["capacity"] != size or not 8192 <= h["end"] <= size or len(bytes.fromhex(h["chain"])) != 32:
                    continue
                valid.append(h)
            except (ValueError, KeyError, TypeError):
                continue
        if not valid:
            raise ValueError("no valid WJR commit header")
        header = max(valid, key=lambda row: row["generation"])
        if expected_header is not None and header != expected_header:
            raise ValueError("WJR header differs from audited commit")
        pos, count, expanded_total, chain = 8192, 0, 0, "0" * 64
        while pos < header["end"]:
            source.seek(pos)
            frame = source.read(40)
            if len(frame) != 40:
                raise ValueError("truncated WJR header")
            n, expanded = struct.unpack(">II", frame[:8])
            expected = frame[8:]
            expanded_total += expanded
            if not 0 < n <= MAX_FRAME or not 0 < expanded <= MAX_FRAME or pos + 40 + n > header["end"]:
                raise ValueError("WJR frame bounds")
            if expanded_total > MAX_EXPANDED or count >= 20_000:
                raise ValueError("WJR expansion bound")
            packed = source.read(n)
            decoder = zlib.decompressobj()
            try:
                raw = decoder.decompress(packed, expanded + 1)
            except zlib.error as exc:
                raise ValueError("corrupt WJR compression") from exc
            if len(raw) != expanded or not decoder.eof or decoder.unused_data or decoder.unconsumed_tail:
                raise ValueError("WJR compressed record invalid")
            if hashlib.sha256(raw).digest() != expected:
                raise ValueError("WJR frame checksum mismatch")
            chain = hashlib.sha256(bytes.fromhex(chain) + expected).hexdigest()
            count += 1
            ref = {"journal": path.name, "offset": pos, "length": 40 + n, "sha256": expected.hex(), "sequence": count}
            yield ref, decode(raw)
            pos += 40 + n
        if count != header["count"] or chain != header["chain"]:
            raise ValueError("WJR final chain/count mismatch")


def _levels(rows, reverse=False):
    if not isinstance(rows, list):
        raise ValueError("raw depth missing")
    result = []
    seen = set()
    for row in rows:
        p, q = Decimal(str(row["price"])), Decimal(str(row["size"]))
        if not p.is_finite() or not q.is_finite() or not 0 <= p <= 1 or q < 0 or p in seen:
            raise ValueError("raw depth invalid")
        seen.add(p)
        if q:
            result.append((p, q))
    return sorted(result, reverse=reverse)


def import_retained_capture(root, capture_path, destination, max_output_bytes=64_000_000):
    root = Path(root).resolve()
    capture = _contained(root, Path(capture_path) if Path(capture_path).is_absolute() else root / capture_path)
    if (capture / "capture").is_dir():
        capture = capture / "capture"
    study = capture.parent
    audit_path = _contained(root, study / "review/FINAL-AUDIT.json")
    freeze_path = _contained(root, capture / "freeze.json")
    journal = _contained(root, capture / "evidence.wjr")
    if digest(audit_path) != AUDIT_SHA or digest(freeze_path) != FREEZE_SHA or digest(journal) != JOURNAL_SHA:
        raise ValueError("capture does not match pinned completed audit/freeze/journal")
    audit, freeze = bounded_json(audit_path), bounded_json(freeze_path)
    status_path = _contained(root, capture / "status.json")
    status = bounded_json(status_path)
    if status.get("status") != "stopped" or status.get("event_selected") is not False:
        raise ValueError("adapter requires stopped audited zero-event capture")
    source_hashes = {}
    for name, expected in freeze["source_hashes"].items():
        source_path = _contained(root, capture / name)
        actual = digest(source_path)
        if actual != expected:
            raise ValueError("frozen source checksum mismatch: " + name)
        source_hashes[str(source_path.relative_to(root))] = actual
    refs = []
    for path in (journal, freeze_path, audit_path, status_path):
        refs.append({"path": str(path.relative_to(root)), "sha256": digest(path), "bytes": path.stat().st_size})
    records, http, counts = [], OrderedDict(), Counter()
    source_classes, raw_counts = Counter(), Counter()
    last_frame = 0
    last_frame_ns = -1
    batch_count, verified_books = 0, 0
    known_tokens = None
    source_generations = set()
    canonical_sources = set()
    first_source_ns = last_source_ns = None

    def http_context(ref):
        saved = http.get(ref["sequence"])
        if saved is None or saved[0] != ref:
            raise ValueError("raw HTTP source reference mismatch")
        return saved[1], saved[2]

    def base(kind, identifier, stamp, ref, received=None):
        row = {"kind": kind, "id": identifier, "available_ns": _stamp(stamp), "utc": stamp["utc"], "source_ref": ref}
        if received is not None:
            row["received_ns"] = _stamp(received)
        return row

    for ref, row in read_wjr(journal, audit["raw_evidence"]["journal_header"]):
        kind = row["kind"]
        counts[kind] += 1
        sequence = ref["sequence"]
        if kind == "http_response":
            body = base64.b64decode(row["body_b64"], validate=True)
            receipt = row["receipt"]
            if len(body) != receipt["bytes"] or hashlib.sha256(body).hexdigest() != receipt["sha256"]:
                raise ValueError("raw HTTP body integrity")
            if receipt.get("status") != 200 or receipt.get("error"):
                raise ValueError("unexpected failed HTTP in audited successful capture")
            http[sequence] = (ref, body, receipt)
            raw_counts["http_responses"] += 1
            while len(http) > 64:
                http.popitem(last=False)
        elif kind == "ws_raw_batch":
            for frame in row["frames"]:
                body = base64.b64decode(frame["body_b64"], validate=True)
                if len(body) != frame["bytes"] or hashlib.sha256(body).hexdigest() != frame["sha256"]:
                    raise ValueError("raw WS body integrity")
                ns = _stamp(frame["received_at"])
                if frame["frame_id"] != last_frame + 1 or ns < last_frame_ns:
                    raise ValueError("raw WS frame ordering")
                last_frame, last_frame_ns = frame["frame_id"], ns
                raw_counts["ws_frames"] += 1
        elif kind == "metadata":
            body, receipt = http_context(row["source_ref"])
            gamma = decode(body)
            market_raw = {str(m["id"]): m for m in gamma["markets"]}
            tokens = set()
            for market in row["registry"]["markets"]:
                market_id = str(market["market_id"])
                raw = market_raw[market_id]
                fee = row["fees"][market_id]
                stamp = fee["available_at"]
                if raw["description"] != market["rule_text"] or hashlib.sha256(market["rule_text"].encode()).hexdigest() != market["rule_sha256"]:
                    raise ValueError("contract raw rules mismatch")
                if str(raw["conditionId"]) != market["condition_id"]:
                    raise ValueError("contract condition mismatch")
                assets = decode(raw["positionIds"]) if isinstance(raw["positionIds"], str) else raw["positionIds"]
                outcomes = decode(raw["outcomes"]) if isinstance(raw["outcomes"], str) else raw["outcomes"]
                mapping = dict(zip([x.upper() for x in outcomes], map(str, assets)))
                if mapping != {"YES": market["yes_asset_id"], "NO": market["no_asset_id"]}:
                    raise ValueError("contract raw token mismatch")
                if fee.get("verified") is not True or fee.get("model") != "polymarket_post_april2026_cash_taker_v1":
                    raise ValueError("unverified fee")
                schedule = raw["feeSchedule"]
                if Decimal(str(schedule["rate"])) != Decimal(fee["rate"]) or Decimal(str(schedule["exponent"])) != Decimal(fee["exponent"]) or schedule.get("takerOnly") is not True or raw.get("feesEnabled") is not fee["fees_enabled"]:
                    raise ValueError("raw fee parameter mismatch")
                keys = ("market_id", "condition_id", "yes_asset_id", "no_asset_id", "protocol", "fees_enabled", "rate", "exponent", "currency", "application")
                # Original fee digest uses ordinary json separators; preserve exactly.
                import json
                if hashlib.sha256(json.dumps({key: fee[key] for key in keys}, sort_keys=True).encode()).hexdigest() != fee["parameters_sha256"]:
                    raise ValueError("original fee digest mismatch")
                trading = "active" if raw.get("acceptingOrders") is True and raw.get("closed") is False else "closed" if raw.get("closed") is True else "unknown"
                for outcome, token in mapping.items():
                    tokens.add(token)
                    records.append({**base("contract", f"contract-{sequence}-{token}", stamp, row["source_ref"], receipt["received_at"]),
                                    "market_id": market_id, "token_id": token, "outcome": outcome,
                                    "rules": market["rule_text"], "rules_sha256": market["rule_sha256"],
                                    "tick_size": market["tick_size"], "min_order_size": market["min_order_size"],
                                    "condition_id": market["condition_id"], "protocol": market["version"],
                                    "trading_status": trading, "question": market["question"],
                                    "resolution_source": market["resolution_source"], "timezone": market["timezone"],
                                    "rule_semantics_verified": False, "exceptional_settlement_verified": False,
                                    "end_date": market["end_date"], "end_date_is_observation_cutoff": False})
                records.append({**base("fee", f"fee-{sequence}-{market_id}", stamp, row["source_ref"], receipt["received_at"]),
                                "market_id": market_id, "condition_id": market["condition_id"], "protocol": market["version"],
                                "model": fee["model"], "verified": True, "fetched_ns": _stamp(fee["fetched_at"]),
                                "valid_until_ns": _stamp(fee["fetched_at"]) + 900_000_000_000 - 1,
                                "parameters": {"rate": fee["rate"], "exponent": fee["exponent"], "currency": "USDC",
                                               "application": "cash_both_sides_no_share_withholding", "quantum": "0.00001",
                                               "rounding": "ROUND_HALF_UP", "sub_quantum_zero": True,
                                               "rounding_mode_verified": False, "match_fragmentation_known": False},
                                "evidence": fee})
            if len(tokens) != 22 or (known_tokens is not None and tokens != known_tokens):
                raise ValueError("registry membership changed")
            known_tokens = tokens
        elif kind == "book_batch":
            if row.get("error"):
                raise ValueError("unexpected failed batch in audited capture")
            body, receipt = http_context(row["source_ref"])
            raw_list = decode(body)
            raw_books = {str(x["asset_id"]): x for x in raw_list}
            rows = row["rows"]
            if len(rows) != 22 or len(raw_list) != 22 or set(raw_books) != known_tokens or {x["token_id"] for x in rows} != known_tokens:
                raise ValueError("batch membership mismatch")
            batch_count += 1
            for book in rows:
                token = book["token_id"]
                raw = raw_books[token]
                if book["valid"] is not True or raw["market"] != book["condition_id"] or raw["version"] != book["protocol"]:
                    raise ValueError("book identity/validity mismatch")
                for side in ("bids", "asks"):
                    if _levels(raw[side], side == "bids") != _levels(book[side], side == "bids"):
                        raise ValueError("book raw depth mismatch")
                if Decimal(raw["tick_size"]) != Decimal(book["tick_size"]) or Decimal(raw["min_order_size"]) != Decimal(book["min_order_size"]):
                    raise ValueError("book raw constraints mismatch")
                if book["received_at"] != receipt["received_at"] or book["parse_completed_at"] != row["available_at"]:
                    raise ValueError("book receipt/readiness mismatch")
                verified_books += 1
                records.append({**base("book", f"book-{sequence}-{token}", row["available_at"], row["source_ref"], receipt["received_at"]),
                                "market_id": book["market_id"], "token_id": token,
                                "bids": book["bids"], "asks": book["asks"], "valid": True,
                                "tick_size": book["tick_size"], "min_order_size": book["min_order_size"],
                                "condition_id": book["condition_id"], "protocol": book["protocol"],
                                "provider_timestamp_ms": book["provider_timestamp_ms"], "provider_clock_verified": False,
                                "batch_id": f"batch-{sequence}", "coverage": "sampled_independent_full_book",
                                "continuous": False, "atomic_cross_asset": False, "actual_fill": False})
        elif kind == "forecast_version":
            body, receipt = http_context(row["source_ref"])
            canonical = hashlib.sha256(encoded(decode(body))).hexdigest()
            if canonical != row["value"]["canonical_body_sha256"] or row["received_at"] != receipt["received_at"]:
                raise ValueError("source canonical body/receipt mismatch")
            source_classes[row["classification"]] += 1
            source_generations.add(row["value"]["generated_at"])
            canonical_sources.add(canonical)
            ns = _stamp(receipt["received_at"])
            first_source_ns = ns if first_source_ns is None else first_source_ns
            last_source_ns = ns
            records.append({**base("source", f"source-{sequence}", row["ready_at"], row["source_ref"], receipt["received_at"]),
                            "source_url": receipt["url"], "source_id": receipt["url"], "version_id": row["value"]["generated_at"], "headers": receipt["headers"],
                            "body_sha256": receipt["sha256"], "canonical_body_sha256": canonical,
                            "classification": row["classification"], "version": row["value"],
                            "first_publication_verified": False, "original_version_verified": False})
        elif kind in {"book_gap", "ws_gap"}:
            stamp = row.get("at")
            if stamp is not None:
                records.append({**base("gap", f"gap-{sequence}", stamp, ref),
                                "scope": "ws_diagnostic_only", "reason": row.get("reason", row.get("reasons")),
                                "tokens": row.get("tokens", []), "invalidates_primary_sampled_books": False})
        elif kind == "event":
            raise ValueError("unexpected announcement in pinned zero-event capture")
    if batch_count != 1422 or verified_books != 31284 or counts["forecast_version"] != 190 or counts["metadata"] != 10:
        raise ValueError("retained counts differ from audited capture")
    if raw_counts != {"http_responses": 1622, "ws_frames": 45784}:
        raise ValueError("raw verified counts mismatch")
    for source_ref in refs:
        if digest(_contained(root, root / source_ref["path"])) != source_ref["sha256"]:
            raise ValueError("source changed during import")
    for source_name, checksum in source_hashes.items():
        if digest(_contained(root, root / source_name)) != checksum:
            raise ValueError("frozen source changed during import")
    records.sort(key=lambda record: (record["available_ns"], record["id"]))
    metadata = {"episode_id": Path(destination).name, "data_kind": "recorded", "independent_event_id": None,
                "title": "NYC forecast monitoring: no new announcement", "time_basis": "local_session_monotonic_ns",
                "source_session": "announcement-clean-20261126-repair1-batch",
                "provenance": {"adapter": "repair1-wjr-v1", "source_capture_id": "announcement-clean-20261126-repair1", "sources": refs, "frozen_source_hashes": source_hashes,
                               "source_integrity": "pinned_audit_freeze_journal_and_raw_refs_verified",
                               "raw_sources_embedded": False, "normalized_only_portable": True,
                               "journal_records": sum(counts.values()), "journal_counts": dict(counts), "raw_verified": dict(raw_counts)},
                "claims": {"observed_events": 0, "independent_events": 0, "actual_fills": 0, "real_orders": 0,
                           "book_batches": batch_count, "verified_books": verified_books, "source_observations": 190,
                           "source_generations": len(source_generations), "unique_canonical_source_bodies": len(canonical_sources),
                           "source_classifications": dict(source_classes), "source_receipt_span_ns": last_source_ns - first_source_ns,
                           "first_publication_verified": False, "continuous_books": False, "settlement_verified": False,
                           "live_delay_tests": 0, "profit_established": False},
                "limitations": ["No qualifying announcement; baseline repeats are not event tests.",
                                "Two-second delivered snapshots are not continuous or atomic venue coverage.",
                                "Normalized records reference local retained raw evidence; standalone export is not the complete raw capture.",
                                "Exact rules are retained but exceptional resolution semantics are not certified.",
                                "Fees retain reference rounding; actual fragmentation and own fills remain unknown.",
                                "No settlement, probability calibration, first-publication proof or profitable strategy."]}
    return write_episode(destination, metadata, records, max_output_bytes=max_output_bytes)
