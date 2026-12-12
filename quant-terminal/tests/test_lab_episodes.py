"""Episode integrity, boundedness and independently checked retained import tests."""
from collections import Counter
import gzip
import hashlib
import io
import json
from pathlib import Path
import struct
import zlib

import pytest

from terminal.prediction_lab import episodes as E
from terminal.prediction_lab.retained import import_retained_capture, read_wjr


def metadata(identifier="test"):
    return {"episode_id": identifier, "data_kind": "synthetic", "provenance": {}, "claims": {}, "limitations": []}


def source_record(identifier="source-1", at=1):
    return {"kind": "source", "id": identifier, "available_ns": at, "received_ns": at, "classification": "fixture"}


def create(tmp_path, rows=None, meta=None):
    destination = tmp_path / "episode"
    E.write_episode(destination, meta or metadata(), rows if rows is not None else [source_record()])
    return destination


def test_roundtrip_deterministic_bytes_and_manifest(tmp_path):
    left, right = tmp_path / "left", tmp_path / "right"
    for destination in (left, right):
        E.write_episode(destination, metadata(), [source_record()])
    assert (left / "records.jsonl.gz").read_bytes() == (right / "records.jsonl.gz").read_bytes()
    assert (left / "manifest.json").read_bytes() == (right / "manifest.json").read_bytes()
    assert list(E.iter_records(left)) == [source_record()]
    assert E.load_manifest(left)["counts"] == {"source": 1}


def test_no_overwrite(tmp_path):
    folder = create(tmp_path)
    before = E.digest(folder / "records.jsonl.gz")
    with pytest.raises(ValueError, match="exists"):
        E.write_episode(folder, metadata(), [])
    assert E.digest(folder / "records.jsonl.gz") == before


def test_changed_artifact_fails_before_records(tmp_path):
    folder = create(tmp_path)
    path = folder / "records.jsonl.gz"
    raw = bytearray(path.read_bytes()); raw[-1] ^= 1; path.write_bytes(raw)
    with pytest.raises(ValueError, match="checksum"):
        next(E.iter_records(folder))


def test_corrupt_manifest_counts_rejected(tmp_path):
    folder = create(tmp_path)
    manifest = json.loads((folder / "manifest.json").read_text())
    manifest["counts"] = {"source": 2}
    (folder / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="counts"):
        E.load_manifest(folder)


@pytest.mark.parametrize("rows,reason", [
    ([source_record(), source_record()], "duplicate"),
    ([source_record(at=2), source_record("second", at=1)], "nonmonotonic"),
    ([{**source_record(), "available_ns": True}], "integer"),
    ([{**source_record(), "received_ns": 2}], "before receipt"),
    ([{**source_record(), "kind": "arbitrary_code"}], "kind"),
    ([{**source_record(), "price": float("nan")}], "JSON compliant"),
])
def test_malformed_input_preserves_failed_attempt(tmp_path, rows, reason):
    with pytest.raises(ValueError, match=reason):
        E.write_episode(tmp_path / "failed", metadata(), rows)
    assert (tmp_path / "failed/FAILURE.json").is_file()
    assert not (tmp_path / "failed/manifest.json").exists()


def test_no_event_cannot_be_relabelled_as_independent_announcement(tmp_path):
    with pytest.raises(ValueError, match="no-event"):
        create(tmp_path, meta={**metadata(), "independent_event_id": "invented"})


def test_rules_hash_is_checked(tmp_path):
    row = {"kind": "contract", "id": "contract", "available_ns": 0, "token_id": "YES",
           "market_id": "m", "outcome": "YES", "rules": "Exact rules", "rules_sha256": "0" * 64}
    with pytest.raises(ValueError, match="rules checksum"):
        create(tmp_path, [row])


def test_unknown_rules_do_not_become_an_inferred_settlement(tmp_path):
    folder = create(tmp_path)
    assert E.load_manifest(folder)["counts"].get("settlement", 0) == 0


def test_symlink_artifact_and_ancestor_rejected(tmp_path):
    folder = create(tmp_path)
    raw = folder / "records.jsonl.gz"
    saved = tmp_path / "saved.gz"; raw.rename(saved); raw.symlink_to(saved)
    with pytest.raises(ValueError, match="symlink"):
        E.load_manifest(folder)
    alias = tmp_path / "alias"; alias.symlink_to(folder, target_is_directory=True)
    with pytest.raises(ValueError, match="symlink"):
        E.load_manifest(alias)


def test_manifest_path_traversal_is_rejected(tmp_path):
    folder = create(tmp_path)
    manifest = json.loads((folder / "manifest.json").read_text())
    manifest["artifacts"]["../outside"] = manifest["artifacts"].pop("records.jsonl.gz")
    (folder / "manifest.json").write_text(json.dumps(manifest))
    with pytest.raises(ValueError, match="requires exactly"):
        E.load_manifest(folder)


def test_expansion_limit_prevents_large_decompression(tmp_path, monkeypatch):
    folder = create(tmp_path)
    monkeypatch.setattr(E, "MAX_EXPANDED", 10)
    with pytest.raises(ValueError, match="bound"):
        E.load_manifest(folder)


def test_record_byte_limit(tmp_path, monkeypatch):
    monkeypatch.setattr(E, "MAX_RECORD", 10)
    with pytest.raises(ValueError, match="expansion"):
        create(tmp_path)


def test_duplicate_and_nonfinite_json_keys_are_rejected():
    with pytest.raises(ValueError, match="duplicate"):
        E.decode(b'{"x":1,"x":2}')
    with pytest.raises(ValueError, match="nonfinite"):
        E.decode(b'{"x":1e1000}')


def test_full_disk_failure_never_publishes_success(tmp_path, monkeypatch):
    original = Path.open
    def fail(path, *args, **kwargs):
        if path.name == "records.jsonl.gz" and args and args[0] == "xb":
            raise OSError(28, "No space left on device")
        return original(path, *args, **kwargs)
    monkeypatch.setattr(Path, "open", fail)
    with pytest.raises(OSError, match="No space"):
        create(tmp_path)
    assert (tmp_path / "episode/FAILURE.json").exists()
    assert not (tmp_path / "episode/manifest.json").exists()


def wjr_fixture(path, rows):
    frames, chain = [], "0" * 64
    for row in rows:
        raw = E.encoded(row)
        packed = zlib.compress(raw)
        sha = hashlib.sha256(raw).digest()
        frames.append(struct.pack(">II", len(packed), len(raw)) + sha + packed)
        chain = hashlib.sha256(bytes.fromhex(chain) + sha).hexdigest()
    end = 8192 + sum(map(len, frames))
    h = {"generation": len(rows), "count": len(rows), "end": end, "capacity": end + 20, "chain": chain}
    head = E.encoded({"value": h, "sha256": hashlib.sha256(E.encoded(h)).hexdigest()})
    path.write_bytes((head + b"\0" * (4096 - len(head))) * 2 + b"".join(frames) + b"\0" * 20)
    return h


def test_independent_wjr_reader_chain_and_compression(tmp_path):
    path = tmp_path / "evidence.wjr"
    header = wjr_fixture(path, [{"kind": "source", "x": 1}, {"kind": "source", "x": 2}])
    rows = list(read_wjr(path, header))
    assert [row[1]["x"] for row in rows] == [1, 2]
    assert [row[0]["sequence"] for row in rows] == [1, 2]
    raw = bytearray(path.read_bytes()); raw[8192 + 8] ^= 1; path.write_bytes(raw)
    with pytest.raises(ValueError, match="checksum"):
        list(read_wjr(path, header))


def test_wjr_rejects_changed_commit(tmp_path):
    path = tmp_path / "evidence.wjr"
    header = wjr_fixture(path, [{"kind": "source"}])
    with pytest.raises(ValueError, match="audited commit"):
        list(read_wjr(path, {**header, "count": 2}))


def test_real_retained_import_preserves_counts_raw_hashes_and_zero_events(tmp_path):
    root = Path(__file__).resolve().parents[1]
    capture = root / "research/news-pce-ready-2026-11-25/experiments/announcement-clean-20261126-repair1/capture"
    if not capture.exists():
        pytest.skip("retained local capture is not bundled with portable unit tests")
    paths = [capture / "evidence.wjr", capture / "freeze.json", capture / "status.json", capture.parent / "review/FINAL-AUDIT.json"]
    before = {path: E.digest(path) for path in paths}
    manifest = import_retained_capture(root, capture, tmp_path / "retained-test")
    assert manifest["episode_id"] == "retained-test"
    assert manifest["counts"] == {"contract": 220, "fee": 110, "book": 31284, "source": 190, "gap": 23}
    assert manifest["claims"]["independent_events"] == manifest["claims"]["live_delay_tests"] == 0
    assert manifest["independent_event_id"] is None
    assert manifest["artifacts"]["records.jsonl.gz"]["bytes"] < 4_000_000
    rows = list(E.iter_records(tmp_path / "retained-test"))
    assert Counter(row["kind"] for row in rows) == manifest["counts"]
    assert len({row["version_id"] for row in rows if row["kind"] == "source"}) == 1
    assert all(row["invalidates_primary_sampled_books"] is False for row in rows if row["kind"] == "gap")
    assert {path: E.digest(path) for path in paths} == before


def test_manifest_snapshot_binding_rejects_replacement(tmp_path):
    folder = create(tmp_path)
    old = E.load_manifest(folder, verify=False)
    changed = {**old, "title": "changed after caller captured metadata"}
    (folder / "manifest.json").write_bytes(E.encoded(changed))
    with pytest.raises(ValueError, match="manifest changed"):
        list(E.iter_records(folder, expected_manifest=old))


def test_compressed_writes_respect_reservation_before_disk_and_keep_failure(tmp_path):
    import random
    rng = random.Random(717)
    # Deliberately incompressible fixture forces a chunk past the small allowance.
    value = ''.join(chr(rng.randrange(33, 127)) for _ in range(20000))
    cap = E.MAX_MANIFEST + E.FAILURE_RESERVE + 200
    folder = tmp_path / "full"
    with pytest.raises(ValueError, match="budget"):
        E.write_episode(folder, metadata(), [{**source_record(), "fixture": value}], max_output_bytes=cap)
    assert sum(path.stat().st_size for path in folder.iterdir()) <= cap
    assert (folder / "records.jsonl.gz").stat().st_size <= 200
    assert (folder / "FAILURE.json").exists()
    assert not (folder / "manifest.json").exists()


def test_output_budget_admits_metadata_and_failure_reserve_first(tmp_path):
    with pytest.raises(ValueError, match="reserve"):
        E.write_episode(tmp_path / "no-room", metadata(), [], max_output_bytes=E.MAX_MANIFEST)
    assert not (tmp_path / "no-room").exists()
