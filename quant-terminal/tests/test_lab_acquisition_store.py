"""Fault and preservation tests for the acquisition segment store."""
import errno
import gzip
import hashlib
import json
import os
from pathlib import Path
import shutil
from types import SimpleNamespace

import pytest

from terminal.prediction_lab import acquisition_store as S


OPTIONS = dict(cap_bytes=2_000_000, reserve_bytes=20_000,
               disk_floor_bytes=0, segment_bytes=16_000)


def writer(path, **options):
    return S.SegmentStore(path, **{**OPTIONS, **options})


def test_exact_binary_body_and_nested_record_roundtrip(tmp_path):
    body = bytes(range(256)) * 40
    record = {"id": "book:1", "stream": "books", "slot": 1,
              "received_utc_ns": 20, "received_monotonic_ns": 10,
              "headers": {"ETag": '"odd\\text"'}, "valid": False}
    with writer(tmp_path) as store:
        receipt = store.append(record, body)
        assert receipt["durable"] and receipt["sequence"] == 1
    rows = list(S.iter_records(tmp_path))
    assert rows[0]["raw_body"] == body
    assert rows[0]["record"] == record
    assert rows[0]["frame_sha256"] == receipt["frame_sha256"]


def test_source_dedup_retains_every_distinct_receipt(tmp_path):
    body = b'{"same":"version"}' * 1_000
    with writer(tmp_path) as store:
        first = store.append({"id": "source-1", "slot": 1, "stream": "source"}, body, deduplicate=True)
        second = store.append({"id": "source-2", "slot": 2, "stream": "source"}, body, deduplicate=True)
        assert first["object_bytes_added"] > 0 and second["object_bytes_added"] == 0
    assert len(list((tmp_path / "objects").glob("*.gz"))) == 1
    rows = list(S.iter_records(tmp_path))
    assert len(rows) == 2 and [row["raw_body"] for row in rows] == [body, body]
    assert all(row["raw_body"] is None for row in S.iter_records(tmp_path, include_body=False))


def test_duplicate_and_out_of_order_refused_across_restart(tmp_path):
    with writer(tmp_path) as store:
        store.append({"id": "book-5", "slot": 5, "stream": "books"})
    with writer(tmp_path) as store:
        with pytest.raises(ValueError, match="duplicate record"):
            store.append({"id": "book-5", "slot": 6, "stream": "books"})
        for slot in (4, 5):
            with pytest.raises(ValueError, match="reordered slot"):
                store.append({"id": "new-" + str(slot), "slot": slot, "stream": "books"})
        store.append({"id": "source-0", "slot": 0, "stream": "source"})
        store.append({"id": "book-6", "slot": 6, "stream": "books"})
    assert len(list(S.iter_records(tmp_path))) == 3


def test_partial_last_header_preserved_and_gap_is_durable(tmp_path):
    with writer(tmp_path) as store:
        store.append({"id": "good"}, b"response")
    segment = next((tmp_path / "segments").iterdir())
    with segment.open("ab") as output:
        output.write(b"PMA1\x00\x00\x00")
    damaged = segment.read_bytes()
    with pytest.raises(S.StoreCorrupt, match="incomplete"):
        list(S.iter_records(tmp_path))
    with writer(tmp_path) as store:
        assert len(store.recovery_events) == 1
        store.append({"id": "later"}, b"new")
    assert segment.read_bytes() == damaged
    rows = list(S.iter_records(tmp_path))
    assert [row["record"]["id"] for row in rows if row["record"].get("kind") != "storage_gap"] == ["good", "later"]
    assert sum(row["record"].get("kind") == "storage_gap" for row in rows) == 1
    with writer(tmp_path) as store:
        assert not store.recovery_events
    assert len(list(S.iter_records(tmp_path))) == 3


def test_partial_frame_body_preserved_without_invented_receipt(tmp_path):
    with writer(tmp_path) as store:
        store.append({"id": "good"}, b"first")
        store.append({"id": "uncommitted"}, os.urandom(1000))
    segment = next((tmp_path / "segments").iterdir())
    raw = segment.read_bytes()
    segment.write_bytes(raw[:-13])
    truncated = segment.read_bytes()
    with writer(tmp_path) as store:
        assert store.sequence == 2  # good frame plus explicit recovery gap
    assert segment.read_bytes() == truncated
    assert "uncommitted" not in [row["record"]["id"] for row in S.iter_records(tmp_path)]


def test_complete_frame_corruption_fails_closed_unchanged(tmp_path):
    with writer(tmp_path) as store:
        store.append({"id": "good"}, os.urandom(1000))
    segment = next((tmp_path / "segments").iterdir())
    raw = bytearray(segment.read_bytes()); raw[-12] ^= 1
    segment.write_bytes(raw)
    before = bytes(raw)
    with pytest.raises(S.StoreCorrupt):
        writer(tmp_path)
    assert segment.read_bytes() == before
    assert not list((tmp_path / "recoveries").iterdir())


def test_corrupt_recovery_annotation_cannot_hide_complete_data(tmp_path):
    with writer(tmp_path) as store:
        store.append({"id": "good"})
    segment = next((tmp_path / "segments").iterdir())
    with segment.open("ab") as output: output.write(b"x")
    with writer(tmp_path): pass
    annotation = next((tmp_path / "recoveries").glob("*.json"))
    data = json.loads(annotation.read_text()); data["committed_bytes"] -= 1
    annotation.write_text(json.dumps(data))
    with pytest.raises(S.StoreCorrupt, match="annotation mismatch"):
        list(S.iter_records(tmp_path))


def test_forged_recovery_cannot_discard_whole_valid_trailing_frame(tmp_path):
    with writer(tmp_path) as store:
        first = store.append({"id": "first"})
        store.append({"id": "second"})
    segment = next((tmp_path / "segments").iterdir())
    raw = segment.read_bytes(); cutoff = first["stored_bytes"]
    annotation = {"schema": S.SCHEMA + "/recovery", "segment": segment.name,
                  "committed_bytes": cutoff, "tail_bytes": len(raw) - cutoff,
                  "tail_sha256": hashlib.sha256(raw[cutoff:]).hexdigest(),
                  "segment_sha256": hashlib.sha256(raw).hexdigest(),
                  "gap_id": "storage-recovery-" + hashlib.sha256(raw).hexdigest()}
    (tmp_path / "recoveries" / (segment.name + ".json")).write_text(json.dumps(annotation))
    with pytest.raises(S.StoreCorrupt, match="cannot hide a complete"):
        list(S.iter_records(tmp_path))


def test_segment_rotation_and_missing_segment_detected(tmp_path):
    with writer(tmp_path, segment_bytes=1024) as store:
        for index in range(4):
            store.append({"id": str(index)}, os.urandom(600))
    segments = sorted((tmp_path / "segments").iterdir())
    assert len(segments) == 4
    assert len(list(S.iter_records(tmp_path))) == 4
    segments[1].rename(tmp_path / "preserved-moved-segment")
    with pytest.raises(S.StoreCorrupt, match="missing or reordered"):
        list(S.iter_records(tmp_path))


def test_capacity_keeps_diagnostic_headroom(tmp_path):
    with writer(tmp_path, cap_bytes=10_000, reserve_bytes=3_000) as store:
        while True:
            try:
                store.append({"id": "large-" + str(store.sequence)}, os.urandom(1200))
            except S.StorageFull:
                break
        count = store.sequence
        store.append({"id": "capacity-stop", "kind": "storage_stop"}, diagnostic=True)
        assert store.sequence == count + 1
        assert S.stats(tmp_path)["used_bytes"] <= 10_000


def test_unexpected_external_bytes_count_toward_cap(tmp_path):
    with writer(tmp_path, cap_bytes=10_000, reserve_bytes=3_000) as store:
        (tmp_path / "status-and-log").write_bytes(b"x" * 7000)
        with pytest.raises(S.StorageFull):
            store.append({"id": "blocked"})
        assert store.sequence == 0


def test_disk_floor_refuses_new_data_without_success(tmp_path, monkeypatch):
    with writer(tmp_path, disk_floor_bytes=1000) as store:
        monkeypatch.setattr(S.shutil, "disk_usage", lambda path: SimpleNamespace(free=1000))
        with pytest.raises(S.StorageFull, match="disk free floor"):
            store.append({"id": "no-space"}, b"data")
        assert store.sequence == 0


def test_failed_fsync_never_returns_success_and_writer_poisoned(tmp_path, monkeypatch):
    with writer(tmp_path) as store:
        real_fsync = S.os.fsync
        def fail(fd): raise OSError(errno.ENOSPC, "synthetic full disk")
        monkeypatch.setattr(S.os, "fsync", fail)
        with pytest.raises(OSError, match="synthetic full disk"):
            store.append({"id": "fsync-failure"})
        assert store.sequence == 0 and store.poisoned
        with pytest.raises(RuntimeError, match="requires recovery"):
            store.append({"id": "no-second-write"})
        monkeypatch.setattr(S.os, "fsync", real_fsync)


def test_partial_dedup_object_preserved_then_same_body_can_be_captured(tmp_path, monkeypatch):
    body = b"a response" * 1000
    with writer(tmp_path) as store:
        real_fsync = S.os.fsync
        monkeypatch.setattr(S.os, "fsync", lambda fd: (_ for _ in ()).throw(OSError(errno.ENOSPC, "full")))
        with pytest.raises(OSError):
            store.append({"id": "missing-receipt"}, body, deduplicate=True)
        monkeypatch.setattr(S.os, "fsync", real_fsync)
    original = next((tmp_path / "objects").glob("*.partial")).read_bytes()
    with writer(tmp_path) as store:
        assert len(store.recovery_events) == 1
        store.append({"id": "new-receipt"}, body, deduplicate=True)
    preserved = next((tmp_path / "recoveries").glob("object-*.partial"))
    assert preserved.read_bytes() == original
    rows = list(S.iter_records(tmp_path))
    assert rows[-1]["raw_body"] == body
    assert not any(row["record"]["id"] == "missing-receipt" for row in rows)


def test_single_writer_lock_and_policy_binding(tmp_path):
    with writer(tmp_path):
        with pytest.raises(BlockingIOError):
            writer(tmp_path)
    with pytest.raises(S.StoreCorrupt, match="policy changed"):
        writer(tmp_path, cap_bytes=3_000_000)


def test_symlink_and_hardlink_refused(tmp_path):
    real = tmp_path / "real"; real.mkdir()
    link = tmp_path / "alias"; link.symlink_to(real, target_is_directory=True)
    with pytest.raises(S.StoreCorrupt, match="symlink"):
        writer(link)
    with writer(real) as store:
        store.append({"id": "good"})
    segment = next((real / "segments").iterdir())
    os.link(segment, tmp_path / "hardlink")
    with pytest.raises(S.StoreCorrupt, match="one link"):
        writer(real)


def test_response_and_json_bombs_refused(tmp_path):
    with writer(tmp_path) as store:
        with pytest.raises(ValueError, match="bounded bytes"):
            store.append({"id": "too-big"}, b"x" * (S.MAX_BODY + 1))
        with pytest.raises(ValueError, match="record byte bound"):
            store.append({"id": "big-json", "data": "x" * S.MAX_RECORD})
        with pytest.raises(ValueError):
            store.append({"id": "nan", "bad": float("nan")})
    with pytest.raises(S.StoreCorrupt, match="size or termination"):
        S._unpack(gzip.compress(b"x" * 100_000), 10)


def test_bounded_backup_roundtrip_preserves_exact_evidence(tmp_path):
    source = tmp_path / "source"; restored = tmp_path / "restored"
    with writer(source) as store:
        store.append({"id": "receipt"}, bytes(range(256)), deduplicate=True)
        store.append({"id": "book"}, b"book-body")
    before = {str(p.relative_to(source)): hashlib.sha256(p.read_bytes()).hexdigest()
              for p in source.rglob("*") if p.is_file()}
    shutil.copytree(source, restored)
    assert [{**row, "raw_body": row["raw_body"]} for row in S.iter_records(source)] == list(S.iter_records(restored))
    assert before == {str(p.relative_to(restored)): hashlib.sha256(p.read_bytes()).hexdigest()
                      for p in restored.rglob("*") if p.is_file()}


def test_object_corruption_refused_on_restart(tmp_path):
    with writer(tmp_path) as store:
        store.append({"id": "source"}, b"original", deduplicate=True)
    path = next((tmp_path / "objects").glob("*.gz"))
    path.write_bytes(gzip.compress(b"different", mtime=0))
    with pytest.raises(S.StoreCorrupt):
        writer(tmp_path)


def test_unknown_future_fields_preserved_without_claims(tmp_path):
    record = {"id": "sample", "source_published_ns": 1, "received_ns": 2,
              "parsed_ns": 3, "future_field": {"unknown": [False, None, "x"]}}
    with writer(tmp_path) as store: store.append(record)
    assert list(S.iter_records(tmp_path))[0]["record"] == record
