"""Storage budget, content deduplication and safe normalized archive tests."""
import hashlib
import io
from pathlib import Path
import tarfile

import pytest

from terminal.prediction_lab.episodes import write_episode, load_manifest, digest
from terminal.prediction_lab.storage import (storage_ledger, capacity_projection, put_object, read_object,
                                           append_receipt, archive_episode, restore_episode)


def make_episode(folder):
    return write_episode(folder, {"episode_id": "fixture", "data_kind": "synthetic"},
                         [{"kind": "source", "id": "one", "available_ns": 1}])


def test_nested_roots_counted_once_with_sparse_reservations(tmp_path):
    nested = tmp_path / "nested"; nested.mkdir()
    (nested / "data").write_bytes(b"abc")
    (nested / "pending.tmp").write_bytes(b"1234")
    (nested / "copy.tar").write_bytes(b"12345")
    with (nested / "capacity.reserve").open("wb") as file:
        file.truncate(10000)
    report = storage_ledger([tmp_path, nested], 10012)
    assert report["used_bytes"] == 10012
    assert report["categories"] == {"retained": 3, "temporary": 4, "archives": 5, "reservations": 10000}
    assert report["headroom_bytes"] == 0


def test_ledger_refuses_links(tmp_path):
    (tmp_path / "link").symlink_to(tmp_path / "missing")
    with pytest.raises(ValueError, match="symlink"):
        storage_ledger([tmp_path])


def test_capacity_projection_reports_unsustainable_rate():
    report = capacity_projection(28375750, 2853.482453791, 30, existing_bytes=1973760010, cap_bytes=2000000000)
    assert report["fits"] is False
    assert 25_000_000_000 < report["projected_new_bytes"] < 26_000_000_000


def test_content_deduplicates_but_every_receipt_retained(tmp_path):
    first = put_object(tmp_path, b"same news")
    second = put_object(tmp_path, b"same news")
    assert first["deduplicated"] is False and second["deduplicated"] is True
    assert first["path"] == second["path"]
    for i in range(2):
        append_receipt(tmp_path, {"id": f"observation-{i}", "body_sha256": first["sha256"], "received_ns": i})
    assert len(list((tmp_path / "objects").iterdir())) == 1
    assert len(list((tmp_path / "receipts").iterdir())) == 2
    assert read_object(tmp_path, first["sha256"]) == b"same news"


def test_duplicate_receipt_rejected_without_overwrite(tmp_path):
    obj = put_object(tmp_path, b"body")
    receipt = {"id": "first", "body_sha256": obj["sha256"]}
    append_receipt(tmp_path, receipt)
    with pytest.raises(ValueError, match="duplicate"):
        append_receipt(tmp_path, {**receipt, "received_ns": 99})


def test_budget_fails_before_object_write(tmp_path):
    with pytest.raises(ValueError, match="budget"):
        put_object(tmp_path, b"body", cap_bytes=1)
    assert not list((tmp_path / "objects").glob("*.gz"))


def test_modified_deduplicated_object_is_not_reused(tmp_path):
    obj = put_object(tmp_path, b"body")
    (tmp_path / obj["path"]).write_bytes(b"bad")
    with pytest.raises(ValueError, match="corrupt"):
        put_object(tmp_path, b"body")


def test_no_receipt_for_missing_object(tmp_path):
    with pytest.raises(FileNotFoundError):
        append_receipt(tmp_path, {"id": "one", "body_sha256": "a" * 64})
    assert not (tmp_path / "receipts/one.json").exists()


def test_archive_restores_exact_normalized_bytes_without_mutation(tmp_path):
    episode = tmp_path / "original"
    make_episode(episode)
    before = {name: digest(episode / name) for name in ("manifest.json", "records.jsonl.gz")}
    saved = archive_episode(episode, tmp_path / "episode.tar")
    result = restore_episode(tmp_path / "episode.tar", tmp_path / "restored")
    assert saved["external_raw_evidence_included"] is False
    assert result["raw_source_authenticity_rechecked"] is False
    assert load_manifest(episode) == load_manifest(tmp_path / "restored")
    for name, sha in before.items():
        assert digest(episode / name) == digest(tmp_path / "restored" / name) == sha


def test_deterministic_archives(tmp_path):
    episode = tmp_path / "episode"; make_episode(episode)
    archive_episode(episode, tmp_path / "a.tar")
    archive_episode(episode, tmp_path / "b.tar")
    assert (tmp_path / "a.tar").read_bytes() == (tmp_path / "b.tar").read_bytes()


@pytest.mark.parametrize("member_name,link", [("../escape", False), ("manifest.json", True), ("/absolute", False)])
def test_unsafe_archive_rejected_before_restore(tmp_path, member_name, link):
    archive = tmp_path / "unsafe.tar"
    with tarfile.open(archive, "w:") as file:
        info = tarfile.TarInfo(member_name)
        if link:
            info.type = tarfile.SYMTYPE; info.linkname = "../elsewhere"
        else:
            info.size = 1
        file.addfile(info, None if link else io.BytesIO(b"x"))
    with pytest.raises(ValueError, match="unsafe"):
        restore_episode(archive, tmp_path / "restore")
    assert not (tmp_path / "restore").exists()


def test_restore_budget_and_overwrite_rejected(tmp_path):
    episode = tmp_path / "episode"; make_episode(episode)
    archive_episode(episode, tmp_path / "episode.tar")
    with pytest.raises(ValueError, match="budget"):
        restore_episode(tmp_path / "episode.tar", tmp_path / "restore", cap_bytes=1)
    with pytest.raises(ValueError, match="exists"):
        restore_episode(tmp_path / "episode.tar", episode)
