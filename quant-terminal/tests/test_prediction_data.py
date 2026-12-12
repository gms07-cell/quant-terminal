"""Fixtures establish acquisition correctness, not historical trading evidence."""
from datetime import datetime, timezone
import hashlib
import json
from urllib.parse import parse_qs, urlparse

import pytest

from terminal.prediction_data import (
    ArchiveClient, DATA, FLOOR, acquisition_spec, asset_ids, eligible,
    ingest, load_dataset, normalize_history, select_markets,
)

NOW = datetime(2026, 11, 23, 16, tzinfo=timezone.utc)


def market(mid="1", closed=True, event="10"):
    return {"id": mid, "version": "v1", "conditionId": "0x" + mid.zfill(64),
            "createdAt": "2026-01-02T00:00:00Z", "startDate": "2026-01-03T00:00:00Z",
            "endDate": "2026-02-03T00:00:00Z", "closedTime": "2026-02-03T01:00:00Z" if closed else None,
            "closed": closed, "outcomes": '["Yes","No"]', "clobTokenIds": json.dumps([mid + "00", mid + "01"]),
            "events": [{"id": event}], "outcomePrices": '["1","0"]' if closed else '["0.4","0.6"]'}


def test_ids_select_protocol_and_reject_ambiguous_binary():
    m = market()
    assert asset_ids(m) == ["100", "101"]
    m.update(version="v2", positionIds=["900", "901"])
    assert asset_ids(m) == ["900", "901"]
    m["positionIds"] = ["900", "900"]
    with pytest.raises(ValueError, match="distinct"):
        asset_ids(m)


def test_cohort_bounds_and_duration_do_not_use_result():
    m = market()
    assert eligible(m)[0]
    m["outcomePrices"] = '["0","1"]'
    assert eligible(m)[0]
    m["createdAt"] = "2025-12-31T23:59:59Z"
    assert not eligible(m)[0]
    m["createdAt"] = "2026-01-02T00:00:00Z"
    m["endDate"] = "2026-01-04T00:00:00Z"
    assert eligible(m)[1] == "advertised_duration_below_7_days"


def test_selection_is_outcome_invariant_deterministic_and_event_unique():
    rows = [market(str(i), bool(i % 2), str(i // 2)) for i in range(1, 41)]
    chosen, _ = select_markets(rows, 10)
    for row in rows:
        row["outcomePrices"], row["volumeNum"] = '["0","1"]', 999999999
    again, _ = select_markets(list(reversed(rows)), 10)
    assert [m["id"] for m in chosen] == [m["id"] for m in again]
    assert len({m["events"][0]["id"] for m in chosen}) == len(chosen) == 10
    assert {m["closed"] for m in chosen} == {True, False}


def test_history_separates_special_points_bounds_gaps_and_conflicts():
    rows = [
        {"timestamp": FLOOR - 1, "price": .4, "resolution_seconds": 10800},
        {"timestamp": FLOOR, "price": .4, "resolution_seconds": 10800},
        {"timestamp": FLOOR, "price": .5, "resolution_seconds": 10800},
        {"timestamp": FLOOR + 10800, "price": .4, "resolution_seconds": 10800},
        {"timestamp": FLOOR + 86400, "price": .5, "resolution_seconds": 10800},
        {"timestamp": FLOOR + 172800, "price": 1, "resolution_seconds": 0},
        {"timestamp": FLOOR + 216000, "price": float("nan"), "resolution_seconds": 10800},
        {"timestamp": FLOOR + 216001, "price": .5},
        {"timestamp": FLOOR + 216002, "price": True, "resolution_seconds": 10800},
    ]
    history, special, coverage = normalize_history(rows, until=FLOOR + 200000)
    assert [p["timestamp"] for p in history] == [FLOOR + 10800, FLOOR + 86400]
    assert len(special) == 1 and special[0]["price"] == 1
    assert coverage["gaps_over_12_hours"] == 1
    assert coverage["rejected_or_duplicate_counts"]["conflicting_duplicate_timestamp"] == 1
    assert coverage["rejected_or_duplicate_counts"]["invalid_values"] == 3
    assert not coverage["usable_for_screening"]


def test_pagination_records_both_pages_and_checks_cursor(tmp_path):
    seen = []
    def transport(url):
        query = parse_qs(urlparse(url).query)
        seen.append(query)
        payload = {"data": [{"timestamp": FLOOR + len(seen), "price": .5, "resolution_seconds": 10800}],
                   "pagination": {"next_cursor": "next" if len(seen) == 1 else None, "has_more": len(seen) == 1}}
        return 200, json.dumps(payload).encode(), {}
    client = ArchiveClient(tmp_path, transport=transport)
    rows, refs = client.history("123")
    assert len(rows) == len(refs) == 2
    assert seen[1]["cursor"] == ["next"]
    assert seen[1]["token_id"] == ["123"]
    for record in client.requests:
        assert hashlib.sha256((tmp_path / record["response_path"]).read_bytes()).hexdigest() == record["sha256"]


@pytest.mark.parametrize("pagination", [{"has_more": True}, {"has_more": True, "next_cursor": "same"}])
def test_incomplete_or_looping_pagination_is_never_complete(tmp_path, pagination):
    raw = json.dumps({"data": [], "pagination": pagination}).encode()
    client = ArchiveClient(tmp_path, transport=lambda _: (200, raw, {}))
    with pytest.raises(ValueError, match="cursor"):
        client.history("123")


def test_ingest_freezes_before_network_preserves_raw_and_verifies(tmp_path):
    catalogue_offsets = []
    def transport(url):
        frozen = list((tmp_path / "cache/prediction-research").glob("*/acquisition-spec.json"))
        assert len(frozen) == 1
        assert json.loads(frozen[0].read_text())["max_markets"] == 2
        query, path = parse_qs(urlparse(url).query), urlparse(url).path
        if path == "/markets":
            catalogue_offsets.append(int(query["offset"][0]))
            payload = [market("1" if query["closed"] == ["true"] else "2", query["closed"] == ["true"], query["closed"][0])] if query["start_date_min"][0].startswith("2026-01-") and query["offset"] == ["0"] else []
        elif path == "/v2/prices-history":
            payload = {"data": [{"timestamp": FLOOR + 172800 + i * 10800, "price": .5, "resolution_seconds": 10800} for i in range(66)] + [{"timestamp": FLOOR + 900000, "price": 1, "resolution_seconds": 0}], "pagination": {"next_cursor": None}}
        else:
            payload = {"data": []}
        return 200, json.dumps(payload).encode(), {"date": "fixture"}
    manifest = ingest(tmp_path, max_markets=2, transport=transport, clock=lambda: NOW)
    assert manifest["summary"]["selected_markets"] == 2
    assert manifest["summary"]["screening_usable_markets"] == 2
    assert manifest["summary"]["resolution_records_with_payouts_and_time"] == 0
    assert sorted(set(catalogue_offsets)) == [0, 1]  # Actual response count, not requested200.
    dataset = load_dataset(tmp_path, manifest["dataset_id"])
    assert len(dataset["markets"]) == 2
    assert dataset["markets"][0]["gamma_outcome_prices"]
    from pathlib import Path
    path = Path(manifest["path"]) / "selection.json"
    path.write_text("corrupted")
    with pytest.raises(ValueError, match="hash mismatch"):
        load_dataset(tmp_path, manifest["dataset_id"])


def test_requests_are_allowlisted_and_budgeted(tmp_path):
    client = ArchiveClient(tmp_path, transport=lambda _: (200, b'{}', {}), max_requests=1)
    with pytest.raises(ValueError, match="allowlist"):
        client.get("https://example.com/private", {})
    client.get(DATA + "/v2/resolutions", {})
    with pytest.raises(RuntimeError, match="budget"):
        client.get(DATA + "/v2/resolutions", {})


def test_spec_and_dataset_id_reject_invalid_inputs(tmp_path):
    for bad in (0, 301, True, "20"):
        with pytest.raises(ValueError):
            acquisition_spec(bad)
    with pytest.raises(ValueError, match="identifier"):
        load_dataset(tmp_path, "../../data/raw")


def minimal_archive(root):
    from terminal.prediction_data import write_json
    did = "polymarket-20261123T160000-abcdef12"
    directory = root / "cache/prediction-research" / did
    directory.mkdir(parents=True)
    spec_hash = write_json(directory / "acquisition-spec.json", {"frozen": True})
    for name in ("selection.json", "catalogue.json", "requests.json", "failures.json", "importer-source.py"):
        (directory / name).write_bytes(b"{}")
    data_hash = write_json(directory / "dataset.json", {"dataset_id": did, "spec_sha256": spec_hash, "markets": []})
    files = [{"path": p.name, "sha256": hashlib.sha256(p.read_bytes()).hexdigest(), "bytes": p.stat().st_size} for p in directory.iterdir()]
    write_json(directory / "manifest.json", {"dataset_id": did, "spec_sha256": spec_hash, "dataset_sha256": data_hash, "files": files})
    return did, directory


@pytest.mark.parametrize("change", ["missing_file", "spec_hash", "identity", "duplicate_path"])
def test_loader_requires_complete_consistent_provenance(tmp_path, change):
    did, directory = minimal_archive(tmp_path)
    assert load_dataset(tmp_path, did)["markets"] == []
    path = directory / "manifest.json"
    manifest = json.loads(path.read_text())
    if change == "missing_file":
        manifest["files"] = [r for r in manifest["files"] if r["path"] != "selection.json"]
    elif change == "spec_hash":
        manifest["spec_sha256"] = "0" * 64
    elif change == "identity":
        manifest["dataset_id"] = "wrong"
    else:
        manifest["files"].append(dict(manifest["files"][0]))
    path.write_text(json.dumps(manifest))
    with pytest.raises(ValueError):
        load_dataset(tmp_path, did)


def test_loader_rejects_directory_symlink_outside_cache(tmp_path):
    external = tmp_path / "external"
    external.mkdir()
    base = tmp_path / "terminal/cache/prediction-research"
    base.mkdir(parents=True)
    did = "polymarket-20261123T160000-abcdef12"
    (base / did).symlink_to(external, target_is_directory=True)
    with pytest.raises(ValueError, match="escapes cache"):
        load_dataset(tmp_path / "terminal", did)


def test_end_date_fallback_retains_original_failure_and_cohort(tmp_path, monkeypatch):
    monkeypatch.setattr("terminal.prediction_data.time.sleep", lambda _: None)
    closed = market()
    closed.update(startDate="2026-06-03T00:00:00Z", createdAt="2026-06-02T00:00:00Z", endDate="2026-06-30T00:00:00Z")
    def transport(url):
        q, path = parse_qs(urlparse(url).query), urlparse(url).path
        if path == "/markets":
            if q.get("start_date_min", [""])[0].startswith("2026-06") and q["closed"] == ["true"]:
                return 500, b'{"error":"fixture provider partition failure"}', {}
            payload = [closed] if q.get("end_date_min", [""])[0].startswith("2026-06") and q["offset"] == ["0"] else []
        else:
            payload = {"data": [], "pagination": {"next_cursor": None}}
        return 200, json.dumps(payload).encode(), {}
    manifest = ingest(tmp_path, max_markets=1, transport=transport, clock=lambda: NOW)
    dataset = load_dataset(tmp_path, manifest["dataset_id"])
    assert dataset["markets"][0]["market_id"] == "1"
    assert manifest["status"] == "partial" and manifest["summary"]["failed_stages"] == 1
    from pathlib import Path
    catalogue = json.loads((Path(manifest["path"]) / "catalogue.json").read_text())
    fallback = [s for s in catalogue["strata"] if s.get("fallback_for_failed_start_date_query")]
    assert len(fallback) == 1 and fallback[0]["rows"] == 1
