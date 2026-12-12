"""Importer boundary tests; synthetic values are not empirical trading evidence."""
import copy
import json
import hashlib
from decimal import Decimal

import pytest

from terminal.prediction_lab import pendulum as p


M = "0x" + "11" * 32
PAIRS = {M: ["1", "2"]}
HOUR = "2026-11-27/01"


def manifest():
    files = []
    for role, suffix in [("lean", ""), ("provenance", ".provenance")]:
        files.append({"file": "2026-11-27T01.business" + suffix + ".parquet",
                      "role": role, "category": "business", "sub_tag": None,
                      "part": None, "size": 100, "rows": 2, "sha256": "a" * 64})
    return {"hour": HOUR, "generation": "generation-1", "layout_version": "v3.1-pair-4",
            "primary_witness": "a", "layout_split": {"parts": {"business": 1}}, "files": files}


def raw_row(**overrides):
    row = {"event_type": "book", "timestamp": 1000, "market": bytes.fromhex(M[2:]),
           "asset_id": (1).to_bytes(32, "big"), "recv_lag_ms": 5, "row_ordinal": 10,
           "mirror_dropped": True, "best_bid": None, "best_ask": None,
           "bids": [{"price": Decimal("0.20"), "size": Decimal("5")}],
           "asks": [{"price": Decimal("0.60"), "size": Decimal("7")}],
           "price": None, "size": None, "side": None, "fee_rate_bps": None}
    row.update(overrides)
    return row


def provenance(**overrides):
    row = {"row_ordinal": 10, "sequence": 100, "is_primary_copy": True,
           "source_witness": "a", "twin_recv_delta_ns": -2_000_000, "twin_seq_delta": -1}
    row.update(overrides)
    return row


def test_exact_declared_roster_accepts_complete_pair():
    assert len(p._selected_files(manifest(), HOUR, ["business"])) == 2


@pytest.mark.parametrize("mutation", ["missing_part", "missing_role", "duplicate_name", "unknown_layout", "unsafe_name", "missing_category", "oversize", "missing_hash"])
def test_declared_roster_fails_closed(mutation):
    m = manifest()
    if mutation == "missing_part":
        m["layout_split"]["parts"]["business"] = 2
        for f in m["files"]:
            f["part"] = 1
    elif mutation == "missing_role":
        m["files"].pop()
    elif mutation == "duplicate_name":
        m["files"][1]["file"] = m["files"][0]["file"]
    elif mutation == "unknown_layout":
        m["layout_version"] = "v3.1-pair-999"
    elif mutation == "unsafe_name":
        m["files"][0]["file"] = "../../secret.parquet"
    elif mutation == "missing_category":
        m["layout_split"]["parts"] = {}
    elif mutation == "oversize":
        m["files"][0]["size"] = 256_000_001
    else:
        m["files"][0]["sha256"] = None
    with pytest.raises(p.PendulumError):
        p._selected_files(m, HOUR, ["business"])


@pytest.mark.parametrize("url", ["http://dl.pendulumflow.com/v3.1/a", "https://attacker.invalid/v3.1/a",
                                  "https://dl.pendulumflow.com/private", "https://dl.pendulumflow.com/v3.1/../a",
                                  "https://dl.pendulumflow.com/v3.1/%2e%2e/a", "https://a@dl.pendulumflow.com/v3.1/a"])
def test_read_only_url_allowlist(url):
    with pytest.raises(p.PendulumError):
        p._valid_url(url)


def test_pair_identity_checks():
    assert p.validate_token_pairs(PAIRS) == PAIRS
    for bad in [{M: ["1", "1"]}, {M: ["1", str(2**256)]}, {M: ["1", "2"], "0x" + "22" * 32: ["2", "3"]}]:
        with pytest.raises(p.PendulumError):
            p.validate_token_pairs(bad)


def test_mirror_can_arrive_before_canonical_without_backdating_canonical():
    original, twin = p.normalize_row(raw_row(), provenance(), PAIRS, HOUR)
    assert original["available_ms"] == 1006
    assert twin["available_ms"] == 1004
    got = p.replay_cutoffs([original, twin], [1004], token_ids=["1", "2"])[0]["tokens"]
    assert not got["1"]["depth_initialized"]
    assert got["2"]["depth_initialized"]
    assert twin["sequence"] == 99


def test_non_mirror_does_not_generate_missing_side():
    assert len(p.normalize_row(raw_row(mirror_dropped=False), provenance(), PAIRS, HOUR)) == 1


def test_secondary_row_is_excluded_before_reconstruction():
    assert p.normalize_row(raw_row(), provenance(is_primary_copy=False), PAIRS, HOUR) == []


def test_trade_cannot_be_mirror_generated():
    with pytest.raises(p.PendulumError):
        p.normalize_row(raw_row(event_type="last_trade_price"), provenance(), PAIRS, HOUR)


def test_non_whole_ms_twin_delta_is_rejected():
    with pytest.raises(p.PendulumError):
        p.normalize_row(raw_row(), provenance(twin_recv_delta_ns=1), PAIRS, HOUR)


def test_duplicate_levels_do_not_silently_sum_or_overwrite():
    r = raw_row(bids=[{"price": "0.2", "size": "1"}, {"price": "0.20", "size": "2"}])
    with pytest.raises(p.PendulumError):
        p.normalize_row(r, provenance(), PAIRS, HOUR)


def test_invalid_available_time_is_rejected():
    event = p.normalize_row(raw_row(mirror_dropped=False), provenance(), PAIRS, HOUR)[0]
    event["available_ms"] = event["received_ms"]
    with pytest.raises(p.PendulumError):
        p.replay_cutoffs([event], [2000])


def test_noncontiguous_hour_resets_depth():
    first = p.normalize_row(raw_row(mirror_dropped=False), provenance(), PAIRS, HOUR)[0]
    second = dict(first, id="next", event_type="best_bid_ask", hour="2026-11-27/03",
                  received_ms=2000, available_ms=2001, exchange_ms=2000, sequence=200,
                  row_ordinal=20, best_bid="0.2", best_ask="0.6", bids=None, asks=None)
    state = p.replay_cutoffs([first, second], [2002])[0]["tokens"]["1"]
    assert state["quote_valid"]
    assert not state["depth_initialized"]
    assert "noncontiguous_hour_state_reset" in state["reasons"]


def test_exchange_regression_cannot_rewind_book():
    first = p.normalize_row(raw_row(mirror_dropped=False), provenance(), PAIRS, HOUR)[0]
    second = dict(first, id="later-stale", received_ms=2000, available_ms=2001,
                  exchange_ms=999, sequence=200, row_ordinal=20, asks=[["0.3", "999"]])
    state = p.replay_cutoffs([first, second], [2002])[0]["tokens"]["1"]
    assert not state["depth_valid"]
    assert not state["quote_valid"]
    assert state["asks"] == [["0.60", "7"]]


def test_control_metadata_is_counted_before_write(tmp_path):
    (tmp_path / "data").write_bytes(b"x" * 98)
    with pytest.raises(p.PendulumError):
        p._budget_json(tmp_path, tmp_path / "receipt.json", {"large": "value"}, 100)
    assert not (tmp_path / "receipt.json").exists()


def test_symlink_read_rejected(tmp_path):
    (tmp_path / "real").write_text("x")
    (tmp_path / "alias").symlink_to(tmp_path / "real")
    with pytest.raises(p.PendulumError):
        p._safe_path(tmp_path, "alias")


def test_hash_and_parse_consume_same_snapshot_bytes(tmp_path):
    file = tmp_path / "source.json"
    original = b'{"generation":"original"}'
    file.write_bytes(original)
    raw = p._read_bytes(file, 100, expected_sha=hashlib.sha256(original).hexdigest())
    file.write_bytes(b'{"generation":"changed"}')
    assert json.loads(raw)["generation"] == "original"
    with pytest.raises(p.PendulumError):
        p._read_bytes(file, 100, expected_sha=hashlib.sha256(original).hexdigest())


@pytest.mark.parametrize("same_generation", [True, False])
def test_report_pass_is_bound_to_selected_generation(tmp_path, same_generation):
    raw = p._json_bytes({"ok": True, "generation": "wanted" if same_generation else "other",
                         "manifest_sha256": "a" * 64, "skipped": ["ordering"]})
    (tmp_path / "report.json").write_bytes(raw)
    hr = {"generation": "wanted", "manifest_sha256": "a" * 64,
          "publisher_verification": {"path": "report.json", "sha256": hashlib.sha256(raw).hexdigest()}}
    got = p._publisher_verification(tmp_path, hr, {})
    assert got["publisher_claimed_ok"] is True
    assert got["status"] == ("bound_publisher_report_pass" if same_generation else "unbound_publisher_report")
    assert got["ok"] is (True if same_generation else None)
    assert got["skipped"] == ["ordering"]
    assert not got["whole_feed_coverage_proven"]


def test_report_corruption_is_not_silently_ignored(tmp_path):
    (tmp_path / "report.json").write_bytes(b"{}")
    hr = {"generation": "wanted", "manifest_sha256": "a" * 64,
          "publisher_verification": {"path": "report.json", "sha256": "0" * 64}}
    with pytest.raises(p.PendulumError):
        p._publisher_verification(tmp_path, hr, {})
