"""Independent boundary regressions; all observations and ledgers are fixtures."""
from datetime import datetime, timezone
import hashlib
import json
from types import SimpleNamespace

import pytest

from test_paper import setup
from terminal.service import Application
from terminal.store import digest


@pytest.mark.parametrize("paused", [False, True], ids=["running", "paused"])
def test_paper_retained_history_must_bridge_the_last_consumed_observation(tmp_path, paused):
    store, version, feed, clock, engine = setup(tmp_path)
    account = engine.create("Retention coverage fixture", version["id"], 1000)
    feed.add("2026-11-23", 100)
    clock[0] = datetime(2026, 11, 23, 21, 5, tzinfo=timezone.utc)
    engine.tick()
    if paused:
        engine.control(account["id"], "pause")
    before = engine.account(account["id"])
    assert before["positions"] == {"SPY": 9}

    # The retained window is internally contiguous (Nov 26 is a US holiday),
    # but no longer covers the account's last consumed close on Nov 23.
    # A split or dividend on the missing Nov 24 could alter this ledger.
    feed.rows = []
    feed.add("2026-11-25", 50)
    feed.add("2026-11-27", 50)
    clock[0] = datetime(2026, 11, 27, 21, 5, tzinfo=timezone.utc)
    engine.tick()
    after = engine.account(account["id"])

    assert after["last_observation"] == before["last_observation"]
    assert after["positions"] == before["positions"]
    assert after["cash"] == before["cash"]
    assert after["summary"]["equity"] == before["summary"]["equity"]
    assert "blocked" in after["config"]["execution_status"].lower()
    assert [event for event in after["events"] if event["kind"] in {"mark", "fill", "decision"}] == [
        event for event in before["events"] if event["kind"] in {"mark", "fill", "decision"}
    ]


def test_service_withholds_corrupt_replay_before_parsing_it(tmp_path):
    """A failed integrity check must return metadata, not parse damaged JSON."""
    source = "# independent frozen-source fixture\n"
    frozen = tmp_path / "strategies/review/strategy.py"
    frozen.parent.mkdir(parents=True)
    frozen.write_text(source)
    spec = {"strategy_id": "sma_trend", "universe": ["SPY"]}
    version = {
        "path": "strategies/review", "spec_hash": digest(spec),
        "code_hash": hashlib.sha256(source.encode()).hexdigest(), "payload": {"spec": spec},
    }
    record = {"status": "completed", "version_id": "fixture", "payload": {"output": "output/review"}}
    folder = tmp_path / "output/review"
    folder.mkdir(parents=True)
    (folder / "timeline.json").write_text("[damaged JSON")
    files = {"timeline.json": "0" * 64}
    for name in ("trades.json", "primary/input.csv", "config.json", "candidate/data.csv", "candidate/strategy.py", "result.json"):
        artifact = folder / name
        artifact.parent.mkdir(parents=True, exist_ok=True)
        artifact.write_text(source if name.endswith("strategy.py") else "{}")
        files[name] = hashlib.sha256(artifact.read_bytes()).hexdigest()
    (folder / "manifest.json").write_text(json.dumps({"files": files}))
    app = Application.__new__(Application)
    app.root = tmp_path
    app.store = SimpleNamespace(run=lambda _: dict(record), version=lambda _: version)

    result = app.run_detail("fixture")

    assert result["artifact_integrity"]["status"] == "failed"
    assert "timeline.json" in result["artifact_integrity"]["message"]
    assert result["timeline"] == result["trades"] == []
    assert result["code"] == source
