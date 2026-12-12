"""Keep optional vendor and native checks separate from portable software tests."""
import hashlib
import json
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
ARCHIVE = Path("data/raw/yahoo_2011-01-01_2024-01-01")


@pytest.fixture
def synthetic_etf_root(tmp_path):
    """A private, checksum-bound input for tests that never run a market study."""
    path = tmp_path / "synthetic" / ARCHIVE / "SPY.csv"
    path.parent.mkdir(parents=True)
    path.write_text("Date,Close,Volume,Dividends\n2018-01-02,100,50,0\n2018-01-03,101,20,1\n")
    path.with_suffix(".json").write_text(json.dumps({
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(), "synthetic": True,
    }))
    return tmp_path / "synthetic/terminal"


@pytest.fixture(scope="session")
def spy_history():
    folder = ROOT.parent / ARCHIVE
    if not (folder / "SPY.csv").exists() and not (folder / "SPY.json").exists():
        pytest.skip("Requires local SPY development history (etf-pairs fetch)")


@pytest.fixture(scope="session")
def lean_runtime():
    if not (ROOT / ".runtime/dotnet/dotnet").exists():
        pytest.skip("Optional LEAN runtime is not installed")


@pytest.fixture(scope="session")
def qlib_runtime():
    if not (ROOT / ".runtime/qlib/bin/python").exists():
        pytest.skip("Optional Qlib runtime is not installed")
