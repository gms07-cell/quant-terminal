"""Execution fences tested with real short-lived processes, never market engines.

All databases, native-process stand-ins, and output evidence are temporary.
"""
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from terminal.store import Store, dumps, process_identity
from test_queue import spec


def queued_runs(root, count=2):
    store = Store(root)
    versions = []
    code = root / "fixture.py"
    code.write_text("# Unit-test source; no market experiment.\n")
    for index in range(count):
        job = store.submit({"title": f"Fixture {index}", "description": f"Temporary execution fixture {index}"})
        store.claim("researcher", f"research-{index}", job["id"])
        store.update_job(job["id"], "ready_to_build", {"spec": spec()}, f"research-{index}")
        store.claim("builder", f"builder-{index}", job["id"])
        version = store.add_version(job["id"], f"builder-{index}", code)
        store.update_job(job["id"], "validating", {"review": "Unit-test fixture only"}, f"builder-{index}")
        first = store.launch_run(version["id"], f"builder-{index}")
        store.finish_run(first["id"], {"verdict": "Fixture setup; no performance claim"})
        versions.append(version)
    return store, [store.launch_run(version["id"]) for version in versions]


NATIVE_FIXTURE = r'''
import fcntl, json, os, sys, time
from pathlib import Path
root, run_id, drop_lock = Path(sys.argv[1]), sys.argv[2], sys.argv[3] == "1"
if drop_lock:
    expected = (root / "state/execution.lock").stat()
    for descriptor in range(3, 256):
        try:
            actual = os.fstat(descriptor)
            if (actual.st_dev, actual.st_ino) == (expected.st_dev, expected.st_ino):
                os.close(descriptor)
        except OSError:
            pass
def audit(delta):
    with (root / "audit.lock").open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        path = root / "audit.json"
        state = json.loads(path.read_text()) if path.exists() else {"active": 0, "maximum": 0, "starts": [], "ends": []}
        state["active"] += delta
        state["maximum"] = max(state["maximum"], state["active"])
        state["starts" if delta > 0 else "ends"].append(run_id)
        path.write_text(json.dumps(state))
audit(1)
(root / (run_id + ".native-started")).write_text(str(os.getpid()))
deadline = time.monotonic() + 20
while not (root / (run_id + ".release")).exists() and time.monotonic() < deadline:
    time.sleep(.02)
audit(-1)
'''


WORKER_FIXTURE = r'''
import json, os, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from terminal import engines, worker, store
root, run_id, drop_lock = Path(sys.argv[2]), sys.argv[3], sys.argv[4]
if int(sys.argv[5]):
    worker.EXECUTION_SECONDS = store.EXECUTION_SECONDS = int(sys.argv[5])
def experiment(root, spec, output, progress=None):
    output.mkdir(parents=True, exist_ok=True)
    if progress:
        progress({"stage": "Synthetic native fixture"})
    engines._process([sys.executable, str(root / "native_fixture.py"), str(root), run_id, drop_lock],
                     root, output / "native.log", 25, dict(os.environ))
    return {"verdict": "Synthetic process fixture; no market-performance evidence"}
engines.run_experiment = experiment
print(json.dumps(worker.execute(root, run_id)))
'''


def start_worker(root, run_id, drop_lock=False, budget=0, native_fixture=NATIVE_FIXTURE):
    (root / "native_fixture.py").write_text(native_fixture)
    return subprocess.Popen([sys.executable, "-c", WORKER_FIXTURE, str(ROOT), str(root), run_id, str(int(drop_lock)), str(budget)],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, start_new_session=True)


def wait_until(predicate, timeout=10):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(.02)
    raise AssertionError("Process fixture did not reach its expected state")


def result(process):
    stdout, stderr = process.communicate(timeout=10)
    assert process.returncode == 0, stderr
    return json.loads(stdout)


def release(root, run_id):
    (root / (run_id + ".release")).touch()


def stop(process):
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)


def test_transactional_reservations_and_execution_tokens(tmp_path):
    store, runs = queued_runs(tmp_path, 5)
    with ThreadPoolExecutor(max_workers=5) as pool:
        reservations = list(pool.map(lambda run: Store(tmp_path).reserve_run(run["id"]), runs))
    winners = [run for run in reservations if run]
    assert len(winners) == 1
    winner = winners[0]
    token = winner["payload"]["execution_token"]
    with pytest.raises(ValueError, match="token"):
        store.progress(winner["id"], "Stale worker", execution_token="old-reservation")
    with pytest.raises(ValueError, match="token"):
        store.finish_run(winner["id"], {}, execution_token="old-reservation")
    store.finish_run(winner["id"], {"verdict": "Fixture complete"}, execution_token=token)
    successor = next(run for run in runs if run["id"] != winner["id"])
    current = store.reserve_run(successor["id"])
    assert current
    with pytest.raises(ValueError, match="token"):
        store.finish_run(current["id"], {}, execution_token=token)


def test_different_workers_never_execute_native_fixtures_together(tmp_path):
    store, runs = queued_runs(tmp_path)
    first, second = [run["id"] for run in runs]
    process = start_worker(tmp_path, first)
    try:
        wait_until(lambda: (tmp_path / (first + ".native-started")).exists())
        pending = result(start_worker(tmp_path, second))
        assert pending["pending"] and pending["status"] == "queued"
        assert store.run(second)["result"] is None
        assert not (tmp_path / (second + ".native-started")).exists()
        duplicate = result(start_worker(tmp_path, first))
        assert duplicate["pending"] and duplicate["status"] == "running"
        release(tmp_path, first)
        assert result(process)["verdict"].startswith("Synthetic")
        release(tmp_path, second)
        result(start_worker(tmp_path, second))
        audit = json.loads((tmp_path / "audit.json").read_text())
        assert audit["maximum"] == 1
        assert audit["active"] == 0
        assert audit["starts"] == audit["ends"] == [first, second]
        assert all(store.run(run_id)["status"] == "completed" for run_id in (first, second))
    finally:
        release(tmp_path, first)
        stop(process)


@pytest.mark.parametrize("drop_lock", [False, True])
def test_orphan_native_process_still_fences_execution_and_recovers(tmp_path, drop_lock):
    store, runs = queued_runs(tmp_path)
    first, second = [run["id"] for run in runs]
    process = start_worker(tmp_path, first, drop_lock=drop_lock)
    native_pid = None
    try:
        marker = tmp_path / (first + ".native-started")
        wait_until(marker.exists)
        native_pid = int(marker.read_text())
        process.kill()  # Fault injection: bypass the worker's normal cleanup.
        process.wait(timeout=5)
        assert process_identity(native_pid)
        supervisor_pid = store.rows("SELECT pid FROM execution_children WHERE run_id=?", (first,))[0]["pid"]
        with store.execution_lock() as guard:
            # The persistent supervisor retains the fence even if the native
            # program deliberately closes its own inherited descriptor.
            assert guard is None
        assert store.recover_runs()["active"]
        pending = result(start_worker(tmp_path, second))
        assert pending["pending"] and pending["status"] == "queued"
        assert store.run(first)["status"] == "running"
        assert not (tmp_path / (second + ".native-started")).exists()
        release(tmp_path, first)
        wait_until(lambda: process_identity(native_pid) is None)
        wait_until(lambda: process_identity(supervisor_pid) is None)
        recovered = Store(tmp_path).recover_runs()
        assert recovered == {"recovered": 1, "active": False}
        assert store.run(first)["status"] == "failed"
        assert (tmp_path / "output" / first / "native.log").exists()
        release(tmp_path, second)
        result(start_worker(tmp_path, second))
        assert json.loads((tmp_path / "audit.json").read_text())["maximum"] == 1
    finally:
        release(tmp_path, first)
        stop(process)
        if native_pid:
            wait_until(lambda: process_identity(native_pid) is None)


def test_crashed_reservation_is_retained_and_new_run_can_start(tmp_path):
    store, runs = queued_runs(tmp_path)
    first, second = [run["id"] for run in runs]
    command = "import os,sys; sys.path.insert(0,sys.argv[1]); from terminal.store import Store; s=Store(sys.argv[2]); s.reserve_run(sys.argv[3]); os._exit(17)"
    crashed = subprocess.run([sys.executable, "-c", command, str(ROOT), str(tmp_path), first])
    assert crashed.returncode == 17
    assert Store(tmp_path).recover_runs() == {"recovered": 1, "active": False}
    assert store.run(first)["status"] == "failed"
    assert "interrupted" in store.run(first)["result"]["error"]
    assert store.reserve_run(second)


def test_native_deadline_survives_worker_death_without_service_recovery(tmp_path):
    store, runs = queued_runs(tmp_path)
    first = runs[0]["id"]
    process = start_worker(tmp_path, first, budget=3)
    native_pid = None
    try:
        marker = tmp_path / (first + ".native-started")
        wait_until(marker.exists)
        native_pid = int(marker.read_text())
        process.kill()
        process.wait(timeout=5)
        # No service/recovery call or release marker: the supervisor deadline ends it.
        wait_until(lambda: process_identity(native_pid) is None, timeout=5)
        assert store.recover_runs() == {"recovered": 1, "active": False}
        assert store.run(first)["status"] == "failed"
    finally:
        release(tmp_path, first)
        stop(process)


def test_unavailable_process_inspection_does_not_declare_a_worker_dead(tmp_path, monkeypatch):
    store, runs = queued_runs(tmp_path)
    reserved = store.reserve_run(runs[0]["id"])

    def denied(pid):
        raise RuntimeError("Cannot inspect the local execution process identity")

    monkeypatch.setattr("terminal.store.process_identity", denied)
    with pytest.raises(RuntimeError, match="Cannot inspect"):
        store.recover_runs()
    assert store.run(reserved["id"])["status"] == "running"


def test_recovery_stops_only_an_identified_expired_native_group(tmp_path):
    store, runs = queued_runs(tmp_path)
    first = runs[0]["id"]
    process = start_worker(tmp_path, first)
    native_pid = None
    try:
        marker = tmp_path / (first + ".native-started")
        wait_until(marker.exists)
        native_pid = int(marker.read_text())
        process.kill()
        process.wait(timeout=5)
        with store.tx() as db:
            row = db.execute("SELECT payload FROM runs WHERE id=?", (first,)).fetchone()
            payload = json.loads(row[0])
            payload["execution_deadline"] = "2000-01-01T00:00:00+00:00"
            db.execute("UPDATE runs SET payload=? WHERE id=?", (dumps(payload), first))
        assert Store(tmp_path).recover_runs() == {"recovered": 1, "active": False}
        wait_until(lambda: process_identity(native_pid) is None)
        assert store.run(first)["status"] == "failed"
    finally:
        release(tmp_path, first)
        stop(process)


def test_reused_pid_is_never_authority_to_kill_an_unrelated_group(tmp_path, monkeypatch):
    store, runs = queued_runs(tmp_path)
    unrelated = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(20)"], start_new_session=True)
    try:
        identity = process_identity(unrelated.pid)
        identity["started"] = "An older process that happened to use this PID"
        with store.tx() as db:
            db.execute("INSERT INTO execution_children VALUES(?,?,?,?,NULL)", (runs[0]["id"], unrelated.pid, dumps(identity), "fixture"))
        calls = []
        actual_killpg = os.killpg

        def record_signal(pgid, signum):
            calls.append(signum)
            return actual_killpg(pgid, signum)

        monkeypatch.setattr("terminal.store.os.killpg", record_signal)
        store.terminate_run_children(runs[0]["id"])
        assert all(signum == 0 for signum in calls)
        assert unrelated.poll() is None
        assert store.reserve_run(runs[1]["id"]) is None  # Unknown ownership stays fenced.
    finally:
        stop(unrelated)


DESCENDANT_FIXTURE = r'''
import os, pathlib, subprocess, sys, time
root, run_id = pathlib.Path(sys.argv[1]), sys.argv[2]
ignore_term = sys.argv[3] == "1"
child_code = "import os,pathlib,signal,sys,time; " + ("signal.signal(signal.SIGTERM,signal.SIG_IGN); " if ignore_term else "") + "pathlib.Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(60)"
subprocess.Popen([sys.executable, "-c", child_code, str(root / (run_id + ".grandchild"))])
while not (root / (run_id + ".grandchild")).exists(): time.sleep(.01)
(root / (run_id + ".native-started")).write_text(str(os.getpid()))
if (root / "keep-primary-running").exists(): time.sleep(60)
'''


@pytest.mark.parametrize("ignores_cleanup", [False, True])
def test_native_exit_cleans_descendants_instead_of_stranding_the_queue(tmp_path, ignores_cleanup):
    store, runs = queued_runs(tmp_path)
    first, second = [run["id"] for run in runs]
    process = start_worker(tmp_path, first, drop_lock=ignores_cleanup, native_fixture=DESCENDANT_FIXTURE)
    child_pid = None
    try:
        marker = tmp_path / (first + ".grandchild")
        wait_until(marker.exists)
        child_pid = int(marker.read_text())
        stdout, stderr = process.communicate(timeout=8)
        assert (process.returncode != 0) == ignores_cleanup
        assert store.run(first)["status"] == ("failed" if ignores_cleanup else "completed")
        wait_until(lambda: process_identity(child_pid) is None)
        assert store.recover_runs()["active"] is False
        release(tmp_path, second)
        assert result(start_worker(tmp_path, second))["verdict"].startswith("Synthetic")
        assert "surviving descendants" in (tmp_path / "output" / first / "native.log").read_text()
    finally:
        stop(process)
        if child_pid and process_identity(child_pid):
            os.kill(child_pid, signal.SIGKILL)


def test_supervisor_deadline_covers_grandchildren_after_worker_death(tmp_path):
    store, runs = queued_runs(tmp_path, 1)
    first = runs[0]["id"]
    (tmp_path / "keep-primary-running").touch()
    process = start_worker(tmp_path, first, budget=3, native_fixture=DESCENDANT_FIXTURE)
    child_pid = None
    try:
        marker = tmp_path / (first + ".grandchild")
        wait_until(marker.exists)
        child_pid = int(marker.read_text())
        process.kill()
        process.wait(timeout=5)
        wait_until(lambda: process_identity(child_pid) is None, timeout=5)
        assert store.recover_runs() == {"recovered": 1, "active": False}
        assert store.run(first)["status"] == "failed"
    finally:
        stop(process)
        if child_pid and process_identity(child_pid):
            os.kill(child_pid, signal.SIGKILL)
