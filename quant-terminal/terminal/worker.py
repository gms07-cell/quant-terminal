"""Bounded, globally serialized experiment execution with an inherited native fence."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time
import traceback

# The private native supervisor is launched by filename even when LEAN's cwd is
# outside the package. It retains group ownership through native-child cleanup.
if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from terminal.store import EXECUTION_SECONDS, Store, dumps, now
else:
    from .store import EXECUTION_SECONDS, Store, dumps, now


def _pending(store, run_id):
    record = store.run(run_id)
    return {"id": run_id, "status": record["status"], "pending": record["status"] in {"queued", "running"},
            "message": "Waiting for the exclusive experiment execution slot" if record["status"] in {"queued", "running"} else "Run has ended"}


@contextmanager
def _native_processes(store, run_id, execution_token, lock_handle, engines):
    """Keep engine call arguments/outputs intact while fencing native subprocesses.

    Only this isolated worker's process adapter is replaced. The frozen engine
    source and its execution fingerprint remain unchanged.
    """
    original = engines._process

    def process(args, cwd, log, timeout, env):
        deadline = engines._DEADLINE.get()
        if deadline is not None:
            timeout = min(timeout, max(.001, deadline - time.monotonic()))
        command = [sys.executable, str(Path(__file__).resolve()), "--native", str(store.root), run_id,
                   execution_token, str(lock_handle.fileno()), dumps([str(arg) for arg in args])]
        with Path(log).open("w") as handle:
            child = subprocess.Popen(command, cwd=cwd, stdout=handle, stderr=subprocess.STDOUT,
                                     env=env, stdin=subprocess.DEVNULL, start_new_session=True,
                                     pass_fds=(lock_handle.fileno(),))
            try:
                child.wait(timeout=timeout)
            except subprocess.TimeoutExpired as exc:
                store.terminate_run_children(run_id)
                # It may have timed out before the trampoline registered itself.
                if child.poll() is None:
                    child.kill()
                child.wait()
                raise RuntimeError(f"Computation timeout after {timeout}s; logs retained at {log}") from exc
            except BaseException:
                store.terminate_run_children(run_id)
                if child.poll() is None:
                    child.kill()
                child.wait()
                raise
            finally:
                store._release_finished_children()
        if child.returncode:
            tail = "\n".join(Path(log).read_text(errors="replace").splitlines()[-15:])
            raise RuntimeError(f"Child process failed ({child.returncode}); {log}\n{tail}")

    engines._process = process
    try:
        yield
    finally:
        engines._process = original
        store.terminate_run_children(run_id)


def execute(root, run_id):
    store = Store(root)
    if store.run(run_id)["status"] not in {"queued", "running"}:
        raise ValueError("Run has already ended")
    with store.execution_lock() as lock_handle:
        if lock_handle is None:
            return _pending(store, run_id)
        recovery = store.recover_runs(lock_handle=lock_handle)
        if recovery["active"]:
            return _pending(store, run_id)
        run = store.reserve_run(run_id)
        if run is None:
            return _pending(store, run_id)
        return _execute_reserved(store, run, lock_handle)


def _execute_reserved(store, run, lock_handle):
    run_id = run["id"]
    token = run["payload"]["execution_token"]
    output = store.root / run["payload"]["output"]
    output.parent.mkdir(parents=True, exist_ok=True)
    finished = threading.Event()
    started = datetime.now(timezone.utc)

    def pulse():
        while not finished.wait(20):
            try:
                store.heartbeat_run(run_id, token)
            except ValueError:
                # Lost reservations cannot renew a newer build's ownership lease.
                return

    thread = threading.Thread(target=pulse, daemon=True)
    thread.start()

    def progress(value, fraction=None):
        if isinstance(value, dict):
            fraction = value.get("progress", fraction)
            value = value.get("stage", value.get("phase", str(value)))
        store.progress(run_id, value, fraction, execution_token=token)

    def budget(signum, frame):
        raise TimeoutError("Experiment exceeded its 15-minute wall-clock budget; all partial evidence is retained")

    def interrupted(signum, frame):
        raise InterruptedError(f"Experiment worker received signal {signum}; all partial evidence is retained")

    previous_handlers = {}
    try:
        for signum, handler in ((signal.SIGALRM, budget), (signal.SIGTERM, interrupted)):
            previous_handlers[signum] = signal.signal(signum, handler)
        signal.alarm(EXECUTION_SECONDS)
        from terminal import engines
        version = store.verify_version(run["version_id"])
        spec = dict(version["payload"]["spec"])
        frozen_code = str(store.root / version["path"] / "strategy.py")
        if spec.get("strategy_id") == "qlib_lgbm":
            spec.update(qlib_script_path=frozen_code, qlib_script_sha256=version["code_hash"])
        else:
            spec.update(candidate_path=frozen_code, candidate_sha256=version["code_hash"])
        with _native_processes(store, run_id, token, lock_handle, engines):
            result = engines.run_experiment(store.root, spec, output, progress=progress)
        result["version_id"] = version["id"]
        result["frozen_spec_hash"] = version["spec_hash"]
        result["frozen_code_hash"] = version["code_hash"]
        result["worker_elapsed_seconds"] = (datetime.now(timezone.utc) - started).total_seconds()
        store.verify_version(version["id"])
        store.finish_run(run_id, result, execution_token=token)
        return result
    except BaseException as exc:
        error = f"{type(exc).__name__}: {exc}"
        (output.parent / (run_id + ".failure.log")).write_text(traceback.format_exc())
        store.terminate_run_children(run_id)
        store.finish_run(run_id, {"artifacts": str(output)}, error=error, execution_token=token)
        raise
    finally:
        signal.alarm(0)
        for signum, handler in previous_handlers.items():
            signal.signal(signum, handler)
        finished.set()
        thread.join(timeout=1)


def _native_main():
    if len(sys.argv) != 7 or sys.argv[1] != "--native":
        raise ValueError("This worker entry point is reserved for fenced native processes")
    root, run_id, token, descriptor, arguments = sys.argv[2:]
    store = Store(root)
    descriptor = int(descriptor)
    actual = os.fstat(descriptor)
    expected = (store.root / "state/execution.lock").stat()
    if (actual.st_dev, actual.st_ino) != (expected.st_dev, expected.st_ino):
        raise ValueError("Native process did not inherit the execution fence")
    fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    run = store.run(run_id)
    if run["payload"].get("execution_deadline", "") < now():
        raise TimeoutError("Experiment execution budget expired before native process startup")
    store.register_run_child(run_id, token, os.getpid())
    args = json.loads(arguments)
    if not isinstance(args, list) or not args or not all(isinstance(arg, str) for arg in args):
        raise ValueError("Invalid native process arguments")
    remaining = (datetime.fromisoformat(run["payload"]["execution_deadline"]) - datetime.now(timezone.utc)).total_seconds()
    if remaining <= 0:
        raise TimeoutError("Experiment execution budget expired before native process startup")
    # A persistent group leader is necessary: a native program can fork children
    # then exit, and POSIX does not inherit alarm timers into those children.
    # Keeping this supervisor alive gives recovery a verified group owner and
    # bounds all same-group descendants even after the outer worker disappears.
    def terminate_group(signum, frame):
        print(f"Native execution group terminated by supervisor signal {signum}", file=sys.stderr, flush=True)
        os.killpg(os.getpgrp(), signal.SIGKILL)

    signal.signal(signal.SIGALRM, terminate_group)
    signal.signal(signal.SIGTERM, terminate_group)
    signal.signal(signal.SIGINT, terminate_group)
    signal.signal(signal.SIGHUP, terminate_group)
    signal.alarm(min(EXECUTION_SECONDS, max(1, int(remaining) + 1)))

    def remaining_children():
        # Keep the short inspector outside this group so it cannot count itself.
        result = subprocess.run(["/bin/ps", "-axo", "pid=,pgid=,stat="], capture_output=True,
                                text=True, timeout=2, start_new_session=True)
        if result.returncode:
            raise RuntimeError("Cannot verify native descendant cleanup")
        return [int(fields[0]) for line in result.stdout.splitlines()
                if len(fields := line.split()) == 3 and fields[1] == str(os.getpgrp())
                and fields[0] != str(os.getpid()) and not fields[2].startswith("Z")]

    try:
        child = subprocess.Popen(args, env=os.environ, stdin=subprocess.DEVNULL,
                                 pass_fds=(descriptor,))
        code = child.wait()
        if remaining_children():
            print("Native command exited with surviving descendants; cleaning its isolated group", file=sys.stderr, flush=True)
            # The supervisor remains the verified group leader while signalling.
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
            os.killpg(os.getpgrp(), signal.SIGTERM)
            cleanup_deadline = time.monotonic() + 1
            while remaining_children() and time.monotonic() < cleanup_deadline:
                time.sleep(.02)
            if remaining_children():
                print("Native descendants ignored cleanup; terminating the group", file=sys.stderr, flush=True)
                os.killpg(os.getpgrp(), signal.SIGKILL)
    except BaseException:
        # Fail closed without leaving unbounded descendants or an abandoned fence.
        traceback.print_exc()
        os.killpg(os.getpgrp(), signal.SIGKILL)
        raise
    signal.alarm(0)
    raise SystemExit(code if code >= 0 else 128 - code)


if __name__ == "__main__":
    _native_main()
