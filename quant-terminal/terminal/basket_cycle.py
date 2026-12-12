"""One bounded fixed-design observation cycle for an idle scheduled builder."""
from datetime import datetime, timezone
import fcntl
import json
from pathlib import Path
import uuid

DISK_LIMIT = 2_000_000_000
DISK_RESERVE = 600_000_000


def retained_bytes(root):
    total = 0
    for relative in ("cache/basket-research", "output/basket-research", "output/basket-cycles"):
        folder = root / relative
        if folder.is_symlink() or folder.parent.is_symlink():
            raise ValueError("Basket evidence paths cannot be symlinks")
        for path in folder.rglob("*"):
            if path.is_symlink():
                raise ValueError("Basket evidence cannot contain symlinks")
            if path.is_file():
                total += path.stat().st_size
    return total

def run_cycle(root):
    from .basket_data import discover, collect
    from .basket_study import reviewed_inputs, run_study
    root = Path(root).resolve()
    # Fail before data acquisition if the reviewed executable has changed.
    reviewed_inputs(root)
    base = root / "output/basket-cycles"
    if (root / "output").is_symlink() or base.is_symlink():
        raise ValueError("Basket cycle paths cannot be symlinks")
    base.mkdir(parents=True, exist_ok=True)
    lock_path = base / "cycle.lock"
    if lock_path.is_symlink():
        raise ValueError("Basket cycle lock cannot be a symlink")
    with lock_path.open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return {"status": "busy", "message": "Another read-only basket cycle is active"}
        started = datetime.now(timezone.utc)
        cycle_id = "cycle-" + started.strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
        path = base / cycle_id
        path.mkdir(exist_ok=False)
        result = {"cycle_id": cycle_id, "created_at": started.isoformat(), "status": "running",
                  "path": str(path), "plan": {"max_groups": 3, "max_events": 100,
                  "duration_seconds": 60, "interval_seconds": 1, "max_bytes": 50_000_000},
                  "classification": "Finite read-only sampling; no continuous-monitoring or trading claim"}
        report_path = path / "report.json"
        def save():
            report_path.write_text(json.dumps(result, indent=2, allow_nan=False) + "\n")
        save()
        try:
            result["retained_bytes_before"] = retained_bytes(root)
            if result["retained_bytes_before"] + DISK_RESERVE > DISK_LIMIT:
                result.update(status="blocked", error="Basket evidence storage limit reached; all evidence retained. No data was acquired.")
                return result
            result["discovery"] = discover(root, max_groups=3, max_events=100)
            save()
            if result["discovery"].get("interrupted"):
                raise KeyboardInterrupt("Discovery interrupted")
            if result["discovery"]["status"] == "empty":
                result.update(status="blocked", error="The bounded catalogue query returned no eligible complete groups. No books were collected.")
                return result
            if result["discovery"]["status"] not in {"completed", "partial"}:
                raise ValueError("No usable discovery universe: " + result["discovery"]["status"])
            result["collection"] = collect(root, result["discovery"]["path"], duration_seconds=60,
                                           interval_seconds=1, max_bytes=50_000_000)
            save()
            if result["collection"].get("interrupted"):
                raise KeyboardInterrupt("Collection interrupted")
            if result["collection"]["status"] not in {"completed", "partial"}:
                raise ValueError("No usable collection: " + result["collection"]["status"])
            result["study"] = run_study(root, result["collection"]["path"])
            result["status"] = ("failed" if result["study"]["status"] == "failed" else
                                "partial" if any(result[k]["status"] == "partial" for k in ["discovery", "collection"]) else "completed")
        except (Exception, KeyboardInterrupt) as exc:
            result.update(status="failed", error=str(exc), error_type=type(exc).__name__, interrupted=isinstance(exc, KeyboardInterrupt))
        finally:
            result["finished_at"] = datetime.now(timezone.utc).isoformat()
            save()
        return result
