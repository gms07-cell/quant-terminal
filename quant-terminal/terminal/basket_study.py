"""Run the reviewed basket screen offline, with immutable inputs and outputs."""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import subprocess
import sys
import uuid


DESIGN = Path("research/basket-2026-11-24/v1")
MAX_SECONDS = 900


def digest(path):
    result = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            result.update(block)
    return result.hexdigest()


def write_json(path, data):
    Path(path).write_text(json.dumps(data, ensure_ascii=False, indent=2, allow_nan=False) + "\n")


def read_json(path):
    def invalid(value):
        raise ValueError("Nonfinite input: " + value)
    return json.loads(Path(path).read_text(), parse_constant=invalid)


def reviewed_inputs(root):
    root = Path(root).resolve()
    folder = root / DESIGN
    if any(p.is_symlink() for p in [folder, *folder.parents] if p != root and root in p.parents):
        raise ValueError("Reviewed basket inputs cannot use symlink directories")
    review = read_json(folder / "reviewed.json")
    if review.get("status") != "reviewed":
        raise ValueError("The basket candidate has not passed independent review")
    for name in ("strategy.py", "spec.json"):
        path = folder / name
        if path.is_symlink() or digest(path) != review.get("sha256", {}).get(name):
            raise ValueError("Reviewed basket input changed: " + name)
    return folder, review


def run_study(root, collection_path):
    """CLI-only: the HTTP service never imports or executes the candidate."""
    root = Path(root).resolve()
    now = datetime.now(timezone.utc)
    run_id = "basket-" + now.strftime("%Y%m%dT%H%M%S") + "-" + uuid.uuid4().hex[:8]
    output = root / "output/basket-research" / run_id
    if any(p.is_symlink() for p in [output, *output.parents] if p != root and root in p.parents):
        raise ValueError("Basket output cannot use symlink directories")
    output.mkdir(parents=True, exist_ok=False)
    report = {"schema_version": 1, "run_id": run_id, "created_at": now.isoformat(),
              "status": "running", "classification": "Read-only REST basket screen; hypothetical costs and payout scenarios",
              "paper_eligible": False, "real_orders": 0, "summaries": [], "checks": [],
              "limitations": [], "sources": []}
    try:
        from .basket_data import load_collection
        folder, review = reviewed_inputs(root)
        data = load_collection(root, collection_path, verify=True)
        if not data["snapshots"]:
            raise ValueError("Collection has no snapshots to screen")
        for name in ("strategy.py", "spec.json", "reviewed.json"):
            (output / name).write_bytes((folder / name).read_bytes())
        for name in ("strategy.py", "spec.json"):
            if digest(output / name) != review["sha256"][name]:
                raise ValueError("Reviewed basket input changed during copy: " + name)
        if read_json(output / "reviewed.json") != review:
            raise ValueError("Basket review changed during copy")
        (output / "runner.py").write_bytes(Path(__file__).read_bytes())
        write_json(output / "universe.json", data["universe"])
        write_json(output / "data-manifest.json", data["manifest"])
        with (output / "snapshots.jsonl").open("w") as handle:
            for row in data["snapshots"]:
                handle.write(json.dumps(row, allow_nan=False, ensure_ascii=False) + "\n")
        frozen = {p.name: digest(p) for p in output.iterdir() if p.is_file()}
        with (output / "worker.stdout.log").open("w") as stdout, (output / "worker.stderr.log").open("w") as stderr:
            subprocess.run([sys.executable, str(output / "runner.py"), "--worker"],
                           cwd=output, stdout=stdout, stderr=stderr, timeout=MAX_SECONDS, check=True)
        for name, expected in frozen.items():
            if digest(output / name) != expected:
                raise ValueError("Study input changed during evaluation: " + name)
        result = read_json(output / "evaluation.json")
        if not isinstance(result, dict) or not isinstance(result.get("rows"), list):
            raise ValueError("Candidate returned an invalid evaluation")
        rows = result.pop("rows")
        checks = result.get("checks", [])
        if not isinstance(checks, list) or not checks or any(not isinstance(check, dict) or check.get("passed") is not True for check in checks):
            raise ValueError("Candidate reported a failed correctness check")
        with (output / "rows.jsonl").open("w") as handle:
            for row in rows:
                handle.write(json.dumps(row, allow_nan=False, ensure_ascii=False) + "\n")
        # The worker's full result remains as evidence. Dashboard metadata stays bounded.
        report.update(result)
        report.update(status="completed", run_id=run_id, paper_eligible=False, real_orders=0,
                      collection_id=data["universe"].get("dataset_id"),
                      collection_path=str(collection_path), collection_summary=data.get("summary", {}),
                      group_count=len(data["universe"].get("groups", [])),
                      sample_count=len(data["snapshots"]), row_count=len(rows),
                      admissible_group_snapshots=len({(row.get("group_id"), row.get("sample_id")) for row in rows if row.get("quote_eligible")}),
                      row_status_counts=dict(Counter(str(row.get("status", "unknown")) for row in rows)),
                      blockers=sorted({str(reason) for row in rows for reason in row.get("reasons", []) + row.get("audit_blockers", [])})[:50],
                      candidate_sha256=review["sha256"]["strategy.py"],
                      spec_sha256=review["sha256"]["spec.json"],
                      sources=read_json(output / "spec.json").get("sources", []),
                      examples=rows[:12],
                      verdict="This screen measures recorded quote conditions. It establishes no realized profit or atomic execution.")
        if not report.get("coverage", {}).get("quote_eligible_rows"):
            report["verdict"] = "No admissible basket observations in this capture. This is a data-quality result, not evidence that arbitrage is absent."
    except (Exception, KeyboardInterrupt) as exc:
        report.update(status="failed", error=str(exc), error_type=type(exc).__name__, interrupted=isinstance(exc, KeyboardInterrupt))
    report["finished_at"] = datetime.now(timezone.utc).isoformat()
    write_json(output / "report.json", report)
    artifacts = {p.name: digest(p) for p in sorted(output.iterdir()) if p.is_file()}
    write_json(output / "manifest.json", {"schema_version": 1, "run_id": run_id,
                                         "status": report["status"], "artifacts": artifacts})
    return {"run_id": run_id, "status": report["status"], "path": str(output),
            "group_count": report.get("group_count"), "sample_count": report.get("sample_count"),
            "row_count": report.get("row_count"), "error": report.get("error"), "interrupted": report.get("interrupted", False)}


def _worker():
    # Executed in a dedicated, bounded CLI subprocess, never by an HTTP request.
    import importlib.util
    import resource
    resource.setrlimit(resource.RLIMIT_CPU, (MAX_SECONDS, MAX_SECONDS))
    resource.setrlimit(resource.RLIMIT_FSIZE, (200_000_000, 200_000_000))
    source = Path("strategy.py")
    module_spec = importlib.util.spec_from_file_location("reviewed_basket_candidate", source)
    module = importlib.util.module_from_spec(module_spec)
    sys.modules[module_spec.name] = module
    module_spec.loader.exec_module(module)
    snapshots = [json.loads(line) for line in Path("snapshots.jsonl").read_text().splitlines() if line.strip()]
    result = module.evaluate(read_json("universe.json"), snapshots, read_json("spec.json"))
    write_json("evaluation.json", result)


if __name__ == "__main__":
    if sys.argv[1:] != ["--worker"]:
        raise SystemExit("Use terminal.py basket-study")
    _worker()
