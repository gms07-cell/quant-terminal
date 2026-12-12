#!/usr/bin/env python3
"""Public agent/dashboard CLI. Run --help; all mutations use the shared service layer."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parent


def document(path):
    return json.loads(Path(path).read_text())


def brief_record(record):
    """Keep identifiers, outcomes and blockers; inspect one full record for work."""
    keys = ("id", "title", "job_id", "version_id", "role", "task_id", "state", "status", "owner",
            "lease_until", "created_at", "started_at", "ended_at", "heartbeat", "summary", "error",
            "pending", "message", "execution_compatible", "execution_blocker", "artifact_integrity")
    result = {key: record[key] for key in keys if key in record}
    payload = record.get("payload") or {}
    for key in ("blockers", "questions", "phase", "error"):
        if payload.get(key):
            result[key] = payload[key]
    if payload.get("name"):
        result["name"] = payload["name"]
    computed = record.get("result") or {}
    if computed:
        result["result"] = {key: computed[key] for key in ("metrics", "verdict", "software_checks", "comparison", "sensitivities", "benchmark") if key in computed}
    return result


def wait_run(store, run_id, max_wait=1800):
    deadline = time.monotonic() + max_wait
    worker = None
    next_dispatch = 0
    while time.monotonic() < deadline:
        run = store.run(run_id)
        if run["status"] not in {"queued", "running"}:
            return run
        recovery = store.recover_runs()
        if (run["status"] == "queued" and not recovery["active"] and time.monotonic() >= next_dispatch
                and (worker is None or worker.poll() is not None)):
            log = store.root / "output" / (run_id + ".worker.log")
            log.parent.mkdir(parents=True, exist_ok=True)
            with log.open("a") as handle:
                worker = subprocess.Popen([sys.executable, str(ROOT / "terminal.py"), "execute", run_id], cwd=ROOT,
                                          stdout=handle, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                          start_new_session=True)
            next_dispatch = time.monotonic() + 15
        time.sleep(min(1, max(0, deadline - time.monotonic())))
    run = store.run(run_id)
    pending = run["status"] in {"queued", "running"}
    return {**run, "pending": pending, "message": "Wait budget ended; experiment remains visible in the durable queue" if pending else "Experiment ended"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    from terminal.prediction_lab.cli import configure as configure_lab
    configure_lab(commands)
    serve = commands.add_parser("serve", help="Run the loopback web service")
    serve.add_argument("--port", type=int, default=8787)
    serve.add_argument("--offline", action="store_true",
                       help="Inspect saved data without network refreshes, workers or HTTP writes")
    commands.add_parser("ensure", help="Start/reuse the local service through its launcher")
    commands.add_parser("service-status", help="Read the service's recorded heartbeat without HTTP; does not start it")
    for name in ("status", "jobs", "versions", "runs", "recover", "schedules", "schedule-sync"):
        command = commands.add_parser(name)
        if name in {"jobs", "versions", "runs"}:
            command.add_argument("--brief", action="store_true", help="Identifiers, state, results and blockers without full frozen records")
    submit = commands.add_parser("submit", help="Submit idea/topic/paper JSON")
    submit.add_argument("--file", required=True)
    job = commands.add_parser("job")
    job.add_argument("id")
    claim = commands.add_parser("claim", help="Transactionally claim one eligible job")
    claim.add_argument("--role", required=True, choices=["researcher", "builder"])
    claim.add_argument("--owner")
    claim.add_argument("--job")
    heartbeat = commands.add_parser("heartbeat")
    heartbeat.add_argument("id")
    heartbeat.add_argument("--owner", required=True)
    update = commands.add_parser("update")
    update.add_argument("id")
    update.add_argument("--state", required=True)
    update.add_argument("--file", help="JSON object of payload changes, including full spec when proposing")
    update.add_argument("--owner")
    priority = commands.add_parser("priority")
    priority.add_argument("id")
    priority.add_argument("value", type=int)
    version = commands.add_parser("version-add", help="Freeze a claimed specification and isolated source version")
    version.add_argument("--job", required=True)
    version.add_argument("--owner", help="Required for active claimed builds; completed-spec revisions use --metadata")
    version.add_argument("--code", required=True)
    version.add_argument("--metadata")
    run = commands.add_parser("run", help="Run a reviewed version in an isolated worker")
    run.add_argument("version_id")
    run.add_argument("--owner")
    run.add_argument("--wait", action="store_true")
    run.add_argument("--wait-seconds", type=int, default=1800, help="Bound this wait to 1–1800 seconds; pending work stays queued")
    run.add_argument("--brief", action="store_true")
    experiment = commands.add_parser("experiment", help="Freeze user configuration and queue a new experiment")
    experiment.add_argument("--file", required=True)
    experiment.add_argument("--wait", action="store_true")
    pair = commands.add_parser("pair", help="Aligned public observations or separate research archive")
    pair.add_argument("--left", default="SPY")
    pair.add_argument("--right", default="IWM")
    pair.add_argument("--beta", type=float, default=1)
    pair.add_argument("--window", type=int, default=20)
    pair.add_argument("--mode", choices=["current", "archive"], default="current")
    alerts = commands.add_parser("alerts")
    alerts.add_argument("action", choices=["list", "create", "pause", "resume", "delete", "events", "evaluate"])
    alerts.add_argument("--file")
    alerts.add_argument("--id")
    detail = commands.add_parser("run-detail")
    detail.add_argument("id")
    detail.add_argument("--brief", action="store_true", help="Retain integrity and outcome evidence; omit replay arrays and source")
    execute = commands.add_parser("execute", help=argparse.SUPPRESS)
    execute.add_argument("id")
    agent = commands.add_parser("agent")
    agent.add_argument("action", choices=["begin", "heartbeat", "end"])
    agent.add_argument("--role", choices=["researcher", "builder", "verification"])
    agent.add_argument("--task-id")
    agent.add_argument("--id")
    agent.add_argument("--status", choices=["completed", "failed", "blocked", "idle"])
    agent.add_argument("--summary", default="")
    refresh = commands.add_parser("refresh", help="Refresh free provider data once")
    prediction_data = commands.add_parser("prediction-data", help="Acquire a separate, bounded free prediction-market dataset")
    prediction_data.add_argument("--max-markets", type=int, default=240)
    prediction_study = commands.add_parser("prediction-study", help="Execute frozen exploratory prediction-market rules, without paper deployment")
    prediction_study.add_argument("--dataset", required=True, help="Immutable dataset JSON or dataset directory")
    prediction_study.add_argument("--spec", required=True, help="Frozen event-study specification")
    prediction_studies = commands.add_parser("prediction-studies", help="Inspect retained prediction-market research and artifact integrity")
    prediction_studies.add_argument("--id", help="Verify every artifact for one run")
    basket_discover = commands.add_parser("basket-discover", help="Discover bounded complete groups using free public metadata")
    basket_discover.add_argument("--max-groups", type=int, default=3)
    basket_discover.add_argument("--max-events", type=int, default=100)
    basket_collect = commands.add_parser("basket-collect", help="Record a bounded read-only order-book collection")
    basket_collect.add_argument("--universe", required=True)
    basket_collect.add_argument("--seconds", type=float, default=60)
    basket_collect.add_argument("--interval", type=float, default=5)
    basket_collect.add_argument("--max-bytes", type=int, default=50_000_000)
    basket_study = commands.add_parser("basket-study", help="Screen collected books with the reviewed offline basket candidate")
    basket_study.add_argument("--collection", required=True)
    basket_studies = commands.add_parser("basket-studies", help="Inspect immutable basket screens and artifact integrity")
    basket_studies.add_argument("--id")
    weather_results = commands.add_parser("weather-results", help="Read verified weather pricing evidence; never starts collection")
    weather_results.add_argument("--id")
    weather_collect = commands.add_parser("weather-collector", help="Control only the separately frozen, reviewed free weather research collector")
    weather_collect.add_argument("action", choices=["status", "budget", "start", "stop", "import-calibration"])
    weather_collect.add_argument("--seconds", type=int)
    weather_collect.add_argument("--wait-for-capacity", action="store_true")
    weather_collect.add_argument("--file", help="Independently reviewed calibration pack; import action only")
    commands.add_parser("basket-cycle", help="One bounded read-only discovery, capture and reviewed basket screen")
    paper = commands.add_parser("paper")
    paper.add_argument("action", choices=["list", "show", "start", "pause", "stop", "create", "tick"])
    paper.add_argument("--id")
    paper.add_argument("--version")
    paper.add_argument("--name")
    paper.add_argument("--capital", type=float, default=100000)
    args = parser.parse_args()
    if args.command == "lab":
        from terminal.prediction_lab.cli import dispatch
        try:
            result = dispatch(ROOT, args)
            print(json.dumps(result, indent=2, allow_nan=False))
            return 1 if isinstance(result, dict) and (result.get("status") == "failed" or result.get("reproduced") is False) else 0
        except (ValueError, OSError, KeyError, TypeError) as exc:
            print(json.dumps({"status": "failed", "error": str(exc), "real_orders": 0}))
            return 1
    from terminal.store import Store, now
    store = Store(ROOT)
    result = None
    if args.command == "serve":
        from terminal.service import serve
        serve(ROOT, args.port, offline=args.offline)
        return 0
    if args.command == "ensure":
        return subprocess.call([sys.executable, str(ROOT / "launcher.py"), "--no-browser"])
    if args.command == "service-status":
        from terminal.service_health import recorded_status
        result = recorded_status(store)
    elif args.command == "status":
        from terminal.operations import snapshot
        result = {"root": str(ROOT), "jobs": store.jobs(), "versions": store.versions(), "runs": store.runs(), "operations": snapshot(store)}
    elif args.command == "jobs": result = store.jobs()
    elif args.command == "versions": result = store.versions()
    elif args.command == "runs": result = store.runs()
    elif args.command == "submit": result = store.submit(document(args.file))
    elif args.command == "job": result = store.get_job(args.id)
    elif args.command == "claim": result = store.claim(args.role, args.owner, args.job)
    elif args.command == "heartbeat": result = store.heartbeat(args.id, args.owner)
    elif args.command == "update": result = store.update_job(args.id, args.state, document(args.file) if args.file else {}, args.owner)
    elif args.command == "priority": result = store.prioritize(args.id, args.value)
    elif args.command == "recover": result = {"execution": store.recover_runs(), "leases": store.recover()}
    elif args.command == "version-add": result = store.add_version(args.job, args.owner, args.code, document(args.metadata) if args.metadata else {})
    elif args.command == "run":
        if not 1 <= args.wait_seconds <= 1800:
            parser.error("--wait-seconds must be between 1 and 1800")
        result = store.launch_run(args.version_id, args.owner)
        if args.wait:
            result = wait_run(store, result["id"], max_wait=args.wait_seconds)
        elif not result.get("duplicate"):
            # Existing service discovers queued work on its deterministic polling loop.
            proc = subprocess.run([sys.executable, str(ROOT / "launcher.py"), "--no-browser"], capture_output=True, text=True)
            if proc.returncode:
                raise RuntimeError("Run retained as queued; service start failed: " + proc.stderr)
    elif args.command == "experiment":
        from terminal.experiments import ExperimentConfigurator
        result = ExperimentConfigurator(store).prepare(document(args.file))
        if args.wait:
            result["run"] = wait_run(store, result["run"]["id"])
        else:
            proc = subprocess.run([sys.executable, str(ROOT / "launcher.py"), "--no-browser"], capture_output=True, text=True)
            if proc.returncode:
                raise RuntimeError("Experiment retained; service start failed: " + proc.stderr)
    elif args.command in {"pair", "alerts"}:
        from terminal.markets import MarketData
        from terminal.market_tools import MarketTools
        market = MarketTools(store, MarketData(ROOT))
        if args.command == "pair":
            result = market.pair(args.left, args.right, args.beta, args.window, args.mode)
        elif args.action == "list": result = market.alerts()
        elif args.action == "events": result = market.events()
        elif args.action == "evaluate": result = market.evaluate()
        elif args.action == "create":
            if not args.file: parser.error("alerts create needs --file")
            result = market.create_alert(document(args.file))
        else:
            if not args.id: parser.error("Alert control needs --id")
            result = market.control_alert(args.id, args.action)
    elif args.command == "execute":
        from terminal.worker import execute
        result = execute(ROOT, args.id)
    elif args.command == "run-detail":
        from terminal.service import Application
        result = Application(ROOT).run_detail(args.id)
    elif args.command == "agent":
        if args.action == "begin":
            if not args.role: parser.error("agent begin needs --role")
            result = store.agent_begin(args.role, args.task_id)
        elif args.action == "end":
            if not args.id or not args.status: parser.error("agent end needs --id and --status")
            result = store.agent_end(args.id, args.status, args.summary)
        else:
            if not args.id: parser.error("agent heartbeat needs --id")
            result = store.agent_heartbeat(args.id)
    elif args.command == "refresh":
        from terminal.markets import MarketData
        result = MarketData(ROOT).refresh()
    elif args.command == "prediction-data":
        from terminal.prediction_data import ingest
        if not 1 <= args.max_markets <= 300:
            parser.error("--max-markets must be between 1 and 300")
        result = ingest(ROOT, max_markets=args.max_markets)
    elif args.command == "prediction-study":
        from terminal.prediction_study import run_study
        result = run_study(ROOT, args.dataset, args.spec)
        with store.tx() as db:
            store.event(db, "prediction_study_" + result["status"], result["run_id"],
                        "Prediction-market event study " + result["status"] + "; research-only evidence retained",
                        {"run_id": result["run_id"], "status": result["status"], "path": result["path"]})
    elif args.command == "prediction-studies":
        from terminal.prediction_results import overview, study
        result = study(ROOT, args.id, verify_all=True) if args.id else overview(ROOT)
    elif args.command == "basket-discover":
        from terminal.basket_data import discover
        if not 1 <= args.max_groups <= 10 or not 1 <= args.max_events <= 500:
            parser.error("Use 1–10 groups and 1–500 catalogue events")
        result = discover(ROOT, max_groups=args.max_groups, max_events=args.max_events)
    elif args.command == "basket-collect":
        from terminal.basket_data import collect
        if not 1 <= args.seconds <= 900 or not 1 <= args.interval <= 60 or not 1_000_000 <= args.max_bytes <= 100_000_000:
            parser.error("Use 1–900 seconds, 1–60 second cadence and 1–100 MB maximum bytes")
        result = collect(ROOT, args.universe, duration_seconds=args.seconds,
                         interval_seconds=args.interval, max_bytes=args.max_bytes)
        with store.tx() as db:
            store.event(db, "basket_collection_" + result["status"], result["dataset_id"],
                        "Read-only basket collection " + result["status"], result)
    elif args.command == "basket-study":
        from terminal.basket_study import run_study
        result = run_study(ROOT, args.collection)
        with store.tx() as db:
            store.event(db, "basket_study_" + result["status"], result["run_id"],
                        "Basket quote screen " + result["status"] + "; no orders or realized returns", result)
    elif args.command == "basket-studies":
        from terminal.basket_results import overview, study
        result = study(ROOT, args.id, verify_all=True) if args.id else overview(ROOT)
    elif args.command == "weather-results":
        from terminal.weather_engine_results import overview, report
        result = report(ROOT, args.id) if args.id else overview(ROOT)
    elif args.command == "weather-collector":
        if args.seconds is not None and (args.action != "start" or not 1 <= args.seconds <= 900):
            parser.error("A bounded start accepts1–900 seconds")
        if args.wait_for_capacity and args.action != "start":
            parser.error("Capacity waiting applies only to start")
        if bool(args.file) != (args.action == "import-calibration"):
            parser.error("Calibration import requires --file; other actions do not accept it")
        from terminal.weather_engine_results import active_study_root
        study = active_study_root(ROOT)
        if args.action == "stop":
            from terminal.weather_engine_control import request_stop
            print(json.dumps(request_stop(study), indent=2))
            return
        script = study / "source/collector.py"
        command = [sys.executable, "-B", str(script), args.action]
        if args.seconds is not None:
            command += ["--seconds", str(args.seconds)]
        if args.wait_for_capacity:
            command.append("--wait-for-capacity")
        if args.file:
            command += ["--file", str(Path(args.file).resolve())]
        process = subprocess.run(command, cwd=ROOT, capture_output=True, text=True, timeout=30)
        if process.returncode:
            raise ValueError("Weather collector refused: " + process.stderr[-2000:])
        result = json.loads(process.stdout)
    elif args.command == "basket-cycle":
        from terminal.basket_cycle import run_cycle
        result = run_cycle(ROOT)
        with store.tx() as db:
            store.event(db, "basket_cycle_" + result["status"], result.get("cycle_id"),
                        "Read-only basket observation cycle " + result["status"], result)
    elif args.command == "paper":
        from terminal.paper import PaperEngine
        from terminal.markets import MarketData
        engine = PaperEngine(store, MarketData(ROOT))
        if args.action == "list": result = engine.accounts()
        elif args.action == "show": result = engine.account(args.id)
        elif args.action == "create": result = engine.create(args.name, args.version, args.capital)
        elif args.action == "tick":
            engine.tick(args.id)
            result = engine.accounts()
        else: result = engine.control(args.id, args.action)
    elif args.command in {"schedules", "schedule-sync"}:
        from terminal.operations import schedules, schedule_directory
        if args.command == "schedule-sync":
            import tomllib
            matching = []
            for path in schedule_directory(ROOT).glob("*/automation.toml"):
                actual = tomllib.loads(path.read_text())
                if ("Quant Terminal" in actual.get("name", "") or actual.get("name") in {"Quant Researcher", "Quant Strategy Builder"}) and str(ROOT) in actual.get("prompt", ""):
                    role = "researcher" if "researcher" in actual["name"].lower() else "builder"
                    matching.append({"id": actual["id"], "role": role, "timezone": actual.get("timezone", "Europe/London")})
            store.setting("schedules", matching)
        result = schedules(store)
    if getattr(args, "brief", False):
        result = [brief_record(record) for record in result] if isinstance(result, list) else brief_record(result)
    print(json.dumps(result, ensure_ascii=False, allow_nan=False, indent=2))
    if isinstance(result, dict) and result.get("interrupted"):
        return 130
    return 1 if args.command in {"prediction-study", "basket-discover", "basket-collect", "basket-study", "basket-cycle"} and result.get("status") == "failed" else 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (ValueError, KeyError, OSError, RuntimeError) as exc:
        print(json.dumps({"error": str(exc)}), file=sys.stderr)
        raise SystemExit(1)
