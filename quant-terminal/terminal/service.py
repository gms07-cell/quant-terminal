from __future__ import annotations

import base64
import csv
from datetime import datetime, timezone
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import mimetypes
import os
from pathlib import Path
import re
import subprocess
import sys
import threading
import time
from urllib.parse import parse_qs, urlparse

from .store import Store, dumps, now, uid
from .markets import MarketData
from .paper import PaperEngine
from .market_tools import MarketTools
from .experiments import ExperimentConfigurator, ExperimentBusy
from . import operations
from . import prediction_results
from . import basket_results
from . import weather_engine_results


class Application:
    def __init__(self, root, *, offline=False):
        self.root = Path(root).resolve()
        self.offline = offline
        self.store = Store(root)
        self.markets = MarketData(root)
        self.started = now()
        self.paper = PaperEngine(self.store, self.markets, self.started)
        self.market_tools = MarketTools(self.store, self.markets)
        self.experiments = ExperimentConfigurator(self.store)
        self.refreshing = False
        self.last_refresh = None
        self.error = None
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.workers = {}
        self._snapshot_lock = threading.Lock()
        self._market_snapshot = None
        self._snapshot_time = 0
        self._health_lock = threading.Lock()
        self.worker_health = {}
        self.background_status = "offline" if offline else "starting"
        self.last_background_cycle = None

    def refresh(self):
        if self.offline:
            raise ValueError("Market refresh is disabled in offline mode")
        with self.lock:
            if self.refreshing:
                return {"status": "already_running"}
            self.refreshing = True

        def work():
            try:
                self.markets.refresh()
                self.last_refresh = now()
                self.error = None
                with self._snapshot_lock:
                    self._snapshot_time = 0
                self._step("paper", self.paper.tick)
                self._step("alerts", self.market_tools.evaluate)
                with self.store.tx() as db:
                    self.store.event(db, "data_refreshed", None, "Bounded source refresh finished; provider failures remain visible in catalogue")
            except Exception as exc:
                self.error = str(exc)
                with self.store.tx() as db:
                    self.store.event(db, "data_refresh_failed", None, str(exc))
            finally:
                self.refreshing = False

        threading.Thread(target=work, daemon=True).start()
        return {"status": "running"}

    def market_snapshot(self):
        with self._snapshot_lock:
            if self._market_snapshot is None or time.monotonic() - self._snapshot_time > 15:
                self._market_snapshot = self.markets.overview()
                self._snapshot_time = time.monotonic()
            return self._market_snapshot

    def service_status(self):
        with self._health_lock:
            health = {key: dict(value) for key, value in self.worker_health.items()}
        stale = self.last_background_cycle and (datetime.now(timezone.utc) - datetime.fromisoformat(self.last_background_cycle)).total_seconds() > 90
        degraded = stale or self.background_status == "stopped" or self.error or any(v["status"] == "failed" for v in health.values())
        return {"now": now(), "status": "degraded" if degraded else "ok", "root": str(self.root), "pid": os.getpid(), "started_at": self.started,
                           "offline": self.offline, "refreshing": self.refreshing, "last_refresh": self.last_refresh, "error": self.error,
                           "background_status": "stale" if stale else self.background_status,
                           "last_background_cycle": self.last_background_cycle, "workers": health}

    def state(self):
        return {"server": self.service_status(),
                "markets": self.market_snapshot(), "jobs": self.store.jobs(), "versions": self.store.versions(), "runs": self.store.runs(),
                "accounts": self.paper.accounts(), "operations": operations.snapshot(self.store),
                "prediction_research": prediction_results.overview(self.root),
                "basket_research": basket_results.overview(self.root),
                "weather_engine": weather_engine_results.overview(self.root),
                "market_tools": {"alerts": self.market_tools.alerts(), "events": self.market_tools.events()},
                "watchlists": self.store.setting("watchlists") or [{"name": "Core ETFs", "symbols": ["SPY", "IWM", "GLD", "AGG", "EFA", "EEM", "VNQ"]}]}

    def run_detail(self, run_id):
        record = self.store.run(run_id)
        folder = self.root / record["payload"]["output"]
        version = self.store.version(record["version_id"])
        record["version"] = version
        from .replay import add_features, verify_run_artifacts
        record["artifact_integrity"] = verify_run_artifacts(record, folder, self.root)
        record["timeline"], record["trades"] = [], []
        try:
            record["code"] = (self.root / version["path"] / "strategy.py").read_text()
        except OSError:
            record["code"] = "Frozen source is unavailable; see artifact integrity status"
        if record["artifact_integrity"]["status"] != "verified":
            return record
        for key in ("timeline", "trades"):
            path = folder / (key + ".json")
            record[key] = json.loads(path.read_text())
        # The first evaluation fill may use a pre-evaluation prediction. It is
        # retained in the exact native input CSV even though the chart starts later.
        native_input = folder / "primary/input.csv"
        if native_input.is_file():
            with native_input.open() as handle:
                inputs = {r["date"]: r for r in csv.DictReader(handle)}
            for row in record["timeline"]:
                source = inputs.get(row.get("execution_signal_date"))
                if source and all(source.get(k) and datetime.fromisoformat(source[k].replace("Z", "+00:00")) <= datetime.fromisoformat(row["observed_at"].replace("Z", "+00:00")) for k in ("available_at", "input_asof", "trained_through")):
                    row["executed_signals"] = [{"symbol": version["payload"]["spec"]["universe"][0], "weight": float(source["signal"]), "prediction": float(source["prediction"]),
                                                **{k: source[k] for k in ("input_asof", "available_at", "trained_through", "model_hash", "explanation")},
                                                "source_artifact": "primary/input.csv"}]
        return add_features(record, folder, self.root)

    def launch(self, version_id, owner=None):
        run = self.store.launch_run(version_id, owner)
        if not run.get("duplicate"):
            self.dispatch(run["id"])
        return run

    def dispatch(self, run_id):
        with self.lock:
            self.workers = {key: process for key, process in self.workers.items() if process.poll() is None}
            if any(process.poll() is None for process in self.workers.values()):
                return
            run = self.store.run(run_id)
            if run["status"] != "queued":
                return
            first = self.store.rows("SELECT id FROM runs WHERE status='queued' ORDER BY started_at, rowid LIMIT 1")
            if first:
                run_id = first[0]["id"]
            log = self.root / "output" / (run_id + ".worker.log")
            log.parent.mkdir(parents=True, exist_ok=True)
            with log.open("a") as handle:
                proc = subprocess.Popen([sys.executable, str(self.root / "terminal.py"), "execute", run_id], cwd=self.root,
                                        stdout=handle, stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL, start_new_session=True)
            self.workers[run_id] = proc

    def recover_runs(self):
        recovery = self.store.recover_runs()
        if not recovery.get("active"):
            queued = sorted((r for r in self.store.runs() if r["status"] == "queued"), key=lambda r: r["started_at"])
            if queued:
                self.dispatch(queued[0]["id"])

    def _step(self, name, operation):
        error = None
        try:
            operation()
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"
        with self._health_lock:
            previous = self.worker_health.get(name, {})
            self.worker_health[name] = {"status": "failed" if error else "ok", "error": error,
                                       "last_checked": now(), "last_success": previous.get("last_success") if error else now(),
                                       "failures": previous.get("failures", 0) + int(error is not None)}
        if error != previous.get("error"):
            try:
                with self.store.tx() as db:
                    self.store.event(db, "worker_failed" if error else "worker_recovered", name,
                                     error or "Background worker recovered", {"worker": name})
            except Exception:
                # A database failure must not prevent the next recovery cycle.
                pass

    def background(self):
        self.background_status = "running"
        next_refresh = time.monotonic() + 10
        while not self.stop.is_set():
            for name, operation in (("execution", self.recover_runs), ("leases", self.store.recover),
                                    ("paper", self.paper.tick), ("alerts", self.market_tools.evaluate)):
                self._step(name, operation)
            if time.monotonic() >= next_refresh:
                self._step("refresh", self.refresh)
                next_refresh = time.monotonic() + 300
            self.last_background_cycle = now()
            self._step("service_status", lambda: self.store.setting("service_health", self.service_status()))
            if self.stop.wait(15):
                break
        self.background_status = "stopped"
        self._step("service_status", lambda: self.store.setting("service_health", self.service_status()))


def serve(root, port=8787, *, offline=False):
    app = Application(root, offline=offline)

    class Handler(BaseHTTPRequestHandler):
        server_version = "QuantTerminal/1"

        def log_message(self, fmt, *args):
            if not str(args[0]).startswith("GET /api/state"):
                super().log_message(fmt, *args)

        def send(self, body, status=200, content_type="application/json", filename=None):
            if isinstance(body, (dict, list)):
                body = dumps(body).encode()
            elif isinstance(body, str):
                body = body.encode()
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("Content-Security-Policy", "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; object-src 'none'; base-uri 'none'")
            if filename:
                self.send_header("Content-Disposition", f'attachment; filename="{filename}"')
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def check_host(self):
            host = self.headers.get("Host", "")
            if host not in {f"127.0.0.1:{port}", f"localhost:{port}"}:
                raise ValueError("Only this loopback service host is accepted")

        def do_GET(self):
            try:
                self.check_host()
                parsed_url = urlparse(self.path)
                path = parsed_url.path
                qs = parse_qs(parsed_url.query)
                get = lambda key: qs.get(key, [""])[0]
                if path == "/api/health":
                    return self.send({"status": "ok", "root": str(app.root), "pid": os.getpid(),
                                      "offline": app.offline, "started_at": app.started})
                if path == "/api/state":
                    return self.send(app.state())
                if path == "/api/instrument":
                    return self.send(app.markets.instrument(get("symbol")))
                if path == "/api/pair":
                    return self.send(app.market_tools.pair(left=get("left") or "SPY", right=get("right") or "IWM",
                                                          beta=float(get("beta") or 1), window=int(get("window") or 20), mode=get("mode") or "current"))
                if path == "/api/alerts":
                    return self.send({"alerts": app.market_tools.alerts(), "events": app.market_tools.events()})
                if path == "/api/experiment-options":
                    return self.send(app.experiments.options(get("version_id")))
                if path == "/api/job":
                    return self.send(app.store.get_job(get("id")))
                if path == "/api/prediction-lab":
                    from .prediction_lab.catalogue import overview, episode_detail
                    return self.send(episode_detail(app.root, get("id"), get("token") or None,
                                                    int(get("limit") or 240))
                                     if get("id") else overview(app.root))
                if path == "/api/prediction-lab/run":
                    from .prediction_lab.studies import run_detail
                    return self.send(run_detail(app.root, get("id"), verify_all=True))
                if path == "/api/prediction-lab/collection":
                    from .prediction_lab.acquisition import status
                    return self.send(status(app.root, get("id") or None))
                if path == "/api/prediction-research":
                    return self.send(prediction_results.study(app.root, get("id"), verify_all=True)
                                     if get("id") else prediction_results.overview(app.root))
                if path == "/api/prediction-research/file":
                    raw = prediction_results.artifact_bytes(app.root, get("id"), get("name"))
                    name = Path(get("name")).name
                    return self.send(raw, content_type=mimetypes.guess_type(name)[0] or "application/octet-stream",
                                     filename=re.sub(r"[^\w.-]", "_", name))
                if path == "/api/basket-research":
                    return self.send(basket_results.study(app.root, get("id"), verify_all=True)
                                     if get("id") else basket_results.overview(app.root))
                if path == "/api/weather-engine":
                    return self.send(weather_engine_results.report(app.root, get("id"))
                                     if get("id") else weather_engine_results.overview(app.root))
                if path == "/api/weather-engine/file":
                    raw = weather_engine_results.artifact_bytes(app.root, get("id"), get("name"))
                    return self.send(raw, content_type="application/json", filename=get("name"))
                if path == "/api/basket-research/file":
                    raw = basket_results.artifact_bytes(app.root, get("id"), get("name"))
                    name = Path(get("name")).name
                    return self.send(raw, content_type=mimetypes.guess_type(name)[0] or "application/octet-stream",
                                     filename=re.sub(r"[^\w.-]", "_", name))
                if path == "/api/run":
                    return self.send(app.run_detail(get("id")))
                if path == "/api/version":
                    version = app.store.version(get("id"))
                    version["code"] = (app.root / version["path"] / "strategy.py").read_text()
                    return self.send(version)
                if path == "/api/account":
                    return self.send(app.paper.account(get("id")))
                if path == "/api/file":
                    run = app.store.run(get("run"))
                    folder = (app.root / run["payload"]["output"]).resolve()
                    target = (folder / get("name")).resolve()
                    if not target.is_relative_to(folder) or not target.is_file():
                        raise ValueError("Unknown run artifact")
                    return self.send(target.read_bytes(), content_type=mimetypes.guess_type(target.name)[0] or "application/octet-stream", filename=re.sub(r"[^\w.-]", "_", target.name))
                target = (app.root / "web" / (path.lstrip("/") or "index.html")).resolve()
                if not target.is_relative_to(app.root / "web") or not target.is_file():
                    return self.send({"error": "Not found"}, 404)
                return self.send(target.read_bytes(), content_type=mimetypes.guess_type(target.name)[0] or "application/octet-stream")
            except KeyError as exc:
                self.send({"error": str(exc)}, 404)
            except ValueError as exc:
                self.send({"error": str(exc)}, 400)
            except Exception as exc:
                self.send({"error": str(exc)}, 500)

        def do_POST(self):
            try:
                self.check_host()
                if app.offline:
                    return self.send({"error": "Offline mode is read-only. Restart without --offline to make changes."}, 403)
                origin = self.headers.get("Origin")
                if origin and origin not in {f"http://127.0.0.1:{port}", f"http://localhost:{port}"}:
                    return self.send({"error": "Cross-origin mutations are not accepted"}, 403)
                if self.headers.get("Content-Type", "").split(";")[0] != "application/json":
                    return self.send({"error": "Use application/json"}, 415)
                length = int(self.headers.get("Content-Length", "0"))
                if not 0 <= length <= 22_000_000:
                    return self.send({"error": "Request too large"}, 413)
                def invalid_constant(value):
                    raise ValueError("JSON numbers must be finite: " + value)
                data = json.loads(self.rfile.read(length) or b"{}", parse_constant=invalid_constant)
                if not isinstance(data, dict):
                    raise ValueError("JSON object required")
                path = urlparse(self.path).path
                if path == "/api/jobs":
                    return self.send(app.store.submit(data), 201)
                if re.fullmatch(r"/api/jobs/idea_[a-f0-9]+/priority", path):
                    return self.send(app.store.prioritize(path.split("/")[3], data["priority"]))
                if re.fullmatch(r"/api/jobs/idea_[a-f0-9]+/update", path):
                    if data.get("changes") is not None and not isinstance(data["changes"], dict):
                        raise ValueError("Changes must be a JSON object")
                    return self.send(app.store.update_job(path.split("/")[3], data["state"], data.get("changes"), data.get("owner")))
                if path == "/api/runs":
                    return self.send(app.launch(data["version_id"], data.get("owner")), 202)
                if path == "/api/experiments":
                    result = app.experiments.prepare(data)
                    if result.get("run", {}).get("status") == "queued":
                        app.dispatch(result["run"]["id"])
                    return self.send(result, 202)
                if path == "/api/alerts":
                    return self.send(app.market_tools.create_alert(data), 201)
                if re.fullmatch(r"/api/alerts/[\w-]+/control", path):
                    return self.send(app.market_tools.control_alert(path.split("/")[3], data["action"]))
                if path == "/api/accounts":
                    return self.send(app.paper.create(data["name"], data["version_id"], data["capital"]), 201)
                if re.fullmatch(r"/api/accounts/paper_[a-f0-9]+/control", path):
                    return self.send(app.paper.control(path.split("/")[3], data["action"]))
                if path == "/api/refresh":
                    return self.send(app.refresh(), 202)
                if path == "/api/watchlist":
                    if not isinstance(data.get("name", "Watchlist"), str):
                        raise ValueError("Watchlist name must be text")
                    name = data.get("name", "Watchlist").strip()
                    if not name or len(name) > 60:
                        raise ValueError("Watchlist name must contain 1–60 characters")
                    available = {v["symbol"] for v in app.market_snapshot()["instruments"]}
                    raw = data.get("symbols")
                    if not isinstance(raw, list) or any(not isinstance(s, str) for s in raw):
                        raise ValueError("Watchlist symbols must be a list of instrument codes")
                    symbols = list(dict.fromkeys(raw))
                    if not symbols or any(s not in available for s in symbols):
                        raise ValueError("Select at least one supported instrument")
                    with app.store.tx() as db:
                        saved = db.execute("SELECT value FROM settings WHERE key='watchlists'").fetchone()
                        lists = json.loads(saved[0]) if saved else []
                        lists = [w for w in lists if w["name"] != name] + [{"name": name, "symbols": symbols}]
                        db.execute("INSERT OR REPLACE INTO settings(key,value) VALUES('watchlists',?)", (dumps(lists),))
                    return self.send(lists)
                if path == "/api/upload":
                    content = base64.b64decode(data["content"], validate=True)
                    if len(content) > 15_000_000 or not content.startswith(b"%PDF-"):
                        raise ValueError("Upload a PDF up to 15 MB")
                    sha = hashlib.sha256(content).hexdigest()
                    folder = app.root / "research/uploads"
                    folder.mkdir(parents=True, exist_ok=True)
                    target = folder / (sha + ".pdf")
                    if not target.exists():
                        target.write_bytes(content)
                    return self.send({"path": str(target.relative_to(app.root)), "name": str(data.get("name", "paper.pdf")), "sha256": sha}, 201)
                return self.send({"error": "Unknown API route"}, 404)
            except ExperimentBusy as exc:
                self.send({"error": str(exc)}, 409)
            except KeyError as exc:
                self.send({"error": "Missing field or record: " + str(exc)}, 400)
            except (ValueError, TypeError) as exc:
                self.send({"error": str(exc)}, 400)
            except Exception as exc:
                self.send({"error": str(exc)}, 500)

    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    server.daemon_threads = True
    if not offline:
        app.root.joinpath("state/server.json").write_text(dumps({"port": port, "root": str(app.root), "pid": os.getpid()}))
        threading.Thread(target=app.background, daemon=True).start()
    print(f"Quant Terminal http://127.0.0.1:{port}", flush=True)
    try:
        server.serve_forever()
    finally:
        app.stop.set()
        server.server_close()
