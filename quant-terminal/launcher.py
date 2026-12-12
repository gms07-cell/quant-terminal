"""On-demand macOS launcher. Uses launchd, never a shell background process."""
from __future__ import annotations

import argparse
import errno
import fcntl
import hashlib
import json
import os
from pathlib import Path
import plistlib
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class ServiceProbeDenied(RuntimeError):
    """The caller cannot inspect loopback; this says nothing about server health."""


def healthy(port: int, lab: Path) -> bool:
    if type(port) is not int or not 1 <= port <= 65535:
        return False
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect())
    try:
        with opener.open(f"http://127.0.0.1:{port}/api/health", timeout=0.75) as response:
            data = json.loads(response.read(65536))
        return (isinstance(data, dict) and data.get("status") == "ok" and not data.get("offline")
                and data.get("root") == str(lab.resolve()))
    except (OSError, ValueError, urllib.error.URLError) as exc:
        cause = getattr(exc, "reason", exc)
        if isinstance(cause, OSError) and cause.errno in {errno.EPERM, errno.EACCES}:
            raise ServiceProbeDenied(
                "This process is not permitted to check localhost. The dashboard may already be healthy; "
                "no startup or shutdown was attempted. Use terminal.py service-status for the last "
                "recorded service heartbeat, or run this launcher with permitted localhost access."
            ) from exc
        return False


def active_port(lab: Path) -> int | None:
    ports = [8787]
    try:
        saved = json.loads((lab / "state/server.json").read_text())
        if isinstance(saved, dict):
            ports.insert(0, saved.get("port"))
    except (OSError, ValueError):
        pass
    for port in ports:
        if healthy(port, lab):
            return port
    return None


def available_port() -> int:
    for port in range(8787, 8808):
        with socket.socket() as candidate:
            # Match HTTPServer: a recently stopped server may leave TIME_WAIT
            # sockets, which must not force a new dashboard URL.
            candidate.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                candidate.bind(("127.0.0.1", port))
                return port
            except OSError as exc:
                if exc.errno in {errno.EPERM, errno.EACCES}:
                    raise ServiceProbeDenied("This process cannot bind a localhost port; permission is required to start the service.") from exc
                continue
    raise RuntimeError("Ports 8787–8807 are busy. Close an unused local server and try again.")


def service_label(lab: Path) -> str:
    suffix = hashlib.sha256(str(lab.resolve()).encode()).hexdigest()[:12]
    return f"local.quantterminal.dashboard.{suffix}"


def service_spec(lab: Path, port: int) -> dict:
    return {
        "Label": service_label(lab),
        "ProgramArguments": [str(lab.parent / ".venv/bin/python"), "-u",
                             str(lab / "terminal.py"), "serve", "--port", str(port)],
        "WorkingDirectory": str(lab.parent),
        "RunAtLoad": True,
        "KeepAlive": False,
        "ProcessType": "Background",
        "StandardOutPath": str(lab / "state/launcher/server.log"),
        "StandardErrorPath": str(lab / "state/launcher/server.log"),
        "EnvironmentVariables": {"PYTHONUNBUFFERED": "1"},
    }


def launchctl(*args: str, check=True):
    result = subprocess.run(["/bin/launchctl", *args], capture_output=True, text=True, timeout=10)
    if check and result.returncode:
        raise RuntimeError(f"macOS could not start the dashboard service: {result.stderr.strip() or result.stdout.strip()}")
    return result


def ensure_server(lab: Path) -> int:
    existing = active_port(lab)
    if existing:
        return existing
    python = lab.parent / ".venv/bin/python"
    if not python.is_file() or not os.access(python, os.X_OK):
        raise RuntimeError(f"The project's Python environment is missing: {python}. Restore .venv and try again.")
    target = f"gui/{os.getuid()}/{service_label(lab)}"
    loaded = launchctl("print", target, check=False)
    if loaded.returncode == 0:
        # An alive but unresponsive process may own the registry. Never kill it.
        if any(line.strip() == "state = running" for line in loaded.stdout.splitlines()):
            return wait_ready(lab)
        launchctl("bootout", target)
    port = available_port()
    plist = lab / "state/launcher/service.plist"
    plist.write_bytes(plistlib.dumps(service_spec(lab, port)))
    launchctl("bootstrap", f"gui/{os.getuid()}", str(plist))
    return wait_ready(lab)


def wait_ready(lab: Path, timeout=25) -> int:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        port = active_port(lab)
        if port:
            return port
        time.sleep(0.25)
    raise RuntimeError(f"Quant Terminal did not become ready. See {lab / 'state/launcher/server.log'} for the startup error. Close any older stuck lab process and launch again.")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--no-browser", action="store_true", help="Start/check without opening a browser")
    parser.add_argument("--stop", action="store_true", help="Stop only the launcher-managed server")
    args = parser.parse_args()
    lab = Path(__file__).resolve().parent
    try:
        if sys.platform != "darwin":
            raise RuntimeError("This launcher is for macOS. Use terminal.py serve on other platforms.")
        state = lab / "state/launcher"
        state.mkdir(parents=True, exist_ok=True)
        # Two rapid launches must not race to bootstrap or write the plist.
        with (state / "launch.lock").open("a") as lock:
            deadline = time.monotonic() + 35
            while True:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise RuntimeError("Another launch is still starting. Wait a moment and try again.")
                    time.sleep(0.2)
            if args.stop:
                target = f"gui/{os.getuid()}/{service_label(lab)}"
                if launchctl("print", target, check=False).returncode == 0:
                    launchctl("bootout", target)
                    print("Stopped the launcher-managed Quant Terminal server.")
                else:
                    print("No launcher-managed server is loaded. Other servers were left running.")
                return 0
            port = ensure_server(lab)
        url = f"http://127.0.0.1:{port}/#markets"
        if not args.no_browser:
            subprocess.run(["/usr/bin/open", url], check=True, timeout=15)
        print(url)
        return 0
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        print(f"Quant Terminal could not open.\n\n{exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
