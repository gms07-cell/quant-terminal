"""Loopback service integration; uses a temporary independent database."""
from pathlib import Path
import json
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request

import pytest

ROOT = Path(__file__).resolve().parents[1]


def test_http_queue_security_and_upload(tmp_path):
    (tmp_path / "web").mkdir()
    (tmp_path / "web/index.html").write_text("<!doctype html><title>Test service</title>")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    code = "import sys;sys.path.insert(0,sys.argv[1]);from terminal.service import serve;serve(sys.argv[2],int(sys.argv[3]))"
    process = subprocess.Popen([sys.executable, "-c", code, str(ROOT), str(tmp_path), str(port)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    base = f"http://127.0.0.1:{port}"
    def request(path, body=None, headers=None):
        payload = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(base + path, data=payload, headers={"Content-Type": "application/json", **(headers or {})})
        with urllib.request.urlopen(req, timeout=3) as response:
            return json.loads(response.read())
    try:
        for _ in range(50):
            try:
                health = request("/api/health")
                break
            except urllib.error.URLError:
                time.sleep(.05)
        else:
            raise AssertionError("Temporary service did not start")
        assert health["root"] == str(tmp_path)
        job = request("/api/jobs", {"title": "API test", "description": "Isolated fixture"})
        assert request("/api/job?id=" + job["id"])["state"] == "submitted"
        assert request("/api/jobs", {"title": "Duplicate", "description": "Isolated fixture"})["duplicate"]
        invalid = [('/api/jobs', {'title': 'Nonfinite', 'description': float('nan')}),
                   ('/api/watchlist', {'name': '', 'symbols': ['SPY']}),
                   ('/api/watchlist', {'name': 'Bad shape', 'symbols': [{}]}),
                   ('/api/watchlist', {'name': 'String symbols', 'symbols': 'SPY'}),
                   ('/api/jobs/' + job['id'] + '/update', {'state': 'submitted', 'changes': []})]
        for path, body in invalid:
            with pytest.raises(urllib.error.HTTPError) as bad:
                request(path, body)
            assert bad.value.code == 400
        with pytest.raises(urllib.error.HTTPError) as cross:
            request("/api/jobs", {"title": "Wrong origin", "description": "Should fail"}, {"Origin": "https://example.org"})
        assert cross.value.code == 403
        with pytest.raises(urllib.error.HTTPError) as host:
            request("/api/health", headers={"Host": "example.org"})
        assert host.value.code == 400
        with pytest.raises(urllib.error.HTTPError) as pdf:
            request("/api/upload", {"name": "fake.pdf", "content": "bm90IHBkZg=="})
        assert pdf.value.code == 400
        with pytest.raises(urllib.error.HTTPError) as traversal:
            request("/../state/terminal.sqlite3")
        assert traversal.value.code == 404
    finally:
        process.terminate()
        process.wait(timeout=5)
