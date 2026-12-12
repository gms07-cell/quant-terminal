"""Returned reports/downloads must be the exact checksum-verified snapshots."""
import hashlib
import json
from pathlib import Path
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request

import pytest

from terminal import basket_results, prediction_results
from test_weather_engine_results import swap_after_first_read


@pytest.fixture(params=[prediction_results, basket_results], ids=['prediction', 'basket'])
def evidence(request, tmp_path):
    reader = request.param
    basket = reader is basket_results
    run_id = 'basket-fixture' if basket else 'prediction-fixture'
    folder = tmp_path / 'output' / ('basket-research' if basket else 'prediction-research') / run_id
    folder.mkdir(parents=True)
    report = {'run_id': run_id, 'status': 'failed', 'summaries': [], 'error': 'synthetic fixture'}
    raw = json.dumps(report).encode()
    (folder / 'report.json').write_bytes(raw)
    (folder / 'evidence.jsonl').write_bytes(b'{"verified":true}\n')
    manifest = {'run_id': run_id, 'artifacts': {name: hashlib.sha256((folder / name).read_bytes()).hexdigest()
                                              for name in ('report.json', 'evidence.jsonl')}}
    (folder / 'manifest.json').write_text(json.dumps(manifest))
    return reader, folder


def test_report_change_between_hash_and_parse_cannot_show_unverified_result(evidence, tmp_path, monkeypatch):
    reader, folder = evidence
    path = (folder / 'report.json').resolve()
    changed = json.loads(path.read_bytes())
    changed['summaries'] = [{'profit': 999}]
    reads = swap_after_first_read(monkeypatch, path, json.dumps(changed).encode())
    assert reader.study(tmp_path, folder.name, verify_all=True)['summaries'] == []
    assert len(reads) == 1


def test_download_is_exact_verified_snapshot(evidence, tmp_path, monkeypatch):
    reader, folder = evidence
    path = (folder / 'evidence.jsonl').resolve()
    original = path.read_bytes()
    reads = swap_after_first_read(monkeypatch, path, b'{"unverified":true}')
    assert reader.artifact_bytes(tmp_path, folder.name, path.name) == original
    assert len(reads) == 1


def test_corrupt_download_is_rejected(evidence, tmp_path):
    reader, folder = evidence
    (folder / 'evidence.jsonl').write_text('corrupt')
    with pytest.raises(ValueError, match='checksum'):
        reader.artifact_bytes(tmp_path, folder.name, 'evidence.jsonl')


def test_download_limit_is_checked_before_large_file_read(evidence, tmp_path):
    reader, folder = evidence
    path = folder / 'evidence.jsonl'
    with path.open('wb') as handle:
        handle.truncate(100_000_001)
    with pytest.raises(ValueError, match='size|oversized'):
        reader.artifact_bytes(tmp_path, folder.name, path.name)


def test_nonfinite_exponent_is_not_accepted_as_verified_json(evidence, tmp_path):
    reader, folder = evidence
    raw = json.dumps({'run_id': folder.name, 'status': 'failed'}).encode()[:-1] + b',"value":1e999}'
    (folder / 'report.json').write_bytes(raw)
    manifest = json.loads((folder / 'manifest.json').read_text())
    manifest['artifacts']['report.json'] = hashlib.sha256(raw).hexdigest()
    (folder / 'manifest.json').write_text(json.dumps(manifest))
    assert reader.overview(tmp_path)['studies'][0]['integrity'] == 'failed'


def test_http_download_routes_send_returned_byte_snapshots(tmp_path):
    """The HTTP layer must not reopen a previously verified artifact path."""
    root = Path(__file__).resolve().parents[1]
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
    code = '''
import sys
sys.path.insert(0, sys.argv[1])
from terminal import service
service.Application.background = lambda self: None
def forbidden(*args):
    raise RuntimeError('Path-based artifact reread must not be used')
for reader in (service.weather_engine_results, service.prediction_results, service.basket_results):
    reader.artifact = forbidden
    reader.artifact_bytes = lambda *args: b'{"checked_snapshot":true}'
service.serve(sys.argv[2], int(sys.argv[3]))
'''
    process = subprocess.Popen([sys.executable, '-c', code, str(root), str(tmp_path), str(port)],
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    base = f'http://127.0.0.1:{port}'
    try:
        for _ in range(60):
            try:
                with urllib.request.urlopen(base + '/api/health', timeout=1):
                    break
            except urllib.error.URLError:
                time.sleep(.05)
        else:
            raise AssertionError('Isolated download test server did not start')
        for path in ('weather-engine', 'prediction-research', 'basket-research'):
            with urllib.request.urlopen(base + f'/api/{path}/file?id=fixture&name=report.json', timeout=3) as response:
                assert response.read() == b'{"checked_snapshot":true}'
                assert response.headers['Content-Disposition'] == 'attachment; filename="report.json"'
    finally:
        process.terminate()
        process.wait(timeout=5)
