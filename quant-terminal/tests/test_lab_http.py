"""Read-only lab routes exercised through the actual HTTP handler in isolation."""
import json
from pathlib import Path
import socket
import subprocess
import sys
import time
import urllib.error
import urllib.request
import pytest

from terminal.prediction_lab.catalogue import LAB
from terminal.prediction_lab.replay import build_closed_fixture
from terminal.prediction_lab.studies import run_replay


@pytest.mark.parametrize("offline", [True, False])
def test_lab_http_inspects_evidence_and_has_no_execution_route(tmp_path, offline):
    root=Path(__file__).resolve().parents[1]
    data=build_closed_fixture(tmp_path/LAB/'episodes'/'synthetic-closed-ledger-v1')
    run=run_replay(tmp_path,'synthetic-closed-ledger-v1',data['spec'])
    (tmp_path/'web').mkdir();(tmp_path/'web/lab.html').write_text('<title>Lab fixture</title>')
    with socket.socket() as sock:
        sock.bind(('127.0.0.1',0));port=sock.getsockname()[1]
    code="import sys;sys.path.insert(0,sys.argv[1]);from terminal.service import serve;serve(sys.argv[2],int(sys.argv[3]),offline=sys.argv[4]=='True')"
    process=subprocess.Popen([sys.executable,'-B','-c',code,str(root),str(tmp_path),str(port),str(offline)],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
    def request(path,body=None):
        req=urllib.request.Request(f'http://127.0.0.1:{port}'+path,data=None if body is None else json.dumps(body).encode(),headers={'Content-Type':'application/json'})
        with urllib.request.urlopen(req,timeout=3) as response:return json.loads(response.read())
    try:
        for _ in range(60):
            try:
                health=request('/api/health');break
            except urllib.error.URLError:time.sleep(.05)
        else:pytest.fail('Isolated lab HTTP service did not start')
        assert health['offline'] is offline
        if offline:
            state = request('/api/state')
            assert state['server']['background_status'] == 'offline'
            assert state['server']['workers'] == {}
            assert not (tmp_path/'state/server.json').exists()
            for route in ('/api/refresh', '/api/jobs', '/api/accounts'):
                with pytest.raises(urllib.error.HTTPError) as refusal:
                    request(route, {})
                assert refusal.value.code == 403
        catalogue=request('/api/prediction-lab')
        assert catalogue['funnel']['software_fixture_episodes']==1
        assert catalogue['real_orders']==0
        collection=request('/api/prediction-lab/collection')
        assert collection['state']=='not_started' and collection['real_orders']==0
        assert not (tmp_path/'output/prediction-collection').exists()
        episode=request('/api/prediction-lab?id=synthetic-closed-ledger-v1&token=YES')
        assert episode['integrity']=='verified' and len(episode['books'])==1
        assert episode['books'][0]['available_ns_exact'] == '1000000000'
        report=request('/api/prediction-lab/run?id='+run['run_id'])
        assert report['result']['balance']['cash']=='11.82'
        with pytest.raises(urllib.error.HTTPError) as bad:
            request('/api/prediction-lab?id=../../state')
        assert bad.value.code==400
        with pytest.raises(urllib.error.HTTPError) as mutation:
            request('/api/prediction-lab/replay',{'orders':[]})
        assert mutation.value.code==(403 if offline else 404)
        with pytest.raises(urllib.error.HTTPError) as collection_mutation:
            request('/api/prediction-lab/collection',{'action':'start'})
        assert collection_mutation.value.code==(403 if offline else 404)
    finally:
        process.terminate();process.wait(timeout=5)
