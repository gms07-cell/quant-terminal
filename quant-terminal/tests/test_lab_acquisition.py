"""Integration and worker fault checks; invented time is never live coverage."""
from pathlib import Path
from types import SimpleNamespace
import json
import threading

import pytest

from terminal.prediction_lab import acquisition as A


def manifest():
    start=1_800_000_000_000_000_000
    target=A.sources.target_date(A.utc(start))
    forecast={'generated_at':A.utc(start-1_000_000_000),'issued_at':A.utc(start-2_000_000_000),
              'forecast_sha256':'fixture','target_vectors':{target:['54']},
              'forecast_high_f_by_date':{target:'54'}}
    roster={'target_date':target,'tokens':{str(i):{} for i in range(6)},'forecast_high_f':'54'}
    return {'id':'fixture','schema':A.SCHEMA,'start_ns':start,'end_ns':start+60_000_000_000,
            'start_utc':A.utc(start),'end_utc':A.utc(start+60_000_000_000),
            'duration_seconds':60,'intervals_ns':A.INTERVALS,'initial_forecast':forecast,
            'initial_roster':roster,'python':A.sys.version,'dependencies':{},
            'evidence_cap_bytes':20_000_000,'max_worker_starts':20}


def run_clock_worker(tmp_path,monkeypatch,mode='normal'):
    m=manifest(); path=tmp_path/'pool'/'trial'; path.mkdir(parents=True)
    clock=SimpleNamespace(wall=m['start_ns'],mono=0,waits=0)
    class Event:
        stopped=False
        def is_set(self):return self.stopped
        def set(self):self.stopped=True
        def wait(self,seconds):
            clock.wall+=500_000_000;clock.mono+=500_000_000;clock.waits+=1
            if clock.waits==3 and mode=='forward':clock.wall+=120_000_000_000
            if clock.waits==3 and mode=='backward':clock.wall-=120_000_000_000
    class Thread:
        def __init__(self,target,args,daemon):
            assert daemon is True
            self.target,self.args=target,args
        def start(self):
            if mode!='hung':self.target(*self.args)
    def sample(stream,slot,target,roster,forecast,inbox,client=None,deadline_ns=None):
        at={'wall_ns':clock.wall,'monotonic_ns':clock.mono,'utc':A.utc(clock.wall)}
        result={'stream':stream,'slot':slot,'target_date':target,'body':b'{"fixture":true}',
                'valid':True,'error':None,'dispatched_at':at,'ready_at':at,
                'receipt':{'requested_at':at,'received_at':at,'status':200}}
        if stream=='source':result['forecast']=m['initial_forecast']
        if stream=='metadata':result['roster']=m['initial_roster']
        inbox.put(result)
    monkeypatch.setattr(A,'verify_manifest',lambda _:m)
    monkeypatch.setattr(A,'DISK_FLOOR',0)
    monkeypatch.setattr(A,'time',SimpleNamespace(time_ns=lambda:clock.wall,monotonic_ns=lambda:clock.mono))
    monkeypatch.setattr(A,'threading',SimpleNamespace(Event=Event,Thread=Thread))
    monkeypatch.setattr(A.signal,'signal',lambda *_:None)
    monkeypatch.setattr(A,'_sample',sample)
    code=A.run_worker(path,keep_awake=False)
    status=json.loads((path/'status.json').read_text())
    frames=list(A.storage.iter_records(path/'evidence',include_body=False))
    return m,code,status,frames,clock


def test_fake_full_window_matches_durable_reconstruction(tmp_path,monkeypatch):
    m,code,status,frames,clock=run_clock_worker(tmp_path,monkeypatch)
    assert code==0 and status['state']=='completed'
    result=A.coverage(m,frames,clock.wall)
    assert result==status['coverage']
    assert result['streams']['books']['expected_completed_slots']==30
    assert result['streams']['books']['on_time_valid_slots']==30
    assert result['streams']['source']['on_time_valid_slots']==4
    assert result['full_72_hour_gate_passed'] is False
    first_book=next(x['record'] for x in frames if x['record'].get('stream')=='books')
    first_metadata=next(x['record'] for x in frames if x['record'].get('stream')=='metadata')
    assert first_book['metadata_available_ns']==first_metadata['available_ns']
    assert first_book['requested_ns']>first_metadata['available_ns']


@pytest.mark.parametrize('mode',['forward','backward'])
def test_clock_jump_never_earns_reliability_or_extends_budget(tmp_path,monkeypatch,mode):
    m,code,status,frames,clock=run_clock_worker(tmp_path,monkeypatch,mode)
    assert clock.mono<=60_000_000_000
    assert status['coverage']['clock_discontinuities']==1
    assert status['coverage']['reliability_gate_passed'] is False
    assert any(x['record']['kind']=='clock_gap' for x in frames)


def test_hung_daemon_request_has_bounded_restart(tmp_path,monkeypatch):
    m,code,status,frames,clock=run_clock_worker(tmp_path,monkeypatch,'hung')
    assert code==75 and status['state']=='restarting'
    assert clock.mono<=32_000_000_000
    assert status['coverage']['streams']['books']['on_time_valid_slots']==0


def test_worker_entry_integrity_failure_stops_without_retry_loop(tmp_path,monkeypatch,capsys):
    path=tmp_path/A.POOL/'trial';path.mkdir(parents=True)
    def corrupt(_):raise ValueError('corrupt frozen source')
    monkeypatch.setattr(A,'load_frozen',corrupt)
    with pytest.raises(SystemExit) as error:A.worker_entry(tmp_path,'trial')
    assert error.value.code==0
    assert json.loads((path/'status.json').read_text())['state']=='failed'
    assert 'corrupt frozen source' in capsys.readouterr().out


def test_pool_lock_rejects_second_trial_worker(tmp_path,monkeypatch):
    pool=tmp_path/'pool';pool.mkdir()
    path=pool/'trial';path.mkdir()
    with (pool/'.worker.lock').open('a+b') as lock:
        A.fcntl.flock(lock,A.fcntl.LOCK_EX|A.fcntl.LOCK_NB)
        with pytest.raises(BlockingIOError):A.run_worker(path,keep_awake=False)


def test_delayed_http_thread_cannot_begin_after_trial_deadline(monkeypatch):
    inbox=A.queue.Queue()
    monkeypatch.setattr(A,'_fetch',lambda *_:pytest.fail('request began after deadline'))
    A._sample('source',0,'2026-11-28',None,None,inbox,deadline_ns=1)
    result=inbox.get_nowait()
    assert result['valid'] is False and 'deadline' in result['error']


def test_prepare_and_manifest_detect_changed_deadline_and_preflight(tmp_path,monkeypatch):
    source=Path(__file__).resolve().parents[1]/'research/prediction-lab-reliability-20261127/sources'
    review=tmp_path/'review.json'
    frozen_now=int(A.datetime(2026,11,27,16,tzinfo=A.timezone.utc).timestamp()*1e9)
    monkeypatch.setattr(A,'time',SimpleNamespace(time_ns=lambda:frozen_now))
    A.atomic(review,{'status':'approved_for_canary','source_hashes':A.current_code()})
    result=A.prepare(tmp_path,'fixture',source,review,60)
    path=Path(result['path']);original=(path/'manifest.json').read_bytes()
    A.verify_manifest(path)
    assert A.load_frozen(path).expected_slots(100,130,10,120)==2
    changed=json.loads(original);changed['end_ns']+=1_000_000_000
    A.atomic(path/'manifest.json',changed)
    with pytest.raises(ValueError,match='manifest changed'):A.verify_manifest(path)
    (path/'manifest.json').write_bytes(original)
    (path/'preflight'/'initial-roster.json').write_text('{}')
    with pytest.raises(ValueError,match='preflight changed'):A.verify_manifest(path)
