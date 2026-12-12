"""Integrity, immutable inputs and honest recorder status boundaries."""
import json
from pathlib import Path
from types import SimpleNamespace
import pytest
from terminal.prediction_lab import event_study as store,event_capture


def spec():return json.loads(Path(__file__).resolve().parents[1].joinpath('research/event-replay-20261127/spec.json').read_text())


def dataset(tmp_path):
    base=tmp_path/store.POOL;base.mkdir(parents=True)
    folder=store._new(base,'fixture',spec(),'explicit_software_fixture')
    store._finish_dataset(folder,'fixture',{},store.DATASET_CAP,'explicit_software_fixture')
    return folder


@pytest.mark.parametrize('name',['spec.json','dataset.json','capture.json.gz','source/event_books.py'])
def test_changed_evidence_rejected(tmp_path,name):
    folder=dataset(tmp_path);assert store.load_dataset(tmp_path,'fixture')[0]=={}
    (folder/name).write_bytes(b'changed')
    with pytest.raises(ValueError,match='changed'):store.load_dataset(tmp_path,'fixture')


def test_unlisted_file_and_duplicate_id_rejected(tmp_path):
    folder=dataset(tmp_path);(folder/'extra').write_text('extra')
    with pytest.raises(ValueError,match='roster'):store.load_dataset(tmp_path,'fixture')
    with pytest.raises(ValueError,match='exists'):store._new(folder.parent.parent,'fixture',spec(),'fixture')


def test_exact_decode_bounds_and_deterministic_gzip(tmp_path):
    body,index=store.pack({'sample':42});assert (body,index)==store.pack({'sample':42})
    (tmp_path/'capture.json.gz').write_bytes(body)
    assert store.unpack(tmp_path,'capture.json.gz',index,1000)=={'sample':42}
    index['uncompressed_bytes']-=1
    with pytest.raises(ValueError,match='size/hash'):store.unpack(tmp_path,'capture.json.gz',index,1000)


def test_no_overlapping_writer_or_disk_floor_violation(tmp_path,monkeypatch):
    monkeypatch.setattr(store.shutil,'disk_usage',lambda _:SimpleNamespace(free=10_000_000_000))
    with store.writing(tmp_path,store.RUN_CAP):
        with pytest.raises(ValueError,match='Another'):
            with store.writing(tmp_path,store.RUN_CAP):pass
    monkeypatch.setattr(store.shutil,'disk_usage',lambda _:SimpleNamespace(free=5_000_000_100))
    with pytest.raises(ValueError,match='floor'):
        with store.writing(tmp_path,store.RUN_CAP):pass


@pytest.mark.parametrize('status',['pending','missed','blocked_preflight','failed'])
def test_unstarted_or_failed_capture_not_promoted_to_completed(tmp_path,monkeypatch,status):
    monkeypatch.setattr(store.shutil,'disk_usage',lambda _:SimpleNamespace(free=10_000_000_000))
    event=tmp_path/'event.json';event.write_text('{"id":"synthetic"}')
    capture_spec=tmp_path/'capture-spec.json';capture_spec.write_text('{}')
    response={'status':status}
    if status in ('pending','missed'):response['capture_started']=False
    monkeypatch.setattr(event_capture,'capture_event_window',lambda *_:response)
    monkeypatch.setattr(event_capture,'load_capture',lambda *_:pytest.fail('should not load failed or missing tape'))
    report=store.collect(tmp_path,'fixture',spec(),event,capture_spec)
    assert report['status']==(status if status in ('pending','missed') else 'failed')
    assert store.inspect(tmp_path,'fixture')['artifact_integrity']=='verified'
    with pytest.raises(ValueError,match='not complete'):store.load_dataset(tmp_path,'fixture')


def test_viewer_failure_preserves_full_computed_report(tmp_path,monkeypatch):
    from terminal.prediction_lab import event_books,event_experiments,event_report
    dataset(tmp_path)
    monkeypatch.setattr(store.shutil,'disk_usage',lambda _:SimpleNamespace(free=10_000_000_000))
    monkeypatch.setattr(event_books,'reconstruct_capture',lambda capture,**_:capture)
    evidence={'summary':{'synthetic':True},'cases':[{'ledger':{'cash':'123.45'}}]}
    monkeypatch.setattr(event_experiments,'analyze',lambda *_:evidence)
    calls=[]
    def render(report,capture):
        calls.append(report)
        if len(calls)==1:raise ValueError('synthetic renderer failure')
        return b'<!doctype html><p>Retained report available</p>'
    monkeypatch.setattr(event_report,'render',render)
    run=store.analyze(tmp_path,'fixture')
    report=store.inspect(tmp_path,run['run_id'])
    assert report['status']=='failed' and report['result']==evidence
    assert report['viewer_error']=='synthetic renderer failure'
