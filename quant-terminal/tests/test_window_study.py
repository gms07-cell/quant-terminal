"""Immutable full-window artifacts; all captures here are explicit fixtures."""
from pathlib import Path
import copy
import json
import pytest
from terminal.prediction_lab import window_study as store,window_capture as capture
from terminal.prediction_lab.event_experiments import NEWS


def spec():
    return {'schema':'prediction-lab/announcement-window-study-v1','capture':copy.deepcopy(capture.CAPTURE_SPEC),
        'news':copy.deepcopy(NEWS),'real_orders':0,'paid_services':False}


def fixture_collect(tmp_path,monkeypatch,status='completed',mutation=False):
    selection={'synthetic':True}
    monkeypatch.setattr(capture,'validate',lambda a,b:None)
    def fake(destination,selection,config,progress):
        destination.mkdir();store.write_json(destination/'manifest.json',{'synthetic':True})
        progress({'status':'running','synthetic':True})
        if mutation:(destination.parent/'source/window_capture.py').write_text('changed fixture')
        return {'summary':{'status':status,'synthetic':True,'real_orders':0}}
    monkeypatch.setattr(capture,'capture',fake)
    return store.collect(tmp_path,'fixture',spec(),selection)


def test_immutable_session_and_no_overwrite(tmp_path,monkeypatch):
    result=fixture_collect(tmp_path,monkeypatch)
    assert result['status']=='completed'
    assert store.inspect(tmp_path,'fixture')['artifact_integrity']=='verified'
    before=store.file_roster(Path(result['output']))
    with pytest.raises(FileExistsError):store.collect(tmp_path,'fixture',spec(),{})
    assert store.file_roster(Path(result['output']))==before


def test_source_change_retains_failed_attempt(tmp_path,monkeypatch):
    result=fixture_collect(tmp_path,monkeypatch,mutation=True)
    assert result['status']=='failed' and 'Source changed' in result['error']
    assert store.inspect(tmp_path,'fixture')['status']=='failed'


def test_evidence_mutation_rejected(tmp_path,monkeypatch):
    result=fixture_collect(tmp_path,monkeypatch)
    (Path(result['output'])/'selection.json').write_text('{}')
    with pytest.raises(ValueError,match='changed'):store.inspect(tmp_path,'fixture')


def test_low_disk_fails_before_creating_capture(tmp_path,monkeypatch):
    from collections import namedtuple
    usage=namedtuple('Usage','total used free')
    monkeypatch.setattr(store.shutil,'disk_usage',lambda p:usage(6000000000,1000000000,5000000000))
    with pytest.raises(ValueError,match='free-space'):
        with store.writing(tmp_path,store.SESSION_CAP):raise AssertionError('must not enter')


def test_concurrent_writer_fails_without_pruning(tmp_path):
    with store.writing(tmp_path,store.SESSION_CAP):
        with pytest.raises(ValueError,match='writer'):
            with store.writing(tmp_path,store.RUN_CAP):raise AssertionError('must not enter')


def test_frozen_economic_spec_rejects_tuning():
    value=spec();value['news']['delays_seconds']=[1]
    with pytest.raises(ValueError):store.validate_spec(value)


def test_safe_path_and_ids_block_escape(tmp_path):
    with pytest.raises(ValueError):store.status(tmp_path,'../escape')
    pool=tmp_path/store.POOL;pool.parent.mkdir(parents=True);pool.symlink_to(tmp_path,target_is_directory=True)
    with pytest.raises(ValueError):
        with store.writing(tmp_path,store.RUN_CAP):raise AssertionError('must not enter')


def test_cli_rejects_replacement_analysis_inputs(tmp_path):
    from argparse import Namespace
    from terminal.prediction_lab.cli import dispatch
    args=Namespace(lab_action='windows',window_action='analyze',id='fixture',spec='replacement',selection=None)
    with pytest.raises(ValueError,match='frozen'):dispatch(tmp_path,args)
