"""Public lab workflow, failure preservation and classification/integrity boundaries."""
from copy import deepcopy
import json
from pathlib import Path
from types import SimpleNamespace
import pytest

from terminal.prediction_lab.cli import dispatch
from terminal.prediction_lab.catalogue import LAB, canonical, digest, episode_detail, overview
from terminal.prediction_lab.replay import build_closed_fixture
from terminal.prediction_lab.studies import run_replay, run_detail, reproduce, source_readiness, writing


def fixture(root):
    path=root/LAB/'episodes'/'synthetic-closed-ledger-v1'
    return build_closed_fixture(path)


def test_demo_reuses_verified_inputs_but_keeps_separate_runs(tmp_path):
    args = SimpleNamespace(lab_action='demo')
    first = dispatch(tmp_path, args)
    second = dispatch(tmp_path, args)
    assert first['run_id'] != second['run_id']
    assert first['result'] == second['result']
    assert second['result']['balance']['cash'] == '11.82'
    assert reproduce(tmp_path, first['run_id'])['reproduced']
    spec = Path(first['spec_path'])
    spec.write_text('{"initial_cash":"999"}')
    with pytest.raises(ValueError, match='specification differs'):
        dispatch(tmp_path, args)
    assert json.loads(spec.read_text()) == {'initial_cash': '999'}


def test_documented_order_age_examples(tmp_path):
    episode = 'synthetic-closed-ledger-v1'
    fixture(tmp_path)
    path = Path(__file__).resolve().parents[1] / 'examples' / 'late-order.json'
    order = json.loads(path.read_text())
    late = run_replay(tmp_path, episode, order)['result']
    assert late['actions'][0]['reason'] == 'future_or_stale_book'
    assert late['balance']['cash'] == '10'
    order['orders'][0]['arrival_ns'] = 2_000_000_000
    early = run_replay(tmp_path, episode, order)['result']
    assert early['actions'][0]['filled_quantity'] == '6'
    assert early['balance']['cash'] == '13.24'


@pytest.mark.parametrize('action,operation', [('events','import-archive'), ('fills','import-archive'), ('pendulum','analyze')])
def test_archive_fallback_stops_if_second_environment_lacks_arrow(tmp_path,monkeypatch,action,operation):
    import importlib.util
    import sys
    interpreter = tmp_path / '.runtime/qlib/bin/python'
    interpreter.parent.mkdir(parents=True)
    interpreter.touch()
    monkeypatch.setattr(sys, 'executable', str(interpreter))
    original = importlib.util.find_spec
    monkeypatch.setattr(importlib.util, 'find_spec', lambda name: None if name=='pyarrow' else original(name))
    arg = {'events':'event_action','fills':'fill_action','pendulum':'pendulum_action'}[action]
    with pytest.raises(ValueError, match='PyArrow is required'):
        dispatch(tmp_path, SimpleNamespace(lab_action=action, id='test', spec='spec.json', **{arg:operation}))


def test_clean_catalogue_does_not_report_an_absent_recording(tmp_path):
    catalogue = overview(tmp_path)
    assert catalogue['capture']['integrity'] == 'not_installed'
    assert catalogue['funnel']['new_qualifying_announcements_latest_capture'] is None
    assert catalogue['funnel']['imported_recorded_episodes'] == 0
    assert 'No verified historical recording' in catalogue['blockers'][0]['evidence']


def test_end_to_end_closed_ledger_and_frozen_reproduction(tmp_path):
    data=fixture(tmp_path)
    run=run_replay(tmp_path,'synthetic-closed-ledger-v1',data['spec'])
    assert run['status']=='completed'
    assert run['result']['balance']['cash']=='11.82'
    assert run['classification']=='software_fixture'
    assert run_detail(tmp_path,run['run_id'])['integrity']=='verified'
    assert reproduce(tmp_path,run['run_id'])['reproduced']
    view=overview(tmp_path)
    assert view['funnel']['software_fixture_episodes']==1
    assert view['funnel']['independent_eligible_news_events']==0


def test_relabelled_synthetic_run_is_rejected_even_with_rehashed_report(tmp_path):
    data=fixture(tmp_path)
    run=run_replay(tmp_path,'synthetic-closed-ledger-v1',data['spec'])
    folder=tmp_path/LAB/'runs'/run['run_id']
    report=json.loads((folder/'report.json').read_bytes());report['data_kind']='recorded'
    raw=canonical(report)
    (folder/'report.json').write_bytes(raw)
    manifest=json.loads((folder/'manifest.json').read_bytes());manifest['artifacts']['report.json']=digest(raw)
    (folder/'manifest.json').write_bytes(canonical(manifest))
    with pytest.raises(ValueError,match='binding'):
        run_detail(tmp_path,run['run_id'])


def test_failed_replay_is_retained_not_silently_dropped(tmp_path):
    data=fixture(tmp_path);bad=deepcopy(data['spec']);bad['initial_cash']='-1'
    run=run_replay(tmp_path,'synthetic-closed-ledger-v1',bad)
    assert run['status']=='failed'
    assert run_detail(tmp_path,run['run_id'])['integrity']=='verified'
    assert (tmp_path/LAB/'runs'/run['run_id']/'spec.json').is_file()
    with pytest.raises(ValueError,match='Failed'):
        reproduce(tmp_path,run['run_id'])


def test_preview_and_readiness_never_promote_fixture_to_evidence(tmp_path):
    fixture(tmp_path)
    detail=episode_detail(tmp_path,'synthetic-closed-ledger-v1','YES',1)
    assert detail['book_rows_returned']==1
    assert detail['real_orders']==0
    readiness=source_readiness(tmp_path,'synthetic-closed-ledger-v1')
    assert readiness['data_kind']=='synthetic'
    assert not readiness['seventy_two_hour_reliability_gate_passed']
    assert not readiness['eligible_for_global_first_publication_study']


def test_capacity_blocks_writer_before_artifacts_are_created(tmp_path,monkeypatch):
    import terminal.prediction_lab.studies as module
    monkeypatch.setattr(module,'MAX_LAB_BYTES',100)
    with pytest.raises(ValueError,match='capacity'):
        with writing(tmp_path,101):
            pytest.fail('budget must reject before work')
    assert not list((tmp_path/LAB).glob('runs/*'))


def test_episode_directory_identity_is_bound_before_run(tmp_path):
    data=fixture(tmp_path)
    old=Path(data['episode_path']);old.rename(old.with_name('alias'))
    with pytest.raises(ValueError,match='identity'):
        run_replay(tmp_path,'alias',data['spec'])
    assert not (tmp_path/LAB/'runs').exists()
