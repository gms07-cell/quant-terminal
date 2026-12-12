"""Primary-source availability and delayed-confirmation regression checks."""
from copy import deepcopy
import pytest
from terminal.prediction_lab import window3_sources as w
from test_window2_sources import source, response, report, B, N


def baseline():
    t=w.ComparisonTracker(source())
    t.observe('awc_json', response('awc_json',[report()],B))
    t.observe('awc_raw', response('awc_raw',[report()],B+100))
    return t


def test_primary_does_not_wait_for_raw_and_confirmation_never_backdates():
    t=baseline();rows=[report(),report('2026-11-28T23:30:00Z',4)]
    out=t.observe('awc_json',response('awc_json',rows,N));c=out['candidates'][0];original=deepcopy(c)
    assert c['source_available_ms']==N+1 and c['signals']=={'m3':'NO'}
    later=t.observe('awc_raw',response('awc_raw',rows,N+65000))
    assert later['candidates']==[] and c==original
    conf=later['state']['corroborations'][c['id']]
    assert conf['wait_after_primary_ms']==65000 and conf['comparison_available_ms']==N+65001
    assert not conf['changes_primary_decision']
    assert later['state']['strict_candidates'][0]['source_available_ms']==N+65001


def test_raw_first_is_not_a_primary_decision():
    t=baseline();rows=[report(),report('2026-11-28T23:30:00Z',4)]
    assert t.observe('awc_raw',response('awc_raw',rows,N))['candidates']==[]
    out=t.observe('awc_json',response('awc_json',rows,N+500));c=out['candidates'][0]
    assert c['source_available_ms']==N+501
    assert out['state']['corroborations'][c['id']]['wait_after_primary_ms']==0


def test_nonincremental_update_is_retained_without_signal():
    t=baseline();c=t.observe('awc_json',response('awc_json',[report(),report('2026-11-28T23:30:00Z',2)],N))['candidates'][0]
    assert c['original_source_verified'] and not c['signals'] and not c['capture_trigger_eligible']


@pytest.mark.parametrize('new',[report('2026-11-28T23:30:00Z',4,True),report('2026-11-28T22:30:00Z',4)])
def test_correction_and_backfill_never_become_primary_trade_trigger(new):
    t=baseline();out=t.observe('awc_json',response('awc_json',[report(),new],N))
    assert out['candidates'] and not out['candidates'][0]['capture_trigger_eligible']


def test_failed_or_malformed_primary_cannot_advance_baseline():
    t=baseline();before=deepcopy(t.primary)
    out=t.observe('awc_json',response('awc_json',[report()],N,error='HTTP503'))
    assert out['candidates']==[] and t.primary==before
    bad=report('2026-11-28T23:30:00Z',4);bad['temp']=99
    broken=response('awc_json',[report(),bad],N+100)
    with pytest.raises(ValueError):w.interpret_primary_response(source(),broken,before)
    out=t.observe('awc_json',broken)
    assert not out['candidates'] and t.primary==before


def test_old_version_cannot_retrigger_after_later_poll():
    t=baseline();rows=[report(),report('2026-11-28T23:30:00Z',4)]
    assert len(t.observe('awc_json',response('awc_json',rows,N))['candidates'])==1
    assert t.observe('awc_json',response('awc_json',rows,N+5000))['candidates']==[]
    assert t.observe('awc_json',response('awc_json',[report()],N+10000))['candidates']==[]
