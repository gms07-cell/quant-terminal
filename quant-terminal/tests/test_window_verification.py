"""Adversarial independent-source witness fixtures; all data is synthetic."""
import copy
from datetime import datetime,timezone
import hashlib
import importlib.util
import json
from pathlib import Path
import pytest
from terminal.prediction_lab import window_sources,window_tape

PATH=Path(__file__).resolve().parents[1]/'research/announcement-window-20261127/review/source_witness.py'
spec=importlib.util.spec_from_file_location('independent_source_witness',PATH)
witness=importlib.util.module_from_spec(spec);spec.loader.exec_module(witness)


def milliseconds(value):return int(datetime.fromisoformat(value.replace('Z','+00:00')).timestamp()*1000)


def source():
    return {'id':'synthetic-rksi','station':'RKSI','kind':'awc_metar_observation','city_date':'2026-11-28',
        'url':'https://aviationweather.gov/api/data/metar?ids=RKSI&format=json&hours=30',
        'raw_url':'https://aviationweather.gov/api/data/metar?ids=RKSI&format=raw&hours=30',
        'market_ids':['ten'],'brackets':[{'market_id':'ten','lower':10,'upper':10}]}


def report(value,temp=10,correction=False):
    at=datetime.fromisoformat(value.replace('Z','+00:00'))
    return {'icaoId':'RKSI','obsTime':int(at.timestamp()),'receiptTime':at.isoformat(),'temp':temp,
        'metarType':'METAR','rawOb':('METAR COR ' if correction else 'METAR ')+'RKSI '+at.strftime('%d%H%MZ')+' 10005KT CAVOK '+str(temp).zfill(2)+'/07 Q1017'}


class Clock:
    def __init__(self,start):self.start=start;self.at=start
    def wall(self):return self.at*1_000_000
    def mono(self):return 1_000_000_000_000+(self.at-self.start)*1_000_000
    def stamp(self):return {'wall_ns':self.wall(),'monotonic_ns':self.mono()}


def make_tape(tmp_path,monkeypatch,*,kind='fresh',candidate_change=None,selected_change=None,selected_at=None,skip_selection=False,insert_error=False,claim_span=False,observation=None,warmup=False):
    start=milliseconds('2026-11-27T23:30:00Z');clock=Clock(start);src=source();selection={'sources':[src],'markets':[{'id':'ten'}],'synthetic_fixture':True}
    path=tmp_path/'tape'
    with monkeypatch.context() as patch:
        patch.setattr(window_tape.time,'time_ns',clock.wall);patch.setattr(window_tape.time,'monotonic_ns',clock.mono);patch.setattr(window_tape.time,'monotonic',lambda:clock.mono()/1e9)
        capture_spec={'synthetic_fixture':True,'lead_seconds':900,'post_seconds':1800,'discovery_seconds':5400,
            'absolute_seconds':7200,'real_orders':0,'paid_services':False}
        tape=window_tape.WindowTapeWriter(path,metadata={'selection':selection,'spec':capture_spec},deadline_ms=start+7200000,
            limits={'max_duration_ms':7200000,'max_ws_frames':3000000})
        old=report('2026-11-27T23:00:00Z',10);previous=None;selected=None
        def response(url,payload,at,raw=False,status=200):
            clock.at=at-10;requested=clock.stamp();clock.at=at;received=clock.stamp()
            body=payload.encode() if raw else json.dumps(payload).encode()
            return {'body':body,'data':None if raw else payload,'error':None if status==200 else 'HTTP error',
                'receipt':{'name':'synthetic','url':url,'method':'GET','status':status,'error':None if status==200 else 'HTTP error',
                    'requested_at':requested,'received_at':received,'body_sha256':hashlib.sha256(body).hexdigest(),'read_only':True}}
        def poll(rows,at,suppress_selection=False):
            nonlocal previous,selected
            a=response(src['url'],rows,at);tape.http(a)
            b=response(src['raw_url'],'\n'.join(x['rawOb'] for x in rows),at+20,raw=True);tape.http(b)
            state,candidates=window_sources.interpret_metar_response(src,a,previous,raw_response=b)
            clock.at=at+21;tape.row('news',state);previous=state
            for actual in candidates:
                candidate=copy.deepcopy(actual)
                if candidate_change:candidate_change(candidate)
                clock.at=at+22;envelope=tape.row('source_candidates',candidate);available=envelope['recorded_at']['wall_ns']//1_000_000+1
                if not suppress_selection and not skip_selection and actual['capture_trigger_eligible']:
                    event={**candidate,'id':'observed-'+candidate['report_id'],'announcement_ms':available,
                        'source_available_ms':available,'available_ms':available,'selected_window_start_ms':available-900000,
                        'selected_window_end_ms':available+1800000,'source_time_basis':'local_recorder_availability',
                        'global_first_publication_verified':False}
                    if selected_change:selected_change(event)
                    clock.at=at+23;tape.row('selected_event',event);selected=event
        poll([old],start+100)
        previous_rows=[old]
        if warmup:
            previous_rows.append(report('2026-11-27T23:30:00Z',7))
            poll(previous_rows,start+60000,suppress_selection=True)
        if insert_error:
            bad=response(src['url'],[],start+10000,status=503);tape.http(bad)
            clock.at+=1;tape.row('news',{'valid':False,'error':'invalid original source response','source_sha256':bad['receipt']['body_sha256']})
        if kind=='fresh':new=report(observation or '2026-11-28T00:00:00Z',11)
        elif kind=='no_signal':new=report('2026-11-28T00:00:00Z',9)
        elif kind=='correction':new=report('2026-11-28T00:00:00Z',11,True)
        elif kind=='backfill':new=report('2026-11-27T22:00:00Z',11)
        elif kind=='baseline_only':new=None
        if new:poll(previous_rows+[new],selected_at if selected_at is not None else start+1805000)
        clock.at=(selected['selected_window_end_ms'] if selected else start+3600000)
        summary={'started_ms':start,'absolute_end_ms':start+7200000,'selected_event':selected,'ended_ms':clock.at,
            'full_45minute_time_span':bool(selected) or claim_span,'synthetic_fixture':True}
        tape.seal('completed' if selected else 'no_event',summary=summary)
    return path,selection,selected


def test_exact_retained_fresh_generation_is_verified_without_global_first_claim(tmp_path,monkeypatch):
    path,selection,event=make_tape(tmp_path,monkeypatch)
    result=witness.verify(path,selection=selection,expected_event=event)
    assert result['counts']['baselines']==1 and result['counts']['selected_events']==1
    assert result['full_45minute_time_span'] and not result['book_coverage_verified']
    assert not result['global_first_publication_verified'] and result['generations'][0]['signals']=={'ten':'NO'}


def test_unchanged_maximum_is_not_an_invented_trading_signal(tmp_path,monkeypatch):
    path,_,_=make_tape(tmp_path,monkeypatch,kind='no_signal')
    result=witness.verify(path)
    assert result['generations'][0]['signals']=={}
    assert result['counts'].get('generations_with_incremental_signal',0)==0


@pytest.mark.parametrize('kind',['correction','backfill'])
def test_late_or_corrected_reports_are_retained_but_not_selected(tmp_path,monkeypatch,kind):
    path,_,_=make_tape(tmp_path,monkeypatch,kind=kind)
    result=witness.verify(path)
    assert result['selected_event'] is None and not result['full_45minute_time_span']
    assert result['generations'][0]['eligible'] is False


@pytest.mark.parametrize('change',[
    lambda c:c.update(signals={}),lambda c:c.update(is_correction=True),
    lambda c:c.update(source_sha256='a'*64),lambda c:c.update(observed_ms=c['observed_ms']+1),
    lambda c:c.update(publication_time_verified=True),lambda c:c.update(source_available_ms=0),
    lambda c:c.update(id='forged-identity',report_id='forged-identity'),
    lambda c:c.update(market_ids=['unrelated-contract']),lambda c:c.update(temperature_unit='F'),
])
def test_mismatching_candidate_claims_fail_closed(tmp_path,monkeypatch,change):
    path,_,_=make_tape(tmp_path,monkeypatch,candidate_change=change)
    with pytest.raises(ValueError):witness.verify(path)


@pytest.mark.parametrize('change',[
    lambda e:e.update(available_ms=e['available_ms']-1),
    lambda e:e.update(selected_window_start_ms=e['selected_window_start_ms']-1),
    lambda e:e.update(report_id='different-announcement'),lambda e:e.update(signals={}),
    lambda e:e.update(global_first_publication_verified=True),
])
def test_selected_event_must_use_exact_recorder_availability_and_interpretation(tmp_path,monkeypatch,change):
    path,_,_=make_tape(tmp_path,monkeypatch,selected_change=change)
    with pytest.raises(ValueError):witness.verify(path)


def test_skipping_first_eligible_generation_is_detected(tmp_path,monkeypatch):
    path,_,_=make_tape(tmp_path,monkeypatch,skip_selection=True)
    with pytest.raises(ValueError,match='not selected'):witness.verify(path)


def test_source_http_failure_is_counted_without_resetting_baseline(tmp_path,monkeypatch):
    path,_,_=make_tape(tmp_path,monkeypatch,insert_error=True)
    result=witness.verify(path)
    assert result['counts']['invalid_source_polls']==1 and result['counts']['baselines']==1
    assert result['counts']['selected_events']==1


def test_early_original_bulletin_warms_state_but_only_later_eligible_generation_is_selected(tmp_path,monkeypatch):
    path,_,_=make_tape(tmp_path,monkeypatch,warmup=True)
    result=witness.verify(path)
    assert len(result['generations'])==2
    assert [row['eligible'] for row in result['generations']]==[False,True]
    assert result['selected_event']['report_id']==result['generations'][1]['candidate_id']


def test_false_completed_window_without_an_event_is_rejected(tmp_path,monkeypatch):
    path,_,_=make_tape(tmp_path,monkeypatch,kind='baseline_only',claim_span=True)
    with pytest.raises(ValueError,match='falsely claims'):witness.verify(path)


def test_supplied_selection_cannot_change_frozen_source(tmp_path,monkeypatch):
    path,selection,_=make_tape(tmp_path,monkeypatch);selection['sources'][0]['station']='KLGA'
    with pytest.raises(ValueError,match='selection differs'):witness.verify(path,selection=selection)


def test_selected_event_before_fifteen_minutes_is_not_eligible(tmp_path,monkeypatch):
    path,_,_=make_tape(tmp_path,monkeypatch,selected_at=milliseconds('2026-11-27T23:44:00Z'),
        observation='2026-11-27T23:40:00Z')
    with pytest.raises(ValueError,match='no eligible'):witness.verify(path)


def test_selection_after_ninety_minute_discovery_limit_is_rejected(tmp_path,monkeypatch):
    path,_,_=make_tape(tmp_path,monkeypatch,selected_at=milliseconds('2026-11-28T01:00:00Z'))
    with pytest.raises(ValueError):witness.verify(path)


def test_independent_parser_matches_actual_retained_primary_baseline():
    folder=PATH.parent.parent/'sources';selection=json.loads((folder/'selection.json').read_text());src=selection['sources'][0]
    def response(name,seq):
        receipt=json.loads((folder/(name+'.receipt.json')).read_text());raw=(folder/(name+'.body')).read_bytes()
        return receipt,raw,seq,receipt['received_at']['wall_ns']//1_000_000+1
    receipt,body,_,_=response('rksi-full-baseline',1)
    assert hashlib.sha256(body).hexdigest()==receipt['body_sha256']
    reports,rejected=witness.decode_reports(src,body,receipt['received_at']['wall_ns']//1_000_000)
    rawreceipt,raw,_,_=response('rksi-raw-baseline',2)
    assert hashlib.sha256(raw).hexdigest()==rawreceipt['body_sha256']
    assert len(reports)==17 and max(x['rounded_temperature'] for x in reports.values())==10
    assert all(x['raw_text'] in raw.decode().splitlines() for x in reports.values())
    # Exploration receipts predate the capture protocol and lack method/read_only.
    # They prove the data parser, not new live capture-envelope conformance.
    with pytest.raises(ValueError,match='non-read-only'):
        witness.derive(src,response('rksi-full-baseline',1),response('rksi-raw-baseline',2),None,{})


@pytest.mark.parametrize('raw',[b'[{"obsTime":1,"obsTime":2}]',b'[{"temp":NaN}]'])
def test_ambiguous_json_cannot_establish_source_content(raw):
    with pytest.raises(ValueError):witness.decode_reports(source(),raw,milliseconds('2026-11-28T00:05:00Z'))


def test_independent_parser_prefers_tenths_remark_and_rounds_negative_tie_upward():
    row=report('2026-11-27T23:00:00Z')
    row.update(temp=-8.5,rawOb='METAR RKSI 272300Z 10005KT CAVOK M09/M10 Q1017 RMK T10851100')
    rows,_=witness.decode_reports(source(),json.dumps([row]).encode(),milliseconds('2026-11-27T23:05:00Z'))
    assert next(iter(rows.values()))['rounded_temperature']==-8
    row['rawOb']=row['rawOb'].replace('T10851100','T1085BAD')
    with pytest.raises(ValueError,match='no valid'):
        witness.decode_reports(source(),json.dumps([row]).encode(),milliseconds('2026-11-27T23:05:00Z'))


def test_standalone_cli_writes_self_contained_review_artifact(tmp_path,monkeypatch):
    import subprocess,sys
    path,_,_=make_tape(tmp_path,monkeypatch);output=tmp_path/'witness.json'
    result=subprocess.run([sys.executable,'-B',str(PATH),str(path),'--output',str(output)],capture_output=True,text=True,timeout=20)
    assert result.returncode==0,result.stdout+result.stderr
    audit=json.loads(output.read_text());assert audit['status']=='verified_source_evidence' and audit['real_orders']==0
