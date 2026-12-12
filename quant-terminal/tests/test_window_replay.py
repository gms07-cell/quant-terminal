"""End-to-end retained-source replay fixtures; no live data or economic tuning."""
from datetime import datetime
from pathlib import Path
import hashlib,json
from types import SimpleNamespace
import pytest
from terminal.prediction_lab import window_tape as tape,window_sources as source
from terminal.prediction_lab import window_replay as replay,window_capture
from terminal.prediction_lab.event_experiments import NEWS


def milliseconds(text):return int(datetime.fromisoformat(text.replace('Z','+00:00')).timestamp()*1000)


def fixture(tmp_path,monkeypatch,new_temperature=11,corrupt_candidate=False):
    start=milliseconds('2026-11-27T23:30:00Z');clock={'ms':start}
    def stamp(at=None):
        value=clock['ms'] if at is None else at
        return {'wall_ns':value*1000000,'monotonic_ns':(value-start+1000000)*1000000}
    fake=SimpleNamespace(time_ns=lambda:stamp()['wall_ns'],monotonic_ns=lambda:stamp()['monotonic_ns'],monotonic=lambda:stamp()['monotonic_ns']/1e9)
    monkeypatch.setattr(tape,'time',fake)
    src={'id':'synthetic-rksi','kind':'awc_metar_observation','station':'RKSI','city_date':'2026-11-28',
        'url':source.METAR_URLS['RKSI']['json'],'raw_url':source.METAR_URLS['RKSI']['raw'],
        'market_ids':['m'],'brackets':[{'market_id':'m','lower':10,'upper':10}]}
    market={'id':'m','condition_id':'m','tokens':{'YES':'y','NO':'n'},'question':'Synthetic10C bracket'}
    selection={'sources':[src],'markets':[market],'synthetic':True}
    path=tmp_path/'tape';writer=tape.WindowTapeWriter(path,metadata={'selection':selection,'spec':window_capture.CAPTURE_SPEC},
        deadline_ms=start+7200000,limits={'max_duration_ms':7200000})
    def metar(at,temp):
        date=datetime.fromtimestamp(at/1000,datetime.fromisoformat('2026-01-01T00:00:00+00:00').tzinfo)
        return {'icaoId':'RKSI','obsTime':at//1000,'receiptTime':date.isoformat(),'temp':temp,'metarType':'METAR',
            'rawOb':'METAR RKSI '+date.strftime('%d%H%MZ')+' 10005KT CAVOK '+str(temp).zfill(2)+'/05 Q1017'}
    old=metar(start-1800000,10);previous=None
    def poll(rows,at):
        nonlocal previous
        def response(url,payload,when,israw=False):
            body=payload.encode() if israw else json.dumps(payload).encode()
            return {'body':body,'data':None if israw else payload,'error':None,'receipt':{'url':url,'method':'GET','status':200,
                'error':None,'body_sha256':hashlib.sha256(body).hexdigest(),'requested_at':stamp(when-5),
                'received_at':stamp(when),'duration_ms':5,'bytes':len(body),'read_only':True}}
        a=response(src['url'],rows,at);clock['ms']=at;writer.http(a)
        b=response(src['raw_url'],'\n'.join(r['rawOb'] for r in rows),at+10,True);clock['ms']=at+10;writer.http(b)
        state,candidates=source.interpret_metar_response(src,a,previous,raw_response=b)
        clock['ms']=at+11;writer.row('news',state);previous=state
        return candidates
    poll([old],start+100)
    clock['ms']=start+1000;writer.row('connections',{'event':'subscribed','connection_id':'c','tokens':['y','n'],'at':stamp()})
    frame=0
    def books(at):
        nonlocal frame
        clock['ms']=at;frame+=1
        raw=json.dumps([{'event_type':'book','market':'m','asset_id':t,'timestamp':str(at),
            'bids':[{'price':'.48','size':'100'}],'asks':[{'price':'.52','size':'100'}]} for t in ('y','n')])
        writer.row('ws_frames',{'id':'frame-'+str(frame),'connection_id':'c','frame_sequence':frame,
            'network_received_at':stamp(),'subscription_started_ms':start+1000,'raw_text':raw,
            'bytes':len(raw.encode()),'body_sha256':hashlib.sha256(raw.encode()).hexdigest(),'read_only':True})
    update=start+1805000;books(update-10)
    candidate=poll([old,metar(start+1800000,new_temperature)],update)[0]
    if corrupt_candidate:candidate['known_max_after']=123
    clock['ms']=update+12;row=writer.row('source_candidates',candidate);at=row['recorded_at']['wall_ns']//1000000+1
    event={**candidate,'id':'observed-'+candidate['report_id'],'announcement_ms':at,'source_available_ms':at,'available_ms':at,
        'source_time_basis':'local_recorder_availability','global_first_publication_verified':False,
        'selected_window_start_ms':at-900000,'selected_window_end_ms':at+1800000,
        'selection_policy':'first_verified_original_after_15min_lead'}
    clock['ms']=at;writer.row('selected_event',event)
    for offset in range(1,124):books(at+offset*1000-1)
    clock['ms']=event['selected_window_end_ms']
    writer.seal('completed',summary={'started_ms':start,'ended_ms':clock['ms'],'absolute_end_ms':start+7200000,
        'selected_event':event,'full_45minute_time_span':True,'synthetic':True})
    return path,event


def test_streamed_retained_source_to_fixed_delay_cases(tmp_path,monkeypatch):
    path,event=fixture(tmp_path,monkeypatch)
    result,capture=replay.analyze_tape(path,{'news':NEWS})
    assert result['source_verification']['status']=='verified_against_retained_primary_bodies'
    assert result['summary']['incremental_signal_markets']==1
    assert len(result['cases'])==4
    assert {c['delay_seconds'] for c in result['cases']}=={5,10,30,60}
    assert all(c['status']=='conditional_depth_diagnostic' for c in result['cases'])
    assert result['summary']['valid_delay_book_diagnostics']==8
    assert result['summary']['actual_fills']==0 and not result['profitability_established']
    assert len(capture['observations'])<700
    assert result['quality']['sampled_states']==5402
    assert replay.analyze_tape(path,{'news':NEWS})[0]==result


def test_verified_update_without_signal_abstains_at_all_delays(tmp_path,monkeypatch):
    path,_=fixture(tmp_path,monkeypatch,new_temperature=9)
    result,_=replay.analyze_tape(path,{'news':NEWS})
    assert result['summary']['verified_original_source_updates']==1
    assert result['summary']['incremental_signal_markets']==0
    assert all(c['reason']=='verified_bulletin_without_new_bracket_information' for c in result['cases'])
    assert all(c['status']=='unavailable' for c in result['cases'])
    assert len(result['delay_diagnostics'])==8


def test_source_candidate_tampering_fails_against_retained_bodies(tmp_path,monkeypatch):
    path,_=fixture(tmp_path,monkeypatch,corrupt_candidate=True)
    with pytest.raises(ValueError,match='candidate'):replay.analyze_tape(path,{'news':NEWS})


def test_ambiguous_json_rejected():
    with pytest.raises(ValueError):replay.decode('{"x":1,"x":2}')
    with pytest.raises(ValueError):replay.decode('{"x":NaN}')


def settings(at=1000,**changes):
    return {'market_id':'m','available_ms':at+1,'observed_ms':at,'valid':True,'fee_known':True,
        'fees_enabled':True,'min_order_size':5,'fee_model':{'rate':.01,'exponent':1,'takerOnly':True},**changes}


def test_fee_proof_requires_causal_fresh_compatible_metadata():
    row=settings()
    assert replay.fee_at([row],'m',1000)['rate'] is None
    assert replay.fee_at([row],'m',1001)['rate']=='0.01'
    assert replay.fee_at([row],'m',61001)['rate'] is None
    assert replay.fee_at([settings(fee_model={'rate':.01,'exponent':2,'takerOnly':True})],'m',1001)['rate'] is None
    assert replay.fee_at([settings(valid=False)],'m',1001)['rate'] is None
    assert replay.fee_at([settings(fees_enabled=False,fee_model=None)],'m',1001)['rate']=='0'


def test_minimum_units_and_rounding_assumptions_remain_separate():
    case={'market_id':'m','delay_seconds':5,'decision_ms':5000,'arrival_ms':6000,'exit_ms':66000,
        'entry_book':{'min_order_size':5},'exit_book':{'min_order_size':5},
        'ledgers':[{'fee_rate':'0.01','entry':{'quantity':'10','gross':'4'},'exit':{'quantity':'10','gross':'5'},
            'conditional_roundtrip_pnl':'.5'}]}
    replay._cost_checks(case,[settings(1000),settings(65000)],0)
    ledger=case['ledgers'][0]
    assert ledger['matches_current_fee_metadata']
    assert ledger['minimum_checks']['entry']['status']=='below_conservative_dual_minimum'
    assert not ledger['cost_eligible_conditional_roundtrip']
    assert ledger['rounding_reserve_sensitivities'][2]['additional_cash_reserve_usdc']=='0.00200'
    assert not ledger['exact_fee_charge_verified']
