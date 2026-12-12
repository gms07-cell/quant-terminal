"""Independent synthetic acceptance for streaming window reconstruction."""
from copy import deepcopy
from decimal import Decimal as D
import hashlib
import importlib
import json

import pytest


def module():return importlib.import_module('terminal.prediction_lab.window2_replay')


def selection():
    return {'markets':[{'id':'m','condition_id':'m','gamma_market_id':'1',
        'tokens':{'YES':'y','NO':'n'},'question':'Synthetic binary market'}]}


def envelope(sequence,stream,value,at,*,fraction_ns=0):
    stamp=at*1_000_000+fraction_ns
    return {'sequence':sequence,'stream':stream,'value':value,
        'recorded_at':{'wall_ns':stamp,'monotonic_ns':stamp+5_000_000}}


def raw_book(token='y',price='.48',ask='.52',exchange=900):
    return {'event_type':'book','market':'m','asset_id':token,'timestamp':str(exchange),
        'bids':[{'price':price,'size':'100'}],'asks':[{'price':ask,'size':'100'}]}


def ws(sequence,at,payload,*,network=None,fraction_ns=0):
    raw=payload if isinstance(payload,str) else json.dumps(payload,separators=(',',':'))
    network=at if network is None else network
    value={'id':'frame-'+str(sequence),'connection_id':'c','frame_sequence':sequence,
        'network_received_at':{'wall_ns':network*1_000_000,'monotonic_ns':network*1_000_000+5_000_000},
        'subscription_started_ms':0,'body_sha256':hashlib.sha256(raw.encode()).hexdigest(),
        'bytes':len(raw.encode()),'raw_text':raw,'read_only':True}
    return envelope(sequence,'ws_frames',value,at,fraction_ns=fraction_ns)


def subscribe(sequence=1,at=0):
    return envelope(sequence,'connections',{'event':'subscribed','connection_id':'c','tokens':['y','n'],
        'at':{'wall_ns':at*1_000_000,'monotonic_ns':at*1_000_000+5_000_000}},at)


def checkpoint(sequence=3,at=1300,network=None,**extra):
    network=at if network is None else network
    row={'id':'rest-'+str(sequence),'market_id':'m','token_id':'y','venue':'polymarket','kind':'rest_snapshot',
        'independent':True,'received_ms':network,'network_received_ms':network,'request_started_ms':network-100,
        'bids':[['.48','100']],'asks':[['.52','100']],'source_sha256':'a'*64,
        'valid':True,'market_active':True,'clock_mode':'live_receipt',**extra}
    return envelope(sequence,'checkpoints',row,at)


def replay(records,cutoffs=(2000,),low=0,high=10000):
    engine=module().StreamReplay(selection(),list(cutoffs),low,high,anchor=0)
    for row in records:engine.consume(row)
    return engine.finish()


def state(result,at,token='y'):
    return next(r for r in result['observations'] if r['sampled_at_ms']==at and r['token_id']==token)


def prices(row,key):return {D(p):D(q) for p,q in row[key]}


def meta(sequence=1,at=100,valid=True):
    return envelope(sequence,'settings',{'market_id':'m','observed_ms':at-1,'source_sha256':'b'*64,'valid':valid},at)


def ws_state(result,at,token='y'):
    return next(r for r in result['ws_observations'] if r['sampled_at_ms']==at and r['token_id']==token)


def test_primary_rest_is_ready_without_ws_subscription():
    result=replay([meta(),checkpoint(sequence=2,at=1000)],cutoffs=(1000,1001,6001,6002))
    assert not state(result,1000)['valid'] and state(result,1001)['valid']
    assert state(result,6001)['valid'] and not state(result,6002)['valid']
    assert not ws_state(result,1001)['valid']


def test_ws_snapshot_never_invents_independent_http_sample():
    result=replay([subscribe(),meta(2),ws(3,1000,raw_book())],cutoffs=(1001,))
    assert ws_state(result,1001)['valid'] and not state(result,1001)['valid']


def test_ws_disconnect_does_not_invalidate_new_independent_http_sample():
    gap=envelope(4,'gaps',{'start_ms':1100,'end_ms':1200,'scope':'all','reason':'disconnect'},1200)
    result=replay([subscribe(),meta(2),ws(3,1000,raw_book()),gap,checkpoint(5,1300)])
    assert state(result,2000)['valid'] and not ws_state(result,2000)['valid']
    assert result['ws_gaps'] and not result['gaps']


def test_latest_bad_rest_sample_blocks_fallback():
    result=replay([meta(),checkpoint(2,1000),checkpoint(3,1500,valid=False)])
    assert not state(result,2000)['valid']
    assert prices(state(result,2000),'bids')=={D('.48'):D(100)}


def test_same_ms_all_rows_apply_before_cutoff_with_no_future_rescue():
    first=checkpoint(2,1000)
    second=checkpoint(3,1000,valid=False)
    result=replay([meta(),first,second],cutoffs=(1000,1001))
    assert not state(result,1000)['valid'] and not state(result,1001)['valid']


def test_canonical_recording_lag_does_not_refresh_old_http_quote():
    result=replay([meta(),checkpoint(2,10000,network=1000)],cutoffs=(10000,10001),high=11000)
    assert not state(result,10001)['valid'] and state(result,10001)['quote_received_ms']==1000


def test_metadata_failure_and_later_validated_recovery_are_causal():
    records=[meta(),checkpoint(2,1000),meta(3,1200,False),meta(4,1500,True)]
    result=replay(records,cutoffs=(1100,1300,1500,1501))
    assert state(result,1100)['valid'] and not state(result,1300)['valid']
    assert not state(result,1500)['valid'] and state(result,1501)['valid']


def test_resolved_native_market_stays_closed_on_rest_and_ws_after_metadata_recovery():
    resolved={'event_type':'market_resolved','market':'m','assets_ids':['y','n'],'timestamp':'1300'}
    records=[subscribe(),meta(2),ws(3,1000,[raw_book(),raw_book('n')]),checkpoint(4,1200),
        ws(5,1400,resolved),meta(6,1600),checkpoint(7,1700),ws(8,1800,raw_book(exchange=1700))]
    result=replay(records)
    assert not state(result,2000)['valid'] and state(result,2000)['market_resolved']
    assert not ws_state(result,2000)['valid'] and ws_state(result,2000)['market_resolved']


def test_bba_mismatch_does_not_damage_independent_rest_path():
    bad={'event_type':'best_bid_ask','market':'m','asset_id':'y','timestamp':'1400','best_bid':'.49','best_ask':'.52'}
    result=replay([subscribe(),meta(2),ws(3,1000,raw_book()),checkpoint(4,1200),ws(5,1500,bad)])
    assert state(result,2000)['valid'] and not ws_state(result,2000)['valid']
    assert prices(ws_state(result,2000),'bids')=={D('.48'):D(100)}


def test_causal_future_perturbation_cannot_rewrite_primary_state():
    prefix=[meta(),checkpoint(2,1000)]
    first=replay(prefix,cutoffs=(1100,1400))
    later=replay(prefix+[checkpoint(3,1500,bids=[['.49','10']])],cutoffs=(1100,1400))
    assert first['observations']==later['observations']


def test_primary_observation_remains_compatible_with_immutable_execution_adapter():
    from terminal.prediction_lab import event_execution
    result=replay([meta(),checkpoint(2,1000)],cutoffs=(1001,2000))
    rows=[r for r in result['observations'] if r['token_id']=='y']
    book=event_execution._book_at(event_execution._sorted_books(rows),2000,5000)
    assert book is not None and book['book_path']=='independent_rest_samples'


def test_normalized_http_minimum_unit_is_shares():
    result=replay([meta(),checkpoint(2,1000,min_order_size='5',min_order_size_unit='shares',tick_size='.01')])
    assert state(result,2000)['min_order_size_unit']=='shares'


def test_missing_metadata_is_not_tradable_even_with_fresh_quote():
    result=replay([checkpoint(1,1000)])
    assert not state(result,2000)['valid'] and 'metadata_missing_or_stale' in state(result,2000)['reasons']


def test_bounds_fail_instead_of_partial_success(monkeypatch):
    monkeypatch.setattr(module(),'MAX_OBSERVATION_BYTES',1)
    with pytest.raises(module().ReplayLimitError):replay([meta(),checkpoint(2,1000)])


def test_fixed_delay_cases_use_rest_without_inventing_ws_continuity():
    from terminal.prediction_lab import event_experiments
    anchor=1000;points=sorted({anchor+d*1000+x for d in (5,10,30,60) for x in (0,1000,61000)})
    records=[meta(1,100),meta(1,45000),meta(1,90000),
        envelope(1,'gaps',{'start_ms':100,'end_ms':200,'scope':'all','reason':'no_ws_subscription'},200)]
    records.extend(checkpoint(1,t-1,min_order_size='5',min_order_size_unit='shares',tick_size='.01') for t in points)
    records.sort(key=lambda r:r['recorded_at']['wall_ns'])
    for sequence,row in enumerate(records,1):row['sequence']=sequence
    result=replay(records,cutoffs=points,high=130000)
    result['events']=[{'id':'synthetic-event','market_ids':['m'],'announcement_ms':anchor,
        'source_available_ms':anchor+1,'signals':{'m':'YES'},'signal_source_sha256':'c'*64,
        'source_time_basis':'local_recorder_availability'}]
    cases=event_experiments.news_cases(result,{})
    assert [c['delay_seconds'] for c in cases]==[5,10,30,60]
    assert all(c['status']=='conditional_depth_diagnostic' for c in cases)
    assert all(c['entry_book']['book_path']=='independent_rest_samples' for c in cases)
    assert all(not c['entry_book']['ws_continuity_proven'] and c['actual_fills']==0 for c in cases)


@pytest.mark.parametrize('delta',[251000000,-251000000])
def test_network_clock_discontinuity_cannot_be_hidden_by_recorder(delta):
    row=ws(3,2000,raw_book(),network=1900)
    row['value']['network_received_at']['monotonic_ns']+=delta
    with pytest.raises(ValueError,match='network clock'):
        replay([subscribe(),meta(2),row])


def test_http_network_clock_contract_checks_request_and_append_intervals():
    b=module();start={'wall_ns':1_000_000_000,'monotonic_ns':6_000_000_000}
    end={'wall_ns':1_100_000_000,'monotonic_ns':6_100_000_000}
    recorded={'wall_ns':1_200_000_000,'monotonic_ns':6_200_000_000}
    b.validate_network_clocks(end,recorded,start)
    with pytest.raises(ValueError,match='network clock'):
        b.validate_network_clocks({**end,'monotonic_ns':6_400_000_000},recorded,start)
    with pytest.raises(ValueError,match='network clock'):
        b.validate_network_clocks(end,{**recorded,'wall_ns':1_050_000_000},start)


def source_audit_fixture(tmp_path,corrupt_state=False):
    from datetime import datetime,timezone
    from terminal.prediction_lab import window2_sources as w,window2_capture as controller,event_sources as e
    at=int(datetime(2026,11,28,23,0,tzinfo=timezone.utc).timestamp()*1000)
    source={'id':'synthetic','kind':'awc_metar_observation','station':'RKSI','city_date':'2026-11-29',
        'url':w.METAR_URLS['RKSI']['json'],'raw_url':w.METAR_URLS['RKSI']['raw'],
        'market_ids':['9','10','11'],'brackets':[{'market_id':str(n),'lower':n,'upper':n} for n in (9,10,11)]}
    selected={'sources':[source],'markets':[{'id':str(n),'slug':'fixture-'+str(n),
        'tokens':{'YES':str(n)+'y','NO':str(n)+'n'}} for n in (9,10,11)]}
    inspection={'header':{'metadata':{'selection':selected}},'blobs':{},
        'manifest':{'summary':{'started_ms':at-1000,'absolute_end_ms':at+7200000,'selected_event':None}}}
    audit=module().SourceAudit(tmp_path,inspection);tracker=w.ComparisonTracker(source)
    (tmp_path/'blobs').mkdir();feeds={r['id']:r['url'] for r in w.feed_specs(source)}
    old={'icaoId':'RKSI','obsTime':(at-1800000)//1000,'receiptTime':'2026-11-28T22:30:00Z','metarType':'METAR',
        'rawOb':'METAR RKSI 282230Z 32006KT CAVOK 10/00 Q1014','temp':10}
    new={**old,'obsTime':at//1000,'receiptTime':'2026-11-28T23:00:00Z',
        'rawOb':'METAR RKSI 282300Z 32006KT CAVOK 11/00 Q1014','temp':11}
    sequence=0
    for provider,rows,when in [('awc_raw',[old],at),('awc_json',[old],at+20),
        ('awc_json',[old,new],at+901000),('awc_raw',[old,new],at+901020),('noaa_tgftp',[new],at+902000)]:
        raw=e.encode(rows) if provider=='awc_json' else ('\n'.join(r['rawOb'] for r in rows)+'\n').encode()
        if provider=='noaa_tgftp':raw=b'2026/11/28 23:00\n'+raw
        receipt={'url':feeds[provider],'status':200,'error':None,'bytes':len(raw),'body_sha256':e.digest(raw),
            'requested_at':{'wall_ns':(when-10)*1000000,'monotonic_ns':(when-10)*1000000},
            'received_at':{'wall_ns':when*1000000,'monotonic_ns':when*1000000}}
        response={'body':raw,'data':rows if provider=='awc_json' else None,'receipt':receipt,'error':None}
        sha=e.digest(raw);ref={'sha256':sha,'bytes':len(raw),'path':'blobs/'+sha+'.bin'}
        (tmp_path/ref['path']).write_bytes(raw);inspection['blobs'][sha]=ref
        sequence+=1;audit.consume(envelope(sequence,'http_receipts',{**receipt,'body_ref':ref},when+1))
        outcome=tracker.observe(provider,response)
        stored={'provider_id':provider,'response_sha256':sha,**{k:outcome[k] for k in ('state','comparison_rows','errors')}}
        if corrupt_state:stored['state']={**stored['state'],'global_first_publication_verified':True}
        sequence+=1;audit.consume(envelope(sequence,'source_observations',stored,when+2))
        for candidate in outcome['candidates']:
            sequence+=1;candidate_row=envelope(sequence,'source_candidates',candidate,when+3)
            audit.consume(candidate_row)
            eligible_at=when+4
            if controller.eligible(candidate,eligible_at,at-1000,at+7200000,inspection['manifest']['summary']['selected_event']):
                event=controller.selected_event(candidate,eligible_at)
                sequence+=1;audit.consume(envelope(sequence,'selected_event',event,when+4))
                inspection['manifest']['summary']['selected_event']=event
    return audit,inspection


def test_source_audit_replays_exact_three_provider_bodies_and_first_informative_update(tmp_path):
    audit,inspection=source_audit_fixture(tmp_path)
    proof=audit.finish()
    assert proof['polls']==5 and proof['source_generations']==1 and proof['original_source_verified']
    assert proof['polls_by_provider']=={'awc_json':2,'awc_raw':2,'noaa_tgftp':1}
    assert audit.selected['signals']=={'10':'NO'} and not proof['global_first_publication_verified']


def test_source_interpretation_tampering_is_not_accepted_even_when_original_body_is_valid(tmp_path):
    with pytest.raises(ValueError,match='differs from original'):
        source_audit_fixture(tmp_path,True)
