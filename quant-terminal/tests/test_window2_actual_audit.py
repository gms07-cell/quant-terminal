"""Auditor-only synthetic validation, written before sealed capture results."""
from copy import deepcopy
from datetime import datetime,timezone
import hashlib
import json
from pathlib import Path
import sys
import pytest

REVIEW=Path(__file__).resolve().parents[1]/'research/announcement-window-20261128/review'
sys.path.insert(0,str(REVIEW))
import actual2_audit as a
import actual2_sources as s
from actual2_common import encoded


def market():
    return {'id':'m','condition_id':'c','slug':'market','version':'v1','tokens':{'YES':'y','NO':'n'},'outcome_labels':{'YES':'Yes','NO':'No'}}

def response(url,data,at=100,method='GET',error=None):
    raw=data if isinstance(data,bytes) else encoded(data)
    clock=lambda x:{'wall_ns':x*1000000,'monotonic_ns':(x+1000000)*1000000}
    r={'url':url,'method':method,'read_only':True,'status':503 if error else 200,'error':error,
        'body_sha256':hashlib.sha256(raw).hexdigest(),'requested_at':clock(at-10),'received_at':clock(at),
        'request_json':[{'token_id':'y'},{'token_id':'n'}] if method=='POST' else None,'duration_ms':10,'headers':{}}
    return {'body':raw,'receipt':r,'recorded_at':clock(at+1),'available_ms':at+2,'sequence':1}

def raw_book(token='y',**extra):
    return {'asset_id':token,'market':'c','timestamp':'99','bids':[{'price':'.4','size':'100'}],
        'asks':[{'price':'.6','size':'100'}],'tick_size':'.01','min_order_size':'5',**extra}

def books(at=100,rows=None):return response(a.BOOKS,rows if rows is not None else [raw_book(),raw_book('n')],at,'POST')

def point(r,token='y',**extra):
    return {'id':'rest0','token_id':token,'market_id':'m','source_sha256':r['receipt']['body_sha256'],
        'network_received_ms':a.ms(r['receipt']['received_at']),'received_ms':a.ms(r['receipt']['received_at']),
        'request_started_ms':a.ms(r['receipt']['requested_at']),'valid':True,'kind':'rest_snapshot','independent':True,
        'min_order_size_unit':'shares','min_order_size':5,'tick_size':.01,'exchange_ms':99,'bids':[[.4,100.]],'asks':[[.6,100.]],**extra}

def raw_metadata(**extra):
    return {'conditionId':'c','active':True,'closed':False,'acceptingOrders':True,'enableOrderBook':True,
        'version':'v1','clobTokenIds':['y','n'],'outcomes':['Yes','No'],'orderMinSize':5,
        'feesEnabled':True,'feeSchedule':{'rate':.01,'exponent':1,'takerOnly':True},**extra}

def install_metadata(w,at=80,raw=None,error=None):
    raw=raw if raw is not None else raw_metadata();r=response('https://gamma-api.polymarket.com/markets/slug/market',raw,at,error=error)
    valid=not error and all(raw.get(k) is v for k,v in [('active',True),('closed',False),('acceptingOrders',True),('enableOrderBook',True)])
    value={'market_id':'m','valid':valid,'observed_ms':at,'source_sha256':r['receipt']['body_sha256'],
        'min_order_size':raw.get('orderMinSize'),'fee_model':raw.get('feeSchedule')}
    w.setting(r,value,at+2);return r

def witness():
    w=a.BooksWitness({'markets':[market()]});install_metadata(w);return w

def y(w,at):return next(r for r in w.sample(at) if r['token_id']=='y')

def test_http_body_is_not_available_until_checkpoint_append():
    w=witness();r=books();w.receive(r)
    assert not y(w,101)['valid']
    w.checkpoint(point(r),201)
    with pytest.raises(ValueError,match='future checkpoint'):w.sample(200)
    assert y(w,201)['valid'] and y(w,201)['quote_depth_age_ms']==100

def test_one_millisecond_source_freshness_boundary():
    w=witness();r=books();w.receive(r);w.checkpoint(point(r),102)
    assert y(w,5101)['valid'] and not y(w,5102)['valid']
    assert y(w,5101)['frozen_5s_availability_fresh'] is True
    assert y(w,5101)['literal_floor_5s_fresh'] is False
    assert y(w,5101)['five_second_boundary_policy_differs'] is True
    assert y(w,5101)['original_network_received_ns']==100000000

@pytest.mark.parametrize('rows',[[raw_book(),raw_book()], [raw_book()], [raw_book(),raw_book('n'),raw_book('x')], [raw_book(),None]])
def test_duplicate_missing_foreign_or_malformed_batch_invalidates_all(rows):
    result=a.book_batch(books(rows=rows),witness().owners)
    assert set(result)=={'y','n'} and all(not r['normalization_valid'] for r in result.values())

def test_error_response_supersedes_old_book_when_invalid_checkpoint_arrives():
    w=witness();r=books();w.receive(r);w.checkpoint(point(r),102)
    bad=response(a.BOOKS,b'error',200,'POST',error='HTTP503');w.receive(bad)
    assert y(w,201)['valid']
    w.checkpoint(point(bad,valid=False,bids=[],asks=[]),202)
    assert not y(w,202)['valid'] and y(w,202)['quote_received_ms']==100

@pytest.mark.parametrize('bids,asks,reason', [([], [{'price':'.6','size':'2'}],'no_bid'),([{'price':'.4','size':'2'}],[],'no_ask'),([],[],'both_empty')])
def test_one_sided_book_retains_usable_side_and_precise_exclusion(bids,asks,reason):
    w=witness();r=books(rows=[raw_book(bids=bids,asks=asks),raw_book('n')]);w.receive(r)
    p=point(r,bids=[[float(x['price']),float(x['size'])] for x in bids],asks=[[float(x['price']),float(x['size'])] for x in asks])
    w.checkpoint(p,102);row=y(w,102)
    assert not row['valid'] and reason in row['reasons']
    assert row['latest_bid_available']==bool(bids) and row['latest_ask_available']==bool(asks)

def test_latest_bad_metadata_blocks_old_fee_and_later_valid_receipt_recovers():
    w=witness();r=books();w.receive(r);w.checkpoint(point(r),102)
    assert y(w,102)['fee_rate']=='0.01'
    install_metadata(w,150,error='HTTP503')
    assert not y(w,152)['valid'] and y(w,152)['fee_rate'] is None
    install_metadata(w,200)
    assert y(w,202)['valid'] and y(w,202)['fee_rate']=='0.01'

def test_unknown_fee_formula_cannot_be_reported_as_verified_rate():
    w=witness();install_metadata(w,150,raw_metadata(feeSchedule={'rate':.01,'exponent':2,'takerOnly':True}))
    assert y(w,152)['fee_rate'] is None

def test_terminal_resolution_survives_later_active_metadata():
    w=witness();r=books();w.receive(r);w.checkpoint(point(r),102)
    w.resolve({'event_type':'market_resolved','market':'c','assets_ids':['y','n'],'timestamp':'150'},150)
    install_metadata(w,200)
    assert not y(w,202)['valid'] and 'market_resolved_terminal' in y(w,202)['reasons']

def test_older_conflicting_snapshot_never_rewinds_accepted_prices():
    w=witness();r=books();w.receive(r);w.checkpoint(point(r),102)
    later=books(200,[raw_book(timestamp='90',bids=[{'price':'.5','size':'100'}]),raw_book('n')]);w.receive(later)
    w.checkpoint(point(later,bids=[[.5,100.]],exchange_ms=90),202)
    assert not y(w,202)['valid'] and y(w,202)['bids']==[['0.4','100']]

def test_fixed_thirteen_cutoffs_and_no_event_absence():
    points=a.cutoffs({'announcement_ms':1000000})
    assert len(points)==13 and min(points)==999999 and max(points)==1121000 and a.cutoffs(None)=={}

def test_partial_exit_ledger_preserves_cash_and_unhedged_inventory():
    buy=a.walk([['.6','10']],'BUY','10','1000','.01','0')
    sell=a.walk([['.5','4']],'SELL',buy['quantity'],buy['cash'],'.01','0')
    assert buy['cash']==a.D('993.976') and sell['cash']==a.D('995.966')
    assert buy['quantity']-sell['quantity']==6


def weather_source():
    return {'station':'RKSI','city_date':'2026-11-29','url':'https://aviationweather.gov/api/data/metar?ids=RKSI&format=json&hours=30',
        'raw_url':'https://aviationweather.gov/api/data/metar?ids=RKSI&format=raw&hours=30','kind':'awc_metar_observation',
        'market_ids':['9','10','11'],'brackets':[{'market_id':str(i),'lower':i,'upper':i} for i in (9,10,11)]}

def weather_ms(text):return int(datetime.fromisoformat(text.replace('Z','+00:00')).timestamp()*1000)

def weather_report(at='2026-11-28T22:30:00Z',temperature=10,extra=''):
    d=datetime.fromisoformat(at.replace('Z','+00:00'))
    return {'icaoId':'RKSI','obsTime':int(d.timestamp()),'receiptTime':at,'metarType':'METAR',
        'rawOb':'METAR RKSI '+d.strftime('%d%H%MZ')+f' 10005KT CAVOK {temperature:02d}/00 Q1014 '+extra,'temp':temperature}

def source_response(provider,rows,at,error=None):
    source=weather_source();urls={'awc_json':source['url'],'awc_raw':source['raw_url'],'noaa_tgftp':'https://tgftp.nws.noaa.gov/data/observations/metar/stations/RKSI.TXT'}
    if provider=='awc_json':body=encoded(rows)
    elif provider=='awc_raw':body=('\n'.join(r['rawOb'] for r in rows)+'\n').encode()
    else:
        r=rows[-1];header=datetime.fromtimestamp(r['obsTime'],timezone.utc).strftime('%Y/%m/%d %H:%M')
        body=(header+'\n'+r['rawOb'].removeprefix('METAR ')+'\n').encode()
    return response(urls[provider],body,at,error=error)

def source_pair():
    from terminal.prediction_lab.window2_sources import ComparisonTracker
    start=weather_ms('2026-11-28T23:10:00Z')
    return s.SourceWitness(weather_source(),start,start+7200000),ComparisonTracker(weather_source()),start

def observe_pair(ours,producer,provider,rows,at,error=None):
    r=source_response(provider,rows,at,error);actual=producer.observe(provider,{'body':r['body'],'receipt':r['receipt'],'error':error})
    ours.observe(provider,r,r['recorded_at']);ours.check_observation(actual)
    return actual

@pytest.mark.parametrize('ordering',[('awc_json','awc_raw'),('awc_raw','awc_json')])
def test_independent_source_witness_accepts_both_corroboration_arrival_orders(ordering):
    ours,producer,at=source_pair();old=weather_report();new=weather_report('2026-11-28T23:00:00Z',11)
    for i,p in enumerate(ordering):observe_pair(ours,producer,p,[old],at+i*10)
    for i,p in enumerate(ordering):result=observe_pair(ours,producer,p,[old,new],at+900000+i*10)
    assert len(result['candidates'])==1
    ours.candidate(result['candidates'][0],at+900021)
    assert ours.expected_selection['signals']=={'10':'NO'}

def test_source_failures_do_not_narrow_bounds_and_baselines_do_not_name_a_winner():
    ours,producer,at=source_pair();old=weather_report();new=weather_report('2026-11-28T23:00:00Z',11)
    for i,p in enumerate(('awc_json','awc_raw','noaa_tgftp')):observe_pair(ours,producer,p,[old],at+i*10)
    observe_pair(ours,producer,'awc_raw',[old],at+5000,error='HTTP503')
    result=observe_pair(ours,producer,'awc_raw',[old,new],at+10000)
    report=next(v for v in ours.reports.values() if v['observed_ms']==new['obsTime']*1000)
    assert report['providers']['awc_raw']['first_seen_lower_ms']==at+10
    assert report['providers']['awc_raw']['failed_polls_since_previous_success']==1
    initial=next(v for v in ours.reports.values() if v['observed_ms']==old['obsTime']*1000)
    assert s.compare_bounds(initial['providers']['awc_raw'],initial['providers']['noaa_tgftp'])=='left_censored'

def test_overlapping_poll_intervals_do_not_establish_endpoint_winner():
    assert s.compare_bounds({'first_seen_lower_ms':0,'first_seen_upper_ms':10},{'first_seen_lower_ms':5,'first_seen_upper_ms':15})=='overlapping_observed_intervals'

def test_tampered_source_first_seen_bound_is_detected():
    ours,producer,at=source_pair();old=weather_report()
    r=source_response('awc_raw',[old],at);actual=producer.observe('awc_raw',{'body':r['body'],'receipt':r['receipt'],'error':None})
    ours.observe('awc_raw',r,r['recorded_at']);actual['comparison_rows'][0]['providers']['awc_raw']['first_seen_lower_ms']=at-1
    with pytest.raises(ValueError,match='first-seen'):ours.check_observation(actual)

def test_raw_error_page_cannot_supply_an_absence_bound():
    r=response(weather_source()['raw_url'],b'<html>unavailable</html>',weather_ms('2026-11-28T23:10:00Z'))
    with pytest.raises(ValueError):s.parse(weather_source(),'awc_raw',r)


def test_complete_synthetic_no_event_tape_uses_raw_and_checkpoint_clocks(tmp_path,monkeypatch):
    from types import SimpleNamespace
    from terminal.prediction_lab import window_tape
    from terminal.prediction_lab.window2_sources import ComparisonTracker
    from terminal.prediction_lab.window2_capture import CAPTURE_SPEC
    start=weather_ms('2026-11-28T23:10:00Z');current=[start]
    monkeypatch.setattr(window_tape,'time',SimpleNamespace(time_ns=lambda:current[0]*1000000,
        monotonic_ns=lambda:(current[0]+1000000)*1000000,monotonic=lambda:(current[0]+1000000)/1000))
    src=weather_source();src.update(market_ids=['m'],brackets=[{'market_id':'m','lower':10,'upper':10}])
    src['comparison_feeds']=[{'id':'awc_json','url':src['url']},{'id':'awc_raw','url':src['raw_url']},
        {'id':'noaa_tgftp','url':'https://tgftp.nws.noaa.gov/data/observations/metar/stations/RKSI.TXT'}]
    selection={'markets':[market()],'sources':[src]};root=tmp_path/'tape'
    writer=window_tape.WindowTapeWriter(root,metadata={'selection':selection,'spec':CAPTURE_SPEC},deadline_ms=start+7200000,limits={'max_duration_ms':7200000})
    metadata_response=response('https://gamma-api.polymarket.com/markets/slug/market',raw_metadata(),start+10)
    current[0]=start+12;writer.http(metadata_response)
    writer.row('settings',{'market_id':'m','valid':True,'observed_ms':start+10,'source_sha256':metadata_response['receipt']['body_sha256'],
        'min_order_size':5,'fee_model':raw_metadata()['feeSchedule']})
    r=books(start+100);current[0]=start+102;writer.http(r)
    writer.row('checkpoints',point(r));writer.row('checkpoints',point(r,token='n'))
    tracker=ComparisonTracker(src)
    for i,provider in enumerate(('awc_json','awc_raw','noaa_tgftp')):
        r=source_response(provider,[weather_report()],start+200+i*10);current[0]=start+202+i*10
        writer.http(r);result=tracker.observe(provider,{'body':r['body'],'receipt':r['receipt'],'error':None})
        writer.row('source_observations',{'provider_id':provider,'response_sha256':r['receipt']['body_sha256'],
            'state':result['state'],'comparison_rows':result['comparison_rows'],'errors':result['errors']})
    current[0]=start+5400000
    writer.seal('no_event',summary={'started_ms':start,'ended_ms':current[0],'absolute_end_ms':start+7200000,'selected_event':None,
        'book_views':2,'source_polls':3,'source_feed_polls':{'awc_json':1,'awc_raw':1,'noaa_tgftp':1},'ws':{'frames':0}})
    result=a.audit(root)
    assert result['status']=='verified' and result['cutoff_count']==0 and result['checkpoint_count']==2
    assert result['source_verification']['selected_original_verified'] is False
    assert result['source_verification']['matching_report_comparisons'][0]['interval_order']=='left_censored'


def test_synthetic_selected_event_matches_independent_cutoffs_fees_and_cash(tmp_path,monkeypatch):
    from types import SimpleNamespace
    from terminal.prediction_lab import window_tape,event_sources,reward_sources,window2_replay,event_experiments
    from terminal.prediction_lab.window2_sources import ComparisonTracker
    from terminal.prediction_lab.window2_capture import CAPTURE_SPEC,selected_event
    start=weather_ms('2026-11-28T23:10:00Z');current=[start]
    monkeypatch.setattr(window_tape,'time',SimpleNamespace(time_ns=lambda:current[0]*1000000,
        monotonic_ns=lambda:(current[0]+1000000)*1000000,monotonic=lambda:(current[0]+1000000)/1000))
    src=weather_source();src.update(market_ids=['m'],brackets=[{'market_id':'m','lower':10,'upper':10}])
    src['comparison_feeds']=[{'id':'awc_json','url':src['url']},{'id':'awc_raw','url':src['raw_url']},
        {'id':'noaa_tgftp','url':'https://tgftp.nws.noaa.gov/data/observations/metar/stations/RKSI.TXT'}]
    selection={'markets':[market()],'sources':[src]};root=tmp_path/'event-tape'
    writer=window_tape.WindowTapeWriter(root,metadata={'selection':selection,'spec':CAPTURE_SPEC},deadline_ms=start+7200000,limits={'max_duration_ms':7200000})
    tracker=ComparisonTracker(src);old=weather_report();new=weather_report('2026-11-28T23:00:00Z',11);chosen=None
    schedule=[('awc_json',[old],start+200),('awc_raw',[old],start+210),('noaa_tgftp',[old],start+220),
        ('awc_json',[old,new],start+900010),('awc_raw',[old,new],start+900020)]
    for provider,reports,at in schedule:
        r=source_response(provider,reports,at);current[0]=at+2;writer.http(r)
        result=tracker.observe(provider,{'body':r['body'],'receipt':r['receipt'],'error':None})
        writer.row('source_observations',{'provider_id':provider,'response_sha256':r['receipt']['body_sha256'],
            'state':result['state'],'comparison_rows':result['comparison_rows'],'errors':result['errors']})
        for candidate in result['candidates']:
            writer.row('source_candidates',candidate);chosen=selected_event(candidate,current[0]+1);writer.row('selected_event',chosen)
    assert chosen is not None
    count=0
    for cutoff in sorted(t for t in a.cutoffs(chosen) if t>chosen['announcement_ms']):
        raw=raw_metadata();r=response('https://gamma-api.polymarket.com/markets/slug/market',raw,cutoff-3);current[0]=cutoff-2;writer.http(r)
        normalized=event_sources.validate_market(raw,market());normalized.update(observed_ms=cutoff-3,source_sha256=r['receipt']['body_sha256']);writer.row('settings',normalized)
        batch=[raw_book('y',timestamp=str(cutoff-2),asks=[{'price':'.41','size':'100'}]),
            raw_book('n',timestamp=str(cutoff-2),bids=[{'price':'.59','size':'100'}])]
        r=books(cutoff-2,batch);current[0]=cutoff-1;writer.http(r)
        for body in batch:
            cp=reward_sources.normalize_poly_book(body,r['receipt'],market(),body['asset_id'])
            cp.update(id='rest-'+str(count),kind='rest_snapshot',independent=True,request_started_ms=cp['request_start_ms'],
                network_received_ms=cp['received_ms'],clock_mode='live_receipt',min_order_size_unit='shares')
            writer.row('checkpoints',cp);count+=1
    current[0]=chosen['selected_window_end_ms']
    writer.seal('completed',summary={'started_ms':start,'ended_ms':current[0],'absolute_end_ms':start+7200000,'selected_event':chosen,
        'book_views':count,'source_polls':5,'source_feed_polls':{'awc_json':2,'awc_raw':2,'noaa_tgftp':1},'ws':{'frames':0}})
    own=a.audit(root);actual,_=window2_replay.analyze_tape(root,{'book_policy':window2_replay.BOOK_POLICY,'news':event_experiments.NEWS})
    assert own['cutoff_count']==13 and own['token_cutoff_rows']==26
    assert a.compare_result(own,actual)==[]
    actual['cases'][0]['ledgers'][0]['cash']='999999'
    assert any('capital/inventory' in m for m in a.compare_result(own,actual))
