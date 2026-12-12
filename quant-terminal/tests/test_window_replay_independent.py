"""Independent synthetic acceptance for streaming window reconstruction."""
from copy import deepcopy
from decimal import Decimal as D
import hashlib
import importlib
import json

import pytest


def module():return importlib.import_module('terminal.prediction_lab.window_replay')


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


def test_receipt_floor_and_same_millisecond_messages_are_applied_together():
    first=ws(2,1000,raw_book(),fraction_ns=100)
    second=ws(3,1000,raw_book(price='.49',exchange=950),fraction_ns=900000)
    result=replay([subscribe(),first,second],cutoffs=(1000,1001))
    assert not state(result,1000)['valid']
    assert state(result,1001)['valid'] and prices(state(result,1001),'bids')=={D('.49'):D(100)}


def test_future_frames_cannot_rewrite_earlier_materialized_cutoffs():
    prefix=[subscribe(),ws(2,1000,raw_book())]
    earlier=replay(prefix,cutoffs=(1001,1500))
    later=replay(prefix+[ws(3,2000,raw_book(price='.50',exchange=1900))],cutoffs=(1001,1500))
    for at in (1001,1500):
        assert state(earlier,at)['bids']==state(later,at)['bids']
        assert state(earlier,at)['valid']==state(later,at)['valid']


def test_late_append_does_not_make_old_network_book_fresh():
    result=replay([subscribe(),ws(2,10000,raw_book(),network=1000)],cutoffs=(10000,10001),high=11000)
    assert not state(result,10000)['valid'] and not state(result,10001)['valid']
    assert state(result,10001)['quote_received_ms']==1000
    assert state(result,10001)['depth_received_ms']==1000


def test_delayed_trade_cannot_poison_depth_venue_order():
    trade={'event_type':'last_trade_price','market':'m','asset_id':'y','timestamp':'1500',
        'price':'.5','size':'10','side':'BUY'}
    result=replay([subscribe(),ws(2,1000,raw_book()),ws(3,1600,trade),
        ws(4,1700,raw_book(price='.49',exchange=1400))])
    assert state(result,2000)['valid'] and prices(state(result,2000),'bids')=={D('.49'):D(100)}
    assert state(result,2000)['depth_received_ms']==1700


def test_complete_native_batch_avoids_transient_crossed_book():
    batch={'event_type':'price_change','market':'m','timestamp':'1190','price_changes':[
        {'asset_id':'y','side':'BUY','price':'.53','size':'10','best_bid':'.53','best_ask':'.54'},
        {'asset_id':'y','side':'SELL','price':'.52','size':'0','best_bid':'.53','best_ask':'.54'},
        {'asset_id':'y','side':'SELL','price':'.54','size':'20','best_bid':'.53','best_ask':'.54'}]}
    result=replay([subscribe(),ws(2,1000,raw_book()),ws(3,1200,batch)])
    row=state(result,2000)
    assert row['valid'] and prices(row,'bids')[D('.53')]==10 and prices(row,'asks')=={D('.54'):D(20)}
    assert result.get('trades',[])==[]


def test_old_differing_full_snapshot_cannot_roll_back_newer_depth():
    delta={'event_type':'price_change','market':'m','timestamp':'1200','price_changes':[
        {'asset_id':'y','side':'BUY','price':'.49','size':'10','best_bid':'.49','best_ask':'.52'}]}
    result=replay([subscribe(),ws(2,1000,raw_book()),ws(3,1250,delta),ws(4,1500,raw_book(exchange=1000))])
    row=state(result,2000)
    assert prices(row,'bids').get(D('.49'))==10 and not row['valid']


def test_inactive_checkpoint_survives_later_ordinary_ws_resync():
    result=replay([subscribe(),ws(2,1000,[raw_book(),raw_book('n')]),
        checkpoint(valid=False,market_active=False),ws(4,1600,[raw_book(exchange=1500),raw_book('n',exchange=1500)])])
    assert not state(result,2000,'y')['valid'] and not state(result,2000,'n')['valid']


def test_invalid_rest_cannot_replace_known_depth():
    result=replay([subscribe(),ws(2,1000,raw_book()),checkpoint(valid=False,
        bids=[['.50','10']],error='wall_monotonic_clock_discontinuity')])
    assert prices(state(result,2000),'bids')=={D('.48'):D(100)}
    assert state(result,2000)['depth_received_ms']==1000


def test_rest_poll_gap_does_not_quarantine_healthy_ws_state():
    gap=envelope(3,'gaps',{'start_ms':1200,'end_ms':1250,'scope':'rest','reason':'REST cadence'},1300)
    result=replay([subscribe(),ws(2,1000,raw_book()),gap])
    assert state(result,2000)['valid']


def test_explicit_ws_gap_needs_full_resync_and_heartbeat_is_not_depth():
    gap=envelope(3,'gaps',{'start_ms':1200,'end_ms':1250,'scope':'all','reason':'WS disconnect'},1300)
    result=replay([subscribe(),ws(2,1000,raw_book()),gap,ws(4,1400,'PONG'),
        ws(5,1600,raw_book(exchange=1500))],cutoffs=(1500,2000))
    assert not state(result,1500)['valid'] and state(result,2000)['valid']


def test_storage_does_not_materialize_every_raw_message():
    records=[subscribe(),ws(2,1000,raw_book())]
    records.extend(ws(i+3,1001+i,raw_book(exchange=1000+i)) for i in range(500))
    result=replay(records,cutoffs=(1000,2000,3000))
    assert len(result['observations'])==6
    assert state(result,2000)['depth_received_ms']==1500


def test_input_global_sequence_regression_is_rejected():
    with pytest.raises(ValueError):replay([subscribe(),ws(3,1000,raw_book()),ws(2,1100,raw_book())])


def test_pre_gap_network_snapshot_cannot_resync_when_appended_later():
    gap=envelope(3,'gaps',{'start_ms':1200,'end_ms':1300,'scope':'all','reason':'known WS gap'},1400)
    cached=ws(4,1500,raw_book(exchange=1050),network=1100)
    result=replay([subscribe(),ws(2,1000,raw_book()),gap,cached])
    assert not state(result,2000)['valid']


def test_venue_clock_future_check_uses_network_receipt_not_delayed_append():
    future=ws(2,3000,raw_book(exchange=4500),network=1000)
    result=replay([subscribe(),future],cutoffs=(3001,))
    assert not state(result,3001)['valid']


def test_quiet_rest_request_compares_original_network_depth_receipt():
    initial=ws(2,2000,raw_book(),network=1000)
    later=checkpoint(3,2100,network=1800,request_started_ms=1500,
        bids=[['.49','100']],exchange_ms=1700)
    result=replay([subscribe(),initial,later],cutoffs=(2200,))
    assert state(result,2200)['valid'] and prices(state(result,2200),'bids')=={D('.49'):D(100)}


def test_stream_matches_existing_engine_when_source_and_recorded_clocks_equal():
    from terminal.prediction_lab import event_books,event_sources
    records=[subscribe(),ws(2,1000,[raw_book(),raw_book('n')]),
        ws(3,1200,{'event_type':'price_change','market':'m','timestamp':'1190','price_changes':[
            {'asset_id':'y','side':'BUY','price':'.49','size':'10','best_bid':'.49','best_ask':'.52'}]}),
        ws(4,1400,{'event_type':'last_trade_price','market':'m','asset_id':'y','timestamp':'1390',
            'price':'.49','size':'2','side':'SELL'})]
    events=[];prior=set()
    for record in records[1:]:
        value=record['value']
        depth,prints=event_sources.normalize_ws_frame(json.loads(value['raw_text']),selection(),value['id'],
            record['recorded_at'],value['body_sha256'],'c',value['frame_sequence'],0,prior)
        events.extend(depth);events.extend({**p,'event_type':'last_trade_price'} for p in prints)
    expected=event_books.reconstruct(events,[1001,1201,1401,2000],tokens=['y','n'])
    actual=replay(records,cutoffs=(1001,1201,1401,2000))
    fields=['bids','asks','best_bid','best_ask','quote_received_ms','depth_received_ms','feed_last_received_ms','valid']
    for row in expected['observations']:
        other=state(actual,row['sampled_at_ms'],row['token_id'])
        assert {k:other[k] for k in fields}=={k:row[k] for k in fields}


def test_delayed_public_print_retains_canonical_append_availability():
    trade={'event_type':'last_trade_price','market':'m','asset_id':'y','timestamp':'1090',
        'price':'.49','size':'2','side':'SELL'}
    result=replay([subscribe(),ws(2,1000,raw_book()),ws(3,2000,trade,network=1100)])
    assert len(result['trades'])==1
    assert result['trades'][0]['available_ms']==2001
    assert result['trades'][0]['network_received_ms']==1100


def test_new_full_book_refreshes_network_age_even_when_append_ms_is_equal():
    first=ws(2,1000,raw_book(exchange=400),network=500,fraction_ns=100)
    second=ws(3,1000,raw_book(price='.49',exchange=900),network=1000,fraction_ns=800000)
    result=replay([subscribe(),first,second],cutoffs=(5501,))
    assert state(result,5501)['valid'] and state(result,5501)['depth_received_ms']==1000


def test_terminal_resolution_survives_later_snapshot_for_both_outcomes():
    resolved={'event_type':'market_resolved','market':'m','asset_id':'y','timestamp':'1190'}
    result=replay([subscribe(),ws(2,1000,[raw_book(),raw_book('n')]),ws(3,1200,resolved),
        ws(4,1500,[raw_book(exchange=1400),raw_book('n',exchange=1400)])])
    for token in ('y','n'):
        assert state(result,2000,token)['market_resolved'] and not state(result,2000,token)['valid']


def test_depth_state_limit_is_fatal_instead_of_growing_or_truncating(monkeypatch):
    monkeypatch.setattr(module(),'MAX_DEPTH_LEVELS_PER_SIDE',2)
    changes=[{'asset_id':'y','side':'BUY','price':price,'size':'1','best_bid':'.48','best_ask':'.52'}
        for price in ('.10','.11')]
    delta={'event_type':'price_change','market':'m','timestamp':'1190','price_changes':changes}
    with pytest.raises(module().ReplayLimitError):
        replay([subscribe(),ws(2,1000,raw_book()),ws(3,1200,delta)])


def test_replay_settings_version_limit_is_fatal():
    engine=module().StreamReplay(selection(),[0,1000],0,1000,anchor=0)
    with pytest.raises(module().ReplayLimitError):
        for i in range(513):engine.consume(envelope(i+1,'settings',{'market_id':'m','valid':True},i))


def test_source_audit_settings_version_limit_is_fatal(monkeypatch):
    mod=module();audit=object.__new__(mod.SourceAudit)
    audit.markets={'m':{'id':'m','slug':'synthetic'}};audit.settings=[];audit.active={'m':True}
    audit.responses={'https://gamma-api.polymarket.com/markets/slug/synthetic':{
        'data':{},'error':None,'receipt':{'received_at':{'wall_ns':0},'body_sha256':'a'*64}}}
    monkeypatch.setattr(mod.event_sources,'validate_market',lambda data,market:{'valid':True,'market_id':'m'})
    settings={'valid':True,'market_id':'m','observed_ms':0,'source_sha256':'a'*64}
    with pytest.raises(mod.ReplayLimitError):
        for i in range(513):audit.consume(envelope(i+1,'settings',settings,i))


def test_invalid_grid_streak_is_labeled_as_samples_and_span():
    result=replay([],cutoffs=(0,1000,2000),high=2000)
    coverage=result['reconstruction_quality']['coverage_by_token']['y']
    assert coverage['longest_consecutive_invalid_samples']==3
    assert coverage['longest_invalid_sample_span_ms']==2000
    assert 'longest_invalid_seconds' not in coverage


def test_many_raw_frames_do_not_accumulate_a_materialized_tape(tmp_path):
    import subprocess,sys
    from pathlib import Path
    script='''import json,resource,runpy,sys
helpers=runpy.run_path("tests/test_window_replay_independent.py")
mod=helpers["module"]()
replay=mod.StreamReplay(helpers["selection"](),[1000,2000,60000],0,60000,anchor=0)
replay.consume(helpers["subscribe"]())
replay.consume(helpers["ws"](2,1000,helpers["raw_book"]()))
for i in range(60000):replay.consume(helpers["ws"](i+3,1001+i,"PONG"))
result=replay.finish();quality=result["reconstruction_quality"]
peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
if sys.platform!="darwin":peak*=1024
print(json.dumps({"frames":quality["frames"],"observations":len(result["observations"]),
"traces":len(result["traces"]),"trace_rows_omitted":quality["trace_rows_omitted"],"peak_process_rss_bytes":peak}))
'''
    result=json.loads(subprocess.check_output([sys.executable,'-B','-c',script],text=True,timeout=30,
                                             cwd=Path(__file__).resolve().parents[1]))
    root=tmp_path
    (root/'stream-memory.json').write_text(json.dumps(result,indent=2))
    assert result['frames']==60001 and result['observations']==6
    assert result['traces']<=10000 and result['trace_rows_omitted']>0
    assert result['peak_process_rss_bytes']<128_000_000


def test_print_identity_budget_is_fatal_not_a_recoverable_parse_gap(monkeypatch):
    monkeypatch.setattr(module(),'MAX_PRINTS',1)
    first={'event_type':'last_trade_price','market':'m','asset_id':'y','timestamp':'1190',
        'price':'.49','size':'1','side':'SELL'}
    second={**first,'timestamp':'1290','size':'2'}
    with pytest.raises(module().ReplayLimitError):
        replay([subscribe(),ws(2,1000,raw_book()),ws(3,1200,first),ws(4,1300,second)])


def test_materialization_budget_stops_instead_of_returning_partial_success(monkeypatch):
    monkeypatch.setattr(module(),'MAX_OBSERVATION_BYTES',1)
    with pytest.raises(ValueError,match='Materialized'):
        replay([subscribe(),ws(2,1000,raw_book())])


def test_native_assets_array_resolution_is_terminal_for_the_entire_market():
    resolved={'event_type':'market_resolved','market':'m','assets_ids':['y','n'],'timestamp':'1190',
        'winning_asset_id':'y','winning_outcome':'YES'}
    result=replay([subscribe(),ws(2,1000,[raw_book(),raw_book('n')]),ws(3,1200,resolved),
        ws(4,1500,[raw_book(exchange=1400),raw_book('n',exchange=1400)])])
    for token in ('y','n'):
        assert state(result,2000,token)['market_resolved'] and not state(result,2000,token)['valid']


@pytest.mark.parametrize('change',[{'market':'wrong-market'},{'assets_ids':['y','unselected']},
    {'timestamp':'9000'}])
def test_native_resolution_identity_or_clock_mismatch_cannot_create_terminal_proof(change):
    resolved={'event_type':'market_resolved','market':'m','assets_ids':['y','n'],'timestamp':'1190',**change}
    result=replay([subscribe(),ws(2,1000,[raw_book(),raw_book('n')]),ws(3,1200,resolved)])
    for token in ('y','n'):
        assert not state(result,2000,token)['market_resolved']
        assert not state(result,2000,token)['valid']
