"""Independent event-replay, cash and viewer witnesses.

Core replay cases preceded implementation inspection. Later economic and viewer
cases followed scoped code review; phase acceptance records that distinction.
"""
from copy import deepcopy
from decimal import Decimal as D
import importlib
import json
import re
import pytest


def engine():return importlib.import_module('terminal.prediction_lab.event_books')


def event(identity,kind,received,exchange=None,**fields):
    return {'id':identity,'event_type':kind,'market_id':'m','token_id':'y',
        'received_ms':received,'available_ms':received+1,
        'exchange_ms':received-1 if exchange is None else exchange,
        'sequence':received,'row_ordinal':received,'source_witness':'p',
        'connection_id':'c1','source_sha256':'a'*64,'derived_mirror':False,**fields}


def snapshot(identity='b',received=1000,exchange=900,**fields):
    return event(identity,'book',received,exchange,bids=[['.48','100']],asks=[['.52','100']],**fields)


def delta(identity,received,price='.49',size='10',side='BUY',exchange=None,**fields):
    return event(identity,'price_change',received,exchange,price=price,size=size,side=side,
        best_bid=fields.pop('best_bid','.49'),best_ask=fields.pop('best_ask','.52'),**fields)


def run(events,cutoffs=(2000,),**kw):
    return engine().reconstruct(events,list(cutoffs),tokens=['y'],**kw)


def state(result,cutoff=2000,token='y'):
    return next(f for f in result['states'] if f['cutoff_ms']==cutoff)['tokens'][token]


def sides(s,key):return {D(p):D(q) for p,q in s[key]}
def valid(s):return s['quote_valid'] and s['depth_valid']


def test_delayed_trade_cannot_poison_book_clock_or_depth():
    r=run([snapshot(),event('t','last_trade_price',1200,exchange=800,price='.48',size='10',side='SELL')])
    s=state(r);assert valid(s)
    assert sides(s,'bids')=={D('.48'):D(100)}
    assert s['quote_received_ms']==s['depth_received_ms']==1000


def test_new_book_older_than_trade_but_newer_than_book_is_usable():
    b=snapshot('b2',received=1500,exchange=1300);b['bids']=[['.49','20']]
    r=run([snapshot(),event('t','last_trade_price',1450,exchange=1400,price='.5',size='1',side='SELL'),b])
    assert valid(state(r)) and sides(state(r),'bids')=={D('.49'):D(20)}


def test_newer_receipt_old_snapshot_cannot_roll_back_delta():
    old=snapshot('old',received=1500,exchange=1000)
    r=run([snapshot(),delta('u',1200,exchange=1190),old])
    assert sides(state(r),'bids').get(D('.49'))==10


def test_delayed_old_delta_cannot_rewrite_newer_book():
    b=snapshot('b2',received=1500,exchange=1400);b['bids']=[['.50','20']]
    r=run([snapshot(),b,delta('old',1600,price='.51',exchange=1100,best_bid='.51')])
    assert D('.51') not in sides(state(r),'bids')


def test_trade_never_initializes_missing_depth():
    r=run([event('t','last_trade_price',1200,price='.48',size='10',side='SELL')])
    assert not valid(state(r)) and not state(r)['bids']


def test_absolute_size_update_replaces_size_not_adds():
    r=run([snapshot(),delta('u',1200,price='.48',size='5',best_bid='.48')])
    assert sides(state(r),'bids')=={D('.48'):D(5)}


def test_zero_size_removes_level_without_trade():
    b=snapshot();b['bids']=[['.48','100'],['.47','10']]
    r=run([b,delta('u',1200,price='.48',size='0',best_bid='.47')])
    assert sides(state(r),'bids')=={D('.47'):D(10)}


def test_atomic_batch_does_not_quarantine_transient_cross():
    b=snapshot();b['asks']=[['.50','100'],['.52','100']]
    common={'batch_id':'batch','batch_size':2,'frame_id':'frame','best_bid':'.51','best_ask':'.52'}
    a=delta('a',1200,price='.51',size='10',batch_index=0,**common)
    z=delta('z',1200,price='.50',size='0',side='SELL',batch_index=1,**common)
    r=run([b,a,z]);s=state(r)
    assert valid(s) and sides(s,'asks')=={D('.52'):D(100)}
    assert sides(s,'bids')[D('.51')]==10


def test_incomplete_declared_batch_is_not_partially_valid():
    a=delta('a',1200,batch_id='batch',batch_size=2,batch_index=0,frame_id='frame')
    r=run([snapshot(),a]);assert not valid(state(r))


def test_future_row_cannot_change_earlier_snapshot():
    events=[snapshot(),delta('u',1200)]
    before=state(run(events))
    after=state(run(events+[delta('future',2001,price='.50',best_bid='.50')]))
    assert before==after


def test_receipt_floor_available_next_millisecond():
    r=run([snapshot(received=1000)],cutoffs=(1000,1001))
    assert not valid(state(r,1000)) and valid(state(r,1001))


def test_raw_sequence_gaps_do_not_invent_exchange_outages():
    a=snapshot();a['sequence']=100
    b=delta('u',1200);b['sequence']=1000000
    assert valid(state(run([a,b])))


def test_bba_does_not_initialize_depth():
    b=event('bba','best_bid_ask',1200,best_bid='.48',best_ask='.52')
    assert not valid(state(run([b])))


def test_bba_or_trade_does_not_refresh_stale_depth():
    events=[snapshot(),event('bba','best_bid_ask',6500,best_bid='.48',best_ask='.52'),
        event('t','last_trade_price',6600,price='.5',size='10',side='SELL')]
    s=state(run(events,cutoffs=(7000,)),7000)
    assert not s['depth_valid'] and s['depth_received_ms']==1000


def test_explicit_gap_quarantines_until_fresh_snapshot():
    r=run([snapshot(),delta('u',1500),snapshot('restore',received=1700,exchange=1650)],
        cutoffs=(1600,1800),gaps=[{'start_ms':1200,'end_ms':1400,'token_id':'y','market_id':'m','reason':'disconnect'}])
    assert not valid(state(r,1600)) and valid(state(r,1800))


def test_future_gap_does_not_invalidate_past():
    r=run([snapshot()],gaps=[{'start_ms':2100,'end_ms':2300,'reason':'disconnect'}])
    assert valid(state(r))


def test_old_snapshot_cannot_restore_after_disconnect():
    r=run([snapshot(),delta('u',1200,exchange=1190),snapshot('old',received=1600,exchange=1000)],
        gaps=[{'start_ms':1300,'end_ms':1500,'token_id':'y','market_id':'m','reason':'disconnect'}])
    assert not valid(state(r))


def test_connection_change_without_snapshot_requires_resync():
    r=run([snapshot(),delta('u',1200,connection_id='c2')])
    assert not valid(state(r))


def test_duplicate_identical_event_does_not_change_quantity():
    a=delta('u',1200)
    before=state(run([snapshot(),a]));after=state(run([snapshot(),a,deepcopy(a)]))
    assert before==after


def test_conflicting_duplicate_identity_never_last_write_wins():
    a=delta('u',1200);b={**a,'size':'99'}
    try:r=run([snapshot(),a,b])
    except ValueError:return
    assert not valid(state(r))


def test_crossed_snapshot_is_not_valid_liquidity():
    b=snapshot();b['asks']=[['.47','100']]
    assert not valid(state(run([b])))


def test_tick_metadata_does_not_refresh_book():
    tick=event('tick','tick_size_change',6500,new_tick_size='.001')
    s=state(run([snapshot(),tick],cutoffs=(7000,)),7000)
    assert not valid(s) and s['depth_received_ms']==1000


def source():return importlib.import_module('terminal.prediction_lab.event_sources')


def test_native_ws_batch_retains_declared_complete_boundaries():
    frame={'event_type':'price_change','market':'c','timestamp':'1000','price_changes':[
        {'asset_id':'y','price':'.49','size':'10','side':'BUY','best_bid':'.49','best_ask':'.52'},
        {'asset_id':'n','price':'.51','size':'10','side':'SELL','best_bid':'.48','best_ask':'.51'}]}
    selection={'markets':[{'id':'m','condition_id':'c','tokens':{'YES':'y','NO':'n'}}]}
    received={'wall_ns':1100_000_000,'monotonic_ns':1100_000_000,'utc':'1970-01-01T00:00:01.100Z'}
    events,trades=source().normalize_ws_frame(frame,selection,'f',received,'a'*64,'c1',7,900)
    assert not trades and len(events)==2
    assert {x['batch_id'] for x in events}=={'f:0'}
    assert {x['batch_index'] for x in events}=={0,1}
    assert all(x['batch_size']==2 and x['native_frame_known'] and x['connection_id']=='c1' for x in events)


def test_native_ws_initial_snapshot_actually_initializes_replay():
    frame={'event_type':'book','market':'c','asset_id':'y','timestamp':'1000',
        'bids':[{'price':'.48','size':'100'}],'asks':[{'price':'.52','size':'100'}]}
    selection={'markets':[{'id':'m','condition_id':'c','tokens':{'YES':'y','NO':'n'}}]}
    received={'wall_ns':1100_000_000,'monotonic_ns':1100_000_000,'utc':'1970-01-01T00:00:01.100Z'}
    events,trades=source().normalize_ws_frame(frame,selection,'f',received,'a'*64,'c1',7,900)
    assert not trades and valid(state(run(events)))


def checkpoint(received=1500,exchange=1400,**fields):
    p=snapshot('rest',received=received,exchange=exchange)
    p.update(independent=True,kind='rest_snapshot',request_started_ms=1300)
    p.update(fields)
    return p


def test_older_conflicting_rest_checkpoint_cannot_roll_back_depth():
    r=run([snapshot(),delta('u',1200,exchange=1190)],checkpoints=[checkpoint(exchange=1000)])
    s=state(r)
    assert sides(s,'bids').get(D('.49'))==10 and not s['valid']


def test_rest_checkpoint_other_market_cannot_resync_this_token():
    r=run([snapshot()],checkpoints=[checkpoint(market_id='other')])
    assert not state(r)['valid']


def test_future_rest_checkpoint_cannot_repair_past():
    r=run([],checkpoints=[checkpoint(received=2001)],cutoffs=(2000,2002))
    assert not state(r,2000)['valid']


def test_fresh_rest_book_does_not_certify_stale_ws_feed():
    p=checkpoint(received=6900,exchange=6800,request_started_ms=6800)
    r=run([snapshot()],cutoffs=(7000,),checkpoints=[p])
    s=state(r,7000)
    assert s['state_valid'] and not s['feed_fresh'] and not s['valid']


def test_selected_token_does_not_make_complete_multitoken_batch_incomplete():
    common={'batch_id':'batch','batch_size':2,'frame_id':'frame'}
    a=delta('a',1200,batch_index=0,**common)
    n=delta('n',1200,token_id='n',batch_index=1,price='.51',side='SELL',best_bid='.48',best_ask='.51',**common)
    assert valid(state(run([snapshot(),a,n])))


def receipt(logs):
    return {'transactionHash':'0x'+'1'*64,'blockHash':'0x'+'2'*64,'status':'0x1','logs':logs}


def log(index='0x0',**fields):
    return {'address':'0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e',
        'transactionHash':'0x'+'1'*64,'blockHash':'0x'+'2'*64,'logIndex':index,
        'topics':['0x'+'3'*64],'data':'0x00','removed':False,**fields}


def test_same_transaction_distinct_log_indices_remain_distinct():
    r=source().classify_receipt(receipt([log('0x0'),log('0x1')]),'0x'+'1'*64)
    assert len(r['exchange_logs'])==2
    assert len({x['id'] for x in r['exchange_logs']})==2
    assert not r['direction_verified']
    assert all(not x['direction_verified'] and not x['maker_aggregation_verified'] for x in r['exchange_logs'])


def test_duplicate_chain_log_index_is_rejected():
    with pytest.raises(ValueError):source().classify_receipt(receipt([log(),log(data='0x99')]),'0x'+'1'*64)


@pytest.mark.parametrize('bad',[{'removed':True},{'transactionHash':'0x'+'4'*64},
    {'logIndex':'-0x1'},{'blockHash':'0x'+'5'*64}])
def test_chain_log_consistency_is_required(bad):
    with pytest.raises(ValueError):source().classify_receipt(receipt([log(**bad)]),'0x'+'1'*64)


def test_unknown_emitter_never_proves_trade_direction():
    r=source().classify_receipt(receipt([log(address='0x'+'9'*40)]),'0x'+'1'*64)
    assert r['exchange_logs']==[] and not r['direction_verified']


@pytest.mark.parametrize('method,payload',[
    ('eth_sendRawTransaction',['0x00']),('eth_sendTransaction',[{}]),('eth_call',[{}]),
    ('eth_getLogs',[{}])])
def test_source_rpc_allowlist_excludes_order_and_unbounded_methods(method,payload):
    assert not source().allowed('POST',source().RPC_URLS[0],{'jsonrpc':'2.0','id':1,'method':method,'params':payload})


def test_only_fixed_read_only_receipt_rpc_is_allowed():
    assert source().allowed('POST',source().RPC_URLS[0],{'jsonrpc':'2.0','id':1,'method':'eth_getTransactionReceipt','params':['0x'+'1'*64]})
    assert not source().allowed('POST','https://untrusted.invalid',{'jsonrpc':'2.0','id':1,'method':'eth_getTransactionReceipt','params':['0x'+'1'*64]})


def test_resume_manifest_cannot_extend_scheduled_capture_deadline(tmp_path):
    mod=importlib.import_module('terminal.prediction_lab.event_capture')
    event={'id':'scheduled','schedule_verified':True,'scheduled_release_ms':1000000}
    old={'schema':'event-window-capture-v1','event_id':'scheduled',
        'selection_sha256':source().digest(source().encode(event)),
        'window_start_ms':100000,'window_end_ms':1002800000,
        'started_ms':100000,'actual_ended_ms':1500000}
    path=tmp_path/'old.json';path.write_text(json.dumps(old))
    with pytest.raises(ValueError):mod.window_plan(event,{'mode':'scheduled','resume_manifest':str(path)},now_ms=2000000)


def test_future_event_does_not_start_or_wait_indefinitely():
    mod=importlib.import_module('terminal.prediction_lab.event_capture')
    event={'id':'scheduled','schedule_verified':True,'scheduled_release_ms':1000000}
    plan=mod.window_plan(event,{'mode':'scheduled'},now_ms=1)
    assert plan['status']=='pending' and plan['window_end_ms']==2800000


def test_canary_never_counts_as_announcement_window():
    mod=importlib.import_module('terminal.prediction_lab.event_capture')
    plan=mod.window_plan({'id':'canary'},{'mode':'operational_canary','duration_seconds':60},now_ms=1)
    assert plan['status']=='armed' and plan['announcement_count_eligible'] is False


# The following witnesses are synthetic accounting/causality tests, never trades.
def experiments():return importlib.import_module('terminal.prediction_lab.event_experiments')


def economic_book(at,token='y',**changes):
    return {'market_id':'m','token_id':token,'venue':'polymarket','received_ms':at,
        'available_ms':at+1,'quote_received_ms':at,'depth_received_ms':at,
        'bids':[['.49','1000']],'asks':[['.51','1000']],'valid':True,
        'tick_size':'.01','min_order_size':'1','min_order_size_unit':'shares',
        'source_sha256':'a'*64,**changes}


def reward_setting(at=39000,**changes):
    return {'market_id':'m','received_ms':at,'observed_ms':at,'valid':True,'active':True,
        'accepting_orders':True,'rate_per_day':'100','min_size':'20','max_spread_cents':'2',
        'active_from_ms':0,'active_to_ms':10000000,'min_age_ms':0,'source_sha256':'b'*64,**changes}


def synthetic_capture():
    return {'markets':[{'id':'m','tokens':{'YES':'y','NO':'n'},'question':'Synthetic binary outcome'}],
        'events':[{'id':'synthetic-release','announcement_ms':100000,'market_ids':['m'],
            'signals':{'m':'YES'},'signal_source_sha256':'c'*64,
            'source_time_basis':'historical_declared_time_only','original_content_at_release_verified':False,
            'actual_first_public_time_verified':False,'verification_status':'historical_declared_minute'}],
        'observations':[economic_book(at,token) for at in range(39000,241000,1000) for token in ('y','n')],
        'settings':[reward_setting(at) for at in (39000,99000,159000,219000)],'trades':[],'gaps':[]}


def economic_spec():
    from pathlib import Path
    return json.loads((Path(__file__).resolve().parents[1]/'research/event-replay-20261127/spec.json').read_text())


def test_latest_invalid_settings_must_supersede_earlier_valid():
    c={'settings':[reward_setting(1000),reward_setting(2000,valid=False)]}
    assert experiments()._settings(c,'m',2500) is None


def test_conflicting_same_receipt_settings_are_not_arbitrarily_selected():
    c={'settings':[reward_setting(1000),reward_setting(1000,rate_per_day='200')]}
    assert experiments()._settings(c,'m',2500) is None


def test_expired_reward_allocation_is_not_revived_by_recent_receipt():
    c={'settings':[reward_setting(1000,active_to_ms=1500)]}
    assert experiments()._settings(c,'m',2500) is None


def test_actual_captured_reward_settings_schema_is_consumable():
    rs=importlib.import_module('terminal.prediction_lab.reward_sources')
    row={'market_id':'m','observed_ms':1000,'valid':True,'protocol':'v2',
        'rewards_min_size':20,'rewards_max_spread_cents':2,'fees_enabled':False,
        'rewards':[{'startDate':'1970-01-01T00:00:00Z','endDate':'1970-01-02T00:00:00Z',
                    'rewardsDailyRate':100,'assetAddress':rs.USDC}],'source_sha256':'b'*64}
    normalized=experiments()._settings({'settings':[row]},'m',2500)
    assert normalized is not None and D(str(normalized['rate_per_day']))==100


def test_news_roundtrip_pays_both_fee_legs_and_explicit_extra_cost():
    c=synthetic_capture();cases=experiments().news_cases(c,economic_spec())
    case=next(x for x in cases if x['delay_seconds']==5)
    ledger=next(x for x in case['ledgers'] if x['fee_rate']=='0.07' and x['extra_cost_per_share']=='0.005')
    assert D(ledger['entry']['fees'])==D('.17493')==D(ledger['exit']['fees'])
    assert D(ledger['cash'])==D('999.35014')
    assert D(ledger['conditional_roundtrip_pnl'])==D('-.64986')
    assert ledger['net_profit'] is None and ledger['actual_fills']==0


def test_news_partial_exit_keeps_inventory_and_payoff_bounds():
    c=synthetic_capture()
    for b in c['observations']:
        if b['token_id']=='y' and b['received_ms']>=165000:b['bids']=[['.49','3']]
    case=next(x for x in experiments().news_cases(c,economic_spec()) if x['delay_seconds']==5)
    ledger=next(x for x in case['ledgers'] if x['fee_rate']=='0' and x['extra_cost_per_share']=='0')
    assert D(ledger['unliquidated_shares'])==7
    assert D(ledger['cash'])==D('996.37')
    assert list(map(D,ledger['terminal_pnl_bounds']))==[D('-3.63'),D('3.37')]
    assert ledger['conditional_roundtrip_pnl'] is None


def test_future_local_interpretation_is_not_usable_at_decision():
    c=synthetic_capture();e=c['events'][0]
    e.update(source_time_basis='local_first_receipt',source_available_ms=106000)
    case=next(x for x in experiments().news_cases(c,economic_spec()) if x['delay_seconds']==5)
    assert case['status']=='unavailable'


def test_single_local_case_is_not_a_verified_full_announcement_window():
    c=synthetic_capture();e=c['events'][0]
    e.update(source_time_basis='local_first_receipt',source_available_ms=100000,
        original_content_at_release_verified=True)
    result=experiments().analyze(c,economic_spec())
    assert result['summary']['verified_event_windows']==0


def test_shared_reward_cash_reserves_survive_both_maker_fills_and_hedges():
    c=synthetic_capture()
    for s in c['settings']:s['min_size']='1000'
    for token,at in (('y',45000),('n',47000)):
        c['trades'].append({'id':'synthetic-'+token,'market_id':'m','token_id':token,
            'exchange_ms':at,'received_ms':at+1,'available_ms':at+2,'price':'.49','size':'3000',
            'aggressor_side':'SELL','side_raw':'SELL','side_semantics_verified':True,'valid':True,'source_sha256':'d'*64})
    exp=experiments();index=exp._index(c)
    from collections import defaultdict
    trades=defaultdict(list)
    for t in c['trades']:trades[t['market_id'],t['token_id']].append(t)
    r=exp._reward_path(c,index,trades,c['markets'][0],c['events'][0],'hold','displayed_ahead','verified_only',0,'0.07','0.005')
    assert r['conditional_fill_events']==2
    assert D(r['cash'])>=0 and D(r['unfilled_quote_reserve'])==0
    assert all(D(x['cash'])>=0 for x in r['ledger'])
    hedges=[x for x in r['ledger'] if x['kind']=='conditional_hedge']
    assert hedges and all(D(x['cash'])>=D(x['reserved']) for x in hedges)
    assert sum(D(x['walk']['gross'])+D(x['walk']['fees'])+D(x['walk']['extra_cost']) for x in hedges)<=20
    assert r['actual_rewards'] is None and r['reward_cash_credited']=='0'
    low,high=map(D,r['terminal_pnl_bounds_before_rewards']);inv=list(map(D,r['inventory'].values()))
    assert low==D(r['cash'])+min(inv)-1000 and high==D(r['cash'])+max(inv)-1000


def test_later_feed_recovery_cannot_be_backdated_to_rest_checkpoint():
    r=run([snapshot(),event('late-trade','last_trade_price',7100,price='.5',size='1',side='BUY')],
        cutoffs=(7000,7200),checkpoints=[checkpoint(received=6900,exchange=6800,request_started_ms=6800)])
    execution=importlib.import_module('terminal.prediction_lab.event_execution')
    rows=execution._sorted_books(r['observations'])
    assert execution._book_at(rows,7050,5000) is None
    assert execution._book_at(rows,7200,5000) is not None


def test_invalid_rest_checkpoint_cannot_replace_or_refresh_live_depth():
    bad=checkpoint(valid=False,error='wall_monotonic_clock_discontinuity')
    bad['bids']=[['.50','20']]
    s=state(run([snapshot()],checkpoints=[bad]))
    assert sides(s,'bids')=={D('.48'):D(100)}
    assert s['depth_received_ms']==1000


def test_known_inactive_market_checkpoint_is_not_eligible_liquidity():
    s=state(run([snapshot()],checkpoints=[checkpoint(valid=False,market_active=False)]))
    assert not s['valid']


def test_rest_poll_gap_does_not_invent_missing_ws_trades():
    fills=importlib.import_module('terminal.prediction_lab.event_execution')
    o={'market_id':'m','token_id':'y','outcome':'YES','price':'.49','quantity':'10',
        'decision_ms':1000,'placed_ms':1500,'cancel_effective_ms':4000}
    books=[economic_book(0),economic_book(2000),economic_book(3000)]
    print1={'id':'synthetic','market_id':'m','token_id':'y','exchange_ms':2500,'received_ms':2501,
        'available_ms':2502,'price':'.49','size':'2000','aggressor_side':'SELL',
        'side_semantics_verified':True,'valid':True,'source_sha256':'d'*64}
    gap={'start_ms':2200,'end_ms':2600,'scope':'rest','reason':'REST poll slow; WS unaffected'}
    r=fills.replay_order(o,books,[print1],gaps=[gap])
    assert sum(D(f['quantity']) for f in r['fills'])==10


def test_viewer_uses_same_derived_availability_as_execution():
    r=run([snapshot(),event('late-trade','last_trade_price',7100,price='.5',size='1',side='BUY')],
        cutoffs=(7000,7200),checkpoints=[checkpoint(received=6900,exchange=6800,request_started_ms=6800)])
    viewer=importlib.import_module('terminal.prediction_lab.event_report')
    c={'observations':r['observations'],'events':[{'id':'synthetic'}],'markets':[]}
    html=viewer.render({'result':{}},c).decode()
    inert=re.search(r'<script id="data"[^>]*>(.*?)</script>',html,re.S).group(1)
    payload=json.loads(inert)
    expected=[engine().observation_available(row) for row in r['observations']]
    assert [row.get('effective_available_ms') for row in payload['books']]==expected
    assert [row.get('feed_last_received_ms') for row in payload['books']]==[row['feed_last_received_ms'] for row in r['observations']]


@pytest.mark.parametrize('change',[{'active_from_ms':3000},{'accepting_orders':False}])
def test_not_yet_active_or_paused_normalized_settings_are_unusable(change):
    assert experiments()._settings({'settings':[reward_setting(1000,**change)]},'m',2500) is None


def test_derived_feed_health_expires_at_query_time_without_new_snapshot():
    r=run([snapshot()],cutoffs=(5000,),checkpoints=[checkpoint(received=4900,exchange=4800,request_started_ms=4800)])
    execution=importlib.import_module('terminal.prediction_lab.event_execution')
    rows=execution._sorted_books(r['observations'])
    assert execution._book_at(rows,5000,5000) is not None
    assert execution._book_at(rows,6002,5000) is None


@pytest.mark.parametrize('length',[10,1_010_000])
def test_viewer_payload_is_lossless_for_small_and_compressed_reports(length):
    import base64,gzip
    viewer=importlib.import_module('terminal.prediction_lab.event_report')
    case={'question':'A < B & C </script> '+('x'*length),'strategy':'news','status':'unavailable'}
    report={'run_id':'independent-synthetic','result':{'cases':[case]}}
    html=viewer.render(report,{}).decode()
    tag=re.search(r'<script id="data"([^>]*)>(.*?)</script>',html,re.S)
    raw=tag.group(2)
    if 'data-compression="gzip"' in tag.group(1):raw=gzip.decompress(base64.b64decode(raw)).decode()
    assert json.loads(raw)['cases']==[case]


def test_resolved_market_cannot_be_reopened_by_unqualified_full_book():
    result=run([snapshot(),event('resolved','market_resolved',1200),snapshot('later-book',received=1500,exchange=1400)])
    assert not state(result)['valid']


def test_known_inactive_metadata_survives_later_unqualified_ws_book():
    result=run([snapshot(),snapshot('later-book',received=1600,exchange=1500)],
        checkpoints=[checkpoint(valid=False,market_active=False)])
    assert not state(result)['valid']


def test_paused_market_requires_causal_verified_reactivation():
    paused=checkpoint(valid=False,market_active=False)
    resume=checkpoint(received=1900,exchange=1800,request_started_ms=1800,valid=True,market_active=True,
        reactivation_verified=True,reactivation_observed_ms=1801,reactivation_source_sha256='b'*64)
    result=run([snapshot(),snapshot('later',received=1600,exchange=1500)],checkpoints=[paused,resume])
    assert state(result)['valid']
    resume.pop('reactivation_verified')
    result=run([snapshot(),snapshot('later',received=1600,exchange=1500)],checkpoints=[paused,resume])
    assert not state(result)['valid']


def test_resolved_market_never_reactivates_even_with_pause_reactivation_proof():
    resume=checkpoint(received=1900,exchange=1800,request_started_ms=1800,valid=True,market_active=True,
        reactivation_verified=True,reactivation_observed_ms=1801,reactivation_source_sha256='b'*64)
    result=run([snapshot(),event('resolved','market_resolved',1200),snapshot('later',received=1600,exchange=1500)],
        checkpoints=[resume])
    assert not state(result)['valid']


def test_complete_replay_is_identical_across_python_hash_seeds():
    import os,subprocess,sys
    from pathlib import Path
    script='''import json
from terminal.prediction_lab.event_books import reconstruct
tokens=["alpha","beta","gamma","delta","epsilon","zeta"]
result=reconstruct([], [3], tokens=tokens, gaps=[{"id":"startup","start_ms":1,"end_ms":2}])
print(json.dumps(result,sort_keys=True,separators=(",",":")))
'''
    outputs=[]
    for seed in ('1','2','17'):
        env={**os.environ,'PYTHONHASHSEED':seed,'PYTHONDONTWRITEBYTECODE':'1'}
        outputs.append(subprocess.check_output([sys.executable,'-B','-c',script],env=env,text=True,
                                               cwd=Path(__file__).resolve().parents[1]))
    assert outputs[0]==outputs[1]==outputs[2]
    assert [row['token_id'] for row in json.loads(outputs[0])['traces']]==sorted(['alpha','beta','gamma','delta','epsilon','zeta'])
