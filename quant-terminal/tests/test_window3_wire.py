from copy import deepcopy
import hashlib,json
from pathlib import Path
import pytest
from terminal.prediction_lab import window3_books as b,window3_wire as w

SELECTION={'markets':[{'id':'m','condition_id':'m','tokens':{'YES':'y','NO':'n'}}]}

def stamp(t):return {'wall_ns':t*1000000,'monotonic_ns':t*1000000,'utc':'2026-11-29T00:00:00Z'}
def book(token='y',at=1000,bids=None,asks=None):
    return {'event_type':'book','asset_id':token,'market':'m','timestamp':str(at-1),
        'bids':[{'price':'.48','size':'100'}] if bids is None else bids,
        'asks':[{'price':'.52','size':'100'}] if asks is None else asks}
def quotes(at=1200,**x):return {'event_type':'best_bid_ask','asset_id':'y','market':'m','timestamp':str(at-1),'best_bid':'.47','best_ask':'.52',**x}
def call(h,payload,t,n,connection='c',start=900):return h.consume(payload if payload=='PONG' else json.dumps(payload),stamp(t),connection,n,start)

def test_actual_native_bba_retains_prices_and_body_hash():
    fixture=json.loads(Path(__file__).resolve().parents[1].joinpath('research/strategy-campaign-20261129/books/actual-bba-fixture.json').read_text());f=fixture['frame'];raw=f['raw_text']
    assert hashlib.sha256(raw.encode()).hexdigest()==f['body_sha256']=='8914853c8d8a8ce047a2467379638edf2323d885bfc9e743327767927db0761b'
    events,_=w.normalize_ws_frame(json.loads(raw),fixture,f['id'],f['network_received_at'],f['body_sha256'],f['connection_id'],f['frame_sequence'],f['subscription_started_ms'])
    assert events[0]['best_bid']=='0.001' and events[0]['best_ask']=='0.012' and events[0]['spread']=='0.011'


def test_missing_top_side_is_invalid_not_silently_lost():
    e=quotes();del e['best_bid']
    with pytest.raises(ValueError):w.normalize_ws_frame(e,SELECTION,'x',stamp(1200),'a'*64,'c',1,1000)


def test_empty_book_health_is_not_execution_or_reconnect_trigger():
    h=w.StreamHealth(SELECTION)
    out=call(h,[book('y',bids=[]),book('n',asks=[])],1000,1)
    assert not out['resync_required']
    assert all(s['initialized'] for s in h.state.values())
    assert not b._observation(h.state['y'],1001)['valid']
    assert not call(h,'PONG',10000,2)['resync_required']
    assert h.state['y']['depth_received_ms']==1000


def test_live_pending_quote_deadline_requests_snapshot():
    h=w.StreamHealth(SELECTION);call(h,[book(),book('n')],1000,1)
    out=call(h,quotes(),1200,2)
    assert not out['resync_required'] and out['pending_quote_token_ids']==['y']
    assert not b._observation(h.state['y'],1201)['valid']
    out=call(h,'PONG',6201,3)
    assert out['resync_required'] and 'quote_depth_transition_expired_requires_resync' in out['reasons']


def test_reconnect_needs_fresh_snapshot_and_old_sequence_is_not_reused():
    h=w.StreamHealth(SELECTION);call(h,[book(),book('n')],1000,1)
    assert call(h,'PONG',1100,3)['resync_required']
    out=call(h,[book(at=1300),book('n',at=1300)],1300,1,'fresh',1250)
    assert not out['resync_required'] and b._observation(h.state['y'],1301)['valid']


def test_initial_snapshot_timeout_is_not_heartbeat_success():
    h=w.StreamHealth(SELECTION)
    assert call(h,'PONG',7000,1,start=900)['resync_required']


def test_native_bad_batch_requests_resync_without_overwriting_depth():
    h=w.StreamHealth(SELECTION);call(h,[book(),book('n')],1000,1);before=deepcopy(h.state['y']['bids'])
    row={'event_type':'price_change','market':'m','timestamp':'1199','price_changes':[{'asset_id':'y','side':'BUY','price':'.49','size':'10','best_bid':'.9','best_ask':'.52'}]}
    assert call(h,row,1200,2)['resync_required'] and h.state['y']['bids']==before


def test_duplicate_json_keys_never_enter_live_depth():
    h=w.StreamHealth(SELECTION)
    out=h.consume('{"event_type":"book","event_type":"price_change"}',stamp(1000),'c',1,900)
    assert out['resync_required'] and 'Duplicate JSON object key' in out['reasons'][0]


def test_native_array_resolution_is_terminal_without_reconnect_storm():
    h=w.StreamHealth(SELECTION);call(h,[book(),book('n')],1000,1)
    resolution={'event_type':'market_resolved','market':'m','assets_ids':['y','n'],'winning_asset_id':'y','timestamp':'1199'}
    out=call(h,resolution,1200,2)
    assert not out['resync_required'] and set(out['resolved_token_ids'])=={'y','n'}
    call(h,[book(at=1300),book('n',at=1300)],1300,3)
    assert all(s['market_resolved'] for s in h.state.values())
    assert not b._observation(h.state['y'],1301)['valid']


def test_live_reconnect_rejects_older_conflicting_snapshot():
    h=w.StreamHealth(SELECTION);call(h,[book(),book('n')],1000,1)
    row={'event_type':'price_change','market':'m','timestamp':'1199','price_changes':[{'asset_id':'y','side':'BUY','price':'.49','size':'10','best_bid':'.49','best_ask':'.52'}]}
    call(h,row,1200,2)
    older=book(at=1100)
    out=call(h,[older,book('n',at=1300)],1400,1,'new',1300)
    assert out['resync_required'] and 'older_snapshot_conflicts_with_observed_depth' in out['reasons']
    assert not b._observation(h.state['y'],1401)['valid']


def test_live_terminal_resolution_survives_reconnect():
    h=w.StreamHealth(SELECTION);call(h,[book(),book('n')],1000,1)
    call(h,{'event_type':'market_resolved','market':'m','assets_ids':['y','n'],'timestamp':'1199'},1200,2)
    out=call(h,[book(at=1400),book('n',at=1400)],1400,1,'new',1300)
    assert not out['resync_required'] and set(out['resolved_token_ids'])=={'y','n'}
    assert not b._observation(h.state['y'],1401)['valid']
