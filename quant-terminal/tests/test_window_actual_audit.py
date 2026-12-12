"""Independent supplemental REST audit; synthetic fixtures never establish an edge."""
import copy
import hashlib
import importlib.util
import json
from pathlib import Path
import pytest
from terminal.prediction_lab import window_tape

PATH=Path(__file__).resolve().parents[1]/'research/announcement-window-20261127/review/actual_rest_audit.py'
spec=importlib.util.spec_from_file_location('actual_rest_audit',PATH);audit=importlib.util.module_from_spec(spec);spec.loader.exec_module(audit)
OWNERS={'yes':{'market_id':'condition','outcome':'YES','question':'Synthetic?'},'no':{'market_id':'condition','outcome':'NO','question':'Synthetic?'}}


def book(token='yes',bid='.4',ask='.6'):
    return {'asset_id':token,'market':'condition','bids':[{'price':bid,'size':'20'}],
        'asks':[{'price':ask,'size':'30'}],'timestamp':'10','min_order_size':'5','tick_size':'.01'}


def response(books=None,at=1000,status=200):
    raw=json.dumps([book('yes'),book('no')] if books is None else books).encode()
    return {'body':raw,'receipt':{'body_sha256':hashlib.sha256(raw).hexdigest(),'url':audit.BOOKS,'status':status,
        'method':'POST','read_only':True,'error':None if status==200 else 'HTTP503',
        'request_json':[{'token_id':t} for t in OWNERS],
        'requested_at':{'wall_ns':(at-10)*1000000,'monotonic_ns':(at-10)*1000000},
        'received_at':{'wall_ns':at*1000000,'monotonic_ns':at*1000000}}}


def test_venue_last_update_does_not_fake_network_freshness():
    r=response();books,received=audit.validate_response(r['receipt'],r['body'],1001,OWNERS)
    assert books['yes']['venue_book_timestamp_ms']==10 and received==1000
    latest={'books':books,'received_ms':received,'sequence':1,'available_ms':1002,'body_sha256':r['receipt']['body_sha256']}
    assert all(x['status']=='fresh_raw_REST_snapshot' for x in audit.cutoff_sample(latest,6000,OWNERS))
    assert all(x['status']=='unavailable' for x in audit.cutoff_sample(latest,6001,OWNERS))


@pytest.mark.parametrize('change',[
    lambda r:r['receipt'].update(status=503),lambda r:r['receipt'].update(method='DELETE'),
    lambda r:r['receipt'].update(request_json=[{'token_id':'yes'}]),
    lambda r:r['receipt'].update(body_sha256='a'*64),
    lambda r:r['receipt']['received_at'].update(wall_ns=2000000000),
])
def test_bad_latest_response_fails_closed(change):
    r=response();change(r)
    with pytest.raises(ValueError):audit.validate_response(r['receipt'],r['body'],1001,OWNERS)


@pytest.mark.parametrize('bad',[
    {**book(), 'market':'other-condition'}, {**book(), 'asset_id':'other-token'},
])
def test_contract_identity_cannot_be_substituted(bad):
    r=response([bad,book('no')])
    with pytest.raises(ValueError):audit.validate_response(r['receipt'],r['body'],1001,OWNERS)


def test_crossed_or_nonfinite_depth_is_not_usable():
    r=response([book('yes','.7','.6'),book('no')]);parsed,_=audit.validate_response(r['receipt'],r['body'],1001,OWNERS)
    assert parsed['yes']['status']=='unavailable' and parsed['no']['status']=='freshness_pending'
    r=response([book('yes','NaN','.6'),book('no')]);parsed,_=audit.validate_response(r['receipt'],r['body'],1001,OWNERS)
    assert parsed['yes']['status']=='unavailable'


def test_cutoff_rejects_response_not_yet_recorded():
    r=response();parsed,received=audit.validate_response(r['receipt'],r['body'],1001,OWNERS)
    with pytest.raises(ValueError,match='future'):
        audit.cutoff_sample({'books':parsed,'received_ms':received,'sequence':1,'available_ms':1002,'body_sha256':r['receipt']['body_sha256']},1001,OWNERS)


def test_streaming_audit_uses_latest_invalid_no_fallback_and_excludes_future_response(tmp_path,monkeypatch):
    start=1800000000000;anchor=start+900000;clock={'at':start};path=tmp_path/'synthetic-tape'
    selection={'markets':[{'id':'condition','question':'Explicit synthetic fixture','tokens':{'YES':'yes','NO':'no'}}],
        'sources':[{'url':'https://aviationweather.gov/api/data/metar?ids=RKSI&format=json&hours=30'}]}
    event={'announcement_ms':anchor,'selected_window_start_ms':start,'selected_window_end_ms':start+2700000,'signals':{}}
    with monkeypatch.context() as patch:
        patch.setattr(window_tape.time,'time_ns',lambda:clock['at']*1000000)
        patch.setattr(window_tape.time,'monotonic_ns',lambda:clock['at']*1000000)
        patch.setattr(window_tape.time,'monotonic',lambda:clock['at']/1000)
        writer=window_tape.WindowTapeWriter(path,metadata={'selection':selection,'synthetic_fixture':True},deadline_ms=start+2700000)
        for offset,status in [(4000,200),(4500,503),(7000,200),(400000,200)]:
            clock['at']=anchor+offset;r=response(at=clock['at']-1,status=status);writer.http(r)
            if offset==7000:
                for i,(price,size) in enumerate([('0.4','5'),('0.40','5.00')],1):
                    raw=json.dumps({'event_type':'last_trade_price','asset_id':'yes','market':'condition',
                        'timestamp':str(anchor+6900),'price':price,'size':size,'side':'BUY'}).encode()
                    digest=hashlib.sha256(raw).hexdigest()
                    writer.row('ws_frames',{'connection_id':'synthetic','frame_sequence':i,'id':'synthetic:'+str(i)+':'+digest,
                        'raw_text':raw.decode(),'bytes':len(raw),'body_sha256':digest,
                        'network_received_at':{'wall_ns':(clock['at']-1)*1000000}})
        clock['at']=start+2700000
        writer.seal('completed',summary={'started_ms':start,'ended_ms':clock['at'],'selected_event':event})
    result=audit.audit(path)
    def at(label):return [r for r in result['cutoffs'] if label in r['cutoff_labels']]
    assert all(r['status']=='unavailable' and r['reason']=='unsuccessful latest REST response' for r in at('5s_decision'))
    assert all(r['status']=='fresh_raw_REST_snapshot' for r in at('10s_decision'))
    assert all(r['status']=='unavailable' and r['reason']=='original_network_receipt_stale_or_future' for r in at('30s_decision'))
    assert result['token_cutoff_rows']==26 and len(result['http_errors'])==1
    assert result['full45minute_time_span'] and result['incremental_signal_markets']==0
    assert result['full_WS_continuity_proven'] is False and result['changes_primary_frozen_WS_gate'] is False
    assert result['raw_public_prints']==2 and result['duplicate_economic_prints_suppressed']==1
    assert result['event_window_unique_economic_prints']==1
