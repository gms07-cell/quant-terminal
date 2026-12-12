from copy import deepcopy
from decimal import Decimal as D
import pytest
from terminal.prediction_lab import window3_books as b


def state(path='ws'):
    value=b._new('y');value.update(market_id='m',book_path=path)
    return value


def event(kind='book',at=1000,venue=900,**extra):
    return {'id':str(at)+kind,'token_id':'y','market_id':'m','event_type':kind,
        'received_ms':at,'available_ms':at+1,'exchange_ms':venue,'source_sha256':'a'*64,
        'connection_id':'c','sequence':at,'bids':[['.48','100']],'asks':[['.52','100']],**extra}


def checkpoint(at=1000,**extra):
    row=event(at=at);row.update(kind='rest_snapshot',independent=True,request_started_ms=at-100,valid=True)
    row.update(extra);return row


def metadata(at=500,valid=True,**extra):
    return {'market_id':'m','observed_ms':at,'source_sha256':'b'*64,'valid':valid,**extra}


def test_http_sample_does_not_require_or_create_ws_liveness():
    s=state('rest');b.apply_metadata(s,metadata());b._checkpoint(s,checkpoint())
    row=b._observation(s,1500,require_metadata=True)
    assert row['valid'] and row['transport_fresh'] is None
    assert s['feed_last_received_ms'] is None and not row['queue_continuity_proven']
    assert row['quote_age_ms']==499 and row['depth_age_ms']==499


def test_transport_25s_does_not_refresh_five_second_depth():
    s=state();b._apply(s,[event()]);b._apply(s,[event('heartbeat',at=10000,venue=None)])
    row=b._observation(s,12000)
    assert row['transport_fresh'] and not row['depth_fresh'] and not row['valid']
    assert row['depth_received_ms']==1000


def test_liveness_at_25_second_boundary_only():
    s=state();b._apply(s,[event()])
    assert b._observation(s,26001)['transport_fresh']
    assert not b._observation(s,26002)['transport_fresh']


def test_rest_cannot_repair_ws_or_change_its_depth():
    s=state();b._apply(s,[event()]);b._quarantine(s,'gap')
    old=deepcopy(s);result=b._checkpoint(s,checkpoint(at=2000))
    assert result['action']=='rest_not_applied_to_ws' and s==old


def test_bad_absolute_batch_never_mutates_accepted_depth():
    s=state();b._apply(s,[event()]);old=deepcopy(s['bids']);digest=s['state_hash']
    row=event('price_change',at=1300,venue=1200,price='.49',size='20',side='BUY',best_bid='.9',best_ask='.52')
    b._apply(s,[row])
    assert s['bids']==old and s['state_hash']==digest and s['failure']


def test_atomic_intermediate_cross_does_not_reject_final_valid_state():
    s=state();b._apply(s,[event()]);rows=[]
    for side,price,size in [('BUY','.53','10'),('SELL','.52','0'),('SELL','.54','20')]:
        rows.append(event('price_change',at=1300,venue=1200,price=price,size=size,side=side,best_bid='.53',best_ask='.54'))
    b._apply(s,rows)
    assert b._observation(s,1500)['valid'] and s['asks']=={D('.54'):D(20)}


def test_missing_batch_bba_is_derived_from_full_absolute_state():
    s=state();b._apply(s,[event()])
    b._apply(s,[event('price_change',at=1300,venue=1200,price='.49',size='20',side='BUY')])
    assert b._observation(s,1500)['valid'] and s['best_bid']==D('.49')


def test_old_conflicting_snapshot_cannot_roll_back():
    s=state();b._apply(s,[event()])
    b._apply(s,[event('price_change',at=1300,venue=1200,price='.49',size='20',side='BUY')])
    b._apply(s,[event(at=1500,venue=1000)])
    assert s['bids'][D('.49')]==20 and s['failure']


def test_metadata_failure_unknown_recovers_on_fresh_validated_receipt():
    s=state('rest');b.apply_metadata(s,metadata());b._checkpoint(s,checkpoint())
    b.apply_metadata(s,metadata(1100,False));assert s['eligibility_unknown'] and not s.get('market_paused')
    b.apply_metadata(s,metadata(1200));assert not s['eligibility_unknown']
    assert b._observation(s,1500,require_metadata=True)['valid']


def test_confirmed_pause_needs_later_validated_metadata_and_resolution_never_recovers():
    s=state();b.apply_metadata(s,metadata());b._apply(s,[event()])
    b.apply_metadata(s,metadata(1100,False,eligibility_status='paused',eligibility_verified=True))
    b._apply(s,[event(at=1200,venue=1100)]);assert s['market_paused']
    b.apply_metadata(s,metadata(1300));assert not s['market_paused']
    b._apply(s,[event('market_resolved',at=1400,venue=1400)])
    b.apply_metadata(s,metadata(1500));b._apply(s,[event(at=1600,venue=1500)])
    assert s['market_resolved'] and not b._observation(s,1800)['valid']


@pytest.mark.parametrize('change',[{'source_sha256':'x'},{'market_id':'wrong'},{'observed_ms':5000}])
def test_metadata_proof_must_be_causal_identity_bound(change):
    with pytest.raises(ValueError):b.apply_metadata(state(),metadata(**change),1000)


def test_invalid_latest_http_sample_blocks_prior_liquidity():
    s=state('rest');b._checkpoint(s,checkpoint());b._checkpoint(s,checkpoint(at=1500,valid=False))
    assert not b._observation(s,1600)['valid'] and s['bids']=={D('.48'):D(100)}


def test_conflicting_old_http_sample_is_rejected_with_depth_preserved():
    s=state('rest');b._checkpoint(s,checkpoint(exchange_ms=1200,at=1300))
    b._checkpoint(s,checkpoint(at=1500,exchange_ms=1000,bids=[['.49','10']]))
    assert s['bids']=={D('.48'):D(100)} and not b._observation(s,1600)['valid']


def test_explicitly_unverified_active_status_cannot_enable_execution():
    s=state('rest');b._checkpoint(s,checkpoint())
    b.apply_metadata(s,metadata(1100,True,eligibility_status='active',eligibility_verified=False))
    assert s['eligibility_unknown'] and not b._observation(s,1200,require_metadata=True)['valid']


@pytest.mark.parametrize('bids,asks,reason', [([], [['.52','10']], 'no_bid'), ([['.48','10']], [], 'no_ask'), ([], [], 'both_empty')])
def test_missing_side_is_coherent_state_but_not_execution(bids,asks,reason):
    s=state();b._apply(s,[event(bids=bids,asks=asks)])
    row=b._observation(s,1500)
    assert s['initialized'] and s['failure'] is None and row['state_valid']
    assert not row['valid'] and reason in row['reasons']


def test_absent_side_added_later_becomes_two_sided_causally():
    s=state();b._apply(s,[event(bids=[])])
    old=b._observation(s,1500)
    b._apply(s,[event('price_change',at=1600,venue=1500,side='BUY',price='.48',size='10',best_bid='.48',best_ask='.52')])
    assert not old['valid'] and b._observation(s,1601)['valid']


def test_last_bid_removed_retains_empty_bid_and_wire_zero_is_not_price():
    s=state();b._apply(s,[event()])
    b._apply(s,[event('price_change',at=1300,venue=1200,side='BUY',price='.48',size='0',best_bid='0',best_ask='.52')])
    row=b._observation(s,1400)
    assert s['failure'] is None and s['bids']=={} and s['best_bid'] is None
    assert row['state_valid'] and not row['valid'] and 'no_bid' in row['reasons']


def test_quote_precedes_matching_depth_at_same_venue_time():
    s=state();b._apply(s,[event(bids=[['.48','100'],['.47','20']])])
    digest=s['state_hash']
    result=b._apply(s,[event('best_bid_ask',at=1200,venue=1100,best_bid='.47',best_ask='.52')])
    pending=b._observation(s,1201)
    assert result['action']=='quote_depth_transition_pending'
    assert s['state_hash']==digest and not pending['valid']
    b._apply(s,[event('price_change',at=1202,venue=1100,side='BUY',price='.48',size='0',best_bid='.47',best_ask='.52')])
    assert b._observation(s,1203)['valid'] and s['pending_quote'] is None
    assert not pending['valid'] and pending['depth_received_ms']==1000


@pytest.mark.parametrize('at,venue,price,size,bid', [(1202,899,'.48','0','.47'),(6201,1100,'.48','0','.47'),(1202,1100,'.48','200','.48')])
def test_pending_quote_cannot_be_repaired_by_wrong_or_expired_update(at,venue,price,size,bid):
    s=state();b._apply(s,[event(bids=[['.48','100'],['.47','20']])]);digest=s['state_hash']
    b._apply(s,[event('best_bid_ask',at=1200,venue=1100,best_bid='.47',best_ask='.52')])
    b._apply(s,[event('price_change',at=at,venue=venue,side='BUY',price=price,size=size,best_bid=bid,best_ask='.52')])
    assert s['failure'] and s['state_hash']==digest and not b._observation(s,at+1)['valid']


def test_native_quote_only_cannot_rejuvenate_depth():
    s=state();b._apply(s,[event()])
    b._apply(s,[event('best_bid_ask',at=7000,venue=6900,best_bid='.48',best_ask='.52')])
    row=b._observation(s,7001)
    assert row['quote_fresh'] and not row['depth_fresh'] and not row['valid']


def test_quarantined_deltas_cannot_cure_lost_depth_then_fresh_snapshot_can():
    s=state();b._apply(s,[event()]);b._quarantine(s,'lost_message');digest=s['state_hash']
    b._apply(s,[event('price_change',at=1500,venue=1400,side='BUY',price='.49',size='10',best_bid='.49',best_ask='.52')])
    assert s['state_hash']==digest and not b._observation(s,1600)['valid']
    b._apply(s,[event(at=2000,venue=1900,connection_id='new',subscription_started_ms=1800,fresh_subscription_snapshot=True)])
    assert b._observation(s,2100)['valid']


def test_old_full_book_cannot_clear_pending_newer_quote():
    s=state();b._apply(s,[event(bids=[['.48','100'],['.47','20']])])
    b._apply(s,[event('best_bid_ask',at=1200,venue=1100,best_bid='.47',best_ask='.52')])
    # Older-than-pending book must not quietly erase the unresolved notification.
    b._apply(s,[event(at=1300,venue=1000,bids=[['.48','100'],['.47','20']])])
    assert not b._observation(s,1400)['valid']


def test_matching_delta_timestamp_can_precede_quote_notification_timestamp():
    s=state();b._apply(s,[event(bids=[['.48','100'],['.47','20']])])
    b._apply(s,[event('best_bid_ask',at=1200,venue=1101,best_bid='.47',best_ask='.52')])
    b._apply(s,[event('price_change',at=1202,venue=1100,side='BUY',price='.48',size='0',best_bid='.47',best_ask='.52')])
    assert b._observation(s,1203)['valid'] and s['quote_venue_ms']==1101


def test_fresh_subscription_cannot_rollback_known_conflicting_depth():
    s=state();b._apply(s,[event()])
    b._apply(s,[event('price_change',at=1300,venue=1200,side='BUY',price='.49',size='10',best_bid='.49',best_ask='.52')])
    previous=b._observation(s,1301)
    b._apply(s,[event(at=1500,venue=1000,connection_id='new',subscription_started_ms=1400,fresh_subscription_snapshot=True)])
    assert s['failure']=='older_snapshot_conflicts_with_observed_depth' and s['best_bid']==D('.49')
    assert previous['valid'] and not b._observation(s,1501)['valid']
