"""Causal book evidence fixtures, not price-return or strategy tests."""
from copy import deepcopy
from decimal import Decimal as D

import pytest

from terminal.prediction_lab.event_books import reconstruct,reconstruct_capture,observation_available


def event(identity,kind,at,exchange=None,**extra):
    return {"id":identity,"event_type":kind,"market_id":"m","token_id":"y","received_ms":at,
        "available_ms":at+1,"exchange_ms":exchange if exchange is not None else at-1,
        "sequence":at,"source_witness":"w","connection_id":"c","source_sha256":"a"*64,
        "clock_mode":"live_receipt",**extra}


def book(identity="b",at=100,exchange=90,**extra):
    return event(identity,"book",at,exchange,bids=[[".4","100"]],asks=[[".6","100"]],**extra)


def state(result,at):
    return next(x for x in result['states'] if x['cutoff_ms']==at)['tokens']['y']


def test_book_venue_time_older_than_trade_does_not_rewind_depth():
    rows=[book(),event('trade','last_trade_price',150,exchange=140),book('new',170,exchange=130)]
    r=reconstruct(rows,[200],tokens=['y'])
    s=state(r,200)
    assert s['valid'] and s['depth_received_ms']==170
    assert r['traces'][-1]['snapshot_older_than_prior_message'] is True
    assert r['traces'][-1]['snapshot_older_than_prior_depth'] is False


def test_differing_old_snapshot_preserves_newer_levels_and_explains_rejection():
    update=event('u','price_change',150,exchange=145,price='.45',size='10',side='BUY',best_bid='.45',best_ask='.6')
    r=reconstruct([book(),update,book('old',170,exchange=100)],[200],tokens=['y'])
    s=state(r,200)
    assert not s['valid'] and ['0.45','10'] in s['bids']
    assert r['traces'][-1]['reason']=='older_snapshot_conflicts_with_observed_depth'
    assert r['traces'][-1]['before_depth_hash']==r['traces'][-1]['after_depth_hash']


def test_unchanged_state_has_distinct_coherence_freshness_and_feed_health():
    r=reconstruct([book(),event('trade','last_trade_price',6900,exchange=6800)],[7000],tokens=['y'])
    s=state(r,7000)
    assert s['state_valid'] is True and s['feed_fresh'] is True
    assert s['depth_fresh'] is False and s['valid'] is False
    assert s['depth_changed_ms']==s['depth_received_ms']==100


def test_complete_batch_with_unselected_twin_still_applies_selected_side():
    a=event('a','price_change',150,price='.45',size='10',side='BUY',best_bid='.45',best_ask='.6',
        batch_id='p',batch_size=2,batch_index=0,frame_id='f')
    b={**a,'id':'b2','token_id':'n','batch_index':1}
    r=reconstruct([book(),a,b],[200],tokens=['y'])
    assert state(r,200)['valid']


def test_batch_with_future_fragment_cannot_benefit_earlier_state():
    a=event('a','price_change',150,price='.45',size='10',side='BUY',best_bid='.45',best_ask='.6',
        batch_id='p',batch_size=2,batch_index=0,frame_id='f')
    b={**a,'id':'b2','batch_index':1,'received_ms':250,'available_ms':251}
    r=reconstruct([book(),a,b],[200],tokens=['y'])
    assert not state(r,200)['valid']
    assert state(r,200)['bids']==[['0.4','100']]


def test_recording_gap_cannot_be_cleared_by_trade_or_old_cached_snapshot():
    rows=[book(),event('trade','last_trade_price',250),book('old',300,exchange=80)]
    r=reconstruct(rows,[400],tokens=['y'],gaps=[{'start_ms':150,'end_ms':200}])
    assert not state(r,400)['valid']
    assert 'old_snapshot_cannot_clear_quarantine' in state(r,400)['reasons']


def test_causal_rest_agreement_restores_state_only_after_response_availability():
    checkpoint={'id':'rest','kind':'rest_snapshot','independent':True,'market_id':'m','token_id':'y',
        'request_started_ms':220,'received_ms':300,'available_ms':301,'source_sha256':'b'*64,
        'bids':[['.4','100']],'asks':[['.6','100']]}
    r=reconstruct([book(),event('trade','last_trade_price',250)],[300,301],tokens=['y'],
        gaps=[{'start_ms':150,'end_ms':200}],checkpoints=[checkpoint])
    assert not state(r,300)['valid'] and state(r,301)['valid']


def test_rest_metadata_is_available_only_when_causal_response_is_known():
    checkpoint={'id':'rest','kind':'rest_snapshot','independent':True,'market_id':'m','token_id':'y',
        'request_started_ms':200,'received_ms':300,'available_ms':301,'source_sha256':'b'*64,
        'bids':[['.4','100']],'asks':[['.6','100']],'min_order_size':'5','min_order_size_unit':'USDC','tick_size':'.01'}
    r=reconstruct([book()],[300,301],tokens=['y'],checkpoints=[checkpoint])
    assert 'min_order_size' not in state(r,300)
    assert state(r,301)['min_order_size']=='5'
    assert state(r,301)['metadata_observed_ms']==300


def test_derived_live_invalidity_is_effective_at_its_cutoff():
    row=state(reconstruct([book()],[6000],tokens=['y']),6000)
    assert row['clock_mode']=='live_derived_state' and row['available_ms']==6001
    assert observation_available(row)==6000
    malformed={**row,'invalidity_available_ms':5999}
    with pytest.raises(ValueError):observation_available(malformed)


def test_ordinary_raw_fixture_uses_receipt_clock():
    assert observation_available(book())==101


def test_same_receipt_same_sequence_without_batch_proof_is_quarantined():
    a=event('a','price_change',150,price='.45',size='10',side='BUY',best_bid='.45',best_ask='.6')
    b={**a,'id':'second-delta','price':'.44'}
    r=reconstruct([book(),a,b],[200],tokens=['y'])
    assert not state(r,200)['valid']


def test_reconstruction_adapter_never_mutates_input_rows():
    update=event('u','price_change',150,price='.45',size='10',side='BUY',best_bid='.45',best_ask='.6')
    capture={'start_ms':0,'end_ms':1000,'markets':[{'id':'m','tokens':{'YES':'y','NO':'n'}}],
        'events':[],'book_events':[book(),update],'trades':[],'gaps':[]}
    original=deepcopy(capture)
    out=reconstruct_capture(capture)
    assert capture==original and out['legacy_framing_unverified'] is True
    assert reconstruct_capture(out)==out


def test_later_feed_recovery_cannot_backdate_earlier_rest_depth():
    from terminal.prediction_lab.event_execution import _book_at
    checkpoint={'id':'rest','kind':'rest_snapshot','independent':True,'market_id':'m','token_id':'y',
        'request_started_ms':5900,'received_ms':6000,'available_ms':6001,'source_sha256':'b'*64,
        'bids':[['.4','100']],'asks':[['.6','100']]}
    result=reconstruct([book(),event('trade','last_trade_price',6100)],[6001,6101],
        tokens=['y'],checkpoints=[checkpoint])
    earlier,later=state(result,6001),state(result,6101)
    assert not earlier['valid'] and later['valid']
    assert later['available_ms']==6001 and observation_available(later)==6101
    assert _book_at(result['observations'],6001,5000) is None
    assert _book_at(result['observations'],6101,5000) is not None
    with pytest.raises(ValueError):
        observation_available({**later,'sampled_at_ms':6001})


def test_proven_application_pong_refreshes_feed_only_at_receipt():
    checkpoint={'id':'rest','kind':'rest_snapshot','independent':True,'market_id':'m','token_id':'y',
        'request_started_ms':5900,'received_ms':6000,'available_ms':6001,'source_sha256':'b'*64,
        'bids':[['.4','100']],'asks':[['.6','100']]}
    capture={'start_ms':0,'end_ms':7000,'markets':[{'id':'m','tokens':{'YES':'y'}}],
        'events':[{'id':'announcement','announcement_ms':6100,'market_ids':['m']}],
        'book_events':[book()],'trades':[],'gaps':[],'checkpoints':[checkpoint],
        'connections':[{'event':'subscribed','connection_id':'c','tokens':['y'],'at':{'wall_ns':50_000_000}}],
        'heartbeats':[{'kind':'application_pong','connection_id':'c','received_ms':6100,'available_ms':6101,'source_sha256':'c'*64}]}
    out=reconstruct_capture(capture)
    rows={r['sampled_at_ms']:r for r in out['observations']}
    assert not rows[6001]['valid'] and rows[6101]['valid']
    assert rows[6101]['depth_received_ms']==6000 and rows[6101]['feed_last_received_ms']==6100
    assert observation_available(rows[6101])==6101
    capture['gaps']=[{'start_ms':6050,'end_ms':6051}]
    blocked=reconstruct_capture(capture)
    assert not next(r for r in blocked['observations'] if r['sampled_at_ms']==6101)['valid']


def test_no_announcement_diagnostic_sampling_applies_every_update():
    updates=[event('u'+str(t),'price_change',t,price='.45',size=str(t),side='BUY',
        best_bid='.45',best_ask='.6',frame_id='frame'+str(t)) for t in range(150,250)]
    capture={'start_ms':0,'end_ms':1000,'markets':[{'id':'m','tokens':{'YES':'y'}}],
        'events':[],'book_events':[book(),*updates],'trades':[],'gaps':[],
        'legacy_framing_unverified':False}
    out=reconstruct_capture(capture)
    assert out['observation_sampling']=='diagnostic_sampling_no_event_cases'
    assert len(out['observations'])==2 and len(out['reconstruction_traces'])==101
    assert ['0.45','249'] in out['observations'][-1]['bids']


def test_state_output_budget_fails_before_materializing_states():
    with pytest.raises(ValueError,match='State output budget'):
        reconstruct([],list(range(20_000)),tokens=[str(i) for i in range(13)])


def status_checkpoint(at=150,**extra):
    return {'id':'status-'+str(at),'kind':'rest_snapshot','independent':True,'market_id':'m','token_id':'y',
        'request_started_ms':at-20,'received_ms':at,'available_ms':at+1,'source_sha256':'b'*64,
        'bids':[['.4','100']],'asks':[['.6','100']],**extra}


@pytest.mark.parametrize('later_kind',['book','heartbeat','last_trade_price'])
def test_paused_eligibility_survives_unqualified_market_data(later_kind):
    later=book('later',300) if later_kind=='book' else event('later',later_kind,300)
    r=reconstruct([book(),later],[400],tokens=['y'],
        checkpoints=[status_checkpoint(valid=False,market_active=False)])
    row=state(r,400)
    assert not row['valid'] and row['market_paused'] and not row['market_resolved']


@pytest.mark.parametrize('verified',[False,True])
def test_pause_requires_later_explicit_verified_reactivation(verified):
    point=status_checkpoint(400,valid=True,market_active=True)
    if verified:point.update(reactivation_verified=True,reactivation_observed_ms=350,reactivation_source_sha256='c'*64)
    r=reconstruct([book(),book('later',300)],[450],tokens=['y'],
        checkpoints=[status_checkpoint(valid=False,market_active=False),point])
    row=state(r,450)
    assert row['valid'] is verified and row['market_paused'] is (not verified)


def test_resolution_never_reactivates_and_applies_to_both_market_outcomes():
    other={**book('no',120),'token_id':'n'}
    resolved=event('resolved','market_resolved',150)
    proof=status_checkpoint(400,valid=True,market_active=True,reactivation_verified=True,
        reactivation_observed_ms=350,reactivation_source_sha256='c'*64)
    r=reconstruct([book(),other,resolved,book('later',300)],[450],tokens=['y','n'],checkpoints=[proof])
    for row in r['observations']:
        assert row['market_resolved'] and not row['valid']


def test_backdated_reactivation_does_not_reopen_paused_market():
    point=status_checkpoint(400,valid=True,market_active=True,reactivation_verified=True,
        reactivation_observed_ms=149,reactivation_source_sha256='c'*64)
    r=reconstruct([book(),book('later',300)],[450],tokens=['y'],
        checkpoints=[status_checkpoint(valid=False,market_active=False),point])
    assert state(r,450)['market_paused'] and not state(r,450)['valid']
