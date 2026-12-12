"""Conditional print/queue fixtures; never evidence of an actual execution."""
from copy import deepcopy
from decimal import Decimal as D

import pytest

from terminal.prediction_lab.fill_simulator import replay_order, simulate_capture, _hedge_path, _markouts


def spec():
    return {"capital_per_market":"1000","quote_size":"10","entry_offset_ms":-60000,
        "hold_end_offset_ms":60000,"cancel_send_offset_ms":-5000,"placement_latency_ms":1000,
        "cancel_latency_ms":1000,"policies":["hold","cancel_before"],
        "queue_modes":["displayed_ahead","zero_ahead"],
        "trade_side_modes":["verified_only","assume_raw_side_is_aggressor","assume_raw_side_is_maker"],
        "hedge_latencies_seconds":[0,1,5,10],"markout_horizons_seconds":[5,10,30,60],
        "max_book_age_ms":5000,"max_book_skew_ms":2000,"quote_metadata_policy":"conditional_when_unverified",
        "fee_rates":["0","0.01","0.05","0.07"],"extra_cost_per_share":["0","0.005"]}


def book(at=0, bids=None, asks=None, **extra):
    return {"received_ms":at,"market_id":"m","token_id":"y","valid":True,
        "bids":bids if bids is not None else [[".49","100"]],
        "asks":asks if asks is not None else [[".51","100"]],**extra}


def order(**extra):
    return {"market_id":"m","token_id":"y","outcome":"YES","price":".49","quantity":"10",
        "decision_ms":100,"placed_ms":1000,"cancel_effective_ms":5000,**extra}


def trade(identity="t",at=2000,size="110",price=".49",**extra):
    return {"id":identity,"received_ms":at,"exchange_ms":at-1,"market_id":"m","token_id":"y",
        "price":price,"size":size,"valid":True,"side_raw":"SELL","aggressor_side":"SELL",
        "side_semantics_verified":True,"source_sha256":"a"*64,**extra}


def test_touch_or_cancel_depth_alone_never_fills():
    result=replay_order(order(),[book(),book(2000,bids=[[".48","2"]],asks=[[".49","100"]])],[])
    assert result['fills']==[]
    assert D(result['conditional_filled_quantity'])==0


def test_queue_consumption_and_partial_fill_require_print_volume():
    result=replay_order(order(),[book()],[trade(size="106")])
    assert len(result['fills'])==1 and D(result['fills'][0]['quantity'])==6
    assert D(result['remaining_quantity'])==4
    assert result['actual_fills']==0 and result['verified_fill'] is False


def test_same_price_cancellations_do_not_remove_queue_ahead():
    result=replay_order(order(),[book(),book(1500,bids=[[".49","1"]])],[trade(size="10")])
    assert not result['fills']
    assert D(result['queue_ahead_remaining'])==90


def test_zero_ahead_does_not_ignore_better_price_priority():
    result=replay_order(order(),[book(bids=[[".50","20"],[".49","100"]])],
                        [trade(size="10")],queue_mode="zero_ahead")
    assert not result['fills']
    assert D(result['queue_ahead_remaining'])==10


def test_better_price_print_consumes_queue_but_never_directly_fills_lower_bid():
    result=replay_order(order(),[book(bids=[[".50","20"],[".49","100"]])],
                        [trade("t1",2000,"20",".50"),trade("t2",3000,"4")],queue_mode="zero_ahead")
    assert len(result['fills'])==1
    assert result['fills'][0]['trade_id']=='t2'
    assert D(result['fills'][0]['quantity'])==4


def test_duplicate_print_never_counts_twice_and_conflict_blocks_order():
    t=trade(size="106")
    result=replay_order(order(),[book()],[t,deepcopy(t)])
    assert D(result['conditional_filled_quantity'])==6
    bad={**t,'size':'107'}
    conflict=replay_order(order(),[book()],[t,bad])
    assert conflict['status']=='unavailable' and not conflict['fills']


def test_unknown_trade_side_requires_explicit_hypothesis():
    t=trade(aggressor_side="UNKNOWN",side_semantics_verified=False)
    strict=replay_order(order(),[book()],[t])
    agg=replay_order(order(),[book()],[t],side_mode="assume_raw_side_is_aggressor")
    maker=replay_order(order(),[book()],[t],side_mode="assume_raw_side_is_maker")
    assert not strict['fills'] and len(agg['fills'])==1 and not maker['fills']


def test_cancel_is_effective_at_boundary_not_at_send_time():
    before=replay_order(order(cancel_effective_ms=2500),[book()],[trade(at=2498)])
    boundary=replay_order(order(cancel_effective_ms=2500),[book()],[trade(at=2499)])
    assert before['fills'] and not boundary['fills']


def test_delayed_receipt_of_preplacement_trade_cannot_fill():
    result=replay_order(order(),[book()],[trade(exchange_ms=999)])
    assert not result['fills']


def test_invalid_book_and_explicit_gap_terminate_replay():
    invalid=replay_order(order(),[book(),book(1500,valid=False)],[trade()])
    gap=replay_order(order(),[book()],[trade()],gaps=[{'start_ms':1500,'end_ms':3000}])
    assert invalid['status']==gap['status']=='quarantined'
    assert not invalid['fills'] and not gap['fills']


def test_snapshot_sampling_does_not_refresh_old_depth():
    result=replay_order(order(placed_ms=10000,cancel_effective_ms=15000),
        [book(9900,quote_received_ms=9900,depth_received_ms=0)],[])
    assert result['status']=='unavailable'


def test_millisecond_book_trade_tie_is_not_arbitrarily_ordered():
    result=replay_order(order(),[book(),book(2000)],[trade(at=2000)])
    assert not result['fills']
    assert result['diagnostics']['book_trade_millisecond_tie']==1


def test_partial_hedges_cannot_reuse_same_or_refreshed_displayed_depth():
    fills=[{'available_ms':2001,'quantity':'6','price':'.49'},
           {'available_ms':3001,'quantity':'4','price':'.49'}]
    hedge_books=[book(1500,asks=[[".51","7"]],token_id='n'),book(2500,asks=[[".51","7"]],token_id='n')]
    path=_hedge_path(order(),fills,hedge_books,spec(),0,'0','0')
    assert D(path['conditional_maker_shares'])==10
    assert D(path['conditional_hedged_shares'])==7
    assert D(path['unhedged_shares'])==3
    assert D(path['maker_cost'])==D('4.90')
    assert D(path['hedge_cost'])==D('3.57')
    assert D(path['remaining_cash'])==D('991.53')
    assert list(map(D,path['terminal_pnl_bounds_before_rewards']))==[D('-1.47'),D('1.53')]


def test_pending_order_cash_stays_reserved_after_partial_fill():
    path=_hedge_path(order(),[{'available_ms':2001,'quantity':'2','price':'.49'}],
                     [book(1500,asks=[[".51","7"]],token_id='n')],spec(),0,'.01','.005')
    assert D(path['unfilled_order_cash_reserved'])==D('3.92')
    spend=sum(D(path[k]) for k in ('maker_cost','hedge_cost','hedge_fees','extra_execution_cost'))
    assert spend+D(path['remaining_cash'])==1000


def test_future_book_never_rescues_fixed_cutoff_markout():
    fill={'available_ms':2001,'quantity':'10','price':'.49'}
    marks=_markouts(fill,[book(6900),book(7001,bids=[[".59","100"]],asks=[[".61","100"]])],spec())
    five=next(m for m in marks if m['horizon_seconds']==5)
    assert five['target_ms']==7001
    assert five['book_available_ms']==6901
    assert D(five['midpoint_markout'])==D('.1')


def fixture_capture():
    rows=[]
    for at in range(0,192000,1000):
        rows.extend([book(at,token_id=token) for token in ('y','n')])
    return {'markets':[{'id':'m','tokens':{'YES':'y','NO':'n'}}],
        'events':[{'id':'e','announcement_ms':61000,'market_ids':['m'],'verification_status':'nominal_anchor_only'}],
        'observations':rows,'trades':[trade('event',62050,'110')],'gaps':[]}


def test_full_capture_policies_and_assumptions_remain_separate():
    report=simulate_capture(fixture_capture(),spec())
    assert len(report['episodes'])==24
    strict_hold=[e for e in report['episodes'] if e['outcome']=='YES' and e['policy']=='hold' and e['side_mode']=='verified_only']
    strict_cancel=[e for e in report['episodes'] if e['outcome']=='YES' and e['policy']=='cancel_before' and e['side_mode']=='verified_only']
    assert all(e['replay']['fills'] for e in strict_hold)
    assert all(not e['replay']['fills'] for e in strict_cancel)
    assert report['actual_fills']==report['real_orders']==0 and report['net_profit'] is None


def test_known_minimum_notional_is_not_mistaken_for_share_minimum():
    capture=fixture_capture()
    for b in capture['observations']:
        b.update(min_order_size='5',min_order_size_unit='USDC')
    report=simulate_capture(capture,spec())
    assert not report['episodes']
    assert all(e['reason']=='below_known_minimum' for e in report['unavailable'])


def test_no_fill_paths_never_invent_inventory_or_rewards():
    capture=fixture_capture();capture['trades']=[]
    report=simulate_capture(capture,spec())
    for e in report['episodes']:
        for p in e['hedge_paths']:
            assert D(p['remaining_cash'])==1000
            assert D(p['conditional_maker_shares'])==D(p['conditional_hedged_shares'])==0
            assert p['liquidity_rewards']==p['maker_rebates']=='0'


def test_unscheduled_local_news_cannot_justify_precancel_with_future_knowledge():
    capture=fixture_capture()
    capture['events'][0]['verification_status']='first_observed_locally_new_source_version'
    result=simulate_capture(capture,spec())
    assert result['episodes']
    assert all(e['policy']=='hold' for e in result['episodes'])
    assert all(e['policy_feasibility']=='retrospective_event_conditioned_not_forward_policy' for e in result['episodes'])
    assert any(e['reason']=='unavailable_no_advance_schedule' for e in result['unavailable'])


def test_postcancel_conflicting_trade_does_not_change_prior_replay():
    original=trade(size='106')
    before=replay_order(order(),[book()],[original])
    future={**original,'received_ms':10000,'exchange_ms':9999,'size':'999'}
    after=replay_order(order(),[book()],[original,future])
    assert before==after


def test_complement_skew_retains_unhedged_inventory():
    fills=[{'available_ms':4001,'quantity':'10','price':'.49'}]
    result=_hedge_path(order(),fills,[book(3900,token_id='n')],spec(),0,'0','0',primary_rows=[book(1000)])
    assert D(result['conditional_hedged_shares'])==0
    assert D(result['unhedged_shares'])==10
    assert result['hedge_records'][0]['reason']=='missing_primary_book_or_complement_receipt_skew'


def test_conflicting_same_millisecond_books_quarantine_order():
    result=replay_order(order(),[book(),book(1500),book(1500,bids=[[".48","100"]])],[trade()])
    assert result['status']=='quarantined' and not result['fills']


def test_late_pre_cancel_print_cannot_be_called_safe_cancellation():
    result=replay_order(order(cancel_effective_ms=2500),[book()],
        [trade(at=3000,exchange_ms=2400)])
    assert not result['fills']
    assert result['late_received_pre_cancel_prints']==1
    assert result['cancel_fill_status']=='unresolved_late_pre_cancel_prints'
    assert result['conditional_comparison_eligible'] is False


def test_exchange_at_or_after_cancel_is_not_a_late_precancel_print():
    result=replay_order(order(cancel_effective_ms=2500),[book()],
        [trade(at=3000,exchange_ms=2500)])
    assert not result['fills'] and result['late_received_pre_cancel_prints']==0


def test_future_minimum_rule_metadata_is_not_used_in_past():
    capture=fixture_capture()
    for b in capture['observations']:
        b.update(min_order_size='5',min_order_size_unit='USDC',metadata_observed_ms=300000)
    result=simulate_capture(capture,spec())
    assert result['episodes']
    assert all(e['quote_metadata']['status']=='conditional_historical_minimum_unverified' for e in result['episodes'])
