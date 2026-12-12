"""Independent adversarial fill-model cases, authored before implementation.

All orders and fills below are synthetic software fixtures. Public evidence can
support conditional queue scenarios, never an assertion of our actual fills.
"""
import importlib
from copy import deepcopy
from decimal import Decimal as D, ROUND_FLOOR

import pytest


def sim():
    return importlib.import_module('terminal.prediction_lab.fill_simulator')


def sources():
    return importlib.import_module('terminal.prediction_lab.fill_sources')


def order(**changes):
    return {'market_id':'m','token_id':'y','outcome':'YES','side':'BUY',
            'price':'.49','quantity':'10','decision_ms':1000,'placed_ms':1500,
            'cancel_effective_ms':10000,'initial_queue_ahead':'100',
            'tick_size':'.01','min_order_size':'1','min_order_size_unit':'shares',
            **changes}


def book(at,bids=None,asks=None,**changes):
    return {'market_id':'m','token_id':'y','venue':'polymarket','received_ms':at,
            'available_ms':at+1,'exchange_ms':at-1,'valid':True,
            'bids':bids if bids is not None else [['.49','100']],
            'asks':asks if asks is not None else [['.51','100']],
            'tick_size':'.01','min_order_size':'1','min_order_size_unit':'shares',**changes}


def books():
    return [book(0),book(2000),book(3000),book(4000),book(6000),book(8000)]


def trade(identity,at,size,price='.49',side='SELL',**changes):
    return {'id':identity,'market_id':'m','token_id':'y','venue':'polymarket',
            'price':price,'size':size,'quantity':size,'aggressor_side':side,
            'side_raw':side,'side_semantics_verified':True,'exchange_ms':at,
            'received_ms':at+1,'available_ms':at+2,'valid':True,
            'source_sha256':'a'*64,**changes}


def filled(result):
    return sum((D(str(x['quantity'])) for x in result['fills']),D(0))


def replay(trades,selected_books=None,**kwargs):
    return sim().replay_order(order(),books() if selected_books is None else selected_books,trades,**kwargs)


def test_no_trades_means_no_fill_despite_quote_touch():
    result=replay([],selected_books=[book(0),book(2000,asks=[['.49','100']]),book(3000)])
    assert filled(result)==0 and result['actual_fills']==0


def test_cancellation_of_anonymous_displayed_queue_never_creates_fill():
    result=replay([],selected_books=[book(0),book(2000,bids=[['.49','1']]),book(3000,bids=[])])
    assert filled(result)==0


def test_cancellation_does_not_move_us_ahead_in_default_queue():
    selected=[book(0),book(2000,bids=[['.49','1']]),book(3000,bids=[['.49','1']])]
    result=replay([trade('s1',2500,'20')],selected_books=selected)
    assert filled(result)==0


def test_verified_sell_volume_first_consumes_displayed_queue():
    result=replay([trade('s1',2500,'60'),trade('s2',3500,'45')])
    assert filled(result)==5
    assert D(str(result['remaining_quantity']))==5
    assert result['actual_fills']==0


def test_trade_volume_cannot_fill_more_than_order_remainder():
    result=replay([trade('s1',2500,'1000'),trade('s2',3500,'1000')])
    assert filled(result)==10 and D(str(result['remaining_quantity']))==0


def test_buy_aggressor_does_not_fill_our_resting_buy():
    result=replay([trade('b1',2500,'1000',side='BUY')])
    assert filled(result)==0


def test_trade_above_our_bid_cannot_fill_our_bid():
    result=replay([trade('s1',2500,'1000',price='.50')])
    assert filled(result)==0


def test_raw_side_without_verified_aggressor_is_excluded_by_default():
    result=replay([trade('s1',2500,'1000',side_semantics_verified=False)])
    assert filled(result)==0


def test_other_token_print_cannot_be_reused_as_our_token_fill():
    result=replay([trade('s1',2500,'1000',token_id='n')])
    assert filled(result)==0


def test_identical_trade_repeat_does_not_consume_queue_twice():
    print1=trade('same',2500,'60')
    result=replay([print1,deepcopy(print1)])
    assert filled(result)==0


def test_conflicting_trade_identity_never_produces_a_confirmed_fill():
    try:
        result=replay([trade('same',2500,'60'),trade('same',2500,'1000')])
    except ValueError:
        return
    assert filled(result)==0


def test_preplacement_trade_delivered_late_cannot_fill_new_quote():
    result=replay([trade('old',1000,'1000',received_ms=2501,available_ms=2502)])
    assert filled(result)==0


def test_trade_after_effective_cancel_cannot_fill_canceled_order():
    result=replay([trade('late',11000,'1000')])
    assert filled(result)==0


def test_fill_cancel_exact_tie_is_not_optimistically_resolved():
    result=replay([trade('tie',10000,'1000',received_ms=9999,available_ms=10000)])
    assert filled(result)==0


def test_stale_book_before_trade_invalidates_conditional_queue():
    result=replay([trade('s1',8000,'1000')],selected_books=[book(0)])
    assert filled(result)==0


def test_invalid_snapshot_prevents_older_snapshot_rescue():
    result=replay([trade('s1',2500,'1000')],selected_books=[book(0),book(2000,valid=False)])
    assert filled(result)==0


def test_zero_ahead_is_separate_optimistic_scenario():
    tape=[trade('s1',2500,'5')]
    conservative=replay(tape,queue_mode='displayed_ahead')
    optimistic=replay(tape,queue_mode='zero_ahead')
    assert filled(conservative)==0 and filled(optimistic)==5
    assert optimistic['actual_fills']==0


@pytest.mark.parametrize('value',['-1','NaN','Infinity'])
def test_invalid_order_quantity_fails_closed(value):
    with pytest.raises((ValueError,ArithmeticError)):
        sim().replay_order(order(quantity=value),books(),[trade('s1',2500,'1000')])


def test_trade_before_placement_at_same_receipt_time_is_not_reordered():
    result=replay([trade('tie',1500,'1000',received_ms=1499,available_ms=1500)])
    assert filled(result)==0


def test_future_exchange_timestamp_cannot_supply_fill_volume():
    result=replay([trade('future',5000,'1000',received_ms=2501,available_ms=2502)])
    assert filled(result)==0


@pytest.mark.parametrize('size',['-1','NaN','Infinity'])
def test_invalid_trade_size_fails_closed(size):
    try:
        result=replay([trade('bad',2500,size)])
    except (ValueError,ArithmeticError):
        return
    assert filled(result)==0


def test_print_without_size_never_invents_a_full_quote_fill():
    print1=trade('nosize',2500,'1000');print1.pop('size');print1.pop('quantity')
    try:
        result=replay([print1])
    except (ValueError,ArithmeticError,KeyError):
        return
    assert filled(result)==0


def test_same_token_in_another_condition_does_not_fill_our_market():
    result=replay([trade('wrong-market',2500,'1000',market_id='elsewhere')])
    assert filled(result)==0


def test_recent_reconstruction_grid_time_does_not_refresh_old_depth():
    selected=[book(0),book(6000,quote_received_ms=0,depth_received_ms=0,sampled_at_ms=6000)]
    result=replay([trade('s1',6500,'1000')],selected_books=selected)
    assert filled(result)==0


def test_recent_best_bid_ask_does_not_refresh_old_full_depth():
    selected=[book(0),book(6000,quote_received_ms=6000,depth_received_ms=0,sampled_at_ms=6000)]
    result=replay([trade('s1',6500,'1000')],selected_books=selected)
    assert filled(result)==0


def test_explicit_feed_gap_invalidates_prior_queue_continuity():
    result=replay([trade('s1',3500,'1000')],gaps=[{
        'start_ms':2000,'end_ms':3000,'scope':'websocket','reason':'disconnect'}])
    assert filled(result)==0


def ws_selection():
    return {'tokens':{'y':{'market_id':'m','condition_id':'c'}}}


def normalize_ws(row):
    return sources().normalize_ws_frame(row,selection=ws_selection(),frame_id='frame',
        received={'wall_ns':2501_000_000,'monotonic_ns':2501_000_000},source_sha256='a'*64)


def test_absolute_depth_update_is_never_a_trade_print():
    events,trades=normalize_ws({'event_type':'price_change','market':'c','timestamp':'2500',
        'price_changes':[{'asset_id':'y','side':'SELL','price':'.49','size':'1000'}]})
    assert events and trades==[]


def test_public_ws_side_stays_unverified_without_settlement_join():
    events,trades=normalize_ws({'event_type':'last_trade_price','market':'c','asset_id':'y',
        'timestamp':'2500','price':'.49','size':'1000','side':'SELL'})
    assert events==[] and len(trades)==1
    assert trades[0]['aggressor_side']=='UNKNOWN'
    assert trades[0]['side_raw']=='SELL' and not trades[0]['side_semantics_verified']


def test_missing_ws_trade_size_is_retained_invalid():
    _,trades=normalize_ws({'event_type':'last_trade_price','market':'c','asset_id':'y',
        'timestamp':'2500','price':'.49','side':'SELL'})
    assert len(trades)==1 and not trades[0]['valid']


def test_derived_complement_print_is_not_extra_volume():
    result=sources().trade_observation({'market_id':'m','token_id':'n','price':'.51','size':'1000',
        'side':'BUY','timestamp':2500,'derived_mirror':True},event_id='mirror',received_ms=2501,
        available_ms=2502,source_sha256='a'*64,clock_mode='synthetic_fixture')
    assert not result['valid']


def test_transaction_hash_alone_does_not_collapse_distinct_feed_events():
    a=trade('event1',2500,'5',transaction_hash='tx')
    b=trade('event2',3500,'7',transaction_hash='tx')
    unique,duplicates=sources().deduplicate_trades([a,b])
    assert len(unique)==2 and duplicates==0


def test_repackaged_ws_print_is_one_ambiguous_economic_print():
    raw={'event_type':'last_trade_price','market':'c','asset_id':'y',
         'timestamp':'2500','price':'.49','size':'10','side':'SELL','transaction_hash':'tx'}
    _,a=normalize_ws(raw)
    _,b=normalize_ws([raw])
    assert a[0]['id']==b[0]['id']
    selected,suppressed=sources().novel_prints(a+b,set())
    assert len(selected)==1 and suppressed==1
    assert 'collide' in selected[0]['identity_status']


def test_same_transaction_different_print_sizes_survive_fingerprint():
    raw={'event_type':'last_trade_price','market':'c','asset_id':'y',
         'timestamp':'2500','price':'.49','size':'10','side':'SELL','transaction_hash':'tx'}
    _,prints=normalize_ws([raw,{**raw,'size':'11'}])
    selected,suppressed=sources().novel_prints(prints,set())
    assert len(selected)==2 and suppressed==0


def test_economic_print_identity_ignores_decimal_formatting():
    raw={'event_type':'last_trade_price','market':'c','asset_id':'y',
         'timestamp':'2500','price':'0.50','size':'10.0','side':'SELL','transaction_hash':'tx'}
    _,a=normalize_ws(raw)
    _,b=normalize_ws({**raw,'price':'0.5','size':'10'})
    assert a[0]['id']==b[0]['id']


def test_late_pre_cancel_print_keeps_cancellation_risk_unresolved():
    late=trade('late',9999,'1000',received_ms=10010,available_ms=10011)
    result=replay([late])
    assert filled(result)==0
    assert result['late_received_pre_cancel_prints']==1
    assert result['cancel_fill_status']=='unresolved_late_pre_cancel_prints'
    assert not result['conditional_comparison_eligible']


@pytest.mark.parametrize('exchange',[10000,10001])
def test_post_cancel_exchange_print_not_mislabelled_pre_cancel_risk(exchange):
    late=trade('late',exchange,'1000',received_ms=10010,available_ms=10011)
    result=replay([late])
    assert filled(result)==0 and result['late_received_pre_cancel_prints']==0


def test_source_trade_identity_collision_is_not_silently_dropped():
    a=trade('same',2500,'5');b=trade('same',2500,'7')
    with pytest.raises(ValueError):
        sources().deduplicate_trades([a,b])


def test_marketable_state_then_reversal_does_not_resurrect_our_order():
    selected=[book(0),book(2000,bids=[['.48','100']],asks=[['.49','100']]),book(3000)]
    result=replay([trade('s1',3500,'1000')],selected_books=selected)
    assert filled(result)==0


def test_missing_trade_market_identity_is_not_a_wildcard():
    print1=trade('no-identity',2500,'1000');print1.pop('market_id');print1.pop('token_id')
    result=replay([print1])
    assert filled(result)==0


def test_conflicting_verification_flag_is_an_identity_conflict():
    a=trade('same',2500,'1000');b={**a,'side_semantics_verified':False}
    try:
        result=replay([a,b])
    except ValueError:
        return
    assert filled(result)==0


def fixed_spec():
    return {'capital_per_market':'1000','quote_size':'10','entry_offset_ms':-60000,
        'hold_end_offset_ms':60000,'cancel_send_offset_ms':-5000,'placement_latency_ms':1000,
        'cancel_latency_ms':1000,'policies':['hold','cancel_before'],
        'queue_modes':['displayed_ahead','zero_ahead'],
        'trade_side_modes':['verified_only','assume_raw_side_is_aggressor','assume_raw_side_is_maker'],
        'hedge_latencies_seconds':[0,1,5,10],'markout_horizons_seconds':[5,10,30,60],
        'max_book_age_ms':5000,'max_book_skew_ms':2000,
        'quote_metadata_policy':'conditional_when_unverified',
        'fee_rates':['0','0.01','0.05','0.07'],'extra_cost_per_share':['0','0.005']}


def test_markout_uses_last_book_before_exact_cutoff_and_labels_unpriced_quantity():
    fill={'available_ms':2002,'quantity':'10','price':'.49'}
    selected=[book(5000,bids=[['.40','3']],asks=[['.42','100']]),
              book(7003,bids=[['.80','100']],asks=[['.82','100']])]
    marks=sim()._markouts(fill,selected,fixed_spec())
    five=next(m for m in marks if m['horizon_seconds']==5)
    assert five['target_ms']==7002 and five['book_available_ms']==5001
    assert D(five['midpoint_markout'])==D('-.8')
    assert D(five['bid_markout_before_exit_fees'])==D('-.27')
    assert D(five['unpriced_quantity'])==7 and five['midpoint_is_not_executable']


def test_future_snapshot_cannot_rescue_missing_fixed_horizon_mark():
    fill={'available_ms':2002,'quantity':'10','price':'.49'}
    selected=[book(0),book(7003)]
    five=next(m for m in sim()._markouts(fill,selected,fixed_spec()) if m['horizon_seconds']==5)
    assert five['status']=='unavailable'


def test_invalid_archive_state_blocks_exact_sampled_mark_cutoff():
    fill={'available_ms':2002,'quantity':'10','price':'.49'}
    selected=[book(6000),book(6500,valid=False,available_ms=7003,
        sampled_at_ms=7002,clock_mode='archive_receipt_derived',
        quote_received_ms=6500,depth_received_ms=6500,
        invalidity_available_ms=7002,source_sha256='a'*64)]
    mark=next(m for m in sim()._markouts(fill,selected,fixed_spec()) if m['horizon_seconds']==5)
    assert mark['status']=='unavailable'


def test_invalid_archive_state_blocks_fill_at_exact_sampled_cutoff():
    selected=[book(0),book(2000),book(2200,valid=False,available_ms=2503,
        sampled_at_ms=2502,clock_mode='archive_receipt_derived',
        quote_received_ms=2200,depth_received_ms=2200,
        invalidity_available_ms=2502,source_sha256='a'*64)]
    result=replay([trade('s1',2500,'1000')],selected_books=selected)
    assert filled(result)==0


def test_old_invalid_archive_row_without_explicit_clock_is_rejected():
    selected=[book(0),book(2000),book(2200,valid=False,available_ms=2503,
        sampled_at_ms=2502,clock_mode='archive_receipt_derived',
        quote_received_ms=2200,depth_received_ms=2200,source_sha256='a'*64)]
    with pytest.raises(sim().RewardError):
        replay([trade('s1',2500,'1000')],selected_books=selected)


@pytest.mark.parametrize('change',[{'invalidity_available_ms':2499},{'sampled_at_ms':2499},
    {'source_sha256':'bad'},{'quote_received_ms':2600},{'clock_mode':'live_receipt'}])
def test_archive_invalidity_clock_cannot_be_forged_or_backdated(change):
    bad=book(2200,valid=False,available_ms=2503,sampled_at_ms=2502,
        invalidity_available_ms=2502,clock_mode='archive_receipt_derived',
        quote_received_ms=2200,depth_received_ms=2200,source_sha256='a'*64)
    bad.update(change)
    with pytest.raises(sim().RewardError):
        replay([trade('s1',2500,'1000')],selected_books=[book(0),book(2000),bad])


def test_sequential_partial_fills_cannot_reuse_same_hedge_depth():
    fills=[{'available_ms':2002,'quantity':'5','price':'.49'},
           {'available_ms':3002,'quantity':'5','price':'.49'}]
    hedge=[book(1000,asks=[['.51','5']],token_id='n'),book(2500,asks=[['.51','5']],token_id='n')]
    result=sim()._hedge_path(order(),fills,hedge,fixed_spec(),0,'0','0',primary_rows=books())
    assert D(result['conditional_maker_shares'])==10
    assert D(result['conditional_hedged_shares'])==5
    assert D(result['unhedged_shares'])==5
    assert D(result['maker_cost'])==D('4.9') and D(result['hedge_cost'])==D('2.55')
    assert D(result['remaining_cash'])==D('992.55')
    assert list(map(D,result['terminal_pnl_bounds_before_rewards']))==[D('-2.45'),D('2.55')]
    assert result['actual_fills']==0 and result['net_profit'] is None


def test_hedge_fee_and_extra_charges_are_paid_before_payoff():
    fills=[{'available_ms':2002,'quantity':'10','price':'.49'}]
    result=sim()._hedge_path(order(),fills,[book(1000,token_id='n')],fixed_spec(),0,'0.07','0.005',primary_rows=books())
    assert D(result['maker_cost'])==D('4.9')
    assert D(result['hedge_cost'])==D('5.1')
    assert D(result['hedge_fees'])==D('.17493')
    assert D(result['extra_execution_cost'])==D('.05')
    assert D(result['remaining_cash'])==D('989.77507')
    assert list(map(D,result['terminal_pnl_bounds_before_rewards']))==[D('-.22493'),D('-.22493')]


def test_funding_limited_hedge_retains_inventory_and_never_borrows():
    fills=[{'available_ms':2002,'quantity':'1000','price':'.99'}]
    result=sim()._hedge_path(order(price='.99',quantity='1000'),fills,
        [book(1000,token_id='n',bids=[['.98','1000']],asks=[['.99','1000']])],
        fixed_spec(),0,'0.07','0.005',primary_rows=books())
    expected=(D('10')/D('.995693')).quantize(D('.00000001'),rounding=ROUND_FLOOR)
    assert D(result['conditional_hedged_shares'])==expected
    assert D(result['unhedged_shares'])==1000-expected
    assert D(result['remaining_cash'])>=0
    assert D(result['remaining_cash'])<D('.00000001')
    assert D(result['unfilled_order_cash_reserved'])==0


def test_hedge_rejects_receipt_skew_even_when_both_books_are_under_five_seconds():
    fills=[{'available_ms':7002,'quantity':'10','price':'.49'}]
    result=sim()._hedge_path(order(),fills,[book(6000,token_id='n')],fixed_spec(),0,'0','0',
                             primary_rows=[book(3000)])
    assert D(result['conditional_hedged_shares'])==0
    assert D(result['unhedged_shares'])==10


def test_known_minimum_notional_is_not_mistaken_for_minimum_shares():
    metadata=sim()._quote_metadata(book(0,min_order_size='5',min_order_size_unit='USDC'),
                                    {},D('.49'),D('10'),1000)
    assert metadata['status']=='below_known_minimum'
