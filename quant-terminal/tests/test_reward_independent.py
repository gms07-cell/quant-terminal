"""Independent reward and hedge acceptance cases; authored before implementation.

These are software fixtures, never observed orders or earned rewards.
"""
from decimal import Decimal
from itertools import product
import importlib
from copy import deepcopy

import pytest


def simulator():
    return importlib.import_module('terminal.prediction_lab.reward_simulator')


def decimal(value):
    return Decimal(str(value))


@pytest.mark.parametrize('distance,expected', [('0','100'),('1','44.44444444444444444444444444'),('2','11.11111111111111111111111111'),('3','0'),('4','0')])
def test_quadratic_score_and_spread_exclusion(distance, expected):
    result=simulator().order_score(distance,'3','100','100')
    assert abs(decimal(result)-decimal(expected))<Decimal('1e-24')


def test_under_minimum_quantity_cannot_collect_reward():
    assert simulator().order_score('0','3','99.999','100')==0


@pytest.mark.parametrize('a,b,midpoint,expected',[
    ('100','100','.5','100'),('300','0','.5','100'),('300','100','.5','100'),
    ('300','0','.1','100'),('300','0','.9','100'),
    ('300','0','.099','0'),('300','0','.901','0'),('90','100','.099','90')])
def test_per_maker_minimum_score_boundaries(a,b,midpoint,expected):
    assert decimal(simulator().maker_score(a,b,midpoint))==decimal(expected)


@pytest.mark.parametrize('a,b,midpoint',[('100','100','.5'),('300','100','.5'),('100','300','.5'),('0','100','.5'),('100','100','.05')])
def test_grouping_bounds_enclose_all_integer_owner_assignments(a,b,midpoint):
    # These independent algebraic bounds are computed directly here rather than
    # borrowing the implementation's intermediate values.
    a,b,p=decimal(a),decimal(b),decimal(midpoint)
    lo=max(a/3,b/3,(a+b)/4) if Decimal('.1')<=p<=Decimal('.9') else Decimal(0)
    hi=(a+b+min(a,b))/3 if Decimal('.1')<=p<=Decimal('.9') else min(a,b)
    for af,bf in product(range(11),repeat=2):
        a1=a*af/10;b1=b*bf/10
        actual=sum(decimal(simulator().maker_score(x,y,p)) for x,y in [(a1,b1),(a-a1,b-b1)])
        assert lo-Decimal('1e-24')<=actual<=hi+Decimal('1e-24')


@pytest.mark.parametrize('args',[
    ('-1','3','100','100'),('0','0','100','100'),('0','3','-1','100'),
    ('NaN','3','100','100'),('0','3','Infinity','100'),('0','3','100','-1')])
def test_invalid_order_score_inputs_fail_closed(args):
    with pytest.raises((ValueError,ArithmeticError)):
        simulator().order_score(*args)


@pytest.mark.parametrize('a,b,midpoint',[('-1','1','.5'),('1','1','1.1'),('1','1','NaN')])
def test_invalid_maker_score_inputs_fail_closed(a,b,midpoint):
    with pytest.raises((ValueError,ArithmeticError)):
        simulator().maker_score(a,b,midpoint)


def test_grouping_has_distinct_scores_with_identical_aggregate_depth():
    # Same A=B=100, three possible owner groupings: 100, 2*100/3, 50.
    calc=simulator().maker_score
    together=decimal(calc('100','100','.5'))
    separate=decimal(calc('100','0','.5'))+decimal(calc('0','100','.5'))
    complementary=decimal(calc('75','25','.5'))+decimal(calc('25','75','.5'))
    assert together>separate>complementary
    assert together==100 and complementary==50


@pytest.mark.parametrize('a,b,midpoint,lo,hi',[
    ('100','100','.5','50','100'),('300','100','.5','100','166.6666666666666666666666667'),
    ('100','300','.5','100','166.6666666666666666666666667'),
    ('0','90','.5','30','30'),('100','100','.05','0','100')])
def test_public_competitor_bounds_keep_unknown_individual_eligibility(a,b,midpoint,lo,hi):
    unknown=simulator().competitor_score_bounds(a,b,midpoint)
    known=simulator().competitor_score_bounds(a,b,midpoint,eligible_sizes_verified=True)
    assert decimal(unknown['lower'])==0
    assert abs(decimal(known['lower'])-decimal(lo))<Decimal('1e-24')
    assert abs(decimal(known['upper'])-decimal(hi))<Decimal('1e-24')
    assert unknown['classification']=='conditional_account_grouping_bounds_not_payout_bounds'


def hedge_book(asks, **extra):
    return {'outcome':'NO','bids':[], 'asks':asks, 'valid':True,
            'received_ms':1000, 'match_status':'exact', **extra}


def test_full_depth_hedge_cash_and_settlement_conservation():
    result=simulator().hedge_fill(
        {'price':'.4','outcome':'YES'},
        hedge_book([['.63','6'],['.64','5']]),'10',capital='100')
    assert decimal(result['filled_shares'])==10
    assert decimal(result['hedged_shares'])==10
    assert decimal(result['unhedged_shares'])==0
    assert decimal(result['maker_cost'])==4
    assert decimal(result['hedge_cost'])==Decimal('6.34')
    assert decimal(result['locked_payoff'])==10
    assert decimal(result['conditional_locked_margin'])==Decimal('-.34')
    assert decimal(result['remaining_cash'])==Decimal('89.66')
    assert result['actual_fills']==0 and result['net_profit'] is None


def test_partial_hedge_preserves_unpaired_inventory_loss():
    result=simulator().hedge_fill(
        {'price':'.4','outcome':'YES'},
        hedge_book([['.63','6']]),'10',capital='100')
    assert decimal(result['hedged_shares'])==6
    assert decimal(result['unhedged_shares'])==4
    assert decimal(result['locked_payoff'])==6
    assert decimal(result['unhedged_inventory_cost'])==Decimal('1.6')
    assert list(map(decimal,result['unhedged_payoff_bounds']))==[0,4]
    assert decimal(result['conditional_locked_margin'])==Decimal('-.18')
    assert decimal(result['remaining_cash'])==Decimal('92.22')
    # Total final wealth spans 98.22..102.22, not a guaranteed gain of
    # paired-only margin plus a fictitious $4 recovery of remaining shares.
    assert decimal(result['remaining_cash'])+decimal(result['locked_payoff'])==Decimal('98.22')
    assert result['net_profit'] is None


def test_hedge_cannot_spend_unfunded_cash():
    result=simulator().hedge_fill(
        {'price':'.4','outcome':'YES'},
        hedge_book([['.6','100']]),'10',capital='7')
    assert decimal(result['hedged_shares'])<=5
    assert decimal(result['unhedged_shares'])>=5
    assert decimal(result['remaining_cash'])>=0
    spent=sum(decimal(result[k]) for k in ['maker_cost','hedge_cost','hedge_fees'])
    assert spent<=7
    assert abs(spent+decimal(result['remaining_cash'])-7)<Decimal('1e-24')


def test_empty_hedge_book_keeps_all_inventory():
    result=simulator().hedge_fill(
        {'price':'.4','outcome':'YES'},hedge_book([]),'10',capital='100')
    assert decimal(result['hedged_shares'])==0
    assert decimal(result['unhedged_shares'])==10
    assert decimal(result['locked_payoff'])==0
    assert decimal(result['unhedged_inventory_cost'])==4
    assert list(map(decimal,result['unhedged_payoff_bounds']))==[0,10]
    assert decimal(result['remaining_cash'])==96


def test_approximate_match_keeps_both_lose_settlement_state():
    result=simulator().hedge_fill({'price':'.4','outcome':'YES'},
        hedge_book([['.63','10']],match_status='approximate'),'10',capital='100')
    assert result['locked_payoff'] is None
    assert result['conditional_locked_margin'] is None
    assert result['net_profit'] is None
    assert {k:decimal(v) for k,v in result['joint_settlement_pnl'].items()}=={
        'both_lose':Decimal('-10.3'),'maker_wins_only':Decimal('-.3'),
        'hedge_wins_only':Decimal('-.3'),'both_win':Decimal('9.7')}


def test_external_prefunded_balance_caps_principal_and_fees_together():
    quote={'price':'.1','outcome':'YES','maker_venue_cash':'500',
           'hedge_cash_available':'500','other_quote_reserved':'100'}
    result=simulator().hedge_fill(quote,hedge_book([['.5','1000']]),'1000',
                                  capital='1000',fee_rate='.05')
    spent=decimal(result['hedge_cost'])+decimal(result['hedge_fees'])
    assert spent<=500
    assert decimal(result['hedged_shares'])<1000
    assert decimal(result['remaining_cash'])>=400
    assert decimal(result['hedge_cash_remaining'])>=0


def test_pending_opposite_quote_reserve_is_not_spendable_for_hedge():
    result=simulator().hedge_fill(
        {'price':'.4','outcome':'YES','other_quote_reserved':'50'},
        hedge_book([['.6','100']]),'100',capital='100')
    assert decimal(result['hedge_cost'])<=10
    assert decimal(result['remaining_cash'])>=50
    assert decimal(result['unhedged_shares'])>83


def test_same_outcome_cannot_be_claimed_as_complement_hedge():
    try:
        result=simulator().hedge_fill(
            {'price':'.4','outcome':'YES'},
            hedge_book([['.6','10']],outcome='YES'),'10',capital='100')
    except ValueError:
        return
    assert decimal(result.get('locked_payoff',0))==0
    assert result.get('net_profit') is None


@pytest.mark.parametrize('quantity',['-1','NaN','Infinity'])
def test_invalid_hedge_quantity_fails_closed(quantity):
    with pytest.raises((ValueError,ArithmeticError)):
        simulator().hedge_fill({'price':'.4','outcome':'YES'},
                               hedge_book([['.6','100']]),quantity,capital='100')


def fixture_capture(end_ms=62000, min_age_ms=0):
    settings={'rate_per_day':'864','min_size':'100','max_spread_cents':'4',
              'observed_ms':0,'active_from_ms':0,'active_to_ms':1_000_000,
              'min_age_ms':min_age_ms}
    market={'id':'test','condition_id':'test-condition','tokens':{'YES':'y','NO':'n'},
            'reward_settings':settings,'hedge_match':{'status':'unverified'}}
    observations=[]
    for at in range(0,end_ms+1,2000):
        for token in ['y','n']:
            observations.append({'received_ms':at,'market_id':'test','venue':'polymarket',
                'token_id':token,'bids':[['.49','1000']],'asks':[['.51','1000']],
                'tick_size':'.01','valid':True})
    return {'markets':[market],'observations':observations,'start_ms':2000,'end_ms':end_ms}


def fixture_spec():
    return {'quote_fractions':['0.25','0.50','0.75'],'hedge_latencies_seconds':[0,1,5,10],
            'decision_interval_ms':30000,'quote_lifetime_ms':30000,
            'placement_latency_ms':1000,'fill_after_rest_ms':10000,
            'max_book_age_ms':5000,'max_settings_age_ms':60000,'max_book_skew_ms':2000,
            'capital_per_market':'1000','hedge_fee_rate_scenarios':['0'],
            'extra_cost_per_share_scenarios':['0']}


def test_mirrored_opposite_book_never_doubles_competitor_score():
    capture=fixture_capture();settings=capture['markets'][0]['reward_settings']
    book=capture['observations'][0];opposite=deepcopy(capture['observations'][1])
    baseline=simulator().score_quote(settings,book,'0.25',opposite_book=opposite)
    opposite['bids'][0][1]='1000000';opposite['asks'][0][1]='1000000'
    changed=simulator().score_quote(settings,book,'0.25',opposite_book=opposite)
    assert baseline['status']==changed['status']=='eligible'
    assert baseline['competitor_scores']==changed['competitor_scores']
    assert baseline['own_score']==changed['own_score']


def test_asymmetric_cutoff_midpoint_cannot_hide_better_competing_quotes():
    settings={'rate_per_day':'100','min_size':'100','max_spread_cents':'10'}
    yes={'bids':[['.49','99'],['.40','1']],'asks':[['.51','100']],
         'tick_size':'.01','valid':True}
    no={'bids':[['.49','100']],'asks':[['.51','99'],['.60','1']],
        'tick_size':'.01','valid':True}
    result=simulator().score_quote(settings,yes,'0.75',opposite_book=no)
    if result['status']=='unavailable':
        return  # Rejecting an unidentifiable midpoint/scoring state is sound.
    # Mid=.455; the .49 bid is above adjusted midpoint but below best ask.
    # Dropping its99 shares produces a false upper competition bound.
    a=Decimal('99')*(Decimal('6.5')/10)**2+(Decimal('4.5')/10)**2
    b=Decimal('100')*(Decimal('4.5')/10)**2
    expected_upper=(a+b+min(a,b))/3
    assert decimal(result['competitor_scores']['upper'])>=expected_upper


def test_future_improved_book_is_not_used_for_earlier_hedge():
    capture=fixture_capture()
    for row in capture['observations']:
        if row['token_id']=='n' and row['received_ms']>=14000:
            row['bids']=[['.29','1000']];row['asks']=[['.30','1000']]
    result=simulator().simulate_capture(capture,fixture_spec())
    cases=[r for r in result['scenarios'] if r['decision_ms']==2000 and
           r['outcome']=='YES' and r['hedge_latency_seconds'] in (0,1)]
    assert cases
    for case in cases:
        assert case['status']=='evaluated'
        assert case['hedge_book_received_ms']<=case['hedge_arrival_ms']
        assert case['hedge_book_received_ms']==12000
        assert decimal(case['cost_scenarios'][0]['hedge_cost'])==51


def test_invalid_newer_book_blocks_reuse_of_older_valid_depth():
    capture=fixture_capture()
    capture['observations'].append({'received_ms':12500,'market_id':'test','venue':'polymarket',
        'token_id':'n','valid':False,'bids':[],'asks':[]})
    result=simulator().simulate_capture(capture,fixture_spec())
    cases=[r for r in result['scenarios'] if r['decision_ms']==2000 and
           r['outcome']=='YES' and r['hedge_latency_seconds']==0]
    assert cases and all(r['status']=='unavailable' for r in cases)


def test_partial_final_quote_horizon_is_excluded():
    result=simulator().simulate_capture(fixture_capture(end_ms=50000),fixture_spec())
    assert result['no_fill_windows']
    assert all(r['decision_ms']+30000<=50000 for r in result['no_fill_windows'])
    assert all(r['decision_ms']+30000<=50000 for r in result['scenarios'])


def test_quote_that_crosses_during_placement_is_never_resting():
    capture=fixture_capture()
    capture['observations'].append({'received_ms':2999,'market_id':'test','venue':'polymarket',
        'token_id':'n','valid':True,'bids':[['.40','1000']],'asks':[['.41','1000']],
        'tick_size':'.01'})
    result=simulator().simulate_capture(capture,fixture_spec())
    assert not [r for r in result['scenarios'] if r['decision_ms']==2000]
    assert not [r for r in result['no_fill_windows'] if r['decision_ms']==2000]


def test_reward_age_and_fill_stop_time_are_not_combined_with_nofill():
    result=simulator().simulate_capture(fixture_capture(min_age_ms=10000),fixture_spec())
    nofill=[r for r in result['no_fill_windows'] if r['decision_ms']==2000]
    filled=[r for r in result['scenarios'] if r['decision_ms']==2000]
    assert nofill and filled
    assert all(r['reward']['eligible_ms']==19000 for r in nofill)
    assert all(r['reward_before_fill']['eligible_ms']==0 for r in filled)
    assert all(decimal(r['reward_before_fill']['conditional_reward_upper'])==0 for r in filled)
    assert result['actual_rewards'] is None and result['actual_fills']==0


def test_active_reward_end_caps_pool_allocation_before_quote_expiry():
    capture=fixture_capture()
    capture['markets'][0]['reward_settings']['active_to_ms']=10000
    result=simulator().simulate_capture(capture,fixture_spec())
    windows=[r for r in result['no_fill_windows'] if r['decision_ms']==2000]
    assert windows
    for window in windows:
        assert window['reward']['eligible_ms']==7000
        assert decimal(window['reward']['conditional_reward_upper'])==Decimal('.07')


def test_conflicting_same_timestamp_reward_activation_fails_closed():
    capture=fixture_capture()
    changed=deepcopy(capture['markets'][0]['reward_settings'])
    changed['active_to_ms']=5000
    capture['settings_history']=[{'market_id':'test','reward_settings':changed}]
    with pytest.raises(ValueError):
        simulator().simulate_capture(capture,fixture_spec())


def test_fee_metadata_is_used_only_after_its_receipt():
    capture=fixture_capture()
    capture['markets'][0]['fee_model']={'known':True,'rate':'.05','exponent':1,
        'source_sha256':'a'*64,'observed_ms':20000,'taker_only':True}
    result=simulator().simulate_capture(capture,fixture_spec())
    earlier=[r for r in result['scenarios'] if r['hedge_arrival_ms']<20001]
    later=[r for r in result['scenarios'] if r['hedge_arrival_ms']>=20001]
    assert earlier and later
    assert all(c['fee_evidence']['kind']!='observed_fee_metadata'
               for r in earlier for c in r['cost_scenarios'])
    assert all(any(c['fee_evidence']['kind']=='observed_fee_metadata'
                   for c in r['cost_scenarios']) for r in later)


def test_closed_market_cannot_quote_despite_still_active_reward_allocation():
    capture=fixture_capture()
    capture['markets'][0]['reward_settings'].update(valid=False,accepting_orders=False,active=True)
    result=simulator().simulate_capture(capture,fixture_spec())
    assert not result['no_fill_windows'] and not result['scenarios']


def test_closed_market_stops_accrual_after_observed_status_change():
    capture=fixture_capture()
    closed={**deepcopy(capture['markets'][0]['reward_settings']),
            'observed_ms':10000,'valid':False,'accepting_orders':False,'active':True}
    capture['settings_history']=[{'market_id':'test','reward_settings':closed}]
    result=simulator().simulate_capture(capture,fixture_spec())
    windows=[r for r in result['no_fill_windows'] if r['decision_ms']==2000]
    assert windows
    assert all(r['reward']['eligible_ms']<=7001 for r in windows)


def test_approximate_route_cannot_be_reported_as_reward_covered_hedge():
    capture=fixture_capture()
    capture['markets'][0]['hedge_match']={'status':'approximate','kind':'external_approximate_diagnostic',
        'venue':'kalshi','market_id':'k','tokens':{'YES':'ky','NO':'kn'}}
    external=[]
    for row in capture['observations']:
        external.append({**deepcopy(row),'venue':'kalshi','market_id':'k',
                         'token_id':'ky' if row['token_id']=='y' else 'kn'})
    capture['observations']+=external
    result=simulator().simulate_capture(capture,fixture_spec())
    diagnostics=[r for r in result['scenarios'] if r['contract_match_status']=='approximate']
    assert diagnostics
    for case in diagnostics:
        for cost in case['cost_scenarios']:
            assert cost['locked_payoff'] is None and cost['net_profit'] is None
            assert cost['rewards_cover_this_fill_loss']=='not_comparable_contract_mismatch'
            assert decimal(cost['joint_settlement_pnl']['both_lose'])<0


def test_external_hedge_cycle_skew_over_fixed_limit_is_unavailable():
    capture=fixture_capture()
    capture['markets'][0]['hedge_match']={'status':'approximate','kind':'external_approximate_diagnostic',
        'venue':'kalshi','market_id':'k','tokens':{'YES':'ky','NO':'kn'}}
    external=[]
    for row in capture['observations']:
        external.append({**deepcopy(row),'venue':'kalshi','market_id':'k',
            'token_id':'ky' if row['token_id']=='y' else 'kn','cross_venue_skew_ms':2001})
    capture['observations']+=external
    result=simulator().simulate_capture(capture,fixture_spec())
    diagnostics=[r for r in result['scenarios'] if r['contract_match_status']=='approximate']
    assert diagnostics and all(r['status']=='unavailable' for r in diagnostics)


def test_external_exact_label_and_hash_alone_cannot_create_guaranteed_payoff():
    capture=fixture_capture()
    capture['markets'][0]['hedge_match']={'status':'exact','kind':'external_exact',
        'venue':'kalshi','market_id':'k','tokens':{'YES':'ky','NO':'kn'},
        'rule_proof_sha256':'a'*64}
    result=simulator().simulate_capture(capture,fixture_spec())
    assert not [r for r in result['scenarios'] if r['route']=='external_exact']
    assert any(r.get('reason')=='exact_route_lacks_independently_reviewed_payoff_proof'
               for r in result['unavailable'])


def test_stale_fee_metadata_never_looks_current():
    capture=fixture_capture()
    capture['markets'][0]['fee_model']={'known':True,'rate':'.05','exponent':1,
        'source_sha256':'a'*64,'observed_ms':-60000,'taker_only':True}
    result=simulator().simulate_capture(capture,fixture_spec())
    assert result['scenarios']
    assert all(c['fee_evidence']['kind']!='observed_fee_metadata'
               for r in result['scenarios'] if r['status']=='evaluated'
               for c in r['cost_scenarios'])


def test_zero_hedge_loss_is_not_classified_as_reward_coverage():
    result=simulator().simulate_capture(fixture_capture(),fixture_spec())
    cases=[c for r in result['scenarios'] if r['status']=='evaluated'
           for c in r['cost_scenarios'] if decimal(c['conditional_locked_margin'])>=0]
    assert cases
    assert all(c['rewards_cover_this_fill_loss']=='no_hedge_loss_in_imposed_fill_scenario'
               for c in cases)


def test_reward_alone_minus_hedge_fees_excludes_hypothetical_spread_gain():
    spec=fixture_spec();spec['hedge_fee_rate_scenarios']=['.05'];spec['extra_cost_per_share_scenarios']=['.005']
    result=simulator().simulate_capture(fixture_capture(),spec)
    case=next(r for r in result['scenarios'] if r['decision_ms']==2000 and
              r['fraction']=='0.25' and r['outcome']=='YES' and r['hedge_latency_seconds']==0)
    cost=case['cost_scenarios'][0]
    expected_charge=Decimal('1.7495')  #100*.05*.51*.49 +100*.005
    assert decimal(cost['hedge_charges_before_rewards'])==expected_charge
    expected=[Decimal('.1')/11-expected_charge,Decimal('.1')-expected_charge]
    assert all(abs(decimal(got)-want)<Decimal('1e-24') for got,want in
               zip(cost['conditional_reward_minus_charges_range'],expected))
    assert cost['net_profit'] is None


def sources():
    return importlib.import_module('terminal.prediction_lab.reward_sources')


def exact_terms():
    return {'underlying':'target rate upper bound','predicate':'increase exactly25bps',
        'measurement_source':'FOMC statement','location':'US','observation_window':'2026-12-09',
        'timezone':'UTC','revision_policy':'first official release','cancellation_policy':'NO',
        'payout_denomination':'USD'}


@pytest.mark.parametrize('field',list(exact_terms()))
def test_rule_mismatch_cannot_be_an_exact_hedge(field):
    a=exact_terms();b={**a,field:'DIFFERENT'}
    result=sources().audit_match(a,b)
    assert result['status']!='exact'


def test_identical_terse_metadata_is_not_a_rulebook_proof():
    result=sources().audit_match(exact_terms(),exact_terms())
    assert result['status']!='exact'


def test_comparator_symbols_are_not_erased_by_hedge_scanner():
    a=exact_terms();b={**a,'predicate':'increase >25bps'}
    assert sources().audit_match(a,b)['status']!='exact'


@pytest.mark.parametrize('method,url,payload',[
    ('POST','https://clob.polymarket.com/order',{}),
    ('DELETE','https://clob.polymarket.com/orders',None),
    ('GET','https://clob.polymarket.com/rewards/user/total',None),
    ('GET','https://evil.example/markets/123',None),
    ('GET','https://clob.polymarket.com@evil.example/fee-rate?token_id=123',None),
    ('GET','https://clob.polymarket.com/fee-rate?token_id=123&api_key=secret',None),
    ('POST','https://clob.polymarket.com/books',[{'token_id':'123','side':'BUY'}]),
    ('POST','https://clob.polymarket.com/books',[{'token_id':'123'},{'token_id':'123'}])])
def test_public_collector_rejects_order_auth_and_unapproved_requests(method,url,payload):
    assert not sources().allowed_request(method,url,payload)
