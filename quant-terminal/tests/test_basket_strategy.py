"""Analytic software tests for read-only baskets, never historical P&L evidence."""
from copy import deepcopy
from decimal import Decimal
import importlib.util
import json
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SPEC = json.loads((ROOT/'research/basket-2026-11-24/v1/spec.json').read_text())
module = importlib.util.spec_from_file_location('basket_candidate_tests', ROOT/'research/basket-2026-11-24/v1/strategy.py')
C = importlib.util.module_from_spec(module)
module.loader.exec_module(C)
BASE = 1795510000


def fixture(audited=False):
    markets = [dict(market_id=f'm{i}',question=f'Outcome {i}',yes_asset_id=f'y{i}',no_asset_id=f'n{i}',
                    version='ctf',rule_sha256=str(i)*64) for i in range(2)]
    group = dict(group_id='g1',event_id='e1',title='Synthetic outcomes',metadata_sha256='a'*64,
                 augmented=False,rules_verified=False,markets=markets,blockers=['unreviewed'])
    if audited:
        group['rules_verified']=True
        group['audit']={
            'complete_registry':True,'states_exhaustive':True,'collateral_verified':True,
            'redemption_verified':True,'no_complement_verified':True,
            'metadata_sha256':'a'*64,'reviewer':'synthetic-analytical-test',
            'source_urls':['https://example.invalid/rules'],'collateral_id':'synthetic-collateral',
            'available_at':BASE-100,'redemption_cost_per_basket':'0',
            'asset_ids':['n0','n1','y0','y1'],
            'rule_hashes':{m['market_id']:m['rule_sha256'] for m in markets},
            'settlement_market_ids':['m0','m1'],
            'settlement_states':[{'name':'first','yes_payouts':['1','0'],'source':'synthetic'},
                                 {'name':'second','yes_payouts':['0','1'],'source':'synthetic'}]}
        for m in markets:
            m['fee_model']={'verified':True,'model':'zero','rate':'0','precision':'0.000001',
                            'rule_sha256':m['rule_sha256'],'reviewer':'synthetic',
                            'source_url':'https://example.invalid/fee','source_sha256':'b'*64,'available_at':BASE-100}
    return {'schema_version':1,'dataset_id':'synthetic','groups':[group]}


def snapshot(at=BASE, sample_id='s0'):
    return {'sample_id':sample_id,'group_id':'g1','requested_at':at-0.2,'received_at':at,
            'metadata_sha256':'a'*64,'metadata_changed':False,'errors':[],
            'books':[{'asset_id':f'{side}{i}','timestamp':at-0.1,'received_at':at-0.05,
                      'bids':[['0.40','30']],'asks':[[('0.45' if side=='y' else '0.52'),'30']],
                      'min_order_size':'1','tick_size':'0.01','hash':f'h-{side}{i}','raw_ref':'synthetic.json'}
                     for i in range(2) for side in ('y','n')]}


def evaluate(universe=None,snapshots=None):
    return C.evaluate(fixture() if universe is None else universe,[snapshot()] if snapshots is None else snapshots,SPEC)


def row(result, side='YES', size='1', stress='0', sample_id='s0'):
    return next(x for x in result['rows'] if x['side']==side and x['size']==size
                and x['adverse_cost_per_share']==stress and x['sample_id']==sample_id)


def test_depth_walk_sorts_both_sides_and_does_not_overfill():
    buy=C.walk_depth([['0.6','2'],['0.4','1']], '2')
    assert buy['notional']=='1.0' and buy['complete'] and buy['filled_quantity']=='2'
    sell=C.walk_depth([['0.4','2'],['0.6','1']], '4','bid')
    assert sell['notional']=='1.4' and sell['filled_quantity']=='3' and sell['unfilled_quantity']=='1'
    assert not sell['complete']


@pytest.mark.parametrize('levels',[[['0.2','-1']],[['-0.1','1']],[['1.1','1']],[['NaN','1']],
                                    [['0.2','Infinity']],[['0.2','0']],[['0.2','1'],['0.20','2']]])
def test_invalid_or_duplicate_levels_fail(levels):
    with pytest.raises(ValueError): C.walk_depth(levels,'1')


@pytest.mark.parametrize('payouts,yes,no',[
    (['1','0','0'],'2','4'),(['0','0','0'],'0','6'),(['1','1','0'],'4','2'),
    (['0.5','0.5','0.5'],'3.0','3.0'),(['0.5','0','0'],'1.0','5.0')])
def test_payoff_state_enumeration_includes_counterexamples(payouts,yes,no):
    assert C.state_payoffs(payouts,'2')=={'YES':yes,'NO':no}
    states=C.enumerate_states(3)
    assert {s['kind'] for s in states['states']}=={'all_no','exactly_one','multiple_yes','uniform_void','mixed_void','mixed_void_with_winner'}
    assert states['unrestricted_terminal_lower_per_share']=={'YES':'0','NO':'0'}


def test_assumed_one_winner_positive_diagnostic_never_implies_audited_arbitrage():
    result=evaluate()
    r=row(result)
    assert r['quote_eligible'] and Decimal(r['diagnostic_edge'])==Decimal('0.10')
    assert r['audited_net_lower_edge'] is None and r['audit_blockers']
    assert not r['audited_candidate'] and not r['executable_arbitrage']
    assert result['coverage']['samples']==1 and result['coverage']['scenario_rows']==18
    assert result['coverage']['executable_arbitrage_claims']==0


def test_fees_are_explicitly_unknown_not_zero_and_stress_on_every_acquired_share():
    r=row(evaluate(),size='10',stress='0.02')
    assert r['fee_coverage']=='unknown_fees_excluded' and r['measured_acquisition_fees'] is None
    assert Decimal(r['adverse_cost'])==Decimal('.40')
    assert Decimal(r['diagnostic_cost'])==Decimal('9.40')
    assert Decimal(r['diagnostic_edge'])==Decimal('.60')


def test_audited_positive_edge_still_does_not_claim_atomic_execution():
    r=row(evaluate(fixture(True)))
    assert r['audited_candidate'] and Decimal(r['audited_net_lower_edge'])==Decimal('.1')
    assert r['audit_blockers']==[] and not r['executable_arbitrage']
    assert r['realized_return'] is None


@pytest.mark.parametrize('field',['complete_registry','states_exhaustive','collateral_verified','redemption_verified','no_complement_verified'])
def test_each_missing_audit_gate_prevents_no_basket_claim(field):
    u=fixture(True)
    u['groups'][0]['audit'][field]=False
    r=row(evaluate(u),side='NO')
    assert r['audited_net_lower_edge'] is None and r['audit_blockers']


@pytest.mark.parametrize('field,value',[('asset_ids',['y0']),('rule_hashes',{}),('settlement_market_ids',['m1','m0']),('metadata_sha256','c'*64),('available_at',BASE+1)])
def test_audits_bind_asset_identity_rules_order_metadata_and_past_availability(field,value):
    u=fixture(True)
    u['groups'][0]['audit'][field]=value
    assert row(evaluate(u))['audited_net_lower_edge'] is None


def test_all_no_in_reviewed_settlement_states_removes_yes_guarantee():
    u=fixture(True)
    u['groups'][0]['audit']['settlement_states'].append({'yes_payouts':['0','0'],'source':'synthetic-cancel-rule'})
    r=row(evaluate(u))
    assert r['audited_lower_payoff']=='0'
    assert Decimal(r['audited_net_lower_edge'])==Decimal('-.90') and not r['audited_candidate']


def test_measured_fee_units_and_conservative_per_level_rounding():
    u=fixture(True)
    for m in u['groups'][0]['markets']:
        m['fee_model'].update(model='notional_bps',rate='20',precision='0.01')
    r=row(evaluate(u))
    assert r['measured_acquisition_fees']=='0.02'
    assert Decimal(r['audited_net_lower_edge'])==Decimal('.08')
    for m in u['groups'][0]['markets']:
        m['fee_model'].update(model='per_share',rate='0.03',precision='0.01')
    assert row(evaluate(u))['measured_acquisition_fees']=='0.06'


def test_future_fee_metadata_cannot_improve_or_validate_current_edge():
    u=fixture(True)
    u['groups'][0]['markets'][0]['fee_model']['available_at']=BASE+1
    r=row(evaluate(u))
    assert r['audited_net_lower_edge'] is None and 'future_fee_evidence' in r['audit_blockers']


@pytest.mark.parametrize('mutation,reason',[
    ('missing','incomplete_or_unexpected_outcome_books'),('duplicate','duplicate_or_missing_book_identity'),
    ('stale','stale_exchange_timestamp'),('future','future_exchange_timestamp'),('skew','exchange_timestamp_skew'),
    ('missing_metadata','metadata_changed_or_unverified'),('changed','metadata_changed_or_unverified'),
    ('error','sample_feed_errors'),('crossed','locked_or_crossed_book'),('offtick','off_tick_price'),
    ('receipt_future','book_receipt_outside_sample')])
def test_bad_snapshot_is_retained_but_all_scenarios_rejected(mutation,reason):
    s=snapshot()
    if mutation=='missing': s['books'].pop()
    elif mutation=='duplicate': s['books'].append(deepcopy(s['books'][0]))
    elif mutation=='stale': s['books'][0]['timestamp']=BASE-3
    elif mutation=='future': s['books'][0]['timestamp']=BASE+1
    elif mutation=='skew': s['books'][0]['timestamp']=BASE-1.9
    elif mutation=='missing_metadata': s.pop('metadata_changed')
    elif mutation=='changed': s['metadata_sha256']='d'*64
    elif mutation=='error': s['errors']=['timeout']
    elif mutation=='crossed': s['books'][0]['bids']=[['0.5','30']]
    elif mutation=='offtick': s['books'][0]['asks']=[['0.451','30']]
    elif mutation=='receipt_future': s['books'][0]['received_at']=BASE+1
    result=evaluate(snapshots=[s])
    assert result['coverage']['scenario_rows']==18 and result['coverage']['quote_eligible_rows']==0
    assert all(reason in r['reasons'] for r in result['rows'])


def test_insufficient_depth_retains_partial_acquisition_and_unknown_fee_loss_bounds():
    r=row(evaluate(),size='100')
    assert 'insufficient_ask_depth' in r['reasons'] and not r['quote_eligible']
    assert r['diagnostic_edge'] is None
    assert all(x['filled_quantity']=='30' and x['unfilled_quantity']=='70' for x in r['legs'])
    assert Decimal(r['worst_case_acquisition_loss'])==Decimal('-27')
    prefix=r['partial_acquisition'][0]
    assert Decimal(prefix['zero_payoff_loss'])==Decimal('-13.5')
    assert Decimal(prefix['same_snapshot_unwind_net'])==Decimal('-1.5')


def test_minimum_size_and_capital_cap_are_enforced():
    s=snapshot()
    for b in s['books']:
        b['min_order_size']='5'
        b['asks'][0][1]='1000'
    r=row(evaluate(snapshots=[s]))
    assert 'below_minimum_order_size' in r['reasons']
    r=row(evaluate(snapshots=[s]),side='NO',size='100')
    assert 'event_capital_cap' in r['reasons']


def test_zero_depth_never_becomes_a_zero_cost_positive_edge():
    s=snapshot()
    for b in s['books']: b['asks']=[]
    r=row(evaluate(snapshots=[s]))
    assert r['status']=='rejected' and r['diagnostic_edge'] is None and r['diagnostic_cost']=='0'


def test_five_second_sampling_censors_one_second_and_gap_sensitive_five_second_checks():
    result=evaluate(snapshots=[snapshot(),snapshot(BASE+5,'s5')])
    points=row(result)['persistence']
    assert all(p['status']=='censored' and p['positive_at_both_observations'] is None for p in points)


def test_one_second_sampling_observes_both_horizons_without_continuous_claim():
    result=evaluate(snapshots=[snapshot(BASE+i,f's{i}') for i in range(6)])
    p=row(result)['persistence']
    assert [x['status'] for x in p]==['observed','observed']
    assert [x['elapsed_seconds'] for x in p]==[1,5]
    assert all(x['positive_at_both_observations'] and not x['continuous_persistence_verified'] for x in p)


def test_late_nearest_observation_is_not_used_for_short_horizon():
    result=evaluate(snapshots=[snapshot(),snapshot(BASE+1.6,'s16')])
    assert row(result)['persistence'][0]['reason']=='no_observation_in_horizon_window'


def test_invalid_intervening_book_censors_later_comparison():
    samples=[snapshot(BASE+i,f's{i}') for i in range(6)]
    samples[2]['errors']=['lost-response']
    p=row(evaluate(snapshots=samples))['persistence']
    assert p[0]['status']=='observed' and p[1]['reason']=='intervening_invalid_book_or_metadata'


def test_future_price_and_metadata_perturbation_cannot_change_entry_accounting():
    samples=[snapshot(BASE+i,f's{i}') for i in range(6)]
    altered=deepcopy(samples)
    for s in altered[1:]:
        s['books'][0]['asks']=[['0.99','30']]
    a=row(evaluate(snapshots=samples)); b=row(evaluate(snapshots=altered)); c=row(evaluate(snapshots=samples[:1]))
    for value in (a,b,c): value.pop('persistence')
    assert a==b==c


def test_opportunity_costs_are_illustrative_not_invented_actual_settlement():
    r=row(evaluate())
    assert len(r['opportunity_cost_scenarios'])==9
    test=next(p for p in r['opportunity_cost_scenarios'] if p['annual_rate']=='0.05' and p['assumed_lockup_days']=='7')
    assert abs(Decimal(test['illustrative_cost'])-Decimal('.9')*Decimal('.05')*7/365)<Decimal('1e-28')
    assert test['actual_lockup_verified'] is False


@pytest.mark.parametrize('kind',['unknown_group','duplicate_snapshot','reversed_time','duplicate_asset','unknown_augmented'])
def test_ambiguous_identifiers_or_chronology_are_rejected(kind):
    u=fixture(); samples=[snapshot()]
    if kind=='unknown_group': samples[0]['group_id']='different'
    elif kind=='duplicate_snapshot': samples.append(deepcopy(samples[0]))
    elif kind=='reversed_time': samples.append(snapshot(BASE-1,'before'))
    elif kind=='duplicate_asset': u['groups'][0]['markets'][1]['yes_asset_id']='y0'
    elif kind=='unknown_augmented': u['groups'][0].pop('augmented')
    if kind in {'unknown_group','duplicate_snapshot','reversed_time'}:
        with pytest.raises(ValueError): evaluate(u,samples)
    else:
        assert evaluate(u,samples)['coverage']['quote_eligible_rows']==0
