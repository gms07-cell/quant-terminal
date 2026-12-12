"""Independent synthetic accounting and evidence-gate witnesses, no live orders."""
from copy import deepcopy
from decimal import Decimal as D
import hashlib
import importlib
import json
from pathlib import Path

import pytest


def rules():
    return importlib.import_module('terminal.prediction_lab.campaign_rules')


def book(at=100, bid='.4', ask='.5', bid_size='100', ask_size='100', **extra):
    return {'valid': True, 'available_ms': at+1, 'received_ms': at,
            'bids': [[bid, bid_size]], 'asks': [[ask, ask_size]],
            'min_order_size': '5', 'min_order_size_unit': 'shares', **extra}


def setting(at=80, **extra):
    return {'valid': True, 'available_ms': at+1, 'observed_ms': at,
            'min_order_size_unit': 'USDC', 'min_order_size': '1',
            'fees_enabled': True, 'fee_known': True,
            'fee_model': {'rate': '.1', 'exponent': 1, 'takerOnly': True}, **extra}


def case(**extra):
    args = {'entry': book(), 'exit_book': book(60000, '.6', '.7'),
            'entry_settings': setting(), 'exit_settings': setting(59900),
            'quantity': '10', 'capital': '20', 'extra': '.01', 'reserve': '.001',
            'entry_at': 101, 'exit_at': 60001}
    args.update(extra)
    return rules().taker_case(**args)


def test_sell_minimum_uses_lowest_swept_price_and_retains_inventory():
    exit_book = book(60000, '.6', '.7', bids=[['.6','1'],['.1','100']])
    r = case(exit_book=exit_book, exit_settings=setting(59900,min_order_size='5'))
    assert r['status'] == 'conditional_inventory_unresolved'
    assert r['reason'] == 'below_notional_minimum'
    assert D(r['remaining_inventory']) == 10


def test_explicit_zero_fee_is_not_inferred_from_unknown_enabled_fee():
    assert rules().fee_rate(setting(fees_enabled=False, fee_known=False, fee_model=None)) == 0
    assert rules().fee_rate(setting(fees_enabled=True, fee_known=False, fee_model=None)) is None


def test_causal_index_keeps_latest_invalid_and_never_uses_future():
    campaign = importlib.import_module('terminal.prediction_lab.campaign')
    earlier, bad, future = book(), book(200,valid=False), book(400)
    idx = campaign.Index([earlier,bad,future])
    assert idx.at(100) is None
    assert idx.at(200) == earlier
    assert idx.at(201) == bad
    assert idx.at(350) == bad
    future['bids']=[['.99','999999']]
    assert idx.at(350) == bad


def test_all_missing_execution_cases_stay_blocked():
    campaign = importlib.import_module('terminal.prediction_lab.campaign')
    cases=[{'variant_id':str(i),'status':'unavailable','reason':'latest_book_invalid'} for i in range(18)]
    assert campaign.taker_verdict(cases,1) == 'blocked_data'


def test_catalogue_is_finite_and_spec_matches_preresult_freeze():
    root = Path(__file__).resolve().parents[1]/'research/strategy-campaign-20261129/screening'
    spec = (root/'spec.json').read_bytes(); freeze = json.loads((root/'SPEC_FREEZE.json').read_text())
    assert hashlib.sha256(spec).hexdigest() == freeze['spec_sha256']
    s = json.loads(spec); ids = [r['id'] for r in s['catalogue']]
    assert len(ids) == len(set(ids)) == 16
    assert s['real_orders'] == 0 and s['paid_services'] is False
    assert s['readiness']['global_robustness_can_pass_in_this_batch'] is False
    assert s['data']['classification'] == 'reused_development'
    assert len(s['design']['quantities']) * len(s['design']['placement_delays_ms']) * len(s['design']['extra_cost_per_share_per_leg']) == 18


def test_manual_roundtrip_cash_matches_prices_fees_and_reserves():
    r = case()
    # Entry 5 + .25 fee + .10 stress + .001 reserve; exit6 - .24 - .10 - .001.
    assert r['status'] == 'conditional_complete'
    assert D(r['entry']['cash']) == D('14.649')
    assert D(r['exit']['cash']) == D('20.308')
    assert D(r['pnl_lower']) == D(r['pnl_upper']) == D('.308')
    assert D(r['entry']['fees']) == D('.251') and D(r['exit']['fees']) == D('.241')
    assert r['actual_fills'] == 0 and r['profitability_established'] is False
    assert r['portfolio_return'] is None


def test_missing_exit_keeps_inventory_and_zero_to_par_bounds():
    r = case(exit_book=None)
    assert r['status'] == 'conditional_inventory_unresolved'
    assert D(r['remaining_inventory']) == 10
    assert D(r['pnl_lower']) == D('-5.351')
    assert D(r['pnl_upper']) == D('4.649')
    assert r['reason'] == 'book_missing'


def test_partial_exit_keeps_unsold_inventory_and_no_minimum_fill_invention():
    r = case(exit_book=book(60000, '.6', '.7', bid_size='3'))
    assert D(r['entry']['quantity']) == 10 and D(r['exit']['quantity']) == 3
    assert D(r['remaining_inventory']) == 7
    assert D(r['pnl_upper']) - D(r['pnl_lower']) == 7
    # Three shares may fill from the valid requested10-share order; the remainder stays held.
    assert r['status'] == 'conditional_inventory_unresolved'


def test_partial_entry_below_requested_minimum_is_retained_and_exit_gated():
    r = case(entry=book(ask_size='3'))
    assert D(r['entry']['quantity']) == 3
    assert D(r['remaining_inventory']) == 3
    assert r['reason'] == 'below_share_minimum'


def test_absent_entry_book_is_unavailable_not_zero_profit():
    r = case(entry=None)
    assert r['status'] == 'unavailable' and r['reason'] == 'book_missing'
    assert 'pnl_lower' not in r and 'entry' not in r


@pytest.mark.parametrize('change', [{'valid': False}, {'available_ms': 102}, {'received_ms': 102},
                                   {'received_ms': -4900}, {'min_order_size_unit': 'USDC'}])
def test_invalid_future_stale_or_ambiguous_entry_is_unavailable(change):
    r = case(entry=book(**change))
    assert r['status'] == 'unavailable' and 'entry' not in r


@pytest.mark.parametrize('change', [{'valid': False}, {'available_ms': 102}, {'observed_ms': 102},
                                   {'observed_ms': -60000}, {'min_order_size_unit': 'shares'},
                                   {'fee_known': False}, {'fee_model': {'rate': '.1', 'exponent': 2, 'takerOnly': True}}])
def test_bad_metadata_or_fee_model_never_becomes_execution(change):
    r = case(entry_settings=setting(**change))
    assert r['status'] == 'unavailable' and 'entry' not in r


def test_units_do_not_silently_replace_shares_with_notional():
    r = case(quantity='4')
    assert r['reason'] == 'below_share_minimum'
    r = case(entry=book(bid='.009', ask='.01'), entry_settings=setting(min_order_size='5'))
    assert r['reason'] == 'below_notional_minimum'


def test_unpriced_exit_preserves_loss_bound_even_when_entry_looked_profitable():
    r = case(exit_settings=setting(59900, valid=False))
    assert r['status'] == 'conditional_inventory_unresolved'
    assert D(r['pnl_lower']) < 0 < D(r['pnl_upper'])
    assert r['reason'] == 'latest_metadata_invalid'


def test_additional_cost_never_increases_complete_roundtrip_profit():
    a = case(extra='0'); b = case(extra='.005'); c = case(extra='.01')
    assert D(a['pnl_lower']) > D(b['pnl_lower']) > D(c['pnl_lower'])


def test_no_liquidity_walk_never_charges_a_fictitious_fill():
    r = rules().walk('BUY', [], '10', '20', '.1', '.01', '.001')
    assert D(r['quantity']) == 0 and D(r['cash']) == 20 and D(r['fees']) == 0


def test_cash_limited_walk_cannot_spend_more_than_available():
    r = rules().walk('BUY', [('.5', '100')], '100', '.3', '.1', '.01', '.001')
    q = D(r['quantity']); cost = q * (D('.5')+D('.1')*D('.5')*D('.5')+D('.01'))+D('.001')
    assert cost <= D('.3') and D(r['cash']) >= 0
    assert D(r['cash']) + cost == D('.3')


def test_signal_selection_is_deterministic_and_uses_prior_for_momentum():
    design = {'imbalance_levels': 5, 'imbalance_threshold': '.60',
              'microprice_threshold': '.001', 'midpoint_change_threshold': '.01'}
    current = {'z': book(bid_size='900'), 'a': book(bid_size='900')}
    assert rules().select_signal('book_imbalance', current, {}, design)['token_id'] == 'a'
    assert rules().select_signal('short_momentum', current, {}, design) is None
    prior = {'a': book(bid='.3', ask='.4')}
    assert rules().select_signal('short_momentum', current, prior, design)['token_id'] == 'a'
    assert rules().select_signal('short_reversal', current, prior, design) is None


def test_caller_data_not_mutated_by_case_or_signal():
    entry = book(); settings = setting(); originals = deepcopy(entry), deepcopy(settings)
    case(entry=entry, entry_settings=settings)
    assert (entry, settings) == originals
