"""Independent synthetic fee/minimum acceptance; no actual economics read."""
from copy import deepcopy
from decimal import Decimal as D

import pytest

from terminal.prediction_lab import window_replay as subject


def metadata(at=1000, **changes):
    return {'market_id': 'm', 'observed_ms': at, 'available_ms': at + 1,
            'valid': True, 'fee_known': True, 'fees_enabled': True,
            'fee_model': {'rate': '0.01', 'exponent': 1, 'takerOnly': True},
            'min_order_size': '5', 'min_order_size_unit': 'USDC', **changes}


def scenario(quantity='10', gross='6', exit_quantity='10', exit_gross='6.1', pnl='.051'):
    return {'market_id': 'm', 'delay_seconds': 5, 'decision_ms': 10000,
            'arrival_ms': 11000, 'exit_ms': 71000,
            'entry_book': {'min_order_size': '5', 'min_order_size_unit': 'shares'},
            'exit_book': {'min_order_size': '5', 'min_order_size_unit': 'shares'},
            'ledgers': [{'fee_rate': '0.01', 'entry': {'quantity': quantity, 'gross': gross},
                         'exit': {'quantity': exit_quantity, 'gross': exit_gross},
                         'conditional_roundtrip_pnl': pnl, 'net_profit': None,
                         'actual_fills': 0}]}


def checked(case=None, rows=None):
    case = deepcopy(case or scenario())
    subject._cost_checks(case, rows or [metadata(), metadata(70000)], 5000)
    return case, case['ledgers'][0]


def test_metadata_is_unavailable_until_recorded_and_ages_from_original_receipt():
    row = metadata(1000, available_ms=5000)
    assert subject.fee_at([row], 'm', 4999)['rate'] is None
    assert subject.fee_at([row], 'm', 5000)['rate'] == '0.01'
    assert subject.fee_at([row], 'm', 61000)['rate'] == '0.01'
    assert subject.fee_at([row], 'm', 61001)['rate'] is None
    assert subject.fee_at([metadata(observed_ms=10000)], 'm', 2000)['rate'] is None


@pytest.mark.parametrize('change', [
    {'valid': False}, {'fee_known': False}, {'fee_model': None},
    {'fee_model': {'rate': '0.01', 'exponent': 2, 'takerOnly': True}},
    {'fee_model': {'rate': '0.01', 'exponent': 1, 'takerOnly': False}},
    {'fee_model': {'rate': '0.01', 'exponent': 1}},
    {'fee_model': {'rate': '-0.01', 'exponent': 1, 'takerOnly': True}},
    {'fee_model': {'rate': 'NaN', 'exponent': 1, 'takerOnly': True}},
    {'fee_model': {'rate': 'Infinity', 'exponent': 1, 'takerOnly': True}},
    {'fee_model': {'rate': '1.01', 'exponent': 1, 'takerOnly': True}},
])
def test_unsupported_or_unverified_metadata_never_matches(change):
    assert subject.fee_at([metadata(**change)], 'm', 1001)['rate'] is None


def test_latest_bad_version_invalidates_old_good_version_but_future_does_not():
    old = metadata()
    invalid = metadata(2000, valid=False)
    assert subject.fee_at([old, invalid], 'm', 2000)['rate'] == '0.01'
    assert subject.fee_at([old, invalid], 'm', 2001)['rate'] is None
    assert subject.fee_at([old], 'other-market', 2001)['rate'] is None


@pytest.mark.parametrize('at', [10500, 70000])
def test_rate_change_at_entry_or_exit_invalidates_constant_rate_scenario(at):
    rows = [metadata(), metadata(at, fee_model={'rate': '.05', 'exponent': 1, 'takerOnly': True})]
    case, ledger = checked(rows=rows)
    assert not ledger['matches_current_fee_metadata']
    assert not ledger['cost_eligible_conditional_roundtrip']
    assert case['cost_eligible_scenarios'] == 0


def test_zero_fee_requires_explicit_known_disabled_metadata_and_matching_scenario():
    rows = [metadata(fees_enabled=False, fee_model=None), metadata(70000, fees_enabled=False, fee_model=None)]
    assert subject.fee_at(rows, 'm', 11000)['rate'] == '0'
    case, ledger = checked(rows=rows)
    assert not ledger['matches_current_fee_metadata']
    case = scenario(); case['ledgers'][0]['fee_rate'] = '0'
    _, ledger = checked(case, rows)
    assert ledger['matches_current_fee_metadata']
    assert not ledger['exact_fee_charge_verified']
    assert subject.fee_at([metadata(fees_enabled=False, fee_known=False)], 'm', 1001)['rate'] is None


@pytest.mark.parametrize('qty,gross,expected', [('4', '6', False), ('10', '4', False), ('5', '5', True), ('10', '6', True)])
def test_share_quantity_and_cash_notional_are_distinct_minima(qty, gross, expected):
    _, ledger = checked(scenario(quantity=qty, gross=gross))
    status = ledger['minimum_checks']['entry']['status']
    assert (status == 'both_observed_minimums_satisfied') is expected
    assert ledger['cost_eligible_conditional_roundtrip'] is expected


@pytest.mark.parametrize('field,value', [('min_order_size', None)])
def test_missing_book_minimum_does_not_become_eligible(field, value):
    case = scenario(); case['entry_book'][field] = value
    _, ledger = checked(case)
    assert not ledger['cost_eligible_conditional_roundtrip']


def test_missing_gamma_minimum_cannot_pass_share_only_check():
    _, ledger = checked(rows=[metadata(min_order_size=None), metadata(70000)])
    assert not ledger['cost_eligible_conditional_roundtrip']


@pytest.mark.parametrize('where', ['gamma', 'clob'])
@pytest.mark.parametrize('bad', ['-5', '0', 'NaN', 'Infinity', '-Infinity', 'not-a-number', True])
def test_malformed_minimum_is_not_accepted_as_observed_trading_constraint(where, bad):
    case = scenario(); rows = [metadata(), metadata(70000)]
    if where == 'gamma': rows[0]['min_order_size'] = bad
    else: case['entry_book']['min_order_size'] = bad
    try:
        _, ledger = checked(case, rows)
    except (ValueError, ArithmeticError):
        return  # Fail-closed rejection is acceptable; successful eligibility is not.
    assert not ledger['cost_eligible_conditional_roundtrip']
    assert ledger['minimum_checks']['entry']['status'] == 'invalid_minimum_evidence'


def test_partial_exit_and_missing_exit_never_imply_complete_roundtrip():
    case = scenario(exit_quantity='4', exit_gross='2.4', pnl=None)
    _, ledger = checked(case)
    assert not ledger['cost_eligible_conditional_roundtrip']
    assert 'rounding_reserve_sensitivities' not in ledger
    case['ledgers'][0]['exit'] = None
    case['exit_book'] = None
    _, ledger = checked(case)
    assert ledger['minimum_checks']['exit']['status'] == 'unknown_minimum_evidence'
    assert not ledger['cost_eligible_conditional_roundtrip']


def test_full_exit_after_partial_buy_still_checks_each_executed_notional():
    _, ledger = checked(scenario(quantity='8', gross='4.8', exit_quantity='8', exit_gross='5.6'))
    assert ledger['minimum_checks']['entry']['status'] == 'below_conservative_dual_minimum'
    assert ledger['minimum_checks']['exit']['status'] == 'both_observed_minimums_satisfied'
    assert not ledger['cost_eligible_conditional_roundtrip']


def test_exit_minimum_is_not_reused_from_entry():
    case = scenario(); case['exit_book']['min_order_size'] = '11'
    _, ledger = checked(case)
    assert ledger['minimum_checks']['entry']['status'] == 'both_observed_minimums_satisfied'
    assert ledger['minimum_checks']['exit']['status'] == 'below_conservative_dual_minimum'
    assert not ledger['cost_eligible_conditional_roundtrip']


def test_rounding_reserves_are_assumed_two_leg_costs_and_never_exact_profit():
    _, ledger = checked()
    rows = ledger['rounding_reserve_sensitivities']
    assert [r['assumed_max_maker_fills_per_leg'] for r in rows] == [1, 10, 100]
    for row in rows:
        reserve = D('0.00002') * row['assumed_max_maker_fills_per_leg']
        assert D(row['additional_cash_reserve_usdc']) == reserve
        assert D(row['cash_pnl_after_additional_rounding_reserve']) == D('.051') - reserve
        assert row['actual_maker_count_verified'] is False
    assert ledger['exact_fee_charge_verified'] is False
    assert ledger['net_profit'] is None and ledger['actual_fills'] == 0


@pytest.mark.parametrize('entry_depth,exit_depth,pnl_exists,eligible', [
    ('10', '4', False, False), ('8', '100', True, False), ('10', '100', True, True)])
def test_real_depth_ledger_then_cost_gate_does_not_invent_partial_liquidation(entry_depth, exit_depth, pnl_exists, eligible):
    from terminal.prediction_lab import event_experiments
    market = {'id': 'm', 'tokens': {'YES': 'y', 'NO': 'n'}}
    observations = []
    for at in (104999, 105999, 165999):
        observations.append({'id': str(at), 'market_id': 'm', 'token_id': 'y',
            'received_ms': at, 'available_ms': at + 1, 'quote_received_ms': at,
            'depth_received_ms': at, 'valid': True, 'clock_mode': 'live_receipt',
            'bids': [['.65' if at == 165999 else '.59', exit_depth]],
            'asks': [['.66' if at == 165999 else '.6', entry_depth]],
            'min_order_size': '5', 'min_order_size_unit': 'shares',
            'metadata_observed_ms': at, 'tick_size': '.001'})
    capture = {'markets': [market], 'observations': observations, 'gaps': [],
        'events': [{'id': 'synthetic', 'announcement_ms': 100000, 'source_available_ms': 100001,
                    'market_ids': ['m'], 'signals': {'m': 'YES'}, 'signal_source_sha256': 'a' * 64}]}
    case = event_experiments.news_cases(capture, {})[0]
    subject._cost_checks(case, [metadata(100000), metadata(165000)], 100000)
    ledger = next(x for x in case['ledgers'] if x['fee_rate'] == '0.01' and x['extra_cost_per_share'] == '0')
    assert (ledger['conditional_roundtrip_pnl'] is not None) is pnl_exists
    assert ledger['cost_eligible_conditional_roundtrip'] is eligible
    assert ledger['actual_fills'] == 0 and ledger['net_profit'] is None
    assert not ledger['exact_fee_charge_verified']


def test_derived_clob_minimum_is_shares_and_network_age_is_not_refreshed():
    selection = {'markets': [{'id': 'm', 'tokens': {'YES': 'y', 'NO': 'n'}}]}
    engine = subject.StreamReplay(selection, [1000, 2001, 7001], 0, 8000, anchor=0)
    checkpoint = {'id': 'r1', 'market_id': 'm', 'token_id': 'y', 'venue': 'polymarket',
                  'kind': 'rest_snapshot', 'independent': True, 'received_ms': 1000,
                  'network_received_ms': 1000, 'request_started_ms': 900,
                  'available_ms': 1001, 'bids': [['.49', '100']], 'asks': [['.51', '100']],
                  'source_sha256': 'a' * 64, 'valid': True, 'market_active': True,
                  'clock_mode': 'live_receipt', 'min_order_size': '5',
                  'min_order_size_unit': 'USDC', 'metadata_observed_ms': 1000,
                  'metadata_source_sha256': 'a' * 64, 'tick_size': '.001'}
    original = deepcopy(checkpoint)
    engine.consume({'sequence': 1, 'stream': 'checkpoints', 'value': checkpoint,
                    'recorded_at': {'wall_ns': 2000_000000, 'monotonic_ns': 2000_000000}})
    result = engine.finish(); rows = {r['sampled_at_ms']: r for r in result['observations'] if r['token_id'] == 'y'}
    assert checkpoint == original  # The preserved tape's historical annotation stays untouched.
    assert not rows[1000]['valid']
    assert rows[2001]['min_order_size_unit'] == 'shares'
    assert rows[2001]['depth_received_ms'] == 1000
    assert rows[2001]['quote_received_ms'] == 1000
    assert not rows[7001]['valid']
