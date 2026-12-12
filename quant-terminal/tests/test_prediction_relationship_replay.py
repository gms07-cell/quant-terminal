"""Synthetic causal acquisition checks; these are not market-performance runs."""
from copy import deepcopy
from decimal import Decimal as D, ROUND_CEILING
import hashlib
import pytest
from terminal.prediction_lab import relationship_replay as r


def group(count=3):
    markets = []
    for i in range(count):
        rules = 'The exact scalar announcement falls in exclusive bracket '+str(i)+'.'
        market = {'market_id': 'm'+str(i), 'condition_id': '0x'+format(i+1, '064x'),
            'token_yes': 't'+str(i)+'y', 'token_no': 't'+str(i)+'n', 'rules': rules,
            'rule_sha256': hashlib.sha256(rules.encode()).hexdigest()}
        market['evidence'] = {'path': 'evidence.json', 'sha256': 'a'*64, 'basis': 'synthetic_fixture',
                             **{key: market[key] for key in ('market_id', 'condition_id', 'token_yes', 'token_no', 'rule_sha256')}}
        markets.append(market)
    return {'id': 'g', 'event_id': 'event', 'markets': markets,
        'universe_market_ids': [m['market_id'] for m in markets],
        'relation': {'kind': 'exclusive_partition', 'exhaustive': True},
        'ordinary_states': [{'id': 'state'+str(i), 'yes': {m['market_id']: str(int(j == i)) for j, m in enumerate(markets)}} for i in range(count)],
        'exception_model': {'void': 'independent_half', 'unknown_resolution': 'unsupported', 'cancellation': 'unsupported'}}


def leg(i=0, side='NO'):
    return {'market_id': '0x'+format(i+1, '064x'), 'registry_market_id': 'm'+str(i),
            'token_id': 't'+str(i)+side[0].lower(), 'outcome': side}


def book(leg, at=1000, price='.4', size='10', **extra):
    return {'id': leg['token_id']+':'+str(at), 'market_id': leg['market_id'], 'token_id': leg['token_id'],
        'received_ms': at-1, 'available_ms': at, 'quote_received_ms': at-1, 'depth_received_ms': at-1,
        'feed_last_received_ms': at-1, 'valid': True, 'depth_valid': True,
        'bids': [['.01', '100']], 'asks': [[price, size]], 'source_sha256': 'b'*64, **extra}


def case(legs=None, rows=None, **kwargs):
    legs = [leg(0), leg(1)] if legs is None else legs
    rows = [book(x) for x in legs] if rows is None else rows
    options = {'skew_ms': 0, 'order': 'token_ascending', 'fee_rate': '0', 'extra_per_share': '0', **kwargs}
    return r.replay_case(group(), legs, r.index_books({'observations': rows}), [], 1000, **options)


def test_full_no_pair_preserves_void_penalty_and_never_certifies():
    result = case()
    assert result['status'] == 'full' and result['gross_cost'] == '8.0'
    assert D(result['floor']['ordinary_floor']) == 10 and D(result['floor']['void_aware_floor']) == 5
    assert D(result['floor']['ordinary_net_floor']) == 2 and D(result['floor']['void_net_floor']) == -3
    assert result['certified_floor'] is None and result['actual_fills'] == 0


def test_complete_set_floor_uses_filled_yes_and_no_and_preserves_prefix_risk():
    result = case([leg(0, 'YES'), leg(0, 'NO')])
    assert result['status'] == 'full'
    assert D(result['floor']['ordinary_floor']) == D(result['floor']['void_aware_floor']) == 10
    assert D(result['floor']['binary_unknown_outcome_floor']) == 10
    assert D(result['prefixes'][0]['floor']['void_net_floor']) == -4
    assert result['certified_floor'] is None


def test_arrival_cannot_cross_frozen_decision_limit():
    legs = [leg(0), leg(1)]
    rows = [book(x) for x in legs]+[book(legs[0], at=1250, price='.5')]
    result = case(legs, rows)
    assert result['status'] == 'partial' and result['legs'][0]['filled_quantity'] == '0'
    assert result['inventory'] == {'t1n': '10'} and D(result['total_cost']) == 4


def test_missing_second_leg_keeps_first_and_still_submits_third():
    legs = [leg(0), leg(1), leg(2)]
    rows = [book(x) for x in legs]+[book(legs[1], at=2250, valid=False)]
    result = case(legs, rows, skew_ms=1000)
    assert [x['status'] for x in result['legs']] == ['full', 'unfilled', 'full']
    assert result['inventory'] == {'t0n': '10', 't2n': '10'} and D(result['total_cost']) == 8
    assert result['prefixes'][1]['inventory'] == {'t0n': '10'}
    assert D(result['prefixes'][1]['floor']['void_net_floor']) == -4


def test_missing_decision_book_means_no_portfolio_attempt():
    result = case(rows=[book(leg(0))])
    assert not result['attempted'] and result['status'] == 'no_attempt'
    assert result['inventory'] == {} and result['legs'] == []


def test_partial_decision_depth_is_visible_limit_and_small_partial_fill_is_retained():
    legs = [leg(0), leg(1)]
    result = case(legs, [book(legs[0], size='2'), book(legs[1])])
    assert result['plan'][0]['decision_depth_insufficient']
    assert result['inventory']['t0n'] == '2' and result['legs'][0]['status'] == 'partial'


@pytest.mark.parametrize('price', ['.09', '.4005'])
def test_assumed_order_notional_or_tick_blocks_entire_submission(price):
    result = case(rows=[book(leg(0), price=price), book(leg(1))])
    assert result['status'] == 'no_attempt' and not result['inventory']


def test_same_displayed_liquidity_cannot_be_spent_twice():
    result = case([leg(0), leg(0)], [book(leg(0))])
    assert [x['filled_quantity'] for x in result['legs']] == ['10', '0']
    assert result['inventory'] == {'t0n': '10'}


def test_fee_rounds_once_per_leg_after_summing_price_levels():
    legs = [leg(0), leg(1)]
    rows = [book(x, asks=[['.101', '3'], ['.102', '7']]) for x in legs]
    result = case(legs, rows, fee_rate='0.01', extra_per_share='0.005')
    fee = (D(3)*D('.01')*D('.101')*D('.899')+D(7)*D('.01')*D('.102')*D('.898')).quantize(D('.00001'), rounding=ROUND_CEILING)
    assert fee == D('.00914') and D(result['legs'][0]['fee_cost']) == fee
    assert D(result['extra_cost']) == D('.1')


def test_latest_invalid_arrival_never_falls_back_to_prior_good_book():
    legs = [leg(0), leg(1)]
    result = case(legs, [book(x) for x in legs]+[book(legs[0], at=1250, valid=False)])
    assert result['legs'][0]['arrival_book'] is None


def test_stale_feed_and_recording_gap_block_even_fresh_quote_fields():
    target = leg(0); b = book(target, feed_last_received_ms=-5000)
    assert r.book_at(r.index_books({'observations': [b]}), target, 1000, []) is None
    b = book(target)
    assert r.book_at(r.index_books({'observations': [b]}), target, 1250,
        [{'start_ms': 1100, 'end_ms': 1200, 'token_id': target['token_id']}]) is None


def test_future_perturbation_cannot_change_decisions_or_fills():
    legs = [leg(0), leg(1)]; original = [book(x) for x in legs]
    future = [book(x, at=9000, price='.99') for x in legs]
    assert case(legs, original) == case(legs, original+future)


def test_all_pair_triple_and_complete_sets_are_enumerated_without_outcomes():
    from collections import Counter
    counts = Counter(f for n in (5, 7, 9) for f, legs in r.portfolios(group(n)))
    assert counts == {'same_market_complete_set': 21, 'exclusive_no_pair': 67, 'exclusive_no_triple': 129}
