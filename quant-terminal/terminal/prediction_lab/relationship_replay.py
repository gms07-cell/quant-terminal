"""Causal conditional basket acquisition; no account fills or certified arbitrage."""
from collections import Counter, defaultdict
from decimal import Decimal as D, ROUND_CEILING
from itertools import combinations, product

from . import event_execution, event_books, relationships
from .reward_simulator import levels

DESIGN = {
    'families': ['same_market_complete_set', 'exclusive_no_pair', 'exclusive_no_triple'],
    'delays_seconds': [5, 10, 30, 60], 'placement_latency_ms': 250,
    'leg_skews_ms': [0, 1000], 'leg_orders': ['token_ascending', 'token_descending'],
    'quantity': '10', 'capital_per_case': '1000', 'max_book_age_ms': 5000,
    'price_limit_policy': 'decision_depth_sweep_capped_at_visible',
    'submission_policy': 'precommitted_all_legs', 'fee_rates': ['0', '0.01', '0.07'],
    'extra_cost_per_share': ['0', '0.005'], 'fee_rounding': 'ceil_per_leg_0.00001',
    'assumed_min_order_shares': '5', 'assumed_min_order_notional': '1', 'assumed_tick_size': '0.001',
}
EVIDENCE = {'classification': 'retrospective_development_previously_inspected',
    'historical_rules_verified': False, 'historical_fees_verified': False,
    'historical_order_constraints_verified': False, 'first_public_second_verified': False,
    'actual_fills_verified': False, 'robustness_claim_allowed': False}
MAX_CASES = 25000
MAX_BOOKS = 250000
FEE_QUANTUM = D('0.00001')


def text(value):
    number = D(value)
    if not number.is_finite(): raise ValueError('Nonfinite economic value')
    return format(number, 'f')


def index_books(capture):
    rows = capture.get('observations', [])
    if len(rows) > MAX_BOOKS: raise ValueError('Relationship book-row bound')
    indexed = defaultdict(list)
    for row in rows: indexed[(str(row['market_id']), str(row['token_id']))].append(row)
    return {key: event_execution._sorted_books(value) for key, value in indexed.items()}


def _identity_gap(gap, leg):
    if gap.get('token_ids') and leg['token_id'] not in map(str, gap['token_ids']): return False
    return all(gap.get(key) is None or str(gap[key]) == leg[key] for key in ('market_id', 'token_id'))


def book_at(index, leg, at, gaps, age=5000):
    book = event_execution._book_at(index.get((leg['market_id'], leg['token_id']), []), at, age)
    if book is None or book.get('valid') is not True: return None
    feed = book.get('feed_last_received_ms', book.get('received_ms'))
    if type(feed) is not int or not 0 <= at-feed-1 <= age: return None
    effective = event_execution.book_effective_time(book)
    for gap in gaps:
        if not _identity_gap(gap, leg): continue
        left, right = gap.get('start_ms'), gap.get('end_ms')
        if type(left) is not int or type(right) is not int or right < left:
            raise ValueError('Malformed relationship recording gap')
        if left <= at and right > effective: return None
    return book


def sweep(book, quantity, limit=None, consumed=None, token=None):
    """Read only displayed asks; own earlier usage remains unavailable."""
    remaining = D(quantity); fills = []
    for price, displayed in levels(book, 'asks'):
        if limit is not None and price > D(limit): break
        used = (consumed or {}).get((token, price), D(0))
        take = min(remaining, max(D(0), displayed-used))
        if take > 0:
            fills.append((price, take)); remaining -= take
        if remaining <= 0: break
    return fills, remaining


def _floor(group, inventory, cost, cache):
    key = (group['id'], tuple(sorted((t, text(q)) for t, q in inventory.items() if q)))
    if key not in cache:
        cache[key] = relationships.evaluate_inventory(group, dict(key[1]))
    value = cache[key]
    result = {key: value[key] for key in ('ordinary_floor', 'void_aware_floor', 'binary_unknown_outcome_floor')}
    result.update(ordinary_net_floor=text(D(value['ordinary_floor'])-cost),
        void_net_floor=text(D(value['void_aware_floor'])-cost),
        binary_unknown_net_floor=text(D(value['binary_unknown_outcome_floor'])-cost),
        void_penalty=text(D(value['ordinary_floor'])-D(value['void_aware_floor'])),
        ordinary_worst_state=value['ordinary_worst_state']['ordinary_state_id'],
        void_worst_state=value['void_worst_state']['ordinary_state_id'],
        void_worst_markets=value['void_worst_state']['void_market_ids'], certified_floor=None)
    return result


def _book_ref(book):
    return {key: book.get(key) for key in ('id', 'state_hash', 'source_sha256', 'sampled_at_ms',
        'quote_received_ms', 'depth_received_ms', 'feed_last_received_ms')}


def replay_case(group, legs, index, gaps, decision_ms, *, skew_ms, order, fee_rate,
                extra_per_share, design=DESIGN, floor_cache=None):
    """All orders precommit at decision; later missing legs never erase inventory."""
    if design != DESIGN: raise ValueError('Unreviewed relationship design')
    if order not in design['leg_orders'] or skew_ms not in design['leg_skews_ms']:
        raise ValueError('Unreviewed order or skew')
    if str(fee_rate) not in design['fee_rates'] or str(extra_per_share) not in design['extra_cost_per_share']:
        raise ValueError('Unreviewed fee sensitivity')
    if not 2 <= len(legs) <= 3: raise ValueError('Basket leg bound')
    ordered = sorted(legs, key=lambda leg: leg['token_id'], reverse=order == 'token_descending')
    quantity, cash = D(design['quantity']), D(design['capital_per_case'])
    rate, extra, tick = D(fee_rate), D(extra_per_share), D(design['assumed_tick_size'])
    cache = {} if floor_cache is None else floor_cache
    plan = []; unavailable = []
    for leg in ordered:
        book = book_at(index, leg, decision_ms, gaps, design['max_book_age_ms'])
        if book is None:
            unavailable.append({'token_id': leg['token_id'], 'reason': 'missing_or_invalid_decision_book'})
            continue
        visible, unshown = sweep(book, quantity)
        if not visible:
            unavailable.append({'token_id': leg['token_id'], 'reason': 'no_visible_decision_ask'})
            continue
        limit = visible[-1][0]
        if (quantity < D(design['assumed_min_order_shares']) or quantity*limit < D(design['assumed_min_order_notional'])
                or limit % tick != 0):
            unavailable.append({'token_id': leg['token_id'], 'reason': 'assumed_order_constraint_block'})
        plan.append({**leg, 'limit_price': text(limit), 'decision_visible_quantity': text(quantity-unshown),
            'decision_depth_insufficient': bool(unshown), 'decision_book': _book_ref(book)})
    result = {'decision_ms': decision_ms, 'leg_skew_ms': skew_ms, 'leg_order': order,
        'fee_rate_sensitivity': str(fee_rate), 'extra_cost_per_share_sensitivity': str(extra_per_share),
        'status': 'no_attempt', 'attempted': False, 'decision_blocks': unavailable,
        'plan': plan, 'legs': [], 'prefixes': [], 'inventory': {}, 'gross_cost': '0', 'fee_cost': '0',
        'extra_cost': '0', 'total_cost': '0', 'cash_remaining': text(cash),
        'actual_fills': 0, 'certified_floor': None, 'historical_cost_verified': False}
    if unavailable:
        result['floor'] = _floor(group, {}, D(0), cache)
        return result
    consumed = defaultdict(lambda: D(0)); inventory = defaultdict(lambda: D(0))
    gross_total = fee_total = extra_total = D(0)
    result['attempted'] = True
    for ordinal, leg in enumerate(plan):
        at = decision_ms + design['placement_latency_ms'] + ordinal*skew_ms
        book = book_at(index, leg, at, gaps, design['max_book_age_ms'])
        fills = []; reason = None
        if book is None: reason = 'missing_or_invalid_arrival_book'
        else:
            fills, remaining = sweep(book, quantity, leg['limit_price'], consumed, leg['token_id'])
            if any(price % tick != 0 for price, qty in fills):
                reason = 'assumed_execution_tick_block'; fills = []
            elif remaining: reason = 'arrival_depth_or_limit_insufficient'
        filled = sum((q for p, q in fills), D(0))
        gross = sum((p*q for p, q in fills), D(0))
        fee = sum((q*rate*p*(1-p) for p, q in fills), D(0)).quantize(FEE_QUANTUM, rounding=ROUND_CEILING)
        add = filled*extra; total = gross+fee+add
        if total > cash:
            reason = 'insufficient_case_cash'; fills = []; filled = gross = fee = add = total = D(0)
        for price, qty in fills:
            consumed[(leg['token_id'], price)] += qty
            inventory[leg['token_id']] += qty
        cash -= total; gross_total += gross; fee_total += fee; extra_total += add
        actual = {'token_id': leg['token_id'], 'market_id': leg['market_id'], 'arrival_ms': at,
            'limit_price': leg['limit_price'], 'requested_quantity': text(quantity), 'filled_quantity': text(filled),
            'status': 'full' if filled == quantity else ('partial' if filled else 'unfilled'), 'reason': reason,
            'fills': [{'price': text(p), 'quantity': text(q)} for p, q in fills],
            'gross_cost': text(gross), 'fee_cost': text(fee), 'extra_cost': text(add),
            'arrival_book': _book_ref(book) if book is not None else None}
        result['legs'].append(actual)
        cost = gross_total+fee_total+extra_total
        result['prefixes'].append({'through_leg': ordinal+1,
            'inventory': {t: text(q) for t, q in sorted(inventory.items()) if q},
            'cost': text(cost), 'floor': _floor(group, inventory, cost, cache)})
    full = all(D(leg['filled_quantity']) == quantity for leg in result['legs'])
    cost = gross_total+fee_total+extra_total
    result.update(status='full' if full else ('partial' if inventory else 'no_fill'),
        inventory={t: text(q) for t, q in sorted(inventory.items()) if q}, gross_cost=text(gross_total),
        fee_cost=text(fee_total), extra_cost=text(extra_total), total_cost=text(cost), cash_remaining=text(cash),
        floor=_floor(group, inventory, cost, cache))
    return result


def portfolios(group):
    markets = sorted(group['markets'], key=lambda market: market['condition_id'])
    def leg(market, side): return {'market_id': market['condition_id'], 'registry_market_id': market['market_id'],
                                  'token_id': market['token_'+side.lower()], 'outcome': side}
    for market in markets: yield 'same_market_complete_set', [leg(market, 'YES'), leg(market, 'NO')]
    for size, family in ((2, 'exclusive_no_pair'), (3, 'exclusive_no_triple')):
        for chosen in combinations(markets, size): yield family, [leg(market, 'NO') for market in chosen]


def validate_capture(capture, registry):
    expected = {'fomc-20261028': 5, 'employment-20261106': 7, 'cpi-20261110': 9}
    events = {event['id']: event for event in capture['events']}
    if len(capture['events']) != 3 or len(events) != 3 or set(events) != set(expected):
        raise ValueError('Exact historical event roster required')
    groups = {group['event_id']: group for group in registry['groups']}
    if len(registry['groups']) != 3 or len(groups) != 3 or set(groups) != set(expected):
        raise ValueError('Exact relationship event roster required')
    markets = {str(market['id']): market for market in capture['markets']}
    if len(capture['markets']) != 21 or len(markets) != 21: raise ValueError('Exact21-market dataset required')
    for event_id, count in expected.items():
        group = groups[event_id]; event = events[event_id]
        ids = {market['condition_id'] for market in group['markets']}
        if (len(group['markets']) != count or ids != set(event['market_ids'])
                or group['relation'] != {'kind': 'exclusive_partition', 'exhaustive': True}
                or event.get('source_time_basis') != 'historical_declared_time_only'):
            raise ValueError('Complete historical condition roster or anchor differs')
        for market in group['markets']:
            original = markets.get(market['condition_id'])
            if original is None or original['tokens'] != {'YES': market['token_yes'], 'NO': market['token_no']}:
                raise ValueError('Registry tokens differ from dataset condition identity')
    return events


def analyze(capture, spec, registry):
    if spec['design'] != DESIGN or spec['evidence'] != EVIDENCE: raise ValueError('Unreviewed relationship design')
    registry = relationships.validate_registry(registry)
    events = validate_capture(capture, registry)
    params = {'max_quote_age_ms': 5000, 'max_depth_age_ms': 5000, 'max_feed_age_ms': 5000}
    capture = event_books.reconstruct_capture(capture, **params)
    index = index_books(capture); cases = []; cache = {}; baskets = Counter(); status = Counter(); scenarios = defaultdict(Counter)
    gross_ids = set(); void_gross_ids = set(); stress_negative = set(); void_penalty_cases = 0; base_count = 0
    missing_decision = set(); decision_constraints = set(); arrival_reasons = Counter(); leg_status = Counter()
    for group in sorted(registry['groups'], key=lambda group: events[group['event_id']]['announcement_ms']):
        event = events[group['event_id']]
        for family, legs in portfolios(group):
            baskets[family] += 1
            for delay, skew, order in product(DESIGN['delays_seconds'], DESIGN['leg_skews_ms'], DESIGN['leg_orders']):
                base_count += 1; base_id = 'basket-case-'+str(base_count)
                for rate, extra in product(DESIGN['fee_rates'], DESIGN['extra_cost_per_share']):
                    result = replay_case(group, legs, index, capture.get('gaps', []), event['announcement_ms']+delay*1000,
                        skew_ms=skew, order=order, fee_rate=rate, extra_per_share=extra, floor_cache=cache)
                    result.update(id=base_id+':'+rate+':'+extra, base_case_id=base_id, event_id=group['event_id'],
                                  group_id=group['id'], family=family, delay_seconds=delay)
                    cases.append(result)
                    if len(cases) > MAX_CASES: raise ValueError('Relationship case bound')
                    status[result['status']] += 1; scenarios[rate+':'+extra][result['status']] += 1
                    for block in result['decision_blocks']:
                        if block['reason'] == 'missing_or_invalid_decision_book': missing_decision.add(base_id)
                        if block['reason'] == 'assumed_order_constraint_block': decision_constraints.add(base_id)
                    for leg in result['legs']:
                        leg_status[leg['status']] += 1
                        if leg['reason']: arrival_reasons[leg['reason']] += 1
                    if D(result['floor']['void_penalty']) > 0: void_penalty_cases += 1
                    if rate == '0' and extra == '0':
                        if result['attempted'] and D(result['floor']['ordinary_net_floor']) > 0: gross_ids.add(base_id)
                        if result['attempted'] and D(result['floor']['void_net_floor']) > 0: void_gross_ids.add(base_id)
                    if rate == '0.07' and extra == '0.005' and D(result['floor']['void_net_floor']) < 0:
                        stress_negative.add(base_id)
    if dict(baskets) != {'same_market_complete_set': 21, 'exclusive_no_pair': 67, 'exclusive_no_triple': 129}:
        raise ValueError('Relationship basket enumeration differs')
    return {'schema': 'prediction-lab/relationship-result-v1', 'cases': cases,
        'summary': {'groups': 3, 'independent_announcements': 3, 'portfolios_by_family': dict(baskets),
            'base_cases': base_count, 'scenario_cases': len(cases), 'status_counts': dict(status),
            'base_cases_missing_decision_books': len(missing_decision),
            'base_cases_blocked_by_assumed_order_constraints': len(decision_constraints),
            'scenario_leg_status_counts': dict(leg_status), 'scenario_arrival_failure_counts': dict(arrival_reasons),
            'scenario_status_counts': {key: dict(value) for key, value in sorted(scenarios.items())},
            'gross_no_cost_ordinary_candidates': len(gross_ids), 'gross_no_cost_void_candidates': len(void_gross_ids),
            'gross_ordinary_candidates_stress_negative': len(gross_ids & stress_negative),
            'gross_void_candidates_stress_negative': len(void_gross_ids & stress_negative),
            'scenario_cases_with_void_penalty': void_penalty_cases, 'certified_cases': 0,
            'filled_cases_with_unknown_certification': sum(bool(case['inventory']) for case in cases)},
        'evidence': EVIDENCE, 'fee_formula': 'ceil_per_leg(sum(quantity*rate*price*(1-price)),0.00001)',
        'token_order_semantics': 'lexical_exact_token_id_string', 'actual_fills': 0, 'real_orders': 0,
        'paid_services': False, 'profitability_established': False, 'robustness_established': False,
        'limitations': ['Conditional displayed-depth acquisition, not observed account fills.',
            'Declared historical release minute is not a verified first-public second.',
            'Rules, tick, minimums and fees are retrospective or explicit unverified assumptions.',
            'Unknown resolution/cancellation semantics prevent certification.',
            'Overlapping baskets and fee scenarios are dependent tests, not independent events.']}
