"""Read-only depth-aware basket screening; no order submission or execution claims.

All monetary arithmetic is Decimal. Returned decimal values are JSON strings.
Every YES and NO basket is a separate hypothetical scenario using the same
snapshot, never a combined portfolio or an independent realized trade.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from decimal import Decimal, InvalidOperation, ROUND_CEILING, localcontext
from functools import wraps
import itertools

ZERO = Decimal('0')
ONE = Decimal('1')


def sha_digest(value):
    return isinstance(value, str) and len(value) == 64 and all(x in '0123456789abcdef' for x in value)


def precise(function):
    @wraps(function)
    def call(*args, **kwargs):
        with localcontext() as context:
            context.prec = 60
            return function(*args, **kwargs)
    return call


def decimal(value, label='number', minimum=None, maximum=None):
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        raise ValueError(f'{label} must be a finite decimal')
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError):
        raise ValueError(f'{label} must be a finite decimal') from None
    if not number.is_finite() or len(number.as_tuple().digits) > 40 or abs(number.adjusted()) > 30:
        raise ValueError(f'{label} must be a bounded finite decimal')
    if minimum is not None and number < minimum:
        raise ValueError(f'{label} is below its minimum')
    if maximum is not None and number > maximum:
        raise ValueError(f'{label} is above its maximum')
    return number


def text(number):
    if number is None:
        return None
    return format(number, 'f')


def clock(value, label='timestamp'):
    number = decimal(value, label, ZERO, Decimal('100000000000'))
    return number


def _levels(levels, side):
    if not isinstance(levels, list) or len(levels) > 10000:
        raise ValueError('Order book levels must be a bounded list')
    parsed = []
    seen = set()
    for row in levels:
        if not isinstance(row, (list, tuple)) or len(row) != 2:
            raise ValueError('Each price level must contain price and size')
        price = decimal(row[0], 'price', ZERO, ONE)
        size = decimal(row[1], 'level size', ZERO, Decimal('1000000000000'))
        if size <= ZERO:
            raise ValueError('Order book size must be strictly positive')
        if price in seen:
            raise ValueError('Duplicate price levels cannot be counted twice')
        seen.add(price)
        parsed.append((price, size))
    return sorted(parsed, reverse=side == 'bid')


@precise
def walk_depth(levels, quantity, side='ask'):
    """Conservative partial fill at displayed levels, never beyond quoted size."""
    if side not in {'ask', 'bid'}:
        raise ValueError('Unknown order book side')
    wanted = decimal(quantity, 'quantity', ZERO, Decimal('1000000000000'))
    remaining = wanted
    legs = []
    notional = ZERO
    for price, size in _levels(levels, side):
        used = min(size, remaining)
        if used:
            notional += price * used
            legs.append({'price': text(price), 'quantity': text(used), 'notional': text(price * used)})
            remaining -= used
        if remaining == ZERO:
            break
    return {'requested_quantity': text(wanted), 'filled_quantity': text(wanted - remaining),
            'unfilled_quantity': text(remaining), 'notional': text(notional),
            'complete': remaining == ZERO, 'levels': legs}


@precise
def state_payoffs(yes_payouts, quantity='1'):
    if not isinstance(yes_payouts, list) or not 2 <= len(yes_payouts) <= 6:
        raise ValueError('State must have two through six YES payouts')
    values = [decimal(x, 'YES payout', ZERO, ONE) for x in yes_payouts]
    q = decimal(quantity, 'quantity', ZERO, Decimal('1000000000000'))
    yes = q * sum(values, ZERO)
    no = q * (Decimal(len(values)) - sum(values, ZERO))
    return {'YES': text(yes), 'NO': text(no)}


def enumerate_states(count):
    if isinstance(count, bool) or not isinstance(count, int) or not 2 <= count <= 6:
        raise ValueError('A basket must have two through six outcomes')
    states = []
    for outcomes in itertools.product((ZERO, ONE), repeat=count):
        wins = sum(outcomes, ZERO)
        kind = 'all_no' if wins == 0 else 'exactly_one' if wins == 1 else 'multiple_yes'
        values = [text(x) for x in outcomes]
        states.append({'kind': kind, 'yes_payouts': values, 'payoff_per_share': state_payoffs(values)})
    for label, values in [('uniform_void', ['0.5'] * count),
                          ('mixed_void', ['0.5'] + ['0'] * (count-1)),
                          ('mixed_void_with_winner', ['0.5', '1'] + ['0'] * (count-2))]:
        states.append({'kind': label, 'yes_payouts': values, 'payoff_per_share': state_payoffs(values)})
    return {'states': states,
            'unrestricted_terminal_lower_per_share': {'YES': '0', 'NO': '0'},
            'unresolved_redeemable_cash_now': '0', 'collateral_impairment_value_lower': '0',
            'warning': 'Diagnostic counterexamples, not an assertion that every state is allowed. NO=1-YES and collateral value require reviewed contract evidence.'}


def _valid_group(group, spec):
    reasons = []
    markets = group.get('markets')
    if not isinstance(markets, list) or not spec['universe']['minimum_markets'] <= len(markets) <= spec['universe']['maximum_markets']:
        return ['invalid_market_count']
    if group.get('augmented') is not False:
        reasons.append('augmented_status_unknown_or_true')
    asset_ids, market_ids = [], []
    for market in markets:
        if not isinstance(market, dict):
            reasons.append('invalid_market')
            continue
        market_ids.append(market.get('market_id'))
        asset_ids.extend([market.get('yes_asset_id'), market.get('no_asset_id')])
    if any(not isinstance(x, str) or not x for x in asset_ids + market_ids):
        reasons.append('missing_market_or_outcome_identifier')
    elif len(asset_ids) != len(set(asset_ids)) or len(market_ids) != len(set(market_ids)):
        reasons.append('duplicate_market_or_outcome_identifier')
    if not sha_digest(group.get('metadata_sha256')):
        reasons.append('unfrozen_metadata')
    return reasons


def _sample(group, snapshot, spec):
    """Validate all outcomes before any side/scenario is priced."""
    reasons = _valid_group(group, spec)
    parsed_books = {}
    timing = spec['timing']
    try:
        decision = clock(snapshot.get('received_at'))
        requested = clock(snapshot.get('requested_at'))
        if requested > decision:
            reasons.append('request_after_receipt')
    except ValueError:
        return {'reasons': reasons + ['invalid_sample_timestamp'], 'books': {}, 'decision': None}
    if snapshot.get('metadata_changed') is not False or snapshot.get('metadata_sha256') != group.get('metadata_sha256'):
        reasons.append('metadata_changed_or_unverified')
    if snapshot.get('errors') != []:
        reasons.append('sample_feed_errors')
    books = snapshot.get('books')
    if not isinstance(books, list):
        return {'reasons': reasons + ['invalid_books'], 'books': {}, 'decision': decision}
    timestamps = []
    for book in books:
        try:
            if not isinstance(book, dict):
                raise ValueError('Invalid book')
            asset = book.get('asset_id')
            if not isinstance(asset, str) or not asset or asset in parsed_books:
                reasons.append('duplicate_or_missing_book_identity')
                continue
            timestamp = clock(book.get('timestamp'))
            received = clock(book.get('received_at'))
            if received < requested or received > decision:
                reasons.append('book_receipt_outside_sample')
            if timestamp > received + decimal(timing['future_timestamp_tolerance_seconds']):
                reasons.append('future_exchange_timestamp')
            if decision - timestamp > decimal(timing['max_quote_age_seconds']):
                reasons.append('stale_exchange_timestamp')
            if decision - received > decimal(timing['max_receive_age_seconds']):
                reasons.append('stale_receive_timestamp')
            bids, asks = _levels(book.get('bids'), 'bid'), _levels(book.get('asks'), 'ask')
            if bids and asks and bids[0][0] >= asks[0][0]:
                reasons.append('locked_or_crossed_book')
            minimum = decimal(book.get('min_order_size'), 'minimum order size', ZERO, Decimal('1000000000000'))
            tick = decimal(book.get('tick_size'), 'tick size', ZERO, ONE)
            if tick == ZERO or minimum == ZERO:
                raise ValueError('Minimum and tick must be positive')
            if any(price % tick != ZERO for price, _ in bids + asks):
                reasons.append('off_tick_price')
            parsed_books[asset] = {'book': book, 'min_order_size': minimum, 'tick_size': tick}
            timestamps.append(timestamp)
        except (ValueError, InvalidOperation, KeyError, TypeError):
            reasons.append('invalid_book_fields')
    expected = {market[key] for market in group.get('markets', []) if isinstance(market, dict)
                for key in ('yes_asset_id', 'no_asset_id') if isinstance(market.get(key), str)}
    if set(parsed_books) != expected:
        reasons.append('incomplete_or_unexpected_outcome_books')
    if timestamps and max(timestamps) - min(timestamps) > decimal(timing['max_exchange_skew_seconds']):
        reasons.append('exchange_timestamp_skew')
    return {'reasons': sorted(set(reasons)), 'books': parsed_books, 'decision': decision}


def _fee(market, walk, decision):
    """Only explicit reviewed formulas; raw venue flags or base_fee are insufficient."""
    fee = market.get('fee_model')
    if not isinstance(fee, dict) or fee.get('verified') is not True:
        return None, 'unverified_fee_model'
    try:
        if fee.get('rule_sha256') != market.get('rule_sha256') or not market.get('rule_sha256'):
            return None, 'fee_rule_identity_mismatch'
        if not fee.get('reviewer') or not fee.get('source_url') or not sha_digest(fee.get('source_sha256')):
            return None, 'missing_fee_evidence'
        if clock(fee.get('available_at')) > decision:
            return None, 'future_fee_evidence'
        unit = decimal(fee.get('precision'), 'fee precision', ZERO, ONE)
        if unit == ZERO:
            raise ValueError('Nonpositive precision')
        model = fee.get('model')
        rate = decimal(fee.get('rate'), 'fee rate', ZERO, Decimal('10000'))
        if model not in {'zero', 'per_share', 'notional_bps'} or (model == 'zero' and rate != ZERO):
            return None, 'unsupported_fee_model'
        total = ZERO
        for level in walk['levels']:
            amount = ZERO if model == 'zero' else (decimal(level['quantity']) * rate if model == 'per_share'
                    else decimal(level['notional']) * rate / Decimal('10000'))
            total += (amount / unit).to_integral_value(rounding=ROUND_CEILING) * unit
        return total, None
    except (ValueError, TypeError, InvalidOperation):
        return None, 'invalid_fee_model'


def _audit(group, side, size, decision):
    """A supplied review is an assumption-bound contract audit, never a fill proof."""
    audit = group.get('audit')
    reasons = []
    if group.get('rules_verified') is not True:
        reasons.append('rules_unverified')
    if not isinstance(audit, dict):
        return None, None, reasons + ['contract_audit_missing']
    required = ['complete_registry', 'states_exhaustive', 'collateral_verified', 'redemption_verified']
    if side == 'NO':
        required.append('no_complement_verified')
    reasons.extend('audit_' + field + '_unverified' for field in required if audit.get(field) is not True)
    if audit.get('metadata_sha256') != group.get('metadata_sha256'):
        reasons.append('audit_metadata_mismatch')
    expected_assets = sorted(m[key] for m in group['markets'] for key in ('yes_asset_id', 'no_asset_id'))
    expected_rules = {m['market_id']: m.get('rule_sha256') for m in group['markets']}
    if audit.get('asset_ids') != expected_assets or audit.get('rule_hashes') != expected_rules:
        reasons.append('audit_asset_or_rule_registry_mismatch')
    if audit.get('settlement_market_ids') != [m['market_id'] for m in group['markets']]:
        reasons.append('audit_settlement_order_mismatch')
    if (not audit.get('reviewer') or not isinstance(audit.get('source_urls'), list)
            or not audit['source_urls'] or any(not isinstance(url, str) or not url for url in audit['source_urls'])
            or not audit.get('collateral_id')):
        reasons.append('audit_evidence_missing')
    try:
        if clock(audit.get('available_at')) > decision:
            reasons.append('future_contract_audit')
        states = audit.get('settlement_states')
        if not isinstance(states, list) or not states or len(states) > 256:
            raise ValueError('Missing bounded state list')
        values = []
        for state in states:
            if not isinstance(state, dict) or not state.get('source') or len(state.get('yes_payouts', [])) != len(group['markets']):
                raise ValueError('State must bind every market to source')
            values.append(decimal(state_payoffs(state['yes_payouts'], size)[side]))
        redemption_cost = decimal(audit.get('redemption_cost_per_basket'), 'redemption cost', ZERO, Decimal('1000000'))
        return (min(values), redemption_cost, sorted(set(reasons))) if not reasons else (None, None, sorted(set(reasons)))
    except (ValueError, TypeError, KeyError):
        return None, None, sorted(set(reasons + ['invalid_or_missing_settlement_states_or_cost']))


def _opportunity(cost, spec):
    if cost is None:
        return []
    values = []
    for rate in spec['annual_opportunity_cost_rates']:
        for days in spec['illustrative_lockup_days']:
            charge = cost * decimal(rate) * decimal(days) / Decimal('365')
            values.append({'annual_rate': rate, 'assumed_lockup_days': days,
                           'illustrative_cost': text(charge), 'actual_lockup_verified': False})
    return values


def _row(group, snapshot, prepared, side, size, stress, spec):
    reasons = list(prepared['reasons'])
    q, c = decimal(size), decimal(stress)
    decision = prepared['decision']
    row = {'group_id': group['group_id'], 'sample_id': snapshot.get('sample_id'), 'title': group.get('title', ''),
           'side': side, 'size': size, 'adverse_cost_per_share': stress,
           'decision_at': float(decision) if decision is not None else None,
           'status': 'rejected', 'reasons': reasons, 'quote_eligible': False,
           'diagnostic_edge': None, 'diagnostic_cost': None, 'quoted_acquisition_cost': None,
           'measured_acquisition_fees': None, 'adverse_cost': None,
           'fee_coverage': 'unknown', 'audited_net_lower_edge': None,
           'audited_candidate': False, 'executable_arbitrage': False,
           'audit_blockers': [], 'legs': [], 'partial_acquisition': [],
           'opportunity_cost_scenarios': [], 'persistence': [],
           'cash_benchmark_return': '0', 'realized_return': None,
           'diagnostic_assumption': 'Exactly one outcome wins; missing verified fees are excluded from the diagnostic subtotal only. Independent alternative basket, not a filled trade.'}
    if reasons:
        return row
    cost, fees, filled_total = ZERO, ZERO, ZERO
    fees_known = True
    for market in group['markets']:
        asset = market['yes_asset_id' if side == 'YES' else 'no_asset_id']
        pb = prepared['books'][asset]
        book = pb['book']
        if q < pb['min_order_size']:
            reasons.append('below_minimum_order_size')
        walk = walk_depth(book['asks'], q, 'ask')
        fee, fee_error = _fee(market, walk, decision)
        filled = decimal(walk['filled_quantity'])
        cost += decimal(walk['notional'])
        filled_total += filled
        if not walk['complete']:
            reasons.append('insufficient_ask_depth')
        if fee_error:
            fees_known = False
            row['audit_blockers'].append(fee_error)
        else:
            fees += fee
        unwind = walk_depth(book['bids'], filled, 'bid')
        unwind_fee, unwind_fee_error = _fee(market, unwind, decision)
        row['legs'].append({'market_id': market['market_id'], 'asset_id': asset,
                            'requested_quantity': size, 'filled_quantity': walk['filled_quantity'],
                            'unfilled_quantity': walk['unfilled_quantity'], 'quoted_cost': walk['notional'],
                            'fee': text(fee), 'fee_status': fee_error or 'reviewed_model',
                            'adverse_cost': text(filled*c), 'depth_levels': walk['levels'],
                            'visible_bid_unwind_proceeds': unwind['notional'],
                            'visible_bid_unwind_unfilled': unwind['unfilled_quantity'],
                            'visible_bid_unwind_fee': text(unwind_fee),
                            'visible_bid_unwind_fee_status': unwind_fee_error or 'reviewed_model'})
    stress_cost = filled_total * c
    # This is a named subtotal, not a claim that unknown fees are free.
    subtotal = cost + fees + stress_cost
    row.update(quoted_acquisition_cost=text(cost), measured_acquisition_fees=text(fees) if fees_known else None,
               known_fees_subtotal=text(fees),
               adverse_cost=text(stress_cost), diagnostic_cost=text(subtotal),
               fee_coverage='reviewed_all_legs' if fees_known else 'unknown_fees_excluded',
               worst_case_acquisition_loss=text(-subtotal),
               worst_case_loss_scope='Known acquisition cost plus modeled costs; unknown fees may make loss larger.',
               opportunity_cost_scenarios=_opportunity(subtotal, spec))
    if subtotal > decimal(spec['accounting']['max_cost_per_event']):
        reasons.append('event_capital_cap')
    # Prefix fills show the legging risk; this is not a chronological fill simulation.
    for prefix in range(1, len(row['legs'])):
        subset = row['legs'][:prefix]
        spent = sum((decimal(x['quoted_cost']) + (decimal(x['fee']) if x['fee'] is not None else ZERO)
                     + decimal(x['adverse_cost']) for x in subset), ZERO)
        proceeds = sum((decimal(x['visible_bid_unwind_proceeds']) for x in subset), ZERO)
        unwind_fees_known = all(x['visible_bid_unwind_fee'] is not None and x['fee'] is not None for x in subset)
        unwind_fees = sum((decimal(x['visible_bid_unwind_fee']) if x['visible_bid_unwind_fee'] is not None else ZERO for x in subset), ZERO)
        unwind_quantity = sum((decimal(x['filled_quantity']) - decimal(x['visible_bid_unwind_unfilled']) for x in subset), ZERO)
        row['partial_acquisition'].append({'acquired_prefix_legs': prefix,
                'acquired_quantity': text(sum((decimal(x['filled_quantity']) for x in subset), ZERO)),
                'known_spend_plus_stress': text(spent), 'zero_payoff_loss': text(-spent),
                'same_snapshot_bid_unwind_proceeds': text(proceeds),
                'same_snapshot_unwind_net': text(proceeds - unwind_fees - unwind_quantity*c - spent),
                'fee_complete': unwind_fees_known,
                'unwind_complete': all(decimal(x['visible_bid_unwind_unfilled']) == ZERO for x in subset),
                'warning': 'Hypothetical adverse prefix acquisition; same-snapshot bids are not guaranteed later unwinds. Unknown fees excluded.'})
    payoff, redemption_cost, audit_reasons = _audit(group, side, q, decision)
    row['audit_blockers'] = sorted(set(row['audit_blockers'] + audit_reasons))
    row['reasons'] = sorted(set(reasons))
    if reasons:
        return row
    row.update(status='observed', quote_eligible=True,
               assumed_exactly_one_payout=text(q if side == 'YES' else q*(len(group['markets'])-1)),
               diagnostic_edge=text((q if side == 'YES' else q*(len(group['markets'])-1)) - subtotal))
    if payoff is not None and fees_known and not row['audit_blockers']:
        net = payoff - subtotal - redemption_cost
        row.update(audited_lower_payoff=text(payoff), audited_redemption_cost=text(redemption_cost),
                   audited_net_lower_edge=text(net), audited_candidate=net > ZERO,
                   audited_scope='Conditional on supplied contract audit, fee model and simultaneous displayed sizes; no atomic fill or actual redemption is claimed.')
    return row


def _persistence(row, index, timeline, spec, cache):
    observations = []
    timing = spec['timing']
    for horizon in timing['persistence_seconds']:
        out = {'horizon_seconds': horizon, 'status': 'censored', 'reason': None,
               'sample_id': None, 'elapsed_seconds': None, 'diagnostic_edge': None,
               'positive_at_both_observations': None, 'continuous_persistence_verified': False}
        observations.append(out)
        if not row['quote_eligible']:
            out['reason'] = 'entry_quote_rejected'
            continue
        decision = clock(row['decision_at'])
        due = decision + decimal(horizon)
        upper = due + decimal(timing['persistence_tolerance_seconds'])
        last = decision
        selected = None
        for later_index in range(index+1, len(timeline)):
            later = timeline[later_index]
            stamp = later['prepared']['decision']
            if stamp is None:
                out['reason'] = 'intervening_invalid_timestamp'
                break
            if stamp <= decision:
                continue
            if stamp - last > decimal(timing['max_observation_gap_seconds']):
                out['reason'] = 'observation_gap'
                break
            if later['prepared']['reasons']:
                out['reason'] = 'intervening_invalid_book_or_metadata'
                break
            last = stamp
            if stamp >= due:
                if stamp > upper:
                    out['reason'] = 'no_observation_in_horizon_window'
                else:
                    selected = later_index
                break
        if selected is None:
            out['reason'] = out['reason'] or 'observation_window_not_reached'
            continue
        target = cache[(selected, row['side'], row['size'], row['adverse_cost_per_share'])]
        if not target['quote_eligible']:
            out['reason'] = 'later_quote_or_depth_rejected'
            continue
        out.update(status='observed', reason=None, sample_id=target['sample_id'],
                   elapsed_seconds=float(clock(target['decision_at'])-decision), diagnostic_edge=target['diagnostic_edge'],
                   positive_at_both_observations=decimal(row['diagnostic_edge']) > ZERO and decimal(target['diagnostic_edge']) > ZERO)
    return observations


def _summarize(rows, spec):
    result = []
    for side, size, stress in itertools.product(('YES', 'NO'), spec['sizes'], spec['adverse_cost_per_acquired_share']):
        sample = [r for r in rows if r['side'] == side and r['size'] == size and r['adverse_cost_per_share'] == stress]
        observed = [r for r in sample if r['quote_eligible']]
        persistence = {}
        for lag in spec['timing']['persistence_seconds']:
            points = [p for r in sample for p in r['persistence'] if p['horizon_seconds'] == lag]
            persistence[str(lag)] = {'observed': sum(p['status']=='observed' for p in points),
                                     'censored': sum(p['status']=='censored' for p in points),
                                     'positive_at_both_observations': sum(p['positive_at_both_observations'] is True for p in points)}
        result.append({'side': side, 'size': size, 'adverse_cost_per_share': stress,
                       'observation_count': len(sample), 'quote_eligible_count': len(observed),
                       'diagnostic_positive_count': sum(decimal(r['diagnostic_edge']) > ZERO for r in observed),
                       'audited_candidate_count': sum(r['audited_candidate'] for r in sample),
                       'rejected_count': len(sample)-len(observed),
                       'mean_diagnostic_edge': text(sum((decimal(r['diagnostic_edge']) for r in observed),ZERO)/len(observed)) if observed else None,
                       'rejection_reasons': dict(Counter(reason for r in sample for reason in r['reasons'])),
                       'audit_blockers': dict(Counter(reason for r in observed for reason in r['audit_blockers'])),
                       'persistence': persistence,
                       'denominator_warning': 'Repeated snapshots and alternative sizes/costs are not independent trades; mean edge is conditional on accepted quotes.'})
    return result


@precise
def evaluate(universe, snapshots, spec):
    """Offline deterministic analysis. No I/O, credentials or trading operations."""
    if not isinstance(universe, dict) or universe.get('schema_version') != 1:
        raise ValueError('Unknown universe schema')
    if not isinstance(spec, dict) or spec.get('schema_version') != 1:
        raise ValueError('Unknown study specification')
    groups = universe.get('groups')
    if not isinstance(groups,list) or len(groups) > spec['universe']['maximum_groups']:
        raise ValueError('Universe groups exceed the frozen limit')
    identifiers = [g.get('group_id') for g in groups if isinstance(g, dict)]
    if len(identifiers) != len(groups) or any(not isinstance(x,str) or not x for x in identifiers) or len(set(identifiers)) != len(identifiers):
        raise ValueError('Groups must have unique nonempty identifiers')
    if not isinstance(snapshots,list) or len(snapshots)>1000:
        raise ValueError('A study accepts at most 1000 snapshots; split larger collections into separately frozen study windows')
    identities = set()
    by_group = defaultdict(list)
    indexed_groups = {g['group_id']:g for g in groups}
    for snapshot in snapshots:
        if not isinstance(snapshot,dict) or snapshot.get('group_id') not in indexed_groups:
            raise ValueError('Snapshot references an unknown group')
        sample_id=snapshot.get('sample_id')
        if not isinstance(sample_id,(str,int)) or isinstance(sample_id,bool):
            raise ValueError('Snapshot needs a sample identifier')
        identity=(snapshot['group_id'],sample_id)
        if identity in identities:
            raise ValueError('Duplicate group/sample identity')
        identities.add(identity)
        group=indexed_groups[snapshot['group_id']]
        by_group[group['group_id']].append({'snapshot':snapshot,'prepared':_sample(group,snapshot,spec)})
    rows=[]
    with localcontext() as ctx:
        ctx.prec=60
        for group in groups:
            timeline=by_group[group['group_id']]
            # Preserve invalid observations in acquisition order: they censor later comparisons.
            valid_times=[t['prepared']['decision'] for t in timeline if t['prepared']['decision'] is not None]
            if any(b<=a for a,b in zip(valid_times,valid_times[1:])):
                raise ValueError('Per-group observations must have strictly increasing receive times')
            cache={}
            for i,item in enumerate(timeline):
                for side,size,stress in itertools.product(('YES','NO'),spec['sizes'],spec['adverse_cost_per_acquired_share']):
                    row=_row(group,item['snapshot'],item['prepared'],side,size,stress,spec)
                    cache[(i,side,size,stress)]=row
                    rows.append(row)
            for (i,side,size,stress),row in cache.items():
                row['persistence']=_persistence(row,i,timeline,spec,cache)
        summaries=_summarize(rows,spec)
    states=[{'group_id':g['group_id'],**enumerate_states(len(g['markets']))} for g in groups
            if isinstance(g.get('markets'),list) and 2<=len(g['markets'])<=6]
    return {'rows':rows,'summaries':summaries,
            'coverage':{'groups':len(groups),'samples':len(snapshots),'scenario_rows':len(rows),
                        'quote_eligible_rows':sum(r['quote_eligible'] for r in rows),
                        'diagnostic_positive_rows':sum(r['diagnostic_edge'] is not None and decimal(r['diagnostic_edge'])>ZERO for r in rows),
                        'audited_candidate_rows':sum(r['audited_candidate'] for r in rows),
                        'executable_arbitrage_claims':0},
            'payoff_audits':states,
            'checks':[{'name':'no_execution_or_realized_return_claims','passed':all(r['executable_arbitrage'] is False and r['realized_return'] is None for r in rows)},
                      {'name':'audited_candidates_require_quote_and_all_audit_gates','passed':all(not r['audited_candidate'] or (r['quote_eligible'] and not r['audit_blockers'] and r['audited_net_lower_edge'] is not None) for r in rows)}],
            'limitations':list(spec.get('limitations',[])) + ['Study safety bound: at most 1000 frozen group snapshots per run.','Rule, fee and state audits are external reviewed inputs; software cannot prove a human contract interpretation.']}
