"""Pure conditional payout mathematics for explicitly documented relationships.

No titles are interpreted, no orders are assumed filled and no natural-language
rule interpretation is certified. Unsupported resolution/cancellation semantics
cannot turn a conditional ordinary/half-void floor into a certified payout.
"""
from copy import deepcopy
from decimal import Decimal, InvalidOperation, localcontext
from hashlib import sha256
from itertools import product
from pathlib import PurePosixPath
import json
import re

SCHEMA = 'prediction-lab/relationship-registry-v1'
MAX_GROUPS = 32
MAX_MARKETS = 12
MAX_ACTIVE_MARKETS = 3
MAX_STATES = 4096
MAX_REGISTRY_BYTES = 4_000_000
EXCEPTION_MODEL = {'void': 'independent_half', 'unknown_resolution': 'unsupported', 'cancellation': 'unsupported'}
EVIDENCE_BASES = {'retrospective_metadata', 'contemporaneous_verified', 'synthetic_fixture'}
ZERO, ONE, HALF = Decimal(0), Decimal(1), Decimal('0.5')


class RelationshipError(ValueError):
    pass


def _identifier(value, label):
    if not isinstance(value, str) or not re.fullmatch(r'[A-Za-z0-9:_-]{1,120}', value):
        raise RelationshipError('Invalid ' + label)
    return value


def _digest(value, label):
    if not isinstance(value, str) or not re.fullmatch('[a-f0-9]{64}', value):
        raise RelationshipError('Invalid ' + label)
    return value


def _quantity(value):
    # Plain finite decimal strings only: never a binary float, bool or exponent bomb.
    if not isinstance(value, str) or not re.fullmatch(r'(?:0|[1-9][0-9]{0,23})(?:\.[0-9]{1,18})?', value):
        raise RelationshipError('Inventory must be a nonnegative bounded decimal string')
    try:
        number = Decimal(value)
    except InvalidOperation as exc:
        raise RelationshipError('Invalid inventory decimal') from exc
    if not number.is_finite() or number < ZERO:
        raise RelationshipError('Invalid inventory quantity')
    return number


def _text(value):
    # Fixed-format output avoids exponent strings; no rounding of evidence.
    if value == ZERO:
        return '0'
    return format(value, 'f').rstrip('0').rstrip('.') if '.' in format(value, 'f') else format(value, 'f')


def _market(market, event_id):
    if not isinstance(market, dict):
        raise RelationshipError('Market must be an explicit identity/rule record')
    mid = _identifier(market.get('market_id'), 'market identity')
    condition = market.get('condition_id')
    if not isinstance(condition, str) or not re.fullmatch('0x[a-fA-F0-9]{64}', condition):
        raise RelationshipError('Invalid condition identity')
    for key in ('token_yes', 'token_no'):
        _identifier(market.get(key), key)
    if market['token_yes'] == market['token_no']:
        raise RelationshipError('YES and NO cannot be the same token')
    if 'event_id' in market and market['event_id'] != event_id:
        raise RelationshipError('Market event identity differs')
    rules = market.get('rules')
    if not isinstance(rules, str) or not rules.strip() or len(rules.encode()) > 100_000:
        raise RelationshipError('Full rule text is required; titles cannot establish relationships')
    if rules.strip() in {str(market.get('question', '')).strip(), str(market.get('title', '')).strip()}:
        raise RelationshipError('Title-only relationship evidence is refused')
    rule_hash = _digest(market.get('rule_sha256'), 'rule hash')
    if sha256(rules.encode('utf-8')).hexdigest() != rule_hash:
        raise RelationshipError('Rule text hash mismatch')
    evidence = market.get('evidence')
    if not isinstance(evidence, dict):
        raise RelationshipError('Rule and identity provenance is required')
    path = evidence.get('path')
    if (not isinstance(path, str) or not path or '\\' in path or PurePosixPath(path).is_absolute()
            or '..' in PurePosixPath(path).parts or '\x00' in path):
        raise RelationshipError('Evidence path must be a safe relative artifact path')
    _digest(evidence.get('sha256'), 'evidence artifact hash')
    if evidence.get('basis') not in EVIDENCE_BASES:
        raise RelationshipError('Unsupported or absent evidence provenance basis')
    for key in ('market_id', 'condition_id', 'token_yes', 'token_no', 'rule_sha256'):
        if evidence.get(key) != market.get(key):
            raise RelationshipError('Provenance identity/rule binding differs: ' + key)
    return mid


def _expected_states(relation, ids):
    """Enumerate all assignments allowed by the declared ordinary logic."""
    if not isinstance(relation, dict) or relation.get('exhaustive') is not True:
        raise RelationshipError('Ordinary state enumeration must explicitly claim exhaustive coverage')
    kind = relation.get('kind')
    if kind == 'exclusive_partition':
        return {tuple(int(i == winner) for i in range(len(ids))) for winner in range(len(ids))}
    if kind != 'logical_constraints':
        raise RelationshipError('Unsupported or title-derived relationship kind')
    constraints = relation.get('constraints')
    if not isinstance(constraints, list) or not 1 <= len(constraints) <= 32:
        raise RelationshipError('Explicit bounded logical constraints are required')
    positions = {mid: i for i, mid in enumerate(ids)}
    checks = []
    seen = set()
    for item in constraints:
        if not isinstance(item, dict):
            raise RelationshipError('Invalid logical constraint')
        typ = item.get('type')
        if typ == 'implies':
            left, right = item.get('antecedent'), item.get('consequent')
            if not isinstance(left, str) or not isinstance(right, str) or left not in positions or right not in positions or left == right:
                raise RelationshipError('Implication requires two distinct known markets')
            canonical = (typ, left, right)
            checks.append(lambda bits, a=positions[left], b=positions[right]: not bits[a] or bits[b])
        elif typ in ('at_most_one', 'at_least_one'):
            markets = item.get('markets')
            if (not isinstance(markets, list) or not 2 <= len(markets) <= len(ids)
                    or any(not isinstance(mid, str) for mid in markets)
                    or len(set(markets)) != len(markets) or not set(markets) <= set(ids)):
                raise RelationshipError('Constraint has duplicate or unknown market identities')
            indices = tuple(positions[m] for m in markets)
            canonical = (typ, *sorted(markets))
            if typ == 'at_most_one':
                checks.append(lambda bits, ix=indices: sum(bits[i] for i in ix) <= 1)
            else:
                checks.append(lambda bits, ix=indices: sum(bits[i] for i in ix) >= 1)
        else:
            raise RelationshipError('Unknown logical constraint')
        if canonical in seen:
            raise RelationshipError('Duplicate logical constraint')
        seen.add(canonical)
    expected = {bits for bits in product((0, 1), repeat=len(ids)) if all(check(bits) for check in checks)}
    if not expected:
        raise RelationshipError('Ordinary constraints are inconsistent')
    return expected


def validate_group(group):
    if not isinstance(group, dict):
        raise RelationshipError('Relationship group must be an object')
    _identifier(group.get('id'), 'relationship group identity')
    event_id = _identifier(group.get('event_id'), 'event identity')
    markets = group.get('markets')
    if not isinstance(markets, list) or not 1 <= len(markets) <= MAX_MARKETS:
        raise RelationshipError('Market roster bound')
    ids = [_market(m, event_id) for m in markets]
    universe = group.get('universe_market_ids')
    if (not isinstance(universe, list) or any(not isinstance(mid, str) for mid in universe)
            or len(universe) != len(set(universe)) or set(universe) != set(ids)):
        raise RelationshipError('Market roster differs from explicit full event universe')
    tokens = [m[k] for m in markets for k in ('token_yes', 'token_no')]
    conditions = [m['condition_id'].lower() for m in markets]
    if len(set(ids)) != len(ids) or len(set(tokens)) != len(tokens) or len(set(conditions)) != len(conditions):
        raise RelationshipError('Duplicate market, condition or token identity')
    if group.get('exception_model') != EXCEPTION_MODEL:
        raise RelationshipError('Independent half-void and unsupported exceptional states must be explicit')
    rows = group.get('ordinary_states')
    if not isinstance(rows, list) or not 1 <= len(rows) <= MAX_STATES:
        raise RelationshipError('Explicit ordinary joint-state enumeration required')
    actual = set(); state_ids = set()
    for row in rows:
        if not isinstance(row, dict):
            raise RelationshipError('Invalid joint state')
        identity = _identifier(row.get('id'), 'state identity')
        if identity in state_ids:
            raise RelationshipError('Duplicate state identity')
        state_ids.add(identity)
        yes = row.get('yes')
        if not isinstance(yes, dict) or set(yes) != set(ids):
            raise RelationshipError('Joint state must enumerate every exact market')
        if any(type(v) is not str or v not in ('0', '1') for v in yes.values()):
            raise RelationshipError('Ordinary YES payouts must be binary decimal strings')
        bits = tuple(int(yes[mid]) for mid in ids)
        if bits in actual:
            raise RelationshipError('Duplicate ordinary payout state')
        actual.add(bits)
    if actual != _expected_states(group.get('relation'), ids):
        raise RelationshipError('Ordinary enumeration is incomplete or contradicts the declared relationship')
    return deepcopy(group)


def validate_registry(registry):
    if not isinstance(registry, dict) or registry.get('schema') != SCHEMA or registry.get('max_active_markets') != MAX_ACTIVE_MARKETS:
        raise RelationshipError('Unsupported registry schema or portfolio market bound')
    try:
        raw = json.dumps(registry, allow_nan=False, sort_keys=True).encode()
    except (ValueError, TypeError) as exc:
        raise RelationshipError('Registry must be finite JSON data') from exc
    if len(raw) > MAX_REGISTRY_BYTES:
        raise RelationshipError('Registry exceeds bounded control size')
    groups = registry.get('groups')
    if not isinstance(groups, list) or not 1 <= len(groups) <= MAX_GROUPS:
        raise RelationshipError('Relationship group roster bound')
    seen_groups, seen_markets, seen_tokens, seen_conditions = set(), set(), set(), set()
    for original in groups:
        group = validate_group(original)
        if group['id'] in seen_groups:
            raise RelationshipError('Duplicate relationship group')
        seen_groups.add(group['id'])
        for m in group['markets']:
            mid, cond = m['market_id'], m['condition_id'].lower()
            if mid in seen_markets or cond in seen_conditions or any(m[k] in seen_tokens for k in ('token_yes', 'token_no')):
                raise RelationshipError('Identity is duplicated across registry groups')
            seen_markets.add(mid); seen_conditions.add(cond)
            seen_tokens.update((m['token_yes'], m['token_no']))
    return deepcopy(registry)


def _payout(markets, amounts, yes_payouts, *, ordinary_state_id, void_markets):
    total = ZERO; details = {}
    for market in markets:
        mid = market['market_id']; yes = yes_payouts[mid]; no = ONE - yes
        yq, nq = amounts.get(market['token_yes'], ZERO), amounts.get(market['token_no'], ZERO)
        paid = yq * yes + nq * no
        total += paid
        details[mid] = {'yes_payout': _text(yes), 'no_payout': _text(no),
            'yes_inventory': _text(yq), 'no_inventory': _text(nq), 'inventory_payout': _text(paid)}
    return total, {'ordinary_state_id': ordinary_state_id, 'void_market_ids': list(void_markets),
                   'market_payouts': details, 'inventory_payout': _text(total)}


def evaluate_inventory(group, inventory):
    """Bounded payout floors for actual filled balances, never intended orders.

Each held market may independently void to50/50. Projecting before overlay is
exact for a portfolio whose omitted markets carry no inventory. Unknown outcome
within known binary complementary semantics is different from unknown payout
rules or cancellation; the latter have no supported floor in this model.
"""
    group = validate_group(group)
    if not isinstance(inventory, dict):
        raise RelationshipError('Inventory must map token identity to actual filled quantity')
    owners = {m[k]: m['market_id'] for m in group['markets'] for k in ('token_yes', 'token_no')}
    if not set(inventory) <= set(owners):
        raise RelationshipError('Inventory contains unknown or mismatched token identity')
    amounts = {token: _quantity(q) for token, q in inventory.items()}
    active_ids = {owners[t] for t, q in amounts.items() if q > ZERO}
    if len(active_ids) > MAX_ACTIVE_MARKETS:
        raise RelationshipError('More than three distinct filled markets exceeds projected portfolio bound')
    markets = sorted((m for m in group['markets'] if m['market_id'] in active_ids), key=lambda m: m['market_id'])
    ids = [m['market_id'] for m in markets]
    projected = {}
    for row in sorted(group['ordinary_states'], key=lambda r: r['id']):
        key = tuple(row['yes'][mid] for mid in ids)
        projected.setdefault(key, row['id'])
    ordinary = []; voids = []
    with localcontext() as ctx:
        ctx.prec = 80
        for bits, state_id in sorted(projected.items()):
            base = dict(zip(ids, map(Decimal, bits)))
            ordinary.append(_payout(markets, amounts, base, ordinary_state_id=state_id, void_markets=[]))
            for flags in product((False, True), repeat=len(ids)):
                void_ids = [mid for mid, flag in zip(ids, flags) if flag]
                payouts = {mid: HALF if mid in void_ids else base[mid] for mid in ids}
                voids.append(_payout(markets, amounts, payouts, ordinary_state_id=state_id, void_markets=void_ids))
        ordinary_floor, ordinary_witness = min(ordinary, key=lambda row: row[0])
        void_floor, void_witness = min(voids, key=lambda row: row[0])
        binary_payouts = {m['market_id']: (ZERO if amounts.get(m['token_yes'], ZERO) >= amounts.get(m['token_no'], ZERO) else ONE) for m in markets}
        binary_floor, binary_witness = _payout(markets, amounts, binary_payouts,
            ordinary_state_id='independent_unknown_binary_outcomes', void_markets=[])
    blockers = ['unknown_resolution_payout_semantics_unsupported', 'cancellation_payout_semantics_unsupported',
                'half_void_payout_is_an_explicit_conditional_assumption',
                'declared_relationship_interpretation_not_machine_proven',
                'artifact_bytes_must_be_verified_by_the_offline_runner']
    bases = sorted({m['evidence']['basis'] for m in group['markets']})
    if 'retrospective_metadata' in bases:
        blockers.append('historical_rules_retrospective_not_point_in_time_verified')
    if 'synthetic_fixture' in bases:
        blockers.append('synthetic_rules_are_not_market_evidence')
    return {'schema': 'prediction-lab/conditional-inventory-floor-v1', 'group_id': group['id'],
        'inventory': {t: _text(q) for t, q in sorted(amounts.items())}, 'active_market_ids': ids,
        'ordinary_floor': _text(ordinary_floor), 'void_aware_floor': _text(void_floor),
        'binary_unknown_outcome_floor': _text(binary_floor),
        'ordinary_worst_state': ordinary_witness, 'void_worst_state': void_witness,
        'binary_unknown_outcome_worst_state': binary_witness,
        'ordinary_projected_states': len(projected), 'void_scenarios_evaluated': len(voids),
        'void_model': 'independent_per_market_half_payout_overlay',
        'unsupported_state_floors': {'unknown_resolution': None, 'cancellation': None},
        'certified_floor': None, 'certification_blockers': blockers,
        'classification': 'conditional_payout_floor_not_execution_or_profit',
        'actual_fills_proven_by_this_function': False, 'fees_or_costs_included': False}
