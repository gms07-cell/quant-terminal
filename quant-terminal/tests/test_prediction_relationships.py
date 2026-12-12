"""Adversarial payout/identity checks, with synthetic contracts only."""
from copy import deepcopy
from decimal import Decimal
from hashlib import sha256
from itertools import product

import pytest

from terminal.prediction_lab import relationships as r


def market(mid, index=1):
    rules = 'A synthetic binary contract with explicitly declared YES and NO payout semantics. '
    rules += 'This text is a fixture, not independently authenticated market evidence: ' + mid
    m = {'market_id': mid, 'condition_id': '0x' + format(index, '064x'),
         'token_yes': mid + '_YES', 'token_no': mid + '_NO', 'rules': rules,
         'rule_sha256': sha256(rules.encode()).hexdigest(), 'question': 'Will ' + mid + ' occur?'}
    m['evidence'] = {k: m[k] for k in ('market_id', 'condition_id', 'token_yes', 'token_no', 'rule_sha256')}
    m['evidence'].update(path='synthetic/fixture.json', sha256='a' * 64, basis='synthetic_fixture')
    return m


def partition(n=3):
    markets = [market(chr(65+i), i+1) for i in range(n)]
    ids = [m['market_id'] for m in markets]
    return {'id': 'partition', 'event_id': 'synthetic_event',
        'universe_market_ids': ids,
        'relation': {'kind': 'exclusive_partition', 'exhaustive': True}, 'markets': markets,
        'ordinary_states': [{'id': 'winner_' + winner, 'yes': {mid: str(int(mid == winner)) for mid in ids}} for winner in ids],
        'exception_model': deepcopy(r.EXCEPTION_MODEL)}


def implication():
    g = partition(2)
    g['relation'] = {'kind': 'logical_constraints', 'exhaustive': True,
        'constraints': [{'type': 'implies', 'antecedent': 'A', 'consequent': 'B'}]}
    g['ordinary_states'] = [{'id': 'state_' + ''.join(bits), 'yes': dict(zip(('A', 'B'), bits))}
        for bits in (('0', '0'), ('0', '1'), ('1', '1'))]
    return g


def registry(g=None):
    return {'schema': r.SCHEMA, 'max_active_markets': 3, 'groups': [g or partition()]}


def test_independent_void_breaks_implication_hedge():
    result = r.evaluate_inventory(implication(), {'A_NO': '10', 'B_YES': '10'})
    assert result['ordinary_floor'] == '10'
    assert result['void_aware_floor'] == '5'
    assert len(result['void_worst_state']['void_market_ids']) == 1
    assert result['binary_unknown_outcome_floor'] == '0'
    assert result['certified_floor'] is None


def test_exclusive_no_pair_is_not_protected_against_one_market_void():
    result = r.evaluate_inventory(partition(), {'A_NO': '10', 'B_NO': '10'})
    assert result['ordinary_floor'] == '10'
    assert result['void_aware_floor'] == '5'
    assert len(result['void_worst_state']['void_market_ids']) == 1
    assert result['void_worst_state']['inventory_payout'] == '5'


def test_exclusive_no_triple_void_floor_uses_independent_overlays():
    result = r.evaluate_inventory(partition(5), {'A_NO': '10', 'B_NO': '10', 'C_NO': '10'})
    assert result['ordinary_floor'] == '20'
    assert result['void_aware_floor'] == '10'
    assert len(result['void_worst_state']['void_market_ids']) == 2


@pytest.mark.parametrize('yes,no,expected', [('10', '10', '10'), ('10', '3', '3'), ('0', '7.5', '0'), ('0.000000000000000001', '1', '0.000000000000000001')])
def test_same_market_binary_conservation_including_unknown_outcome(yes, no, expected):
    result = r.evaluate_inventory(partition(), {'A_YES': yes, 'A_NO': no})
    assert result['ordinary_floor'] == result['void_aware_floor'] == result['binary_unknown_outcome_floor'] == expected
    for name in ('ordinary_worst_state', 'void_worst_state', 'binary_unknown_outcome_worst_state'):
        if result[name]['market_payouts']:
            row = result[name]['market_payouts']['A']
            assert Decimal(row['yes_payout']) + Decimal(row['no_payout']) == 1


def test_actual_partial_inventory_is_evaluated_after_each_leg():
    group = implication()
    first = r.evaluate_inventory(group, {'A_NO': '10'})
    second = r.evaluate_inventory(group, {'A_NO': '10', 'B_YES': '2'})
    intended_full = r.evaluate_inventory(group, {'A_NO': '10', 'B_YES': '10'})
    assert first['ordinary_floor'] == first['void_aware_floor'] == '0'
    assert second['ordinary_floor'] == '2' and second['void_aware_floor'] == '1'
    assert intended_full['ordinary_floor'] == '10'
    assert second['inventory']['B_YES'] == '2'


def test_unknown_resolution_and_cancellation_are_not_binary_outcome_uncertainty():
    result = r.evaluate_inventory(partition(), {'A_YES': '9', 'A_NO': '9'})
    assert result['binary_unknown_outcome_floor'] == '9'
    assert result['unsupported_state_floors'] == {'unknown_resolution': None, 'cancellation': None}
    assert result['certified_floor'] is None
    assert 'unknown_resolution_payout_semantics_unsupported' in result['certification_blockers']
    assert 'cancellation_payout_semantics_unsupported' in result['certification_blockers']


def test_retrospective_rules_never_certify_current_historical_floor():
    g = partition()
    for m in g['markets']: m['evidence']['basis'] = 'retrospective_metadata'
    result = r.evaluate_inventory(g, {'A_NO': '10', 'B_NO': '10'})
    assert 'historical_rules_retrospective_not_point_in_time_verified' in result['certification_blockers']
    assert result['certified_floor'] is None
    for m in g['markets']: m['evidence']['basis'] = 'contemporaneous_verified'
    assert r.evaluate_inventory(g, {'A_NO': '10', 'B_NO': '10'})['certified_floor'] is None


@pytest.mark.parametrize('change', [
    lambda g: g['ordinary_states'].pop(),
    lambda g: g['ordinary_states'][0]['yes'].pop('C'),
    lambda g: g['ordinary_states'][0]['yes'].update(B='1'),
    lambda g: g['ordinary_states'].append(deepcopy(g['ordinary_states'][0])),
    lambda g: g['relation'].update(exhaustive=False),
    lambda g: g['relation'].update(kind='similar_titles'),
    lambda g: g['exception_model'].update(void='synchronized_half'),
    lambda g: g['exception_model'].update(unknown_resolution='half'),
    lambda g: g['exception_model'].pop('cancellation')])
def test_incomplete_or_nonsensical_state_models_fail_closed(change):
    g = partition(); change(g)
    with pytest.raises(r.RelationshipError): r.validate_registry(registry(g))
    with pytest.raises(r.RelationshipError): r.evaluate_inventory(g, {'A_NO': '1'})


@pytest.mark.parametrize('value', ['-1', '0.5', '2', 'NaN', 0, 1.0, True, None])
def test_nonbinary_ordinary_payouts_rejected(value):
    g = partition(); g['ordinary_states'][0]['yes']['A'] = value
    with pytest.raises(r.RelationshipError): r.validate_registry(registry(g))


@pytest.mark.parametrize('quantity', ['-1', 'NaN', 'Infinity', '1e100000', '', '0.0000000000000000001', 1, 1.0, True, Decimal('1')])
def test_inventory_requires_nonnegative_bounded_decimal_strings(quantity):
    with pytest.raises(r.RelationshipError): r.evaluate_inventory(partition(), {'A_NO': quantity})


def test_unknown_tokens_and_too_many_held_markets_rejected():
    with pytest.raises(r.RelationshipError): r.evaluate_inventory(partition(), {'UNKNOWN': '1'})
    with pytest.raises(r.RelationshipError): r.evaluate_inventory(partition(), {'UNKNOWN': '0'})
    with pytest.raises(r.RelationshipError): r.evaluate_inventory(partition(5), {k + '_NO': '1' for k in 'ABCD'})
    result = r.evaluate_inventory(partition(5), {k + '_NO': ('1' if k in 'ABC' else '0') for k in 'ABCDE'})
    assert result['active_market_ids'] == ['A', 'B', 'C']


@pytest.mark.parametrize('key', ['market_id', 'condition_id', 'token_yes', 'token_no', 'rule_sha256'])
def test_identity_and_rule_provenance_must_match(key):
    g = partition(); g['markets'][0]['evidence'][key] = 'different'
    with pytest.raises(r.RelationshipError): r.validate_registry(registry(g))


@pytest.mark.parametrize('kind', ['title', 'missing_rules', 'hash', 'missing_evidence', 'missing_source_hash', 'unknown_basis', 'unsafe_path'])
def test_rule_and_artifact_provenance_gates(kind):
    g = partition(); m = g['markets'][0]
    if kind == 'title':
        m['rules'] = m['question']; m['rule_sha256'] = sha256(m['rules'].encode()).hexdigest()
        m['evidence']['rule_sha256'] = m['rule_sha256']
    if kind == 'missing_rules': m.pop('rules')
    if kind == 'hash': m['rules'] += ' altered'
    if kind == 'missing_evidence': m.pop('evidence')
    if kind == 'missing_source_hash': m['evidence'].pop('sha256')
    if kind == 'unknown_basis': m['evidence']['basis'] = 'guessed_from_title'
    if kind == 'unsafe_path': m['evidence']['path'] = '../outside.json'
    with pytest.raises(r.RelationshipError): r.validate_registry(registry(g))


def test_duplicate_market_token_and_condition_identity_rejected():
    for key in ('market_id', 'condition_id', 'token_yes', 'token_no'):
        g = partition()
        g['markets'][1][key] = g['markets'][0][key]
        g['markets'][1]['evidence'][key] = g['markets'][0][key]
        with pytest.raises(r.RelationshipError): r.validate_registry(registry(g))
    reg = registry(); second = deepcopy(reg['groups'][0]); second['id'] = 'different_group'
    reg['groups'].append(second)
    with pytest.raises(r.RelationshipError): r.validate_registry(reg)


def test_projection_keeps_outside_winner_state_and_bounds_void_scenarios():
    g = partition(12)
    result = r.evaluate_inventory(g, {'A_NO': '2', 'B_NO': '3', 'C_NO': '4'})
    assert result['ordinary_projected_states'] == 4
    assert result['void_scenarios_evaluated'] == 32
    assert result['ordinary_floor'] == '5'
    assert result['void_aware_floor'] == '2.5'


def test_empty_inventory_is_zero_without_certification():
    result = r.evaluate_inventory(partition(), {})
    assert result['ordinary_floor'] == result['void_aware_floor'] == result['binary_unknown_outcome_floor'] == '0'
    assert result['active_market_ids'] == [] and result['void_scenarios_evaluated'] == 1
    assert result['certified_floor'] is None


def test_evaluation_and_validation_are_pure_and_reproducible():
    g = implication(); inv = {'A_NO': '10.125', 'B_YES': '2.333333333333333333'}
    before_g, before_i = deepcopy(g), deepcopy(inv)
    first = r.evaluate_inventory(g, inv); second = r.evaluate_inventory(g, inv)
    assert first == second and g == before_g and inv == before_i
    validated = r.validate_registry(registry(g)); validated['groups'][0]['markets'][0]['rules'] = 'changed'
    assert g == before_g
    assert first['ordinary_floor'] == '2.333333333333333333'
    assert first['void_aware_floor'] == '1.1666666666666666665'


def test_implication_states_must_include_every_ordinary_possibility():
    g = implication(); g['ordinary_states'].pop(0)
    with pytest.raises(r.RelationshipError): r.validate_registry(registry(g))


def test_pruned_market_and_state_cannot_fake_an_exhaustive_basket():
    g = partition(3)
    g['markets'].pop()
    g['ordinary_states'].pop()
    for row in g['ordinary_states']: row['yes'].pop('C')
    with pytest.raises(r.RelationshipError, match='full event universe'):
        r.validate_registry(registry(g))
    g = implication(); g['ordinary_states'][0]['yes'] = {'A': '1', 'B': '0'}
    with pytest.raises(r.RelationshipError): r.validate_registry(registry(g))


def test_explicit_exclusivity_constraints_equal_partition_when_combined():
    g = partition(3)
    g['relation'] = {'kind': 'logical_constraints', 'exhaustive': True, 'constraints': [
        {'type': 'at_most_one', 'markets': ['A', 'B', 'C']}, {'type': 'at_least_one', 'markets': ['A', 'B', 'C']}]}
    result = r.evaluate_inventory(g, {'A_NO': '10', 'B_NO': '10'})
    assert result['ordinary_floor'] == '10' and result['void_aware_floor'] == '5'
