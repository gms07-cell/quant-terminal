"""Synthetic adapter checks only; no current recording outcomes are inspected."""
from contextlib import contextmanager
from copy import deepcopy
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from terminal.prediction_lab import campaign as old, campaign2 as c, window3_study, window_tape

ROOT = Path(__file__).resolve().parents[1]


def spec():
    return json.loads((ROOT / c.SPEC_PATH).read_text())


def test_preregistered_economics_and_catalogue_exactly_unchanged():
    s = c.validate_spec(spec())
    prior = json.loads((ROOT / 'research/strategy-campaign-20261129/screening/spec.json').read_text())
    assert s['design'] == prior['design'] == old.DESIGN
    assert s['catalogue'] == prior['catalogue']
    assert c.sha((ROOT / c.SPEC_PATH).read_bytes()) == c.SPEC_RAW_SHA256
    for name, digest in s['data']['economic_source_pins'].items():
        assert c.sha((ROOT / name).read_bytes()) == digest


@pytest.mark.parametrize('change', [
    lambda s: s['design'].update(quantities=['10']),
    lambda s: s['catalogue'].pop(),
    lambda s: s['data'].update(window_session='other'),
    lambda s: s.update(registered_at_utc='2026-11-29T03:00:00+00:00'),
    lambda s: s['data'].update(classification='independent_forward'),
    lambda s: s['readiness'].update(global_robustness_can_pass_in_this_batch=True)])
def test_no_post_capture_spec_changes(change):
    s = spec(); change(s)
    with pytest.raises(ValueError, match='pre-capture'):
        c.validate_spec(s)


def test_private_namespace_reuses_bytecode_without_mutating_original():
    original_loader = old.compute.__globals__['load_window']
    fake = lambda folder: {'different': True}
    rebound = c._isolated(old.compute, load_window=fake)
    assert rebound.__code__ is old.compute.__code__
    assert rebound.__globals__ is not old.compute.__globals__
    assert rebound.__globals__['load_window'] is fake
    assert old.compute.__globals__['load_window'] is original_loader
    assert rebound.__globals__['rules'] is old.rules
    assert rebound.__globals__['paired_case'] is old.paired_case


def test_v3_source_audit_wraps_original_causal_loader(tmp_path, monkeypatch):
    seen = []
    inspection = {'header': {'metadata': {'selection': {'markets': [{'id': 'm', 'station': 'RKSI',
        'city_date': '2026-11-29', 'tokens': {'YES': 'y', 'NO': 'n'}}]}}},
        'manifest': {'summary': {'selected_event': None}}}
    monkeypatch.setattr(window_tape, 'inspect_tape', lambda *a, **kw: inspection)
    rows = [{'stream': 'checkpoints', 'recorded_at': {'wall_ns': 1_000_000_000},
        'value': {'token_id': 'y', 'market_id': 'm', 'received_ms': 500}},
        {'stream': 'settings', 'recorded_at': {'wall_ns': 1_001_000_000}, 'value': {'market_id': 'm'}}]
    monkeypatch.setattr(window_tape, 'iter_rows', lambda *a: iter(rows))
    class Audit:
        def __init__(self, path, observed):
            assert observed is inspection
            seen.append('v3')
        def consume(self, row):
            seen.append(row)
        def finish(self):
            return {'status': 'synthetic_verified'}
    monkeypatch.setattr(c.window3_replay, 'SourceAudit', Audit)
    old_namespace = old.load_window.__globals__['window2_replay']
    result = c.load_window(tmp_path)
    assert seen == ['v3', *rows]
    assert result['books']['y'].at(1000) is None
    assert result['books']['y'].at(1001)['received_ms'] == 500  # No freshness rejuvenation.
    assert result['books']['y'].at(1001)['available_ms'] == 1001
    assert old.load_window.__globals__['window2_replay'] is old_namespace


def fake_inputs(tmp_path, monkeypatch, version=3):
    s = spec() if version == 3 else fallback_spec()
    data = s['data']; contract = c._contract(s); study = c._adapter(s)[0]
    for name in (contract['spec_path'], contract['freeze_path'], data['capture_spec_path'], data['selection_path']):
        target = tmp_path / name; target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((ROOT / name).read_bytes())
    folder = tmp_path / window3_study.POOL / 'sessions' / data['window_session']
    (folder / 'source').mkdir(parents=True); (folder / 'tape').mkdir()
    for name in data['capture_source_pins']:
        (folder / 'source' / Path(name).name).write_bytes((ROOT / name).read_bytes())
    capture_spec = json.loads((tmp_path / data['capture_spec_path']).read_text())
    selection = json.loads((tmp_path / data['selection_path']).read_text())
    summary = {'started_ms': c._registered_ms(s['registered_at_utc']) + 1000, 'ended_ms': 1795919000000,
        'selected_event': None}
    inspection = {'sealed': True, 'status': 'no_event', 'header': {'started_ms': summary['started_ms'],
        'metadata': {'selection': selection, 'spec': capture_spec['capture']}}, 'manifest': {'summary': summary}}
    (folder / 'spec.json').write_bytes(c.encoded(capture_spec))
    (folder / 'selection.json').write_bytes(c.encoded(selection))
    (folder / 'tape/manifest.json').write_bytes(c.encoded(inspection['manifest']))
    (folder / 'tape/header.json').write_bytes(c.encoded(inspection['header']))
    (folder / 'manifest.json').write_text('{}')
    report = {'id': data['window_session'], 'status': 'no_event', 'summary': summary,
        'tape_manifest_sha256': c.sha((folder / 'tape/manifest.json').read_bytes())}
    (folder / 'report.json').write_bytes(c.encoded(report))
    monkeypatch.setattr(c, '_pins', lambda *a: None)
    monkeypatch.setattr(study, 'verify', lambda *a: ({'status': 'no_event'}, b'{}'))
    if version == 4:
        monkeypatch.setattr(c, '_predecessor_failure', lambda *a: {'status': 'failed', 'synthetic': True})
    monkeypatch.setattr(window_tape, 'inspect_tape', lambda *a, **kw: inspection)
    monkeypatch.setattr(old, 'inspect', lambda *a: {'status': 'completed', 'result': {'data': {
        'independent_clusters': ['RKSI/2026-11-29']}}})
    return s, folder, inspection


def test_exact_sealed_inputs_admitted_and_bound(tmp_path, monkeypatch):
    s, folder, inspection = fake_inputs(tmp_path, monkeypatch)
    inspection['header']['started_ms'] += 2  # Tape construction follows controller start.
    assert c.verify_inputs(tmp_path, s) == folder
    bound = c.bind_inputs(tmp_path, s)
    assert bound['linked_news'] is None
    assert bound['independent_event_union_count'] == 1
    assert bound['untouched_forward_independent_clusters'] == 0
    assert c.verify_binding(tmp_path, s, bound) == folder
    bound['session_files']['manifest.json'] = 'a' * 64
    with pytest.raises(ValueError, match='Bound session'):
        c.verify_binding(tmp_path, s, bound)


@pytest.mark.parametrize('mutation', ['unsealed', 'started_before_freeze', 'selection', 'source', 'incomplete', 'different_cluster'])
def test_wrong_or_partial_forward_input_fails_closed(tmp_path, monkeypatch, mutation):
    s, folder, inspection = fake_inputs(tmp_path, monkeypatch)
    if mutation == 'unsealed':
        inspection['sealed'] = False
    elif mutation == 'started_before_freeze':
        inspection['header']['started_ms'] = 0
        inspection['manifest']['summary']['started_ms'] = 0
        report = json.loads((folder / 'report.json').read_text()); report['summary']['started_ms'] = 0
        (folder / 'report.json').write_bytes(c.encoded(report))
    elif mutation == 'selection':
        (folder / 'selection.json').write_text('{}')
    elif mutation == 'source':
        (folder / 'source/window3_sources.py').write_text('changed')
    elif mutation == 'incomplete':
        report = json.loads((folder / 'report.json').read_text()); report['status'] = 'running'
        (folder / 'report.json').write_bytes(c.encoded(report))
    elif mutation == 'different_cluster':
        monkeypatch.setattr(old, 'inspect', lambda *a: {'status': 'completed', 'result': {'data': {
            'independent_clusters': ['OTHER/day']}}})
    with pytest.raises(ValueError):
        c.verify_inputs(tmp_path, s)


def news(*, event=True, eligible=True, pnl='3', status='conditional_depth_diagnostic'):
    e = {'id': 'e', 'signals': {'m': 'NO'}, 'verification_status': 'official_primary',
        'original_source_verified': True, 'is_correction': False, 'is_backfill': False,
        'independent_corroboration_at_decision': False, 'announcement_ms': 1000, 'raw_corroboration_received_ms': 9000}
    ledger = {'cost_eligible_conditional_roundtrip': eligible, 'matches_current_fee_metadata': True,
        'conditional_roundtrip_pnl': pnl, 'unliquidated_shares': '0', 'fee_rate': '0', 'extra_cost_per_share': '.005',
        'minimum_checks': {k: {'status': 'both_observed_minimums_satisfied'} for k in ('entry', 'exit')}}
    case = {'event_id': 'e', 'market_id': 'm', 'case_id': 'c', 'outcome': 'NO', 'delay_seconds': 5,
        'status': status, 'ledgers': [ledger]}
    return {'run_id': 'news-test', 'result': {'events': [e] if event else [], 'cases': [case]}}


def test_missing_or_unusable_news_is_blocked_not_rejected():
    for report in (None, news(event=False), news(eligible=False), news(status='unavailable')):
        assert c.news_link_summary(report)['status'] == 'blocked_data'
        assert c.news_link_summary(report)['performance_tested'] is False


def test_news_link_never_promotes_positive_cases_or_backdates_corroboration():
    linked = c.news_link_summary(news())
    assert linked['status'] == 'linked_cost_eligible_diagnostics'
    assert linked['cost_eligible_scenarios'] == 1
    assert linked['scenarios'][0]['independent_corroboration_at_decision'] is False
    assert linked['event_availability'][0]['raw_corroboration_received_ms'] == 9000
    assert linked['promoted'] is linked['robustness_passed'] is False
    assert linked['global_first_publication_verified'] is False


@pytest.mark.parametrize('mutation', ['residual', 'minimum', 'fee', 'infinite'])
def test_numeric_news_requires_cost_and_inventory_eligibility(mutation):
    report = news(); row = report['result']['cases'][0]['ledgers'][0]
    if mutation == 'residual': row['unliquidated_shares'] = '1'
    if mutation == 'minimum': row['minimum_checks']['exit']['status'] = 'unknown'
    if mutation == 'fee': row['matches_current_fee_metadata'] = False
    if mutation == 'infinite':
        row['conditional_roundtrip_pnl'] = 'Infinity'
        with pytest.raises(ValueError): c.news_link_summary(report)
        return
    assert c.news_link_summary(report)['cost_eligible_scenarios'] == 0


def synthetic_window():
    def book(token, t):
        return {'valid': True, 'received_ms': t, 'available_ms': t + 1, 'bids': [['.49', '100']],
            'asks': [['.51', '100']], 'min_order_size': '5', 'min_order_size_unit': 'shares', 'source_sha256': 'a' * 64}
    def meta(t):
        return {'valid': True, 'observed_ms': t, 'available_ms': t + 1, 'fees_enabled': False,
            'fee_known': True, 'min_order_size': '5', 'min_order_size_unit': 'USDC'}
    return {'selection': {'markets': [{'id': 'm', 'tokens': {'YES': 'y', 'NO': 'n'}}]},
        'summary': {'started_ms': 0, 'ended_ms': 300000, 'selected_event': None},
        'books': {t: old.Index([book(t, at) for at in range(0, 300001, 1000)]) for t in ('y', 'n')},
        'settings': {'m': old.Index([meta(t) for t in range(0, 300001, 45000)])},
        'clusters': ['RKSI/2026-11-29'], 'source_proof': {'synthetic': True}, 'record_count': 1,
        'actual_informative_events': 0}


def test_synthetic_compute_preserves_all_rules_and_one_cluster(tmp_path, monkeypatch):
    legacy = tmp_path / 'output/prediction-research/prediction-20261123T154855-bf1e648a/report.json'
    legacy.parent.mkdir(parents=True); legacy.write_text('{"summaries":[]}')
    monkeypatch.setattr(c, 'verify_binding', lambda *a: tmp_path)
    monkeypatch.setattr(c, 'load_window', lambda *a: synthetic_window())
    binding = {'linked_news': None}
    result = c.compute(tmp_path, spec(), binding)
    assert {r['family'] for r in result['trials']} == set(old.FAMILIES)
    assert len(result['trials']) == 16
    assert result['summary']['independent_cluster_count'] == 1
    assert result['summary']['robust_survivors'] == result['summary']['promotions'] == 0
    assert result['data']['untouched_forward_clusters'] == 0
    assert result['robustness_gate']['passed'] is False
    assert all(not r['promoted'] and not r['robustness_passed'] for r in result['trials'])
    assert all(len(r['variants_registered']) == 18 for r in result['trials'] if r['family'] in old.rules.TAKER_FAMILIES)


def test_immutable_run_binds_before_compute_and_reproduces(tmp_path, monkeypatch):
    @contextmanager
    def writing(root):
        p = Path(root) / c.POOL; p.mkdir(parents=True, exist_ok=True); yield p
    monkeypatch.setattr(old, 'writing', writing)
    binding = {'linked_news': None, 'test': True}
    monkeypatch.setattr(c, 'bind_inputs', lambda *a: binding)
    monkeypatch.setattr(c, 'verify_binding', lambda *a: tmp_path)
    def compute(root, s, b):
        assert json.loads((tmp_path / c.POOL / 'synthetic/input-binding.json').read_text()) == binding
        return {'summary': {'actual_fills': 0}, 'binding': b}
    monkeypatch.setattr(c, 'compute', compute)
    result = c.run(tmp_path, 'synthetic', spec())
    assert result['status'] == 'completed'
    assert c.inspect(tmp_path, 'synthetic')['artifact_integrity'] == 'verified'
    assert c.reproduce(tmp_path, 'synthetic')['reproduced'] is True
    with pytest.raises(FileExistsError): c.run(tmp_path, 'synthetic', spec())
    (tmp_path / c.POOL / 'synthetic/input-binding.json').write_text('{}')
    with pytest.raises(ValueError, match='changed'): c.inspect(tmp_path, 'synthetic')


def test_source_capacity_and_shared_pool():
    assert c.POOL == old.POOL and c.POOL_CAP == 128_000_000
    assert sum(map(len, c._source_bytes().values())) + c.CONTROL_CAP + c.REPORT_CAP <= c.RUN_CAP


def fallback_spec():
    return json.loads((ROOT / 'research/strategy-campaign-20261129/forward-screen/spec-v4.json').read_text())


def test_only_two_exact_version_contracts_reuse_original_economics():
    v3, v4 = c.validate_spec(spec()), c.validate_spec(fallback_spec())
    assert len(c.CONTRACTS) == 2
    assert v3['design'] == v4['design'] == old.DESIGN
    assert v3['catalogue'] == v4['catalogue']
    assert c._adapter(v3)[0] is c.window3_study
    assert c._adapter(v4)[0] is c.window4_study
    assert c._adapter(v4)[1] is c.window4_replay
    assert c._contract(v3)['version'] == 3 and c._contract(v4)['version'] == 4
    v4['data']['window_adapter'] = 'sealed_window3_rest'
    with pytest.raises(ValueError): c.validate_spec(v4)


def test_v4_capture_sources_and_spec_frozen_without_v3_edits():
    s = fallback_spec(); contract = c._contract(s)
    assert c.sha((ROOT / contract['spec_path']).read_bytes()) == contract['raw_sha256']
    assert c.sha((ROOT / c.SPEC_PATH).read_bytes()) == c.SPEC_RAW_SHA256
    assert set(s['data']['capture_source_pins']) == {'terminal/prediction_lab/' + n for n in c.window4_study.ANALYSIS}
    for name, expected in s['data']['capture_source_pins'].items():
        assert c.sha((ROOT / name).read_bytes()) == expected
    freeze = json.loads((ROOT / contract['freeze_path']).read_text())
    assert freeze['capture_started'] is False and freeze['financial_results_inspected'] is False


@pytest.mark.parametrize('status', ['running', 'no_event', 'completed', 'cancelled'])
def test_fallback_does_not_replace_unfinished_or_successful_v3(tmp_path, monkeypatch, status):
    p = tmp_path / c.SPEC_PATH; p.parent.mkdir(parents=True); p.write_bytes((ROOT / c.SPEC_PATH).read_bytes())
    identity = spec()['data']['window_session']
    folder = tmp_path / window3_study.POOL / 'sessions' / identity; folder.mkdir(parents=True)
    (folder / 'report.json').write_text(json.dumps({'id': identity, 'status': status}))
    monkeypatch.setattr(window3_study, 'verify', lambda *a: ({'status': status}, b'manifest'))
    with pytest.raises(ValueError, match='sealed failed'):
        c._predecessor_failure(tmp_path, fallback_spec())


def test_fallback_pins_the_failed_original_attempt(tmp_path, monkeypatch):
    p = tmp_path / c.SPEC_PATH; p.parent.mkdir(parents=True); p.write_bytes((ROOT / c.SPEC_PATH).read_bytes())
    identity = spec()['data']['window_session']
    folder = tmp_path / window3_study.POOL / 'sessions' / identity; folder.mkdir(parents=True)
    (folder / 'report.json').write_text(json.dumps({'id': identity, 'status': 'failed'}))
    monkeypatch.setattr(window3_study, 'verify', lambda *a: ({'status': 'failed'}, b'failed-manifest'))
    result = c._predecessor_failure(tmp_path, fallback_spec())
    assert result == {'session_id': identity, 'status': 'failed', 'manifest_sha256': c.sha(b'failed-manifest')}
    assert c._predecessor_failure(tmp_path, spec()) is None


def test_full_v4_input_route_uses_v4_artifact_and_capture_contract(tmp_path, monkeypatch):
    s, folder, _ = fake_inputs(tmp_path, monkeypatch, version=4)
    assert c.verify_inputs(tmp_path, s) == folder
    binding = c.bind_inputs(tmp_path, s)
    assert binding['session_id'] == 'seoul-informative-window-v4-01'
    assert binding['predecessor_failure'] == {'status': 'failed', 'synthetic': True}
    assert binding['untouched_forward_independent_clusters'] == 0
    assert c.verify_binding(tmp_path, s, binding) == folder
