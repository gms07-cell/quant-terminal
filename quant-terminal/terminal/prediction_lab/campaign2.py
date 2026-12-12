"""Prospective v3 tape adapter for the unchanged, frozen campaign-v1 economics.

This module never mutates v1 globals or source. New observations from the same
station/day are not a new independent event or an untouched forward holdout.
"""
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal as D
import gzip
import json
from pathlib import Path
from types import FunctionType

from . import campaign as original, window3_replay, window3_study, window_tape
from . import window4_replay, window4_study

POOL = original.POOL  # One shared128MB pool, not another storage allowance.
POOL_CAP = original.POOL_CAP
RUN_CAP = original.RUN_CAP
CONTROL_CAP = original.CONTROL_CAP
REPORT_CAP = original.REPORT_CAP
SOURCES = tuple(dict.fromkeys((*original.SOURCES, *window3_study.ANALYSIS, *window4_study.ANALYSIS, 'campaign2.py')))
SPEC_RAW_SHA256 = '6a7ead549b0a3ea41113ecdeb758e2da474984ebb380e71b115a556162700a56'
SPEC_CANONICAL_SHA256 = '829683cbb938ac732c38e299e8727e2708dbbd7978f5beeecf937f042e0d8260'
SPEC_PATH = 'research/strategy-campaign-20261129/forward-screen/spec.json'
FREEZE_PATH = 'research/strategy-campaign-20261129/forward-screen/SPEC_FREEZE.json'
CONTRACTS = {SPEC_CANONICAL_SHA256: {'version': 3, 'spec_path': SPEC_PATH,
    'raw_sha256': SPEC_RAW_SHA256, 'freeze_path': FREEZE_PATH},
    '4c3f60a4ea38eb26c8971fefe57a435376f6936649b611e86382015a20dfa701': {
        'version': 4, 'spec_path': 'research/strategy-campaign-20261129/forward-screen/spec-v4.json',
        'raw_sha256': 'ff12642ce6693bf93e0681585b590c87dab725f6faaf5559a55aa57754fcd5e7',
        'freeze_path': 'research/strategy-campaign-20261129/forward-screen/SPEC_FREEZE_V4.json'}}
encoded, sha, read, write = original.encoded, original.sha, original.read, original.write
safe, identifier, roster = original.safe, original.identifier, original.roster


def _isolated(function, **replacements):
    """Keep the reviewed bytecode; replace adapters in a private globals map."""
    namespace = dict(function.__globals__)
    namespace.update(replacements)
    result = FunctionType(function.__code__, namespace, function.__name__, function.__defaults__, function.__closure__)
    result.__kwdefaults__ = function.__kwdefaults__
    return result


def validate_spec(spec):
    _contract(spec)
    # Reuse the original structural/economic validator without changing its globals.
    shadow = json.loads(encoded(spec))
    shadow['schema'] = 'prediction-lab/strategy-campaign-v1'
    shadow['data'].update(window_adapter='sealed_window2_rest', classification='reused_development')
    original.validate_spec(shadow)
    return json.loads(encoded(spec))


def _contract(spec):
    if len(encoded(spec)) > 500_000 or sha(encoded(spec)) not in CONTRACTS:
        raise ValueError('Prospective specification differs from the pre-capture economic freeze')
    return CONTRACTS[sha(encoded(spec))]


def _adapter(spec):
    version = _contract(spec)['version']
    if version == 3:
        from . import window3_capture
        return window3_study, window3_replay, window3_capture
    if version == 4:
        from . import window4_capture
        return window4_study, window4_replay, window4_capture
    raise ValueError('Unreviewed capture adapter')


def _pins(root, pins):
    if not isinstance(pins, dict) or not 1 <= len(pins) <= 64:
        raise ValueError('Input pin roster bound')
    import re
    for name, digest in pins.items():
        if (Path(name).is_absolute() or '..' in Path(name).parts
                or not re.fullmatch('[a-f0-9]{64}', digest)):
            raise ValueError('Unsafe input pin')
        if sha(read(Path(root) / name, 16_000_000)) != digest:
            raise ValueError('Pinned input changed: ' + name)


def _registered_ms(value):
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        raise ValueError('Registration must be timezone aware')
    return int(dt.timestamp() * 1000)


def _predecessor_failure(root, spec):
    """The additive fallback cannot replace a successful or unfinished v3 input."""
    if _contract(spec)['version'] == 3:
        return None
    original_spec = json.loads(read(Path(root) / SPEC_PATH))
    if sha(read(Path(root) / SPEC_PATH)) != SPEC_RAW_SHA256:
        raise ValueError('Original prospective contract changed')
    identity = original_spec['data']['window_session']
    folder = safe(Path(root) / window3_study.POOL / 'sessions' / identity)
    manifest, body = window3_study.verify(folder, 'session', identity)
    report = json.loads(read(folder / 'report.json'))
    if manifest.get('status') != 'failed' or report.get('status') != 'failed' or report.get('id') != identity:
        raise ValueError('Fallback requires the original sealed failed v3 attempt')
    return {'session_id': identity, 'manifest_sha256': sha(body), 'status': 'failed'}


def verify_inputs(root, spec):
    """Require exact preselected normal capture, fully sealed with source proof."""
    spec = validate_spec(spec)
    data = spec['data']
    contract = _contract(spec)
    study, _, capture = _adapter(spec)
    _predecessor_failure(root, spec)
    _pins(root, data['input_pins'])
    _pins(root, data['economic_source_pins'])
    _pins(root, data['capture_source_pins'])
    if set(data['capture_source_pins']) != {'terminal/prediction_lab/' + n for n in study.ANALYSIS}:
        raise ValueError('Capture source roster differs')
    if sha(read(Path(root) / contract['spec_path'])) != contract['raw_sha256']:
        raise ValueError('Original prospective specification changed')
    freeze = json.loads(read(Path(root) / contract['freeze_path']))
    if (freeze.get('spec_sha256') != contract['raw_sha256'] or freeze.get('capture_started') is not False
            or freeze.get('financial_results_inspected') is not False
            or freeze.get('normal_session_id') != data['window_session']):
        raise ValueError('Pre-capture freeze evidence mismatch')
    capture_spec = json.loads(read(Path(root) / data['capture_spec_path']))
    selection = json.loads(read(Path(root) / data['selection_path']))
    if (sha(encoded(capture_spec)) != data['capture_spec_canonical_sha256']
            or sha(encoded(selection)) != data['selection_canonical_sha256']):
        raise ValueError('Capture/selection canonical hash differs')
    study.validate_spec(capture_spec)
    if (capture_spec['capture'] != capture.CAPTURE_SPEC or capture_spec.get('prospective_session_id') != data['window_session']):
        raise ValueError('Only the specified normal capture is admitted')
    folder = safe(Path(root) / study.POOL / 'sessions' / identifier(data['window_session']))
    # Missing manifest is deliberately an unavailable input, never a partial screen.
    manifest, _ = study.verify(folder, 'session', data['window_session'])
    report = json.loads(read(folder / 'report.json'))
    session_spec = json.loads(read(folder / 'spec.json'))
    session_selection = json.loads(read(folder / 'selection.json'))
    if session_spec != capture_spec or session_selection != selection:
        raise ValueError('Sealed capture differs from prospective source/selection specification')
    if (report.get('id') != data['window_session'] or report.get('status') not in ('completed', 'no_event')
            or manifest.get('status') != report['status']):
        raise ValueError('Sealed completed/no-event input required')
    for name, digest in data['capture_source_pins'].items():
        if sha(read(folder / 'source' / Path(name).name, 2_000_000)) != digest:
            raise ValueError('Capture source snapshot differs from pre-capture pin: ' + name)
    inspection = window_tape.inspect_tape(folder / 'tape', verify=False)
    if (not inspection['sealed'] or inspection['status'] != report['status']
            or inspection['header']['metadata']['selection'] != selection
            or inspection['header']['metadata']['spec'] != capture_spec['capture']
            or inspection['manifest']['summary'] != report['summary']
            or sha(read(folder / 'tape/manifest.json')) != report['tape_manifest_sha256']):
        raise ValueError('Sealed tape and session evidence disagree')
    start = inspection['manifest']['summary']['started_ms']
    # The controller stamps its start just before constructing the tape writer;
    # these separately sampled clocks need not have the same millisecond.
    if (not start <= inspection['header']['started_ms'] <= report['summary']['ended_ms']
            or max(_registered_ms(spec['registered_at_utc']), _registered_ms(freeze['frozen_at_utc'])) >= start):
        raise ValueError('Campaign registration must precede capture start')
    prior = original.inspect(root, data['prior_campaign_id'])
    expected_clusters = sorted({str(m['station']) + '/' + str(m['city_date']) for m in selection['markets']})
    if (prior.get('status') != 'completed' or expected_clusters != prior['result']['data']['independent_clusters']
            or len(expected_clusters) != 1):
        raise ValueError('Prior reference does not establish the exact reused station/date cluster')
    return folder


def load_window(folder, replay=window3_replay):
    """Original causal REST loader, using the pinned source-body interpretation."""
    if replay not in (window3_replay, window4_replay):
        raise ValueError('Unreviewed replay adapter')
    return _isolated(original.load_window, window2_replay=replay)(folder)


def _news_report(root, spec, news_run_id, session_manifest):
    if news_run_id is None:
        return None
    study, _, _ = _adapter(spec)
    version = _contract(spec)['version']
    identifier(news_run_id)
    folder = safe(Path(root) / study.POOL / 'runs' / news_run_id)
    study.verify(folder, 'run', news_run_id)
    if read(folder / 'session-manifest.json') != session_manifest:
        raise ValueError('Linked news run refers to another session manifest')
    if json.loads(read(folder / 'spec.json')) != json.loads(read(Path(root) / spec['data']['capture_spec_path'])):
        raise ValueError('Linked news run changed capture/news design')
    for name, digest in spec['data']['capture_source_pins'].items():
        if sha(read(folder / 'source' / Path(name).name, 2_000_000)) != digest:
            raise ValueError('Linked news source differs from pre-capture pin')
    report = study.inspect(root, news_run_id)
    if (report.get('schema') != f'prediction-lab/window-run-v{version}' or report.get('run_id') != news_run_id
            or report.get('session_id') != spec['data']['window_session'] or report.get('status') != 'completed'
            or report.get('real_orders') != 0 or report.get('paid_services') is not False
            or report.get('actual_fills') != 0):
        raise ValueError('Only the completed exact-session offline news analysis can be linked')
    return report


def bind_inputs(root, spec, news_run_id=None):
    """Construct a deterministic pre-computation binding; caller writes it once."""
    folder = verify_inputs(root, spec)
    manifest = read(folder / 'manifest.json')
    linked = _news_report(root, spec, news_run_id, manifest)
    pins = {n: sha(read(folder / n)) for n in ('manifest.json', 'tape/manifest.json', 'tape/header.json', 'spec.json', 'selection.json', 'report.json')}
    news = None
    if linked is not None:
        news_folder = Path(root) / window3_study.POOL / 'runs' / news_run_id
        news = {'run_id': news_run_id, 'manifest_sha256': sha(read(news_folder / 'manifest.json')),
                'report_index_sha256': sha(read(news_folder / 'report.json')),
                'result_sha256': sha(encoded(linked['result']))}
    return {'schema': 'prediction-lab/campaign2-input-binding-v1', 'session_id': spec['data']['window_session'],
            'spec_canonical_sha256': sha(encoded(spec)), 'session_files': pins, 'linked_news': news,
            'predecessor_failure': _predecessor_failure(root, spec),
            'prior_campaign_id': spec['data']['prior_campaign_id'],
            'independent_event_union_count': 1, 'untouched_forward_independent_clusters': 0}


def verify_binding(root, spec, binding):
    linked = binding.get('linked_news')
    actual = bind_inputs(root, spec, linked['run_id'] if linked else None)
    if actual != binding:
        raise ValueError('Bound session or linked news input changed')
    return safe(Path(root) / window3_study.POOL / 'sessions' / spec['data']['window_session'])


def news_link_summary(report):
    """Only validated cost-eligible round trips contribute numeric evidence."""
    base = {'family': 'news_immediate', 'adapter': 'linked_separately_frozen_window3_news',
            'status': 'blocked_data', 'performance_tested': False, 'robustness_passed': False, 'promoted': False,
            'actual_fills': 0, 'new_rule_or_independent_trial': False,
            'reason': 'No separately sealed exact-session news analysis was bound before this screen.'}
    if report is None:
        return base
    if report.get('schema') == 'prediction-lab/window-run-v4':
        base['adapter'] = 'linked_separately_frozen_window4_news'
    result = report['result']; events = result.get('events', []); cases = result.get('cases', [])
    event_by_id = {e['id']: e for e in events}
    if len(event_by_id) != len(events):
        raise ValueError('Duplicate linked news event identities')
    eligible = []
    signal_cases = 0
    for case in cases:
        event = event_by_id.get(case.get('event_id'))
        if (event is None or event.get('original_source_verified') is not True
                or event.get('is_correction') is not False or event.get('is_backfill') is not False
                or case.get('outcome') not in ('YES', 'NO')
                or event.get('signals', {}).get(str(case.get('market_id'))) != case['outcome']):
            continue
        signal_cases += 1
        if case.get('status') != 'conditional_depth_diagnostic':
            continue
        for ledger in case.get('ledgers', []):
            # Never infer feasibility merely from a positive number or aggregate count.
            if (ledger.get('cost_eligible_conditional_roundtrip') is not True
                    or ledger.get('matches_current_fee_metadata') is not True
                    or ledger.get('conditional_roundtrip_pnl') is None
                    or D(ledger.get('unliquidated_shares', '1')) != 0
                    or any(ledger.get('minimum_checks', {}).get(k, {}).get('status') != 'both_observed_minimums_satisfied' for k in ('entry', 'exit'))):
                continue
            pnl = D(ledger['conditional_roundtrip_pnl'])
            if not pnl.is_finite():
                raise ValueError('Nonfinite linked news cash evidence')
            eligible.append({'case_id': case['case_id'], 'event_id': event['id'], 'market_id': case['market_id'],
                'delay_seconds': case['delay_seconds'], 'fee_rate': ledger['fee_rate'],
                'extra_cost_per_share': ledger['extra_cost_per_share'], 'conditional_roundtrip_pnl': str(pnl),
                'rounding_reserve_sensitivities': ledger.get('rounding_reserve_sensitivities', []),
                'verification_status_at_decision': event.get('verification_status'),
                'independent_corroboration_at_decision': event.get('independent_corroboration_at_decision') is True})
    # Link evidence; do not promote this single-event rule from a best variant.
    status = 'linked_cost_eligible_diagnostics' if eligible else 'blocked_data'
    reason = ('Cost-eligible conditional scenarios from the separately analyzed exact session; no robust strategy claim.'
              if eligible else 'No informative verified event with a cost-eligible conditional roundtrip.')
    return {**base, 'status': status, 'reason': reason, 'performance_tested': bool(eligible),
        'linked_run_id': report['run_id'], 'linked_result_sha256': sha(encoded(result)),
        'informative_events': sum(bool(e.get('signals')) and e.get('original_source_verified') is True
            and e.get('is_correction') is False and e.get('is_backfill') is False for e in events),
        'signal_cases': signal_cases,
        'cost_eligible_scenarios': len(eligible), 'scenarios': eligible,
        'unavailable_case_reasons': dict(Counter(c.get('reason') for c in cases if c.get('status') == 'unavailable')),
        'event_availability': [{k: e.get(k) for k in ('id', 'announcement_ms', 'source_available_ms', 'verification_status',
            'independent_corroboration_at_decision', 'raw_corroboration_received_ms')} for e in events],
        'later_corroboration_does_not_backdate_decision': True,
        'global_first_publication_verified': False, 'profitability_established': False}


def compute(root, spec, binding):
    folder = verify_binding(root, spec, binding)
    _, replay, _ = _adapter(spec)
    # Only these two adapter names differ. All signal selection, fills, cash,
    # minima, stress variants and verdict bytecode remain the reviewed original.
    loader = load_window if replay is window3_replay else lambda f: load_window(f, replay=replay)
    engine = _isolated(original.compute, verify_inputs=lambda _root, _spec: folder, load_window=loader)
    result = engine(root, spec)
    news_id = (binding.get('linked_news') or {}).get('run_id')
    news = _news_report(root, spec, news_id, read(folder / 'manifest.json')) if news_id else None
    result['trials'] = [news_link_summary(news) if r['family'] == 'news_immediate' else r for r in result['trials']]
    result['schema'] = 'prediction-lab/strategy-campaign-result-v2'
    result['classification'] = 'prospective_observations_same_reused_station_day'
    result['data'].update(prior_campaign_id=spec['data']['prior_campaign_id'], independent_cluster_count=1,
        untouched_forward_clusters=0, input_binding_sha256=sha(encoded(binding)),
        prior_and_current_independent_cluster_union=1, economic_rules_changed=False)
    result['summary']['status_counts'] = dict(Counter(r['status'] for r in result['trials']))
    result['summary'].update(independent_cluster_count=1, robust_survivors=0, promotions=0)
    result['limitations'].append('Prospective observation extension of the already examined station/day; not independent forward validation.')
    return result


def _source_bytes():
    result = {n: read(Path(__file__).parent / n, 2_000_000) for n in SOURCES}
    if sum(map(len, result.values())) + REPORT_CAP + CONTROL_CAP > RUN_CAP:
        raise ValueError('Source and report reservation exceed campaign run cap')
    return result


def _seal(folder, identity, status):
    files = roster(folder)
    if sum(files.values()) + CONTROL_CAP > RUN_CAP:
        raise ValueError('Campaign artifact bound exceeded')
    write(folder / 'manifest.json', {'schema': 'prediction-lab/strategy-campaign-artifact-v2', 'id': identity,
        'status': status, 'files': {n: {'bytes': s, 'sha256': sha(read(folder / n, RUN_CAP))} for n, s in sorted(files.items())}})


def run(root, identity, spec, news_run_id=None):
    identifier(identity); spec = validate_spec(spec)
    binding = bind_inputs(root, spec, news_run_id)
    with original.writing(root) as base:
        folder = base / identity
        folder.mkdir(exist_ok=False); (folder / 'source').mkdir()
        write(folder / 'spec.json', spec)
        write(folder / 'input-binding.json', binding)  # Must exist before any strategy evaluation.
        sources = _source_bytes()
        for name, body in sources.items():
            write(folder / 'source' / name, body, 2_000_000)
        started = datetime.now(timezone.utc).isoformat()
        try:
            result = compute(root, spec, binding)
            if _source_bytes() != sources:
                raise ValueError('Campaign source changed during evaluation')
            verify_binding(root, spec, binding)
            report = {'id': identity, 'status': 'completed', 'started_at_utc': started,
                'ended_at_utc': datetime.now(timezone.utc).isoformat(), 'result': result}
        except Exception as exc:
            report = {'id': identity, 'status': 'failed', 'started_at_utc': started,
                'ended_at_utc': datetime.now(timezone.utc).isoformat(), 'error': str(exc),
                'actual_fills': 0, 'profitability_established': False}
        raw = encoded(report)
        if len(raw) > REPORT_CAP:
            raise ValueError('Campaign decoded report bound; failed attempt retained')
        write(folder / 'report.json.gz', gzip.compress(raw, mtime=0), REPORT_CAP)
        index = {'id': identity, 'status': report['status'], 'decoded_bytes': len(raw), 'decoded_sha256': sha(raw),
            'result_sha256': sha(encoded(report['result'])) if 'result' in report else None,
            'summary': report.get('result', {}).get('summary'), 'error': report.get('error'),
            'actual_fills': 0, 'real_orders': 0, 'paid_services': False}
        write(folder / 'report.json', index); _seal(folder, identity, report['status'])
        return {**index, 'output': str(folder)}


def inspect(root, identity):
    folder = safe(Path(root) / POOL / identifier(identity))
    manifest = json.loads(read(folder / 'manifest.json'))
    if manifest.get('id') != identity or manifest.get('schema') != 'prediction-lab/strategy-campaign-artifact-v2':
        raise ValueError('Campaign manifest identity mismatch')
    files = roster(folder)
    required = {'spec.json', 'input-binding.json', 'report.json', 'report.json.gz', *('source/' + n for n in SOURCES)}
    if (set(files) != set(manifest['files']) | {'manifest.json'} or not required <= manifest['files'].keys()
            or sum(files.values()) > RUN_CAP):
        raise ValueError('Campaign artifact roster changed')
    for name, pin in manifest['files'].items():
        if files[name] != pin['bytes'] or sha(read(folder / name, RUN_CAP)) != pin['sha256']:
            raise ValueError('Campaign artifact changed: ' + name)
    index = json.loads(read(folder / 'report.json'))
    if type(index['decoded_bytes']) is not int or not 0 < index['decoded_bytes'] <= REPORT_CAP:
        raise ValueError('Campaign decoded bound')
    with gzip.open(folder / 'report.json.gz', 'rb') as f:
        raw = f.read(index['decoded_bytes'] + 1)
    if len(raw) != index['decoded_bytes'] or sha(raw) != index['decoded_sha256']:
        raise ValueError('Campaign decoded report changed')
    report = json.loads(raw)
    if report.get('id') != identity or report.get('status') != manifest['status'] or report.get('status') != index['status']:
        raise ValueError('Campaign report identity/status mismatch')
    return {**report, 'artifact_integrity': 'verified'}


def reproduce(root, identity):
    report = inspect(root, identity)
    if report['status'] != 'completed':
        raise ValueError('Completed campaign required')
    folder = Path(root) / POOL / identity
    for name, raw in _source_bytes().items():
        if read(folder / 'source' / name, 2_000_000) != raw:
            raise ValueError('Campaign source changed; old result remains retained')
    spec = validate_spec(json.loads(read(folder / 'spec.json')))
    binding = json.loads(read(folder / 'input-binding.json'))
    expected = sha(encoded(report['result']))
    actual = sha(encoded(compute(root, spec, binding)))
    return {'id': identity, 'reproduced': actual == expected, 'result_sha256': actual,
        'expected_sha256': expected, 'independent_validation': False, 'actual_fills': 0, 'real_orders': 0}
