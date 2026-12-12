"""Immutable, finite, explicitly exploratory prediction-market screening.

All economic work is offline. Capability gates are per family: absent news,
queues, settlement or equivalent contracts cannot become fictitious strategies.
"""
from bisect import bisect_right
from collections import Counter, defaultdict
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal as D
import fcntl
import gzip
import hashlib
import itertools
import json
from pathlib import Path
import re
import shutil

from . import campaign_rules as rules, window_tape, window2_replay, window2_study

POOL = 'output/prediction-campaigns'
POOL_CAP = 128_000_000
RUN_CAP = 32_000_000
CONTROL_CAP = 4_000_000
REPORT_CAP = 24_000_000
MAX_ROWS = 500_000
SOURCES = tuple(dict.fromkeys((*window2_study.ANALYSIS, 'campaign.py', 'campaign_rules.py')))
FAMILIES = {
    'complete_set_discount': 'paired_quote', 'complete_set_premium': 'blocked',
    'exclusive_basket': 'blocked', 'nested_event_dominance': 'blocked',
    'cross_venue_equivalence': 'blocked', 'news_immediate': 'blocked',
    'news_delayed_drift': 'blocked', 'forecast_surprise': 'blocked',
    'book_imbalance': 'taker', 'microprice_pressure': 'taker',
    'short_momentum': 'taker', 'short_reversal': 'taker',
    'favorite_longshot': 'legacy', 'passive_market_making': 'blocked',
    'reward_hedged_quotes': 'blocked', 'resolution_convergence': 'blocked'}
DESIGN = {'decision_stride_ms': 120000, 'lookback_ms': 60000, 'exit_after_entry_ms': 60000,
          'max_book_age_ms': 5000, 'max_metadata_age_ms': 60000,
          'quantities': ['10', '100'], 'placement_delays_ms': [1000, 5000, 10000],
          'extra_cost_per_share_per_leg': ['0', '0.005', '0.01'], 'capital_per_case': '1000',
          'fee_rounding_reserve_per_leg': '0.001', 'imbalance_levels': 5,
          'imbalance_threshold': '0.60', 'microprice_threshold': '0.001',
          'midpoint_change_threshold': '0.01', 'max_cases': 50000, 'cash_baseline_pnl': '0'}
BLOCKERS = {
    'complete_set_premium': 'Verified mint/merge/collateral and two-leg execution evidence absent; no unfunded short sales.',
    'exclusive_basket': 'The selected three temperature brackets are not an exhaustive outcome basket.',
    'nested_event_dominance': 'No independently verified implication/payoff matrix including void/correction cases.',
    'cross_venue_equivalence': 'No time-aligned executable equivalent-contract pair with verified settlement and void rules.',
    'news_immediate': 'No qualifying informative announcement in the pinned session.',
    'news_delayed_drift': 'No qualifying informative announcement or independent multi-event reaction sample.',
    'forecast_surprise': 'No prefit calibrated forecast-to-probability model and independent forecast-surprise sample.',
    'passive_market_making': 'Anonymous depth does not prove queue priority or passive fills; reliable stream and side-verified prints required.',
    'reward_hedged_quotes': 'Exact reward share/payout and executable equivalent hedge remain unverified.',
    'resolution_convergence': 'Verified resolution availability, settlement/correction lifecycle and funded capital-lockup evidence absent.'}


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def sha(value):
    return hashlib.sha256(value).hexdigest()


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,120}', value):
        raise ValueError('Invalid campaign identifier')
    return value


def safe(path):
    path = Path(path).absolute()
    if any(p.is_symlink() for p in (path, *path.parents)):
        raise ValueError('Symlink evidence refused')
    return path


def read(path, cap=CONTROL_CAP):
    path = safe(path)
    with path.open('rb') as f:
        data = f.read(cap + 1)
    if len(data) > cap:
        raise ValueError('Bounded artifact read exceeded')
    return data


def write(path, value, cap=CONTROL_CAP):
    raw = value if isinstance(value, bytes) else encoded(value)
    if len(raw) > cap:
        raise ValueError('Bounded artifact write exceeded')
    with safe(path).open('xb') as f:
        f.write(raw)


def roster(folder):
    paths = {}
    for path in folder.rglob('*'):
        safe(path)
        if path.is_file():
            paths[path.relative_to(folder).as_posix()] = path.stat().st_size
    return paths


@contextmanager
def writing(root):
    base = safe(Path(root) / POOL)
    base.mkdir(parents=True, exist_ok=True)
    with (base / '.writer.lock').open('a+b') as f:
        try:
            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError('Campaign writer busy') from exc
        if sum(roster(base).values()) + RUN_CAP > POOL_CAP:
            raise ValueError('Campaign pool reservation unavailable; old evidence retained')
        if shutil.disk_usage(base).free - RUN_CAP < 5_000_000_000:
            raise ValueError('Five-GB free-space floor')
        yield base


def validate_spec(spec):
    if len(encoded(spec)) > 500_000:
        raise ValueError('Campaign specification exceeds reserved control budget')
    if (spec.get('schema') != 'prediction-lab/strategy-campaign-v1' or spec.get('design') != DESIGN
            or spec.get('real_orders') != 0 or spec.get('paid_services') is not False
            or spec.get('allow_new_paid_dependencies') is not False):
        raise ValueError('Campaign differs from finite frozen design')
    catalogue = spec.get('catalogue', [])
    if len(catalogue) != len(FAMILIES) or {x['id']: x['adapter'] for x in catalogue} != FAMILIES:
        raise ValueError('Finite family roster changed or duplicated')
    data = spec['data']
    identifier(data['window_session'])
    if (data.get('window_adapter') != 'sealed_window2_rest' or data.get('classification') != 'reused_development'
            or data.get('independent_cluster_key') != 'station/localdate'):
        raise ValueError('Unsupported data adapter or evidence classification')
    if spec.get('readiness') != {'minimum_independent_clusters_for_provisional_survivor': 10,
            'required_untouched_forward_clusters': 10, 'actual_fill_evidence_required_for_execution_claim': True,
            'global_robustness_can_pass_in_this_batch': False}:
        raise ValueError('Readiness gate changed')
    return json.loads(encoded(spec))


def verify_inputs(root, spec):
    pins = spec['data']['input_pins']
    session = f"{window2_study.POOL}/sessions/{spec['data']['window_session']}"
    required = {session + '/manifest.json', session + '/tape/manifest.json', session + '/selection.json',
                'output/prediction-research/prediction-20261123T154855-bf1e648a/report.json'}
    if not required <= set(pins) or not 4 <= len(pins) <= 64:
        raise ValueError('Required immutable input pins missing')
    for name, digest in pins.items():
        if Path(name).is_absolute() or '..' in Path(name).parts or not re.fullmatch('[a-f0-9]{64}', digest):
            raise ValueError('Unsafe input pin')
        if sha(read(Path(root) / name, 16_000_000)) != digest:
            raise ValueError('Pinned input changed: ' + name)
    folder = Path(root) / session
    window2_study.verify(folder, 'session', spec['data']['window_session'])
    report = json.loads(read(folder / 'report.json'))
    if report['status'] not in ('completed', 'no_event'):
        raise ValueError('Sealed completed/no-event input required')
    return folder


class Index:
    """Only the latest observation available at a cutoff can be used."""
    def __init__(self, records):
        self.records = records
        self.times = [r['available_ms'] for r in records]
        if self.times != sorted(self.times):
            raise ValueError('Causal index time rollback')

    def at(self, cutoff):
        i = bisect_right(self.times, cutoff) - 1
        return self.records[i] if i >= 0 else None


def load_window(folder):
    tape = folder / 'tape'
    inspection = window_tape.inspect_tape(tape, verify=False)
    source_audit = window2_replay.SourceAudit(tape, inspection)
    selection = inspection['header']['metadata']['selection']
    books, settings = defaultdict(list), defaultdict(list)
    markets = {m['id']: m for m in selection['markets']}
    resolved = set()
    count = 0
    for row in window_tape.iter_rows(tape):
        count += 1
        if count > MAX_ROWS:
            raise ValueError('Campaign tape row bound')
        source_audit.consume(row)
        at = row['recorded_at']['wall_ns'] // 1_000_000 + 1
        if row['stream'] == 'checkpoints':
            value = {**row['value'], 'available_ms': at}
            books[value['token_id']].append(value)
        elif row['stream'] == 'settings':
            value = {**row['value'], 'available_ms': at}
            if value['market_id'] in resolved:
                value.update(valid=False, error='market_resolved_terminal')
            settings[value['market_id']].append(value)
        elif row['stream'] == 'ws_frames':
            value = row['value']; raw = value['raw_text'].encode()
            if sha(raw) != value['body_sha256'] or len(raw) != value['bytes']:
                raise ValueError('Raw lifecycle frame hash mismatch')
            window2_replay.validate_network_clocks(value['network_received_at'], row['recorded_at'])
            if raw != b'PONG':
                payload = window2_replay.decode(raw)
                messages = payload if isinstance(payload, list) else [payload]
                for message in messages:
                    if message.get('event_type') != 'market_resolved':
                        continue
                    mid = message.get('market')
                    if (mid not in markets or set(message.get('assets_ids', [])) != set(markets[mid]['tokens'].values())):
                        raise ValueError('Resolved lifecycle identity ambiguity')
                    received = value['network_received_at']['wall_ns'] // 1_000_000
                    if int(message['timestamp']) > received + 2000:
                        raise ValueError('Resolved lifecycle timestamp in future')
                    resolved.add(mid)
                    settings[mid].append({'market_id': mid, 'available_ms': at,
                        'observed_ms': received, 'valid': False, 'error': 'market_resolved_terminal'})
    proof = source_audit.finish()
    summary = inspection['manifest']['summary']
    clusters = sorted({str(m['station']) + '/' + str(m['city_date']) for m in selection['markets']})
    if len(clusters) != 1:
        raise ValueError('This adapter is frozen for one reused station/date, not a new independent universe')
    return {'selection': selection, 'summary': summary,
            'books': {k: Index(v) for k, v in books.items()}, 'settings': {k: Index(v) for k, v in settings.items()},
            'clusters': clusters, 'source_proof': {k: v for k, v in proof.items() if k not in ('source_comparisons', 'errors')},
            'record_count': count, 'actual_informative_events': int(summary.get('selected_event') is not None)}


def admitted(index, settings, at, design):
    book, meta = index.at(at), settings.at(at)
    reason = rules.book_reason(book, at, design['max_book_age_ms']) or rules.metadata_reason(meta, at, design['max_metadata_age_ms'])
    return (book if reason is None else None), reason


def _variant_id(quantity, delay, extra):
    return f'q{quantity}_delay{delay}ms_extra{extra}'


def summarize_cases(cases):
    groups = defaultdict(list)
    for row in cases:
        groups[row['variant_id']].append(row)
    summaries = []
    for variant, rows in sorted(groups.items()):
        executed = [r for r in rows if 'pnl_lower' in r]
        n = len(executed)
        low = sum((D(r['pnl_lower']) for r in executed), D(0)) / n if n else None
        high = sum((D(r['pnl_upper']) for r in executed), D(0)) / n if n else None
        summaries.append({'variant_id': variant, 'decisions_with_signal': len(rows), 'conditional_entries': n,
                          'status_counts': dict(Counter(r['status'] for r in rows)),
                          'unavailable_reasons': dict(Counter(r.get('reason') for r in rows if r['status'] == 'unavailable')),
                          'mean_pnl_lower_per_entered_case': str(low) if low is not None else None,
                          'mean_pnl_upper_per_entered_case': str(high) if high is not None else None,
                          'mean_pnl_lower_per_signal_including_unfilled_cash': str((low * n) / len(rows)) if n else '0',
                          'unresolved_inventory_cases': sum(D(r.get('remaining_inventory', '0')) > 0 for r in rows),
                          'aggregate_portfolio_return': None, 'independent_event_clusters': 1})
    return summaries


def taker_verdict(cases, signals):
    if not signals:
        return 'no_opportunity_observed'
    summaries = summarize_cases(cases)
    numeric = [r for r in summaries if r['mean_pnl_upper_per_entered_case'] is not None]
    if not numeric:
        return 'blocked_data'
    if all(D(r['mean_pnl_upper_per_entered_case']) <= 0 for r in numeric):
        return 'rejected_on_this_sample'
    if len(numeric) == 18 and all(D(r['mean_pnl_lower_per_entered_case']) > 0 for r in numeric):
        return 'provisional_signal'
    return 'inconclusive_or_cost_fragile'


def paired_case(yes, no, meta, *, at, quantity, extra, capital, reserve):
    out = {'status': 'unavailable', 'actual_fills': 0, 'quantity_requested': quantity,
           'quote_discrepancy_only': True, 'arbitrage_established': False}
    reasons = [rules.book_reason(b, at) for b in (yes, no)] + [rules.metadata_reason(meta, at)]
    if any(reasons):
        return {**out, 'reason': next(x for x in reasons if x)}
    if yes['source_sha256'] != no['source_sha256'] or yes['received_ms'] != no['received_ms']:
        return {**out, 'reason': 'paired_snapshots_not_same_http_batch'}
    for book in (yes, no):
        reason = rules.minimum_reason(book, meta, 'BUY', quantity)
        if reason:
            return {**out, 'reason': reason}
    y = rules.walk('BUY', rules.levels(yes, 'asks'), quantity, capital, rules.fee_rate(meta), extra, reserve)
    n = rules.walk('BUY', rules.levels(no, 'asks'), quantity, y['cash'], rules.fee_rate(meta), extra, reserve)
    yq, nq = D(y['quantity']), D(n['quantity'])
    debit = D(capital) - D(n['cash'])
    pair = min(yq, nq)
    return {**out, 'status': 'conditional_quote_check', 'yes_leg': y, 'no_leg': n,
            'matched_quantity': str(pair), 'unmatched_yes': str(yq - pair), 'unmatched_no': str(nq - pair),
            'full_pair_available': yq == nq == D(quantity),
            'hypothetical_par_less_acquisition_cost': str(pair - debit),
            'reason': 'Two legs are not atomic; mint/redemption, correction/void rules and future execution remain unverified.'}


def compute(root, spec):
    folder = verify_inputs(root, spec)
    data = load_window(folder); design = spec['design']; summary = data['summary']
    low = summary['started_ms'] + design['lookback_ms']
    high = summary['ended_ms'] - max(design['placement_delays_ms']) - design['exit_after_entry_ms']
    decisions = list(range(low, high + 1, design['decision_stride_ms']))
    if not 1 <= len(decisions) <= 1000:
        raise ValueError('Campaign decision count bound')
    variant_roster = [{'id': _variant_id(q, d, e), 'quantity': q, 'placement_delay_ms': d, 'extra_cost_per_share_per_leg': e}
                      for q, d, e in itertools.product(design['quantities'], design['placement_delays_ms'], design['extra_cost_per_share_per_leg'])]
    cases = defaultdict(list); signal_counts = Counter(); gates = defaultdict(Counter); pair_rows = []
    family_decisions = Counter(); eligible_decisions = Counter()
    for market in data['selection']['markets']:
        mid = market['id']; meta_index = data['settings'].get(mid, Index([]))
        for at in decisions:
            current, prior = {}, {}
            for token in market['tokens'].values():
                idx = data['books'].get(token, Index([]))
                book, why = admitted(idx, meta_index, at, design)
                past, old_why = admitted(idx, meta_index, at - design['lookback_ms'], design)
                if book:
                    current[token] = book
                else:
                    gates['current'][why] += 1
                if past:
                    prior[token] = past
                else:
                    gates['lookback'][old_why] += 1
            for family in rules.TAKER_FAMILIES:
                family_decisions[family] += 1
                if not current or (family in ('short_momentum', 'short_reversal') and not set(current).intersection(prior)):
                    gates[family]['no_admitted_signal_inputs'] += 1
                    continue
                eligible_decisions[family] += 1
                signal = rules.select_signal(family, current, prior, design)
                if signal is None:
                    continue
                signal_counts[family] += 1
                token = signal['token_id']; idx = data['books'][token]
                for v in variant_roster:
                    entry_at = at + v['placement_delay_ms']; exit_at = entry_at + design['exit_after_entry_ms']
                    case = rules.taker_case(entry=idx.at(entry_at), exit_book=idx.at(exit_at),
                        entry_settings=meta_index.at(entry_at), exit_settings=meta_index.at(exit_at),
                        quantity=v['quantity'], capital=design['capital_per_case'], extra=v['extra_cost_per_share_per_leg'],
                        reserve=design['fee_rounding_reserve_per_leg'], entry_at=entry_at, exit_at=exit_at)
                    case.update(family=family, market_id=mid, token_id=token, decision_ms=at, signal_score=signal['score'],
                                variant_id=v['id'], independent_cluster=data['clusters'][0],
                                input_source_sha256=current[token]['source_sha256'])
                    cases[family].append(case)
            for v in variant_roster:
                arrive = at + v['placement_delay_ms']; meta = meta_index.at(arrive)
                y = data['books'].get(market['tokens']['YES'], Index([])).at(arrive)
                n = data['books'].get(market['tokens']['NO'], Index([])).at(arrive)
                paired = paired_case(y, n, meta, at=arrive, quantity=v['quantity'], extra=v['extra_cost_per_share_per_leg'],
                                     capital=design['capital_per_case'], reserve=design['fee_rounding_reserve_per_leg'])
                pair_rows.append({**paired, 'variant_id': v['id'], 'market_id': mid, 'decision_ms': at, 'arrival_ms': arrive})
            if sum(map(len, cases.values())) + len(pair_rows) > design['max_cases']:
                raise ValueError('Fixed case budget exceeded; no selective truncation')
    trial_ledger = []
    for family in rules.TAKER_FAMILIES:
        trial_ledger.append({'family': family, 'adapter': 'conditional_rest_taker',
            'status': taker_verdict(cases[family], signal_counts[family]) if eligible_decisions[family] else 'blocked_data',
            'signal_decision_count': signal_counts[family], 'planned_market_decisions': family_decisions[family],
            'admitted_signal_decisions': eligible_decisions[family],
            'variants_registered': variant_roster, 'variants_observed': summarize_cases(cases[family]),
            'input_gate_failures': dict(gates[family]), 'cases': cases[family],
            'conclusion_scope': 'Frozen rule and this reused station/day only; no general family rejection.',
            'robustness_passed': False, 'promoted': False})
    usable_pairs = [r for r in pair_rows if r['status'] == 'conditional_quote_check']
    positives = [r for r in usable_pairs if r['full_pair_available'] and D(r['hypothetical_par_less_acquisition_cost']) > 0]
    trial_ledger.append({'family': 'complete_set_discount', 'status': 'provisional_quote_discrepancy' if positives else
        'no_feasible_discount_observed' if usable_pairs else 'blocked_data', 'adapter': 'paired_quote',
        'variants_registered': variant_roster, 'cases': pair_rows, 'conditional_quote_checks': len(usable_pairs),
        'positive_full_pair_quote_checks': len(positives), 'unavailable_reasons': dict(Counter(r.get('reason') for r in pair_rows if r['status'] == 'unavailable')),
        'actual_fills': 0, 'arbitrage_established': False, 'promoted': False, 'robustness_passed': False})
    for family, why in BLOCKERS.items():
        if family.startswith('news_') and data['actual_informative_events']:
            why = 'This finite campaign adapter does not implement the new news interpretation; a separately frozen reviewed event test is required.'
        trial_ledger.append({'family': family, 'status': 'blocked_data', 'reason': why,
                             'performance_tested': False, 'promoted': False, 'robustness_passed': False})
    legacy_path = Path(root) / 'output/prediction-research/prediction-20261123T154855-bf1e648a/report.json'
    legacy = json.loads(read(legacy_path, 16_000_000))
    evidence = [r for r in legacy['summaries'] if r['strategy'] == 'favorite_24h' and r['split'] == 'evaluation']
    legacy_negative = any(D(str(r['cost_per_share'])) == D('0.01') and
                          D(str(r['mean_return_upper'])) <= 0 for r in evidence)
    trial_ledger.append({'family': 'favorite_longshot', 'status': 'scoped_legacy_negative_evidence' if legacy_negative else 'legacy_evidence_only',
        'adapter': 'pinned_existing_price_mark_study', 'new_performance_run': False,
        'source_sha256': sha(read(legacy_path, 16_000_000)), 'evidence': evidence,
        'scope': 'Prior24-hour favorite study, coarse retrospective marks, not executable prices; unchanged inherited rule only.',
        'promoted': False, 'robustness_passed': False})
    if {r['family'] for r in trial_ledger} != set(FAMILIES) or len(trial_ledger) != len(FAMILIES):
        raise ValueError('Family ledger incomplete')
    trial_ledger.sort(key=lambda r: r['family'])
    return {'schema': 'prediction-lab/strategy-campaign-result-v1', 'classification': 'exploratory_reused_development',
        'data': {'session_id': spec['data']['window_session'], 'independent_clusters': data['clusters'],
                 'independent_cluster_count': len(data['clusters']), 'untouched_forward_clusters': 0,
                 'actual_informative_events': data['actual_informative_events'], 'raw_rows_verified': data['record_count'],
                 'source_proof': data['source_proof'], 'input_gate_counts': {k: dict(v) for k, v in gates.items()}},
        'trials': trial_ledger, 'summary': {'families_registered': len(FAMILIES),
            'status_counts': dict(Counter(x['status'] for x in trial_ledger)),
            'new_conditional_taker_cases': sum(map(len, cases.values())), 'paired_quote_checks_attempted': len(pair_rows),
            'independent_cluster_count': 1, 'actual_fills': 0, 'robust_survivors': 0, 'promotions': 0},
        'robustness_gate': {'passed': False, 'reason': 'Only one reused station/date cluster and zero untouched forward clusters.',
                           'minimum_new_forward_clusters': 10, 'multiple_testing_control': 'Finite16family catalogue and all fixedvariants retained; no confirmatorypvalues on this batch.'},
        'limitations': ['Displayed depth is a conditional scenario, not own fills or continuous WS evidence.',
            'Per-case1000USDC resets are diagnostics, not funded portfolio returns.',
            'No-event and inadequate-data families are blocked, not negative strategy evidence.',
            'Future reversal of a rejected sample result remains possible; rejection is scoped.',
            'One station/day cannot support independent-event bootstrap or robust strategy claims.',
            'Fee rounding reserve assumes up to100 maker matches per leg; actual fill fragmentation is unverified.',
            'Zero-to-par residual inventory bounds do not imply completed settlement or a realized horizon exit.'],
        'real_orders': 0, 'paid_services': False, 'actual_fills': 0, 'profitability_established': False}


def _source_bytes():
    base = Path(__file__).parent
    result = {name: read(base / name, 2_000_000) for name in SOURCES}
    if sum(map(len, result.values())) + REPORT_CAP + CONTROL_CAP > RUN_CAP:
        raise ValueError('Source and report reservation exceed campaign run cap')
    return result


def _seal(folder, identity, status):
    files = roster(folder)
    if sum(files.values()) + CONTROL_CAP > RUN_CAP:
        raise ValueError('Campaign artifact bound exceeded')
    manifest = {'schema': 'prediction-lab/strategy-campaign-artifact-v1', 'id': identity, 'status': status,
                'files': {n: {'bytes': s, 'sha256': sha(read(folder / n, RUN_CAP))} for n, s in sorted(files.items())}}
    write(folder / 'manifest.json', manifest)


def run(root, identity, spec):
    identifier(identity); spec = validate_spec(spec); verify_inputs(root, spec)
    with writing(root) as base:
        folder = base / identity
        folder.mkdir(exist_ok=False)
        (folder / 'source').mkdir()
        write(folder / 'spec.json', spec)
        sources = _source_bytes()
        for name, body in sources.items():
            write(folder / 'source' / name, body, 2_000_000)
        started = datetime.now(timezone.utc).isoformat()
        try:
            result = compute(root, spec)
            if _source_bytes() != sources:
                raise ValueError('Campaign source changed during evaluation')
            verify_inputs(root, spec)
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
        write(folder / 'report.json', index)
        _seal(folder, identity, report['status'])
        return {**index, 'output': str(folder)}


def inspect(root, identity):
    folder = safe(Path(root) / POOL / identifier(identity))
    manifest = json.loads(read(folder / 'manifest.json'))
    if manifest.get('id') != identity or manifest.get('schema') != 'prediction-lab/strategy-campaign-artifact-v1':
        raise ValueError('Campaign manifest identity mismatch')
    files = roster(folder)
    if set(files) != set(manifest['files']) | {'manifest.json'} or sum(files.values()) > RUN_CAP:
        raise ValueError('Campaign artifact roster changed')
    for name, pin in manifest['files'].items():
        if files[name] != pin['bytes'] or sha(read(folder / name, RUN_CAP)) != pin['sha256']:
            raise ValueError('Campaign artifact changed: ' + name)
    index = json.loads(read(folder / 'report.json'))
    if not 0 < index['decoded_bytes'] <= REPORT_CAP:
        raise ValueError('Campaign decoded bound')
    with gzip.open(folder / 'report.json.gz', 'rb') as f:
        raw = f.read(index['decoded_bytes'] + 1)
    if len(raw) != index['decoded_bytes'] or sha(raw) != index['decoded_sha256']:
        raise ValueError('Campaign decoded report changed')
    return {**json.loads(raw), 'artifact_integrity': 'verified'}


def reproduce(root, identity):
    report = inspect(root, identity)
    if report['status'] != 'completed':
        raise ValueError('Completed campaign required')
    folder = Path(root) / POOL / identity
    for name, raw in _source_bytes().items():
        if read(folder / 'source' / name, 2_000_000) != raw:
            raise ValueError('Campaign source changed; old result remains retained')
    spec = validate_spec(json.loads(read(folder / 'spec.json')))
    expected = sha(encoded(report['result']))
    actual = sha(encoded(compute(root, spec)))
    return {'id': identity, 'reproduced': actual == expected, 'result_sha256': actual,
            'expected_sha256': expected, 'independent_validation': False, 'actual_fills': 0, 'real_orders': 0}
