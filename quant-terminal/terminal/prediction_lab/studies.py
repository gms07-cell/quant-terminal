"""Immutable offline runs. No candidate code import, remote fetch or account access."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import json
from pathlib import Path
import sys
import uuid

from .catalogue import LAB, MAX_LAB_BYTES, canonical, contained, digest, inventory_bytes, read_json


@contextmanager
def writing(root, reserve_bytes):
    """Serialize CLI writers and account for retained, temporary and failed output."""
    from .episodes import _path
    base = _path(Path(root) / LAB)
    base.mkdir(parents=True, exist_ok=True)
    if base.is_symlink():
        raise ValueError('Lab store must not be a symlink')
    with (base / '.writer.lock').open('a+b') as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError('Another lab writer owns the storage reservation') from exc
        if inventory_bytes(base) + reserve_bytes > MAX_LAB_BYTES:
            raise ValueError('Lab capacity cannot reserve this operation; retained evidence is not deleted')
        yield base
        if inventory_bytes(base) > MAX_LAB_BYTES:
            raise ValueError('Lab capacity exceeded; outputs retained for inspection')


def save_json(path, value):
    raw = canonical(value) + b'\n'
    path = Path(path)
    with path.open('xb') as handle:
        handle.write(raw)
    return digest(raw)


def run_replay(root, episode_id, spec):
    from .episodes import load_manifest
    from .replay import replay_episode
    episode = contained(Path(root) / LAB / 'episodes', episode_id)
    # Validate and capture an exact identity before starting economic computation.
    episode_manifest = load_manifest(episode, verify=True)
    if episode_manifest['episode_id'] != episode_id:
        raise ValueError('Episode directory and manifest identity mismatch')
    if not isinstance(spec, dict):
        raise ValueError('Replay specification must be an object')
    spec = json.loads(canonical(spec))
    if len(canonical(spec)) > 1_000_000 or len(spec.get('orders', [])) > 2000:
        raise ValueError('Replay specification exceeds bounded v1 limits')
    # Bound every component before claiming a complete run. The reservation
    # covers input metadata, up to6MB results, source copies and failure output.
    source_bytes = {}
    for name in ('__init__.py', 'episodes.py', 'ledger.py', 'replay.py'):
        with (Path(__file__).parent/name).open('rb') as handle:
            raw = handle.read(500_001)
        if len(raw)>500_000:
            raise ValueError('Execution source exceeds frozen-source size bound')
        source_bytes[name]=raw
    with writing(root, 16_000_000) as base:
        run_id = 'lab-' + datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S') + '-' + uuid.uuid4().hex[:8]
        folder = base / 'runs' / run_id
        folder.mkdir(parents=True)
        sources = folder / 'source'
        sources.mkdir()
        artifacts = {}
        artifacts['spec.json'] = save_json(folder/'spec.json', spec)
        artifacts['episode-manifest.json'] = save_json(folder/'episode-manifest.json', episode_manifest)
        for name in ('__init__.py', 'episodes.py', 'ledger.py', 'replay.py'):
            raw = source_bytes[name]
            (sources/name).write_bytes(raw)
            artifacts['source/'+name] = digest(raw)
        try:
            result = replay_episode(episode, spec)
            for name, expected in artifacts.items():
                if name.startswith('source/'):
                    if digest((Path(__file__).parent/Path(name).name).read_bytes()) != expected:
                        raise ValueError('Replay source changed during execution')
            if len(canonical(result)) > 6_000_000:
                raise ValueError('Replay report exceeds bounded output size')
            after = load_manifest(episode, verify=True)
            if canonical(after) != canonical(episode_manifest):
                raise ValueError('Episode changed during replay')
            status = 'completed'
        except Exception as exc:
            status = 'failed'
            result = {'error': str(exc), 'actual_fills': 0, 'real_orders': 0}
        report = {
            'schema': 'prediction-lab/run-v1', 'run_id': run_id, 'status': status,
            'episode_id': episode_id, 'data_kind': episode_manifest['data_kind'],
            'independent_event_id': episode_manifest.get('independent_event_id'),
            'classification': 'software_fixture' if episode_manifest['data_kind']=='synthetic' else 'exploratory_fixed_actions',
            'created_at': datetime.now(timezone.utc).isoformat(),
            'spec_sha256': artifacts['spec.json'], 'episode_manifest_sha256': artifacts['episode-manifest.json'],
            'python_version': sys.version, 'result': result,
            'claims': {'real_orders': 0, 'actual_fills': 0, 'profitability_established': False,
                       'pre_registered_strategy': False, 'paper_eligible': False},
            'limitations': ['User-supplied fixed actions are not a causal forecasting policy.',
                            'Software fixtures are excluded from empirical findings.',
                            'Retrospective replay is not an untouched evaluation.'],
        }
        artifacts['report.json'] = save_json(folder/'report.json', report)
        save_json(folder/'manifest.json', {'schema': 'prediction-lab/run-manifest-v1', 'run_id': run_id, 'artifacts': artifacts})
        return {**report, 'output': str(folder.relative_to(root))}


def run_detail(root, run_id, verify_all=True):
    from .episodes import decode
    folder = contained(Path(root)/LAB/'runs', run_id)
    manifest = read_json(folder/'manifest.json')
    if not isinstance(manifest, dict) or manifest.get('run_id') != run_id or manifest.get('schema') != 'prediction-lab/run-manifest-v1':
        raise ValueError('Run identity mismatch')
    artifacts = manifest.get('artifacts')
    required = {'report.json','spec.json','episode-manifest.json',
                *('source/'+n for n in ('__init__.py','episodes.py','ledger.py','replay.py'))}
    if not isinstance(artifacts, dict) or set(artifacts) != required:
        raise ValueError('Missing run artifacts')
    verified = {}
    for name, expected in artifacts.items():
        path = folder/name
        if Path(name).is_absolute() or '..' in Path(name).parts or any(p.is_symlink() for p in (path,*path.parents)) or not path.resolve().is_relative_to(folder.resolve()):
            raise ValueError('Invalid run artifact path')
        if verify_all or not name.startswith('source/'):
            with path.open('rb') as handle:
                raw = handle.read(8_000_001)
            if len(raw) > 8_000_000 or digest(raw) != expected:
                raise ValueError('Run artifact checksum mismatch: '+name)
            if name.endswith('.json'):
                verified[name] = decode(raw)
    report = verified['report.json']
    episode = verified['episode-manifest.json']
    if not isinstance(report, dict) or report.get('run_id') != run_id:
        raise ValueError('Run report identity mismatch')
    if (report.get('schema') != 'prediction-lab/run-v1' or report.get('status') not in {'completed','failed'}
            or not isinstance(episode,dict) or episode.get('schema') != 'prediction-lab/episode-v1'
            or episode.get('data_kind') not in {'synthetic','recorded'}
            or report.get('episode_id') != episode.get('episode_id')
            or report.get('data_kind') != episode.get('data_kind')
            or report.get('independent_event_id') != episode.get('independent_event_id')
            or report.get('classification') != ('software_fixture' if episode['data_kind']=='synthetic' else 'exploratory_fixed_actions')
            or report.get('spec_sha256') != artifacts['spec.json']
            or report.get('episode_manifest_sha256') != artifacts['episode-manifest.json']):
        raise ValueError('Run classification or frozen input binding mismatch')
    if report['status']=='completed' and report.get('result',{}).get('data_kind') != episode['data_kind']:
        raise ValueError('Replay result data kind mismatch')
    return {**report, 'integrity': 'verified' if verify_all else 'summary_verified',
            'artifacts': sorted(artifacts),
            'execution_compatible': all(digest((Path(__file__).parent/Path(name).name).read_bytes()) == expected
                                        for name,expected in artifacts.items() if name.startswith('source/'))}


def run_list(root):
    rows = []
    base = Path(root)/LAB/'runs'
    for folder in sorted(base.glob('*'), reverse=True)[:100]:
        if not folder.is_dir():
            continue
        try:
            row = run_detail(root, folder.name, verify_all=False)
            rows.append({k: row[k] for k in ('run_id','episode_id','status','data_kind','classification','integrity','created_at','execution_compatible')})
        except (ValueError, OSError, KeyError, TypeError) as exc:
            rows.append({'run_id': folder.name, 'status': 'unavailable', 'integrity': 'failed', 'error': str(exc)})
    return rows


def reproduce(root, run_id):
    from .episodes import load_manifest
    from .replay import replay_episode
    report = run_detail(root, run_id, verify_all=True)
    if report['status'] != 'completed':
        raise ValueError('Failed runs remain retained; only completed runs can be reproduced')
    folder = contained(Path(root)/LAB/'runs', run_id)
    for source in (folder/'source').glob('*.py'):
        if source.read_bytes() != (Path(__file__).parent/source.name).read_bytes():
            raise ValueError('Replay implementation has changed; retained source needs a separately reviewed compatibility run')
    episode = contained(Path(root)/LAB/'episodes',report['episode_id'])
    if canonical(load_manifest(episode,verify=True)) != canonical(read_json(folder/'episode-manifest.json')):
        raise ValueError('Episode identity differs from frozen run')
    result = replay_episode(episode,read_json(folder/'spec.json'))
    same = canonical(result) == canonical(report['result'])
    return {'run_id':run_id,'reproduced':same,'result_sha256':digest(canonical(result)),
            'expected_sha256':digest(canonical(report['result'])),'real_orders':0,
            'independent_validation':False,'classification':'same-code deterministic reproduction'}


def source_readiness(root, episode_id):
    from .episodes import iter_records, load_manifest
    folder = contained(Path(root)/LAB/'episodes', episode_id)
    manifest = load_manifest(folder, verify=False)
    sources, events, tokens, gaps = [], [], {}, []
    for row in iter_records(folder, expected_manifest=manifest):
        if row['kind'] == 'source': sources.append(row)
        if row['kind'] == 'event': events.append(row)
        if row['kind'] == 'book': tokens.setdefault(row['token_id'], []).append(row['available_ns'])
        if row['kind'] == 'gap': gaps.append(row)
    times = sorted(r.get('received_ns',r['available_ns']) for r in sources)
    intervals = [(b-a)/1e9 for a,b in zip(times,times[1:])]
    max_book_gap = max(((b-a)/1e9 for t in tokens.values() for a,b in zip(sorted(t),sorted(t)[1:])), default=None)
    intervals.sort()
    return {
        'episode_id': episode_id, 'data_kind': manifest['data_kind'],
        'source_receipts': len(sources), 'selected_events': len(events),
        'source_median_poll_seconds': intervals[len(intervals)//2] if intervals else None,
        'source_max_poll_seconds': max(intervals,default=None),
        'maximum_observed_book_availability_gap_seconds': max_book_gap,
        'declared_gap_records': len(gaps),
        'source_version_ids': sorted({str(r.get('version_id',r.get('body_sha256','unknown'))) for r in sources}),
        'eligible_for_global_first_publication_study': False,
        'prospective_roster_registered': False, 'seventy_two_hour_reliability_gate_passed': False,
        'next_action': 'Freeze a prospective roster, source readiness criteria and matched control windows before collection.',
        'limitations': ['Observed gaps exclude unrecorded time outside this episode.',
                        'Polling intervals bound our observation cadence, not worldwide publication latency.'],
    }
