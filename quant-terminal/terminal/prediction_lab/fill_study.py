"""Immutable, bounded announcement trade/book datasets and conditional fills."""
from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import gzip
import io
import json
from pathlib import Path
import shutil
import uuid

from .reward_study import encoded, sha, safe_path, read_bytes, read_json, write_bytes, write_json, identifier, relative_name, file_roster

POOL = "output/prediction-fills"
POOL_CAP = 192_000_000
LIVE_RESERVE = 40_000_000
DATASET_RESERVE = 48_000_000
RUN_RESERVE = 24_000_000
MANIFEST_CAP = 1_000_000
MAX_DECODED = 128_000_000
CONTROL_CAP = 3_000_000
SOURCE_NAMES = ("fill_sources.py", "fill_simulator.py", "fill_study.py", "pendulum.py",
                "acquisition_sources.py", "reward_sources.py", "reward_simulator.py", "reward_study.py")
CAPTURE = {"duration_seconds": 600, "book_interval_seconds": 2,
           "source_interval_seconds": 5, "max_bytes": 32_000_000}


@contextmanager
def writing(root, reserve):
    base = safe_path(Path(root) / POOL)
    base.mkdir(parents=True, exist_ok=True)
    with (base / '.writer.lock').open('a+b') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError('Another fill-study writer holds the pool') from exc
        if not 0 < reserve <= POOL_CAP or sum(file_roster(base).values()) + reserve > POOL_CAP:
            raise ValueError('Fill pool cannot reserve operation; nothing is deleted')
        if shutil.disk_usage(base).free - reserve < 5_000_000_000:
            raise ValueError('Fill study would cross the 5GB free-space floor')
        yield base
        if sum(file_roster(base).values()) > POOL_CAP:
            raise ValueError('Fill pool exceeded capacity; evidence retained')


def validate_spec(spec):
    if spec.get('schema') != 'prediction-lab/announcement-fill-spec-v1' or spec.get('capture') != CAPTURE:
        raise ValueError('Unexpected frozen fill-study specification')
    if not isinstance(spec.get('simulation'), dict) or not spec['simulation'] or len(encoded(spec)) > 500_000:
        raise ValueError('Missing or oversized frozen simulation specification')
    archive = spec.get('archive', {})
    relative_name(archive.get('bundle_path', ''))
    relative_name(archive.get('roster_path', ''))
    for key in ('bundle_manifest_sha256', 'roster_sha256'):
        import re
        if not re.fullmatch(r'[0-9a-f]{64}', archive.get(key, '')):
            raise ValueError('Archive input requires a pinned SHA-256')
    if archive.get('window_before_ms') != 60_000 or archive.get('window_after_ms') != 130_000:
        raise ValueError('Pilot requires frozen announcement windows')
    return spec


def freeze_sources(folder):
    for name in SOURCE_NAMES:
        write_bytes(folder / 'source' / name, read_bytes(Path(__file__).parent / name, 1_000_000), 1_000_000)


def source_unchanged(folder, names=SOURCE_NAMES):
    for name in names:
        if read_bytes(folder/'source'/name, 1_000_000) != read_bytes(Path(__file__).parent/name, 1_000_000):
            raise ValueError('Implementation changed; use a new separately identified run')


def compressed_bytes(value):
    raw = encoded(value)
    if len(raw) > MAX_DECODED:
        raise ValueError('Decoded fill artifact exceeds limit')
    return gzip.compress(raw, compresslevel=6, mtime=0), {'uncompressed_bytes': len(raw), 'uncompressed_sha256': sha(raw)}


def load_compressed(folder, name, metadata, compressed_limit):
    size = metadata.get('uncompressed_bytes')
    if type(size) is not int or not 0 < size <= MAX_DECODED:
        raise ValueError('Invalid decoded fill-artifact bound')
    body = read_bytes(folder / relative_name(name), compressed_limit)
    with gzip.GzipFile(fileobj=io.BytesIO(body), mode='rb') as handle:
        raw = handle.read(size + 1)
    if len(raw) != size or sha(raw) != metadata.get('uncompressed_sha256'):
        raise ValueError('Decoded fill artifact size/hash mismatch')
    return json.loads(raw)


def seal(folder, kind, identity, status, cap):
    files = file_roster(folder)
    if sum(files.values()) + MANIFEST_CAP > cap:
        raise ValueError('Fill artifact reservation exhausted; evidence retained')
    artifacts = {name: {'bytes': count, 'sha256': sha(read_bytes(folder/name, cap))}
                 for name, count in sorted(files.items())}
    manifest = {'schema': 'prediction-lab/fill-manifest-v1', 'kind': kind, 'id': identity,
                'status': status, 'cap_bytes': cap, 'artifacts': artifacts,
                'real_orders': 0, 'paid_services': False}
    write_json(folder/'manifest.json', manifest, MANIFEST_CAP)
    return manifest


def verify(folder, kind, identity):
    manifest, raw = read_json(folder/'manifest.json', MANIFEST_CAP)
    if manifest.get('schema') != 'prediction-lab/fill-manifest-v1' or manifest.get('kind') != kind or manifest.get('id') != identity:
        raise ValueError('Fill manifest identity mismatch')
    cap = manifest.get('cap_bytes')
    if cap not in (LIVE_RESERVE, DATASET_RESERVE, RUN_RESERVE):
        raise ValueError('Invalid fill artifact reservation')
    required = {'spec.json', 'report.json', *('source/'+name for name in SOURCE_NAMES)}
    required |= {'dataset.json'} if kind == 'dataset' else {'dataset-manifest.json', 'report.json.gz'}
    artifacts = manifest.get('artifacts', {})
    files = file_roster(folder)
    if not required.issubset(artifacts) or set(files) != set(artifacts) | {'manifest.json'} or sum(files.values()) > cap:
        raise ValueError('Fill artifact roster/cap mismatch')
    for name, item in artifacts.items():
        relative_name(name)
        body = read_bytes(folder/name, cap)
        if len(body) != item.get('bytes') or sha(body) != item.get('sha256'):
            raise ValueError('Fill artifact hash mismatch: '+name)
    return manifest, raw


def _new_dataset(base, dataset_id, spec, kind):
    folder = base/'datasets'/identifier(dataset_id)
    if folder.exists():
        raise ValueError('Dataset already exists; old evidence is immutable')
    folder.mkdir(parents=True)
    write_json(folder/'spec.json', spec, 500_000)
    write_json(folder/'dataset.json', {'schema': 'prediction-lab/fill-dataset-v1', 'dataset_id': dataset_id,
                                     'source_kind': kind, 'real_orders': 0})
    freeze_sources(folder)
    return folder


def import_archive(root, dataset_id, spec):
    from . import fill_sources
    validate_spec(spec)
    spec = json.loads(encoded(spec))
    archive = spec['archive']
    roster, roster_raw = read_json(Path(root)/relative_name(archive['roster_path']), 500_000)
    bundle = Path(root)/relative_name(archive['bundle_path'])
    descriptor, descriptor_raw = read_json(bundle/'bundle.json', MANIFEST_CAP)
    if sha(roster_raw) != archive['roster_sha256'] or sha(descriptor_raw) != archive['bundle_manifest_sha256']:
        raise ValueError('Pinned historical input checksum mismatch')
    with writing(root, DATASET_RESERVE) as base:
        folder = _new_dataset(base, dataset_id, spec, 'historical_archive')
        write_bytes(folder/'roster.json', roster_raw, 500_000)
        write_bytes(folder/'bundle.json', descriptor_raw, MANIFEST_CAP)
        try:
            evidence = {x['sha256']: x for event in roster['events'] for x in event['source_evidence']}
            total = 0
            for digest, ref in evidence.items():
                body = read_bytes(Path(root)/relative_name(ref['path']), CONTROL_CAP)
                total += len(body)
                if total > CONTROL_CAP or sha(body) != digest:
                    raise ValueError('Announcement source evidence hash/budget mismatch')
                write_bytes(folder/'evidence'/(digest+'.bin'), body, CONTROL_CAP)
            capture = fill_sources.load_archive_capture(bundle, folder/'roster.json',
                window_before_ms=archive['window_before_ms'], window_after_ms=archive['window_after_ms'])
            compressed, metadata = compressed_bytes(capture)
            if sum(file_roster(folder).values()) + len(compressed) + MANIFEST_CAP + 100_000 > DATASET_RESERVE:
                raise ValueError('Normalized archive exceeds dataset reservation')
            source_unchanged(folder, ('fill_sources.py', 'fill_study.py', 'pendulum.py',
                                     'acquisition_sources.py', 'reward_sources.py', 'reward_study.py'))
            if read_bytes(bundle/'bundle.json', MANIFEST_CAP) != descriptor_raw:
                raise ValueError('Archive descriptor changed during import')
            write_bytes(folder/'capture.json.gz', compressed, DATASET_RESERVE)
            write_json(folder/'capture-index.json', metadata, 100_000)
            status = 'completed'
            result = {'events': len(capture.get('events', [])), 'markets': len(capture.get('markets', [])),
                      'trades': len(capture.get('trades', [])), 'observations': len(capture.get('observations', [])),
                      'quality': capture.get('quality', capture.get('archive_quality')), 'decoded_bytes': metadata['uncompressed_bytes']}
        except Exception as exc:
            status, result = 'failed', {'error': str(exc)}
        report = {'dataset_id': dataset_id, 'status': status, 'source_kind': 'historical_archive',
                  'result': result, 'real_orders': 0, 'paid_services': False}
        write_json(folder/'report.json', report, 1_000_000)
        seal(folder, 'dataset', dataset_id, status, DATASET_RESERVE)
        return {**report, 'output': str(folder)}


def collect(root, dataset_id, spec, selection_path):
    from . import fill_sources
    validate_spec(spec)
    spec = json.loads(encoded(spec))
    selection, raw = read_json(selection_path, 500_000)
    with writing(root, LIVE_RESERVE) as base:
        folder = _new_dataset(base, dataset_id, spec, 'live_public')
        write_bytes(folder/'selection.json', raw, 500_000)
        write_json(folder/'selection-ref.json', {'sha256': sha(raw), 'path': str(Path(selection_path).absolute())})
        try:
            # Frozen source references use paths relative to the selection file.
            total = 0
            for ref in selection.get('evidence', []):
                body = read_bytes(Path(selection_path).parent/relative_name(ref['path']), CONTROL_CAP)
                total += len(body)
                if total > CONTROL_CAP or sha(body) != ref['sha256']:
                    raise ValueError('Live selection evidence hash/budget mismatch')
                target = folder/'evidence'/(ref['sha256']+'.bin')
                if not target.exists():
                    write_bytes(target, body, CONTROL_CAP)
            result = fill_sources.capture(folder/'tape', selection, spec['capture'])
            source_unchanged(folder, ('fill_sources.py', 'fill_study.py', 'acquisition_sources.py', 'reward_sources.py', 'reward_study.py'))
            status = 'completed' if result.get('status') in ('completed', 'complete') else result.get('status', 'failed')
        except Exception as exc:
            status, result = 'failed', {'error': str(exc)}
        report = {'dataset_id': dataset_id, 'status': status, 'source_kind': 'live_public',
                  'result': result, 'real_orders': 0, 'paid_services': False}
        write_json(folder/'report.json', report, 1_000_000)
        seal(folder, 'dataset', dataset_id, status, LIVE_RESERVE)
        return {**report, 'output': str(folder)}


def load_dataset(root, dataset_id):
    from . import fill_sources
    folder = Path(root)/POOL/'datasets'/identifier(dataset_id)
    manifest, raw = verify(folder, 'dataset', dataset_id)
    info, _ = read_json(folder/'dataset.json', 100_000)
    if manifest['status'] != 'completed' or info.get('dataset_id') != dataset_id:
        raise ValueError('Dataset is not a completed matching capture/import')
    if info['source_kind'] == 'historical_archive':
        metadata, _ = read_json(folder/'capture-index.json', 100_000)
        capture = load_compressed(folder, 'capture.json.gz', metadata, DATASET_RESERVE)
    elif info['source_kind'] == 'live_public':
        capture = fill_sources.load_capture(folder/'tape')
    else:
        raise ValueError('Unknown fill dataset type')
    spec, _ = read_json(folder/'spec.json', 500_000)
    return capture, spec, raw


def analyze(root, dataset_id):
    from . import fill_simulator
    folder = Path(root)/POOL/'datasets'/identifier(dataset_id)
    _, descriptor = verify(folder, 'dataset', dataset_id)
    spec, _ = read_json(folder/'spec.json', 500_000)
    validate_spec(spec)
    with writing(root, RUN_RESERVE) as base:
        run_id = 'fills-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')+'-'+uuid.uuid4().hex[:8]
        run = base/'runs'/run_id
        run.mkdir(parents=True)
        write_json(run/'spec.json', spec, 500_000)
        write_bytes(run/'dataset-manifest.json', descriptor, MANIFEST_CAP)
        freeze_sources(run)
        try:
            capture, _, _ = load_dataset(root, dataset_id)
            result = fill_simulator.simulate_capture(capture, spec['simulation'])
            source_unchanged(run)
            if verify(folder, 'dataset', dataset_id)[1] != descriptor:
                raise ValueError('Dataset changed during analysis')
            status = 'completed'
        except Exception as exc:
            status, result = 'failed', {'error': str(exc), 'profitability_established': False}
        report = {'schema': 'prediction-lab/announcement-fill-run-v1', 'run_id': run_id,
                  'dataset_id': dataset_id, 'status': status, 'result': result,
                  'real_orders': 0, 'actual_fills': 0, 'paid_services': False}
        try:
            compressed, metadata = compressed_bytes(report)
            if sum(file_roster(run).values()) + len(compressed) + MANIFEST_CAP + 500_000 > RUN_RESERVE:
                raise ValueError('Derived fill report exceeds reservation')
        except ValueError as exc:
            report.update(status='failed', result={'error': str(exc), 'profitability_established': False})
            compressed, metadata = compressed_bytes(report)
        index = {**{k: report[k] for k in ('schema','run_id','dataset_id','status','real_orders','actual_fills','paid_services')},
                 **metadata, 'full_report': 'report.json.gz', 'summary': report['result'].get('summary'),
                 'error': report['result'].get('error')}
        write_bytes(run/'report.json.gz', compressed, RUN_RESERVE)
        write_json(run/'report.json', index, 500_000)
        seal(run, 'run', run_id, report['status'], RUN_RESERVE)
        return {**index, 'output': str(run)}


def inspect(root, identity):
    base = Path(root)/POOL
    kind = 'dataset' if (base/'datasets'/identifier(identity)).exists() else 'run'
    folder = base/('datasets' if kind == 'dataset' else 'runs')/identity
    verify(folder, kind, identity)
    report, _ = read_json(folder/'report.json', 1_000_000)
    if kind == 'run':
        if report.get('full_report') != 'report.json.gz':
            raise ValueError('Unexpected fill report index')
        decoded = load_compressed(folder, 'report.json.gz', report, RUN_RESERVE)
        if any(decoded.get(k) != report.get(k) for k in ('run_id','dataset_id','status')):
            raise ValueError('Fill report/index mismatch')
        report = decoded
    if report.get('dataset_id' if kind == 'dataset' else 'run_id') != identity:
        raise ValueError('Fill report identity mismatch')
    return {**report, 'artifact_integrity': 'verified'}


def reproduce(root, run_id):
    from . import fill_simulator
    report = inspect(root, run_id)
    if report.get('run_id') != run_id or report['status'] != 'completed':
        raise ValueError('Only completed fill analyses can be reproduced')
    run = Path(root)/POOL/'runs'/identifier(run_id)
    source_unchanged(run)
    capture, spec, descriptor = load_dataset(root, report['dataset_id'])
    if descriptor != read_bytes(run/'dataset-manifest.json', MANIFEST_CAP):
        raise ValueError('Pinned fill dataset manifest changed')
    if encoded(spec) != encoded(read_json(run/'spec.json', 500_000)[0]):
        raise ValueError('Frozen fill specification mismatch')
    result = fill_simulator.simulate_capture(capture, spec['simulation'])
    source_unchanged(run)
    verify(Path(root)/POOL/'datasets'/report['dataset_id'], 'dataset', report['dataset_id'])
    return {'run_id': run_id, 'reproduced': encoded(result) == encoded(report['result']),
            'result_sha256': sha(encoded(result)), 'expected_sha256': sha(encoded(report['result'])),
            'classification': 'same-code deterministic reproduction', 'independent_validation': False, 'real_orders': 0}
