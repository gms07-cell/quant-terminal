"""Small immutable offline relationship runs over one exact retained dataset."""
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
import fcntl
import gzip
import hashlib
import io
import json
import re
import shutil

from . import event_study, relationship_replay, relationships
from .reward_study import encoded, sha, safe_path, read_bytes, write_bytes, write_json, identifier, relative_name, file_roster

POOL = 'output/prediction-relationships'
POOL_CAP = 64_000_000
RUN_CAP = 16_000_000
MANIFEST_CAP = 1_000_000
CONTROL_CAP = 4_000_000
REPORT_DECODED_CAP = 128_000_000
DATASET_ID = 'macro-event-replay-v3'
DATASET_SHA = '1af00c1674297e765fd70a1a16d5511e952a16f14854241c65aa351784aa0aff'
DECODED_SHA = '2eed121c5fe6a694db2c46727ee4be425b70674adf66afed78e7bfcbbb1a3909'
DECODED_BYTES = 103806203
SOURCE_NAMES = tuple(dict.fromkeys((*event_study.SOURCE_NAMES, 'relationships.py', 'relationship_replay.py', 'relationship_study.py')))


def decode(raw):
    def pairs(items):
        value = {}
        for key, item in items:
            if key in value: raise ValueError('Duplicate control JSON key')
            value[key] = item
        return value
    def nonfinite(value): raise ValueError('Nonfinite JSON constant')
    return json.loads(raw, object_pairs_hook=pairs, parse_constant=nonfinite)


def read_json(path, limit=CONTROL_CAP):
    raw = read_bytes(path, limit)
    return decode(raw), raw


def validate_spec(spec):
    required = {'schema', 'frozen_at_utc', 'dataset', 'registry', 'design', 'evidence', 'real_orders', 'paid_services'}
    if not isinstance(spec, dict) or set(spec) != required: raise ValueError('Unexpected relationship specification keys')
    if (spec['schema'] != 'prediction-lab/relationship-study-v1' or type(spec['real_orders']) is not int
            or spec['real_orders'] != 0 or spec['paid_services'] is not False
            or spec['dataset'] != {'id': DATASET_ID, 'manifest_sha256': DATASET_SHA, 'decoded_sha256': DECODED_SHA}
            or encoded(spec['design']) != encoded(relationship_replay.DESIGN)
            or encoded(spec['evidence']) != encoded(relationship_replay.EVIDENCE)):
        raise ValueError('Relationship specification differs from frozen design')
    stamp = datetime.fromisoformat(spec['frozen_at_utc'].replace('Z', '+00:00'))
    if stamp.tzinfo is None: raise ValueError('Frozen specification needs an explicit timezone')
    registry = spec['registry']
    if not isinstance(registry, dict) or set(registry) != {'path', 'sha256'}:
        raise ValueError('Registry path/hash required')
    relative_name(registry['path'])
    if not isinstance(registry['sha256'], str) or not re.fullmatch('[0-9a-f]{64}', registry['sha256']):
        raise ValueError('Registry hash is not pinned')
    return decode(encoded(spec))


def _input(root, path):
    root = safe_path(Path(root)).resolve()
    path = Path(path)
    candidate = safe_path(path if path.is_absolute() else root/path)
    resolved = candidate.resolve()
    if not resolved.is_relative_to(root): raise ValueError('Input escapes the study root')
    return candidate, str(resolved.relative_to(root))


def verify_registry_evidence(root, registry):
    """Authenticate raw Gamma roster, exact token identities and full rule bytes."""
    references = {}; decoded = {}; total = 0
    for group in registry['groups']:
        paths = {market['evidence']['path'] for market in group['markets']}
        if len(paths) != 1: raise ValueError('Each full event roster requires one retained metadata artifact')
        path = next(iter(paths))
        for market in group['markets']:
            expected = market['evidence']['sha256']
            if path in references and references[path]['sha256'] != expected:
                raise ValueError('Conflicting registry evidence hash')
            if path not in references:
                raw = read_bytes(Path(root)/relative_name(path), CONTROL_CAP)
                total += len(raw)
                if total > 8_000_000 or sha(raw) != expected: raise ValueError('Relationship evidence hash or byte bound')
                references[path] = {'sha256': expected, 'bytes': len(raw)}; decoded[path] = decode(raw)
        body = decoded[path]
        if not isinstance(body, list) or len(body) != 1 or not isinstance(body[0].get('markets'), list):
            raise ValueError('Expected one exact retained event metadata roster')
        original = {str(market['id']): market for market in body[0]['markets']}
        if len(original) != len(body[0]['markets']) or set(original) != set(group['universe_market_ids']):
            raise ValueError('Registry universe differs from full retained metadata roster')
        for market in group['markets']:
            source = original[market['market_id']]
            outcomes, tokens = source['outcomes'], source['clobTokenIds']
            outcomes = decode(outcomes) if isinstance(outcomes, str) else outcomes
            tokens = decode(tokens) if isinstance(tokens, str) else tokens
            if not isinstance(outcomes, list) or not isinstance(tokens, list) or len(outcomes) != 2 or len(tokens) != 2:
                raise ValueError('Retained binary token roster is malformed')
            mapped = dict(zip((str(x).upper() for x in outcomes), map(str, tokens)))
            if (mapped != {'YES': market['token_yes'], 'NO': market['token_no']}
                    or source.get('conditionId') != market['condition_id']
                    or source.get('description') != market['rules']):
                raise ValueError('Retained market identity or rule bytes differ from registry')
    return references


def load_input(root, spec):
    folder = safe_path(Path(root)/event_study.POOL/'datasets'/DATASET_ID)
    index, _ = read_json(folder/'capture-index.json', 100000)
    if index != {'uncompressed_bytes': DECODED_BYTES, 'uncompressed_sha256': DECODED_SHA}:
        raise ValueError('Exact corrected decoded dataset is required')
    capture, original_spec, descriptor = event_study.load_dataset(root, DATASET_ID)
    if sha(descriptor) != spec['dataset']['manifest_sha256']:
        raise ValueError('Corrected dataset manifest differs')
    return capture, descriptor


@contextmanager
def writing(root):
    base = safe_path(Path(root)/POOL); base.mkdir(parents=True, exist_ok=True)
    with (base/'.writer.lock').open('a+b') as lock:
        try: fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc: raise ValueError('Another relationship writer is active') from exc
        if sum(file_roster(base).values())+RUN_CAP > POOL_CAP:
            raise ValueError('Relationship pool cannot reserve a run; prior evidence is retained')
        if shutil.disk_usage(base).free-RUN_CAP < 5_000_000_000:
            raise ValueError('Relationship run would cross five GB free-space floor')
        yield base
        if sum(file_roster(base).values()) > POOL_CAP: raise ValueError('Relationship pool exceeded its bound')


def freeze(folder):
    sources = {name: read_bytes(Path(__file__).parent/name, 2_000_000) for name in SOURCE_NAMES}
    if sum(file_roster(folder).values())+sum(map(len, sources.values()))+MANIFEST_CAP+500000 > RUN_CAP:
        raise ValueError('Relationship source/control reservation exceeds run bound')
    for name, body in sources.items():
        write_bytes(folder/'source'/name, body, 2_000_000)


def source_unchanged(folder):
    for name in SOURCE_NAMES:
        if read_bytes(folder/'source'/name, 2_000_000) != read_bytes(Path(__file__).parent/name, 2_000_000):
            raise ValueError('Relationship source changed: '+name)


def seal(folder, identity, status):
    files = file_roster(folder)
    if sum(files.values())+MANIFEST_CAP > RUN_CAP: raise ValueError('Relationship run reservation exceeded; evidence retained')
    manifest = {'schema': 'prediction-lab/relationship-run-manifest-v1', 'id': identity, 'status': status,
        'cap_bytes': RUN_CAP, 'real_orders': 0, 'paid_services': False,
        'files': {name: {'bytes': size, 'sha256': sha(read_bytes(folder/name, RUN_CAP))} for name, size in sorted(files.items())}}
    write_json(folder/'manifest.json', manifest, MANIFEST_CAP)


def verify(folder, identity):
    manifest, _ = read_json(folder/'manifest.json', MANIFEST_CAP)
    if (manifest.get('schema') != 'prediction-lab/relationship-run-manifest-v1' or manifest.get('id') != identity
            or manifest.get('cap_bytes') != RUN_CAP): raise ValueError('Relationship manifest identity or cap mismatch')
    roster = file_roster(folder); files = manifest.get('files', {})
    required = {'spec.json', 'registry.json', 'input-references.json', 'evidence-references.json', 'report.json', 'result.json.gz',
                *('source/'+name for name in SOURCE_NAMES)}
    if manifest.get('status') == 'completed': required.add('dataset-manifest.json')
    if set(roster) != set(files)|{'manifest.json'} or not required <= set(files) or sum(roster.values()) > RUN_CAP:
        raise ValueError('Relationship artifact roster or cap mismatch')
    for name, reference in files.items():
        raw = read_bytes(folder/relative_name(name), RUN_CAP)
        if len(raw) != reference['bytes'] or sha(raw) != reference['sha256']:
            raise ValueError('Relationship artifact changed: '+name)
    return manifest


def run(root, identity, spec_path, registry_path):
    identifier(identity); root = safe_path(Path(root)).resolve()
    sp, spec_relative = _input(root, spec_path); rp, registry_relative = _input(root, registry_path)
    spec, spec_raw = read_json(sp, 500000); spec = validate_spec(spec)
    registry, registry_raw = read_json(rp); registry = relationships.validate_registry(registry)
    if registry_relative != spec['registry']['path'] or sha(registry_raw) != spec['registry']['sha256']:
        raise ValueError('Registry differs from frozen path/hash')
    evidence = verify_registry_evidence(root, registry)
    with writing(root) as base:
        folder = base/'runs'/identity; folder.mkdir(parents=True, exist_ok=False)
        write_bytes(folder/'spec.json', spec_raw, 500000); write_bytes(folder/'registry.json', registry_raw, CONTROL_CAP)
        write_json(folder/'input-references.json', {'spec_path': spec_relative, 'registry_path': registry_relative})
        write_json(folder/'evidence-references.json', evidence); freeze(folder)
        try:
            capture, descriptor = load_input(root, spec)
            write_bytes(folder/'dataset-manifest.json', descriptor, event_study.MANIFEST_CAP)
            result = relationship_replay.analyze(capture, spec, registry)
            source_unchanged(folder)
            if event_study.verify(root/event_study.POOL/'datasets'/DATASET_ID, 'dataset', DATASET_ID)[1] != descriptor:
                raise ValueError('Dataset changed during relationship analysis')
            if verify_registry_evidence(root, registry) != evidence or read_bytes(sp, 500000) != spec_raw or read_bytes(rp, CONTROL_CAP) != registry_raw:
                raise ValueError('Relationship inputs changed during analysis')
            status = 'completed'
        except Exception as exc:
            status = 'failed'; result = {'error': type(exc).__name__+': '+str(exc), 'profitability_established': False}
        raw = encoded(result)
        if len(raw) > REPORT_DECODED_CAP: raise ValueError('Relationship decoded result bound; source/input retained')
        packed = gzip.compress(raw, mtime=0)
        if sum(file_roster(folder).values())+len(packed)+MANIFEST_CAP+500000 > RUN_CAP:
            raise ValueError('Relationship report reservation exceeded; source/input retained')
        write_bytes(folder/'result.json.gz', packed, RUN_CAP)
        report = {'schema': 'prediction-lab/relationship-run-v1', 'id': identity, 'status': status,
            'created_at_utc': datetime.now(timezone.utc).isoformat(), 'result_sha256': sha(raw),
            'result_decoded_bytes': len(raw), 'summary': result.get('summary'), 'error': result.get('error'),
            'actual_fills': 0, 'real_orders': 0, 'paid_services': False}
        write_json(folder/'report.json', report, 500000); seal(folder, identity, status)
        return {**report, 'output': str(folder)}


def inspect(root, identity):
    identifier(identity); folder = safe_path(Path(root)/POOL/'runs'/identity)
    manifest = verify(folder, identity); report, _ = read_json(folder/'report.json', 500000)
    size = report.get('result_decoded_bytes')
    if type(size) is not int or not 0 < size <= REPORT_DECODED_CAP: raise ValueError('Relationship decoded report bound')
    compressed = read_bytes(folder/'result.json.gz', RUN_CAP)
    with gzip.GzipFile(fileobj=io.BytesIO(compressed)) as stream: raw = stream.read(size+1)
    if len(raw) != size or sha(raw) != report['result_sha256']: raise ValueError('Relationship decoded result hash mismatch')
    if report.get('id') != identity or report.get('status') != manifest['status']:
        raise ValueError('Relationship report/manifest mismatch')
    return {**report, 'result': decode(raw), 'artifact_integrity': 'verified'}


def reproduce(root, identity):
    root = safe_path(Path(root)).resolve(); report = inspect(root, identity)
    if report['status'] != 'completed': raise ValueError('Only a completed relationship run can reproduce')
    folder = root/POOL/'runs'/identity; source_unchanged(folder)
    spec, spec_raw = read_json(folder/'spec.json', 500000); validate_spec(spec)
    registry, registry_raw = read_json(folder/'registry.json'); relationships.validate_registry(registry)
    refs, _ = read_json(folder/'input-references.json')
    if (read_bytes(root/relative_name(refs['spec_path']), 500000) != spec_raw
            or read_bytes(root/relative_name(refs['registry_path']), CONTROL_CAP) != registry_raw
            or sha(registry_raw) != spec['registry']['sha256']): raise ValueError('Frozen relationship inputs changed')
    evidence, _ = read_json(folder/'evidence-references.json')
    if verify_registry_evidence(root, registry) != evidence: raise ValueError('Relationship evidence changed')
    capture, descriptor = load_input(root, spec)
    if descriptor != read_bytes(folder/'dataset-manifest.json', event_study.MANIFEST_CAP):
        raise ValueError('Relationship dataset descriptor changed')
    result = relationship_replay.analyze(capture, spec, registry); source_unchanged(folder)
    if (event_study.verify(root/event_study.POOL/'datasets'/DATASET_ID, 'dataset', DATASET_ID)[1] != descriptor
            or verify_registry_evidence(root, registry) != evidence
            or read_bytes(root/relative_name(refs['spec_path']), 500000) != spec_raw
            or read_bytes(root/relative_name(refs['registry_path']), CONTROL_CAP) != registry_raw):
        raise ValueError('Relationship inputs changed during reproduction')
    actual = sha(encoded(result))
    return {'id': identity, 'reproduced': actual == report['result_sha256'], 'result_sha256': actual,
            'expected_sha256': report['result_sha256'], 'independent_validation': False, 'real_orders': 0}
