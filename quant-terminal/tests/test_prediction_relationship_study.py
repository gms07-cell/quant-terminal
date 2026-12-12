"""Immutable-run tests use only synthetic inputs and a stub economic evaluator."""
from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace
import json
import pytest
from terminal.prediction_lab import relationship_study as s, relationship_replay as r
from test_prediction_relationship_replay import group


def fixture(tmp_path, monkeypatch):
    g = group(); markets = []
    for m in g['markets']:
        markets.append({'id': m['market_id'], 'conditionId': m['condition_id'], 'description': m['rules'],
                        'outcomes': '["Yes","No"]', 'clobTokenIds': json.dumps([m['token_yes'], m['token_no']])})
    raw = s.encoded([{'markets': markets}]); (tmp_path/'evidence.json').write_bytes(raw)
    for m in g['markets']: m['evidence']['sha256'] = s.sha(raw)
    registry = {'schema': 'prediction-lab/relationship-registry-v1', 'max_active_markets': 3, 'groups': [g]}
    raw_registry = s.encoded(registry); (tmp_path/'registry.json').write_bytes(raw_registry)
    spec = {'schema': 'prediction-lab/relationship-study-v1', 'frozen_at_utc': '2026-11-29T14:00:00Z',
        'dataset': {'id': s.DATASET_ID, 'manifest_sha256': s.DATASET_SHA, 'decoded_sha256': s.DECODED_SHA},
        'registry': {'path': 'registry.json', 'sha256': s.sha(raw_registry)},
        'design': deepcopy(r.DESIGN), 'evidence': deepcopy(r.EVIDENCE), 'real_orders': 0, 'paid_services': False}
    (tmp_path/'spec.json').write_bytes(s.encoded(spec))
    monkeypatch.setattr(s, 'load_input', lambda *a: ({'synthetic_fixture': True}, b'fixture-descriptor'))
    monkeypatch.setattr(s.event_study, 'verify', lambda *a: ({}, b'fixture-descriptor'))
    def evaluate(capture, design, registry):
        assert capture == {'synthetic_fixture': True}
        return {'synthetic_fixture': True, 'summary': {'cases': 0}, 'profitability_established': False}
    monkeypatch.setattr(r, 'analyze', evaluate)
    return spec, registry


def execute(tmp_path): return s.run(tmp_path, 'fixture', 'spec.json', 'registry.json')


def test_immutable_run_inspect_and_exact_reproduction(tmp_path, monkeypatch):
    fixture(tmp_path, monkeypatch); result = execute(tmp_path)
    assert result['status'] == 'completed'
    folder = tmp_path/s.POOL/'runs/fixture'
    assert all((folder/'source'/name).is_file() for name in s.SOURCE_NAMES)
    assert not (folder/'capture.json.gz').exists()
    assert s.inspect(tmp_path, 'fixture')['artifact_integrity'] == 'verified'
    assert s.reproduce(tmp_path, 'fixture')['reproduced']
    with pytest.raises(FileExistsError): execute(tmp_path)


def test_result_digest_excludes_run_id_and_wall_timestamp(tmp_path, monkeypatch):
    fixture(tmp_path, monkeypatch)
    a = execute(tmp_path); b = s.run(tmp_path, 'fixture2', 'spec.json', 'registry.json')
    assert a['result_sha256'] == b['result_sha256']


def test_frozen_source_tamper_is_detected(tmp_path, monkeypatch):
    fixture(tmp_path, monkeypatch); execute(tmp_path)
    (tmp_path/s.POOL/'runs/fixture/source/relationship_replay.py').write_text('altered')
    with pytest.raises(ValueError, match='artifact changed'): s.inspect(tmp_path, 'fixture')


def test_changed_runtime_source_blocks_reproduction_without_touching_real_source(tmp_path, monkeypatch):
    fixture(tmp_path, monkeypatch); execute(tmp_path); original = s.read_bytes
    target = Path(s.__file__).parent/'relationship_replay.py'
    def reader(path, limit=s.RUN_CAP):
        return b'changed runtime fixture' if Path(path) == target else original(path, limit)
    monkeypatch.setattr(s, 'read_bytes', reader)
    with pytest.raises(ValueError, match='source changed'): s.reproduce(tmp_path, 'fixture')


@pytest.mark.parametrize('name', ['registry.json', 'spec.json', 'evidence.json'])
def test_original_input_or_evidence_tamper_blocks_reproduction(tmp_path, monkeypatch, name):
    fixture(tmp_path, monkeypatch); execute(tmp_path)
    with (tmp_path/name).open('ab') as f: f.write(b' ')
    with pytest.raises(ValueError): s.reproduce(tmp_path, 'fixture')


def test_raw_metadata_identity_tamper_cannot_pass_merely_with_updated_hash(tmp_path, monkeypatch):
    spec, registry = fixture(tmp_path, monkeypatch)
    body = json.loads((tmp_path/'evidence.json').read_bytes()); body[0]['markets'][0]['clobTokenIds'] = '["foreign","other"]'
    raw = s.encoded(body); (tmp_path/'evidence.json').write_bytes(raw)
    for m in registry['groups'][0]['markets']: m['evidence']['sha256'] = s.sha(raw)
    with pytest.raises(ValueError, match='identity or rule'): s.verify_registry_evidence(tmp_path, registry)


def test_pool_lock_and_free_space_floor_are_enforced(tmp_path, monkeypatch):
    fixture(tmp_path, monkeypatch)
    with s.writing(tmp_path):
        with pytest.raises(ValueError, match='writer'): execute(tmp_path)
    monkeypatch.setattr(s.shutil, 'disk_usage', lambda path: SimpleNamespace(free=5_000_000_000))
    with pytest.raises(ValueError, match='five GB'): execute(tmp_path)


def test_pool_capacity_reserves_full_run_without_deleting_existing_evidence(tmp_path, monkeypatch):
    fixture(tmp_path, monkeypatch)
    base = tmp_path/s.POOL; base.mkdir(parents=True)
    prior = base/'prior-fixture.bin'
    with prior.open('wb') as handle: handle.truncate(s.POOL_CAP-s.RUN_CAP+1)
    with pytest.raises(ValueError, match='reserve'): execute(tmp_path)
    assert prior.stat().st_size == s.POOL_CAP-s.RUN_CAP+1


def test_oversized_source_roster_is_rejected_before_copying_any_source(tmp_path, monkeypatch):
    folder = tmp_path/'run'; folder.mkdir(); (folder/'spec.json').write_text('{}')
    monkeypatch.setattr(s, 'SOURCE_NAMES', tuple('fake'+str(i)+'.py' for i in range(10)))
    payload = b'x'*2_000_000
    monkeypatch.setattr(s, 'read_bytes', lambda *a: payload)
    with pytest.raises(ValueError, match='source/control reservation'): s.freeze(folder)
    assert not (folder/'source').exists()


def test_wrong_decoded_dataset_is_rejected_before_loader(tmp_path, monkeypatch):
    spec, _ = fixture(tmp_path, monkeypatch)
    folder = tmp_path/s.event_study.POOL/'datasets'/s.DATASET_ID; folder.mkdir(parents=True)
    (folder/'capture-index.json').write_bytes(s.encoded({'uncompressed_bytes': s.DECODED_BYTES+1,
                                                       'uncompressed_sha256': s.DECODED_SHA}))
    def forbidden(*a): raise AssertionError('Unbounded dataset loader called')
    monkeypatch.setattr(s.event_study, 'load_dataset', forbidden)
    # The fixture stubs load_input for store tests; use the original source
    # through its function captured before installing this fixture below.
    with pytest.raises(ValueError, match='decoded dataset'): ORIGINAL_LOAD_INPUT(tmp_path, spec)


def test_symlink_and_escaping_input_paths_are_rejected(tmp_path, monkeypatch):
    fixture(tmp_path, monkeypatch)
    (tmp_path/'linked.json').symlink_to(tmp_path/'spec.json')
    with pytest.raises(ValueError, match='Symlink'): s.run(tmp_path, 'fixture', 'linked.json', 'registry.json')
    with pytest.raises(ValueError, match='escapes'): s.run(tmp_path, 'fixture', '../outside.json', 'registry.json')
    with pytest.raises(ValueError): s.run(tmp_path, '../bad-id', 'spec.json', 'registry.json')


def test_failed_evaluation_is_retained_as_immutable_failed_attempt(tmp_path, monkeypatch):
    fixture(tmp_path, monkeypatch)
    def fail(*a): raise ValueError('synthetic evaluator failure')
    monkeypatch.setattr(r, 'analyze', fail)
    result = execute(tmp_path)
    assert result['status'] == 'failed' and 'synthetic evaluator failure' in result['error']
    assert s.inspect(tmp_path, 'fixture')['status'] == 'failed'
    with pytest.raises(ValueError, match='completed'): s.reproduce(tmp_path, 'fixture')


def test_strict_spec_rejects_numeric_coercion_and_design_change(tmp_path, monkeypatch):
    spec, _ = fixture(tmp_path, monkeypatch)
    for mutate in (lambda x: x['design'].update(placement_latency_ms=250.0),
                   lambda x: x['design'].update(quantity='11'),
                   lambda x: x['evidence'].update(actual_fills_verified=0)):
        changed = deepcopy(spec); mutate(changed)
        with pytest.raises(ValueError): s.validate_spec(changed)
    with pytest.raises(ValueError, match='Duplicate'): s.decode('{"x":1,"x":2}')


ORIGINAL_LOAD_INPUT = s.load_input
