import hashlib
import json
import shutil
from datetime import datetime, timezone
from pathlib import Path

import pytest

from terminal import weather_engine_results as results


def fixture_report(root):
    base = root / results.BASE
    folder = base / 'reports' / '20261126-fixture'
    folder.mkdir(parents=True)
    raw = json.dumps({'study_id': results.STUDY_ID, 'created_at': '2026-11-26T02:00:00Z',
                      'status': 'awaiting_capacity', 'cities': [], 'opportunities': []}).encode()
    (folder / 'report.json').write_bytes(raw)
    manifest = json.dumps({'study_id': results.STUDY_ID, 'report_id': folder.name,
                           'artifacts': {'report.json': hashlib.sha256(raw).hexdigest()}}).encode()
    (folder / 'manifest.json').write_bytes(manifest)
    (base / 'current-report.json').write_text(json.dumps({'report_id': folder.name, 'manifest_sha256': hashlib.sha256(manifest).hexdigest()}))
    (base / 'status.json').write_text(json.dumps({'status': 'awaiting_capacity', 'heartbeat_at': datetime.now(timezone.utc).isoformat()}))
    return base, folder


def test_report_reading_does_not_import_candidate(tmp_path):
    base, folder = fixture_report(tmp_path)
    (base / 'source').mkdir()
    (base / 'source' / 'collector.py').write_text('raise RuntimeError("candidate must never run in service")')
    report = results.overview(tmp_path)
    assert report['integrity'] == 'verified'
    assert report['runtime']['fresh']
    assert report['runtime']['status'] == 'awaiting_capacity'
    assert report['paper_eligible'] is False


def test_corruption_withholds_every_opportunity(tmp_path):
    base, folder = fixture_report(tmp_path)
    (folder / 'report.json').write_text('{"opportunities":[{"probability":0.99}]}')
    report = results.overview(tmp_path)
    assert report['integrity'] == 'failed'
    assert 'opportunities' not in report
    assert 'checksum' in report['error']


@pytest.mark.parametrize('name', ['../status.json', '/etc/passwd', 'unknown.json'])
def test_artifact_path_is_declared_and_contained(tmp_path, name):
    _, folder = fixture_report(tmp_path)
    with pytest.raises(ValueError):
        results.artifact(tmp_path, folder.name, name)


def test_symlink_report_and_manifest_pointer_tampering_rejected(tmp_path):
    base, folder = fixture_report(tmp_path)
    raw = (folder / 'report.json').read_bytes()
    (base / 'elsewhere.json').write_bytes(raw)
    (folder / 'report.json').unlink()
    (folder / 'report.json').symlink_to(base / 'elsewhere.json')
    assert results.overview(tmp_path)['integrity'] == 'failed'
    (folder / 'report.json').unlink()
    (folder / 'report.json').write_bytes(raw)
    (folder / 'manifest.json').write_text('{}')
    assert results.overview(tmp_path)['integrity'] == 'failed'


def test_stale_heartbeat_does_not_hide_retained_verified_report(tmp_path):
    base, _ = fixture_report(tmp_path)
    (base / 'status.json').write_text(json.dumps({'status':'running','heartbeat_at':'2020-01-01T00:00:00Z'}))
    report = results.overview(tmp_path)
    assert report['integrity'] == 'verified'
    assert report['runtime']['fresh'] is False


def test_missing_study_and_corrupt_status_are_explicit(tmp_path):
    assert results.overview(tmp_path) == {'status':'not_installed'}
    base, _ = fixture_report(tmp_path)
    (base / 'status.json').write_text('[]')
    assert results.overview(tmp_path)['runtime']['status'] == 'unknown'


def test_collector_failure_reason_is_visible_beside_retained_report(tmp_path):
    base, _ = fixture_report(tmp_path)
    (base / 'status.json').write_text(json.dumps({'status':'failed','heartbeat_at':datetime.now(timezone.utc).isoformat(),
                                                'last_error':'source hash changed','stop_reason':'retained_failure'}))
    report = results.overview(tmp_path)
    assert report['integrity'] == 'verified'
    assert report['runtime']['reason'] == 'source hash changed'


def rewrite_report(base, folder, value=None, raw=None):
    raw = raw if raw is not None else json.dumps(value).encode()
    (folder / 'report.json').write_bytes(raw)
    manifest = json.loads((folder / 'manifest.json').read_text())
    manifest['artifacts']['report.json'] = hashlib.sha256(raw).hexdigest()
    manifest_raw = json.dumps(manifest).encode()
    (folder / 'manifest.json').write_bytes(manifest_raw)
    (base / 'current-report.json').write_text(json.dumps({
        'report_id': folder.name, 'manifest_sha256': hashlib.sha256(manifest_raw).hexdigest()}))


def swap_after_first_read(monkeypatch, target, replacement):
    """A writer replaces the file immediately after one completed byte read."""
    original = Path.open
    reads = []

    class SwappingReader:
        def __init__(self, handle):
            self.handle = handle

        def __enter__(self):
            self.handle.__enter__()
            return self

        def __exit__(self, *args):
            return self.handle.__exit__(*args)

        def read(self, *args):
            raw = self.handle.read(*args)
            reads.append(raw)
            if len(reads) == 1:
                target.write_bytes(replacement)
            return raw

    def racing_open(path, *args, **kwargs):
        handle = original(path, *args, **kwargs)
        if path == target and args and args[0] == 'rb':
            return SwappingReader(handle)
        return handle

    monkeypatch.setattr(Path, 'open', racing_open)
    return reads


def test_report_parses_only_the_bytes_whose_checksum_was_verified(tmp_path, monkeypatch):
    base, folder = fixture_report(tmp_path)
    path = (folder / 'report.json').resolve()
    changed = json.loads(path.read_bytes())
    changed['opportunities'] = [{'status': 'eligible', 'probability': 0.99}]
    reads = swap_after_first_read(monkeypatch, path, json.dumps(changed).encode())
    report = results.report(tmp_path)
    assert report['integrity'] == 'verified'
    assert report['opportunities'] == []
    assert len(reads) == 1


def test_download_returns_exact_verified_bytes_even_if_file_changes(tmp_path, monkeypatch):
    _, folder = fixture_report(tmp_path)
    path = (folder / 'report.json').resolve()
    original = path.read_bytes()
    reads = swap_after_first_read(monkeypatch, path, b'{"unverified":true}')
    assert results.artifact_bytes(tmp_path, folder.name, 'report.json') == original
    assert len(reads) == 1


@pytest.mark.parametrize('changes', [
    {'cities': [None]}, {'opportunities': [None]}, {'related_contracts': [None]},
    {'opportunities': [{'legs': 'invalid'}]}, {'opportunities': [{'legs': [None]}]},
    {'related_contracts': [{'limitations': {}}]},
    {'cities': {}}, {'counts': []}, {'evaluation': []}, {'storage': []},
    {'exclusions': []}, {'limitations': {}}, {'status': []},
])
def test_malformed_report_schema_is_withheld(tmp_path, changes):
    base, folder = fixture_report(tmp_path)
    value = json.loads((folder / 'report.json').read_text())
    rewrite_report(base, folder, {**value, **changes})
    report = results.overview(tmp_path)
    assert report['integrity'] == 'failed'
    assert 'cities' not in report and 'opportunities' not in report


@pytest.mark.parametrize('raw', [
    b'{"study_id":"weather-engine-20261126","status":"running","created_at":"2026-11-26T02:00:00Z","value":1e999}',
    b'{"study_id":"weather-engine-20261126","status":"running","status":"stopped"}',
    b'{"nested":' + b'[' * 10000 + b'0' + b']' * 10000 + b'}',
], ids=['overflow', 'duplicate', 'deep'])
def test_bad_json_cannot_break_whole_state_response(tmp_path, raw):
    base, folder = fixture_report(tmp_path)
    rewrite_report(base, folder, raw=raw)
    assert results.overview(tmp_path)['integrity'] == 'failed'


def test_parser_safe_nesting_does_not_exceed_response_encoder_limit(tmp_path):
    base, folder = fixture_report(tmp_path)
    value = json.loads((folder / 'report.json').read_text())
    nested = 0
    for _ in range(100):
        nested = [nested]
    value['extra_evidence'] = nested
    rewrite_report(base, folder, value)
    assert results.overview(tmp_path)['integrity'] == 'failed'


def test_historical_report_survives_missing_current_pointer(tmp_path):
    base, folder = fixture_report(tmp_path)
    (base / 'current-report.json').unlink()
    assert results.report(tmp_path, folder.name)['integrity'] == 'verified'
    assert results.overview(tmp_path)['integrity'] == 'failed'


def test_manifest_identity_must_match_its_folder(tmp_path):
    base, folder = fixture_report(tmp_path)
    manifest = json.loads((folder / 'manifest.json').read_text())
    manifest['report_id'] = 'another-report'
    raw = json.dumps(manifest).encode()
    (folder / 'manifest.json').write_bytes(raw)
    (base / 'current-report.json').write_text(json.dumps({'report_id': folder.name, 'manifest_sha256': hashlib.sha256(raw).hexdigest()}))
    assert results.overview(tmp_path)['integrity'] == 'failed'


def test_artifact_names_cannot_inject_http_headers(tmp_path):
    base, folder = fixture_report(tmp_path)
    name = 'data.json"\r\nX-Injected: yes'
    (folder / name).write_bytes(b'{}')
    manifest = json.loads((folder / 'manifest.json').read_text())
    manifest['artifacts'][name] = hashlib.sha256(b'{}').hexdigest()
    raw = json.dumps(manifest).encode()
    (folder / 'manifest.json').write_bytes(raw)
    (base / 'current-report.json').write_text(json.dumps({'report_id': folder.name, 'manifest_sha256': hashlib.sha256(raw).hexdigest()}))
    assert results.overview(tmp_path)['integrity'] == 'failed'


def fixture_active_version(root):
    base, parent_report = fixture_report(root)
    version = base / 'repairs' / '002'
    active_report = version / 'reports' / '20261126-repair'
    shutil.copytree(parent_report, active_report)
    report = json.loads((active_report / 'report.json').read_text())
    report['status'] = 'running'
    manifest = json.loads((active_report / 'manifest.json').read_text())
    manifest['report_id'] = active_report.name
    (active_report / 'manifest.json').write_text(json.dumps(manifest))
    rewrite_report(version, active_report, report)
    (version / 'status.json').write_text(json.dumps({'status': 'running', 'heartbeat_at': datetime.now(timezone.utc).isoformat()}))
    (version / 'source').mkdir()
    (version / 'source' / 'collector.py').write_text('raise RuntimeError("never import this")')
    (version / 'review').mkdir()
    freeze = json.dumps({'study_id': results.STUDY_ID}).encode()
    (version / 'freeze.json').write_bytes(freeze)
    freeze_sha = hashlib.sha256(freeze).hexdigest()
    review = json.dumps({'study_id': results.STUDY_ID, 'status': 'approved', 'independent_review': True, 'freeze_sha256': freeze_sha}).encode()
    (version / 'review' / 'FINAL-REVIEW.json').write_bytes(review)
    review_sha = hashlib.sha256(review).hexdigest()
    (version / 'reviewed.json').write_text(json.dumps({'status': 'approved', 'independent_review': True,
        'freeze_sha256': freeze_sha, 'review_sha256': review_sha}))
    (base / 'active-version.json').write_text(json.dumps({'schema_version': 1, 'version_path': 'repairs/002',
        'freeze_sha256': freeze_sha, 'review_sha256': review_sha}))
    return base, parent_report, version, active_report


def test_active_version_routes_latest_and_retains_parent_report(tmp_path):
    base, parent, version, active = fixture_active_version(tmp_path)
    assert results.active_study_root(tmp_path) == version
    report = results.overview(tmp_path)
    assert report['report_id'] == active.name
    assert report['runtime']['status'] == 'running'
    assert results.report(tmp_path, parent.name)['status'] == 'awaiting_capacity'
    assert results.artifact_bytes(tmp_path, parent.name, 'report.json') == (parent / 'report.json').read_bytes()


@pytest.mark.parametrize('changes', [
    {'version_path': '../elsewhere'}, {'version_path': '/tmp'}, {'version_path': 'repairs/001'},
    {'schema_version': 2}, {'freeze_sha256': '0' * 64}, {'review_sha256': '0' * 64},
])
def test_invalid_version_pointer_cannot_route_execution_or_hide_parent(tmp_path, changes):
    base, parent, version, active = fixture_active_version(tmp_path)
    pointer = json.loads((base / 'active-version.json').read_text())
    (base / 'active-version.json').write_text(json.dumps({**pointer, **changes}))
    with pytest.raises(ValueError):
        results.active_study_root(tmp_path)
    assert results.overview(tmp_path)['integrity'] == 'failed'
    assert results.overview(tmp_path)['runtime']['status'] == 'unknown'
    assert results.report(tmp_path, parent.name)['integrity'] == 'verified'


def test_active_version_requires_independent_approval_binding(tmp_path):
    base, _, version, _ = fixture_active_version(tmp_path)
    review_path = version / 'review' / 'FINAL-REVIEW.json'
    review = json.loads(review_path.read_text())
    review['independent_review'] = False
    raw = json.dumps(review).encode()
    review_path.write_bytes(raw)
    pointer = json.loads((base / 'active-version.json').read_text())
    pointer['review_sha256'] = hashlib.sha256(raw).hexdigest()
    (base / 'active-version.json').write_text(json.dumps(pointer))
    binding = json.loads((version / 'reviewed.json').read_text())
    binding['review_sha256'] = pointer['review_sha256']
    (version / 'reviewed.json').write_text(json.dumps(binding))
    assert results.overview(tmp_path)['integrity'] == 'failed'


def test_active_version_symlinks_are_rejected(tmp_path):
    base, _, version, _ = fixture_active_version(tmp_path)
    moved = base / 'moved'
    version.rename(moved)
    version.symlink_to(moved, target_is_directory=True)
    with pytest.raises(ValueError):
        results.active_study_root(tmp_path)


def test_duplicate_report_id_across_versions_is_not_guessed(tmp_path):
    _, parent, version, _ = fixture_active_version(tmp_path)
    duplicate = version / 'reports' / parent.name
    shutil.copytree(parent, duplicate)
    with pytest.raises(ValueError, match='ambiguous'):
        results.report(tmp_path, parent.name)


def test_corrupt_active_report_does_not_silently_show_parent_as_current(tmp_path):
    _, parent, _, active = fixture_active_version(tmp_path)
    (active / 'report.json').write_text('{}')
    assert results.overview(tmp_path)['integrity'] == 'failed'
    assert results.report(tmp_path, parent.name)['integrity'] == 'verified'
