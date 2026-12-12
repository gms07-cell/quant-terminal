"""Independent black-box acquisition invariants; all inputs are invented.

No test here is an empirical observation or a live reliability interval.
"""
from pathlib import Path
import hashlib
import os
from copy import deepcopy
import json

import pytest

from terminal.prediction_lab.acquisition_store import SegmentStore, iter_records


def make_store(path, **kwargs):
    options = dict(cap_bytes=2_000_000, reserve_bytes=20_000,
                   disk_floor_bytes=0, segment_bytes=100_000)
    options.update(kwargs)
    return SegmentStore(path, **options)


def payloads(path):
    return [row for row in iter_records(path)
            if row['record'].get('kind') == 'independent_fixture']


def test_exact_raw_bytes_and_each_receipt_survive_reopen(tmp_path):
    path = tmp_path / 'capture'
    raw = b'{"opaque":"\\u2603", "duplicates": [1,1]}\r\n'
    with make_store(path) as store:
        for slot in range(3):
            store.append({'kind': 'independent_fixture', 'id': f'receipt-{slot}',
                          'stream': 'source', 'slot': slot},
                         raw_body=raw, deduplicate=True)
    before = payloads(path)
    assert len(before) == 3
    assert [row['record']['slot'] for row in before] == [0, 1, 2]
    assert [row['raw_body'] for row in before] == [raw] * 3
    with make_store(path) as store:
        store.append({'kind': 'independent_fixture', 'id': 'receipt-3',
                      'stream': 'source', 'slot': 3},
                     raw_body=b'new\x00binary\xff', deduplicate=True)
    after = payloads(path)
    assert after[:3] == before
    assert after[-1]['raw_body'] == b'new\x00binary\xff'
    assert len({row['sequence'] for row in after}) == 4


def test_duplicate_receipt_and_reordered_slot_cannot_replace_evidence(tmp_path):
    path = tmp_path / 'capture'
    with make_store(path) as store:
        store.append({'kind': 'independent_fixture', 'id': 'one',
                      'stream': 'books', 'slot': 1}, raw_body=b'original')
        store.append({'kind': 'independent_fixture', 'id': 'three',
                      'stream': 'books', 'slot': 3}, raw_body=b'later')
        with pytest.raises((ValueError, RuntimeError)):
            store.append({'kind': 'independent_fixture', 'id': 'one',
                          'stream': 'books', 'slot': 4}, raw_body=b'overwrite')
        with pytest.raises((ValueError, RuntimeError)):
            store.append({'kind': 'independent_fixture', 'id': 'two',
                          'stream': 'books', 'slot': 2}, raw_body=b'backfill')
    rows = payloads(path)
    assert [row['record']['slot'] for row in rows] == [1, 3]
    assert [row['raw_body'] for row in rows] == [b'original', b'later']
    with make_store(path) as store:
        with pytest.raises((ValueError, RuntimeError)):
            store.append({'kind': 'independent_fixture', 'id': 'old-on-restart',
                          'stream': 'books', 'slot': 1}, raw_body=b'backfill')
    assert payloads(path) == rows


def test_parallel_writer_fails_without_changing_first_writer(tmp_path):
    path = tmp_path / 'capture'
    with make_store(path) as first:
        first.append({'kind': 'independent_fixture', 'id': 'first'}, raw_body=b'one')
        with pytest.raises((OSError, ValueError, RuntimeError)):
            with make_store(path):
                pytest.fail('a second writer was admitted')
        first.append({'kind': 'independent_fixture', 'id': 'second'}, raw_body=b'two')
    assert [row['raw_body'] for row in payloads(path)] == [b'one', b'two']


def test_linked_destination_never_writes_through(tmp_path):
    target = tmp_path / 'outside'
    target.mkdir()
    linked = tmp_path / 'capture'
    linked.symlink_to(target, target_is_directory=True)
    with pytest.raises((OSError, ValueError, RuntimeError)):
        with make_store(linked):
            pytest.fail('symlink capture was admitted')
    assert list(target.iterdir()) == []


@pytest.mark.parametrize('now,expected', [
    (90, 0), (100, 0), (109, 0), (110, 1), (119, 1),
    (120, 2), (125, 2), (129, 2), (130, 3), (999, 3),
])
def test_expected_slots_counts_elapsed_schedule_not_observed_records(now, expected):
    from terminal.prediction_lab.acquisition import expected_slots
    assert expected_slots(100, 130, 10, now) == expected


def test_full_trial_denominator_survives_no_observations():
    from terminal.prediction_lab.acquisition import expected_slots
    start = 1_800_000_000_000_000_000
    end = start + 72 * 3600 * 1_000_000_000
    assert expected_slots(start, end, 2_000_000_000, end) == 129_600
    assert expected_slots(start, end, 15_000_000_000, end) == 17_280
    assert expected_slots(start, end, 600_000_000_000, end) == 432


def test_torn_tail_is_preserved_and_cannot_reappear_as_a_sample(tmp_path):
    path = tmp_path / 'capture'
    with make_store(path) as store:
        receipt = store.append({'kind': 'independent_fixture', 'id': 'safe'},
                               raw_body=b'original response')
    segment = path / 'segments' / receipt['segment']
    committed = segment.read_bytes()
    tail = b'PMA1\x00partial-transport-write'
    segment.write_bytes(committed + tail)
    before_hash = hashlib.sha256(segment.read_bytes()).hexdigest()
    with pytest.raises((ValueError, RuntimeError)):
        list(iter_records(path))
    with make_store(path) as store:
        store.append({'kind': 'independent_fixture', 'id': 'recovered'},
                     raw_body=b'after recovery')
    assert hashlib.sha256(segment.read_bytes()).hexdigest() == before_hash
    assert segment.read_bytes() == committed + tail
    rows = list(iter_records(path))
    gaps = [x for x in rows if x['record'].get('kind') == 'storage_gap']
    assert len(gaps) == 1
    assert gaps[0]['record']['recovery']['tail_bytes'] == len(tail)
    assert [x['raw_body'] for x in payloads(path)] == [b'original response', b'after recovery']
    with make_store(path):
        pass
    assert len([x for x in iter_records(path) if x['record'].get('kind') == 'storage_gap']) == 1


def test_complete_frame_corruption_fails_instead_of_becoming_recovery(tmp_path):
    path = tmp_path / 'capture'
    with make_store(path) as store:
        receipt = store.append({'kind': 'independent_fixture', 'id': 'sample'},
                               raw_body=b'response body')
    segment = path / 'segments' / receipt['segment']
    raw = bytearray(segment.read_bytes())
    raw[-1] ^= 1
    segment.write_bytes(raw)
    corrupt = segment.read_bytes()
    with pytest.raises((ValueError, RuntimeError)):
        with make_store(path):
            pytest.fail('corruption was accepted')
    assert segment.read_bytes() == corrupt
    assert list((path / 'recoveries').iterdir()) == []


def test_budget_stop_preserves_previous_samples_and_diagnostic_room(tmp_path):
    from terminal.prediction_lab.acquisition_store import StorageFull, stats
    path = tmp_path / 'capture'
    with make_store(path, cap_bytes=30_000, reserve_bytes=10_000) as store:
        store.append({'kind': 'independent_fixture', 'id': 'admitted'},
                     raw_body=os.urandom(9_000))
        before = payloads(path)
        with pytest.raises(StorageFull):
            store.append({'kind': 'independent_fixture', 'id': 'over-budget'},
                         raw_body=os.urandom(15_000))
        assert payloads(path) == before
        store.append({'id': 'capacity-stop', 'kind': 'stop',
                      'reason': 'capacity exhausted'}, diagnostic=True)
        assert stats(path)['used_bytes'] < 30_000
    assert len(payloads(path)) == 1
    assert any(x['record']['id'] == 'capacity-stop' for x in iter_records(path))


def test_hardlinked_raw_object_cannot_be_read_or_appended_through(tmp_path):
    path = tmp_path / 'capture'
    with make_store(path) as store:
        store.append({'kind': 'independent_fixture', 'id': 'sample'},
                     raw_body=b'object body', deduplicate=True)
    source = next((path / 'objects').glob('*.gz'))
    before = source.read_bytes()
    os.link(source, tmp_path / 'unexpected-second-link')
    with pytest.raises((ValueError, RuntimeError)):
        list(iter_records(path))
    with pytest.raises((ValueError, RuntimeError)):
        with make_store(path):
            pytest.fail('hardlinked object was accepted')
    assert source.read_bytes() == before


def book_fixture():
    meta = {'1': {'market_id': '100', 'condition_id': '0x' + 'a' * 64,
                  'protocol': 'v2', 'outcome': 'YES', 'rules_sha256': 'b' * 64,
                  'tick_size': '0.01', 'min_order_size': '5'}}
    book = {'asset_id': '1', 'market': '0x' + 'a' * 64,
            'tick_size': '0.01', 'min_order_size': '5',
            'bids': [], 'asks': [], 'timestamp': '1800000000000'}
    return meta, book


def test_empty_book_counts_structurally_without_creating_liquidity():
    from terminal.prediction_lab.acquisition_sources import validate_books
    meta, book = book_fixture()
    result = validate_books([book], meta)
    assert result[0]['valid'] is True
    assert result[0]['liquidity_state'] == 'empty'
    assert result[0]['bids'] == result[0]['asks'] == []
    assert result[0]['continuity_known'] is False
    assert result[0]['executable_fill_verified'] is False


@pytest.mark.parametrize('mutation', ['wrong_condition', 'duplicate_price', 'crossed', 'negative_size', 'nan_price'])
def test_invalid_book_does_not_earn_structural_coverage(mutation):
    from terminal.prediction_lab.acquisition_sources import validate_books
    meta, book = book_fixture()
    book['bids'] = [{'price': '0.40', 'size': '10'}]
    book['asks'] = [{'price': '0.60', 'size': '20'}]
    if mutation == 'wrong_condition':
        book['market'] = '0x' + 'c' * 64
    elif mutation == 'duplicate_price':
        book['asks'].append({'price': '0.60', 'size': '3'})
    elif mutation == 'crossed':
        book['bids'][0]['price'] = '0.70'
    elif mutation == 'negative_size':
        book['asks'][0]['size'] = '-1'
    else:
        book['asks'][0]['price'] = 'NaN'
    result = validate_books([book], meta)
    assert result[0]['valid'] is False
    assert result[0]['invalid_reasons']


def test_missing_and_duplicate_assets_fail_whole_batch():
    from terminal.prediction_lab.acquisition_sources import validate_books
    meta, book = book_fixture()
    meta['2'] = {**meta['1'], 'outcome': 'NO'}
    with pytest.raises(ValueError):
        validate_books([book], meta)
    with pytest.raises(ValueError):
        validate_books([book, deepcopy(book)], meta)
    foreign = {**book, 'asset_id': '3'}
    with pytest.raises(ValueError):
        validate_books([book, foreign], meta)


def test_source_baseline_rollback_and_revision_are_not_new_announcements():
    from terminal.prediction_lab.acquisition_sources import classify_forecast
    current = {'generated_at': '2026-11-27T12:00:00+00:00',
               'issued_at': '2026-11-27T11:50:00+00:00',
               'forecast_sha256': 'a', 'target_vectors': {'2026-11-28': ['40']}}
    baseline = classify_forecast(None, current, '2026-11-28')
    assert baseline['classification'] == 'baseline'
    assert baseline['new_source_generation'] is False
    revised = {**current, 'forecast_sha256': 'b'}
    result = classify_forecast(current, revised, '2026-11-28')
    assert result['classification'] == 'same_generation_revision'
    assert result['new_source_generation'] is False
    older = {**revised, 'generated_at': '2026-11-27T11:00:00+00:00'}
    result = classify_forecast(current, older, '2026-11-28')
    assert result['classification'] == 'generation_rollback'
    assert result['new_source_generation'] is False
    later = {**revised, 'generated_at': '2026-11-27T13:00:00+00:00'}
    result = classify_forecast(current, later, '2026-11-28')
    assert result['new_source_generation'] is True
    assert result['target_vector_changed'] is False
    assert result['signal_eligible'] is False
    assert result['global_first_publication_verified'] is False


def test_http_client_rejects_trading_or_redirect_destination_before_network():
    from terminal.prediction_lab.acquisition_sources import PublicClient, BOOKS_URL
    class NoNetwork:
        calls = 0
        def request(self, *args, **kwargs):
            self.calls += 1
            raise AssertionError('unapproved network call')
        def close(self):
            pass
    session = NoNetwork()
    client = PublicClient(session=session)
    for method, url, payload in [
        ('POST', 'https://clob.polymarket.com/order', {}),
        ('DELETE', 'https://clob.polymarket.com/orders', None),
        ('GET', 'https://clob.polymarket.com@evil.invalid/books', None),
        ('POST', BOOKS_URL, [{'token_id': '1'}, {'token_id': '1'}]),
        ('POST', BOOKS_URL, [{'token_id': '1', 'side': 'BUY'}]),
    ]:
        with pytest.raises(ValueError):
            client.request('forbidden', method, url, payload)
    assert session.calls == 0


def test_recovery_annotation_cannot_hide_a_complete_valid_later_frame(tmp_path):
    from terminal.prediction_lab.acquisition_store import SCHEMA
    path = tmp_path / 'capture'
    with make_store(path) as store:
        first = store.append({'kind': 'independent_fixture', 'id': 'first'}, raw_body=b'one')
        second = store.append({'kind': 'independent_fixture', 'id': 'second'}, raw_body=b'two')
    assert first['segment'] == second['segment']
    segment = path / 'segments' / first['segment']
    raw = segment.read_bytes()
    cut = second['offset']
    sha = hashlib.sha256(raw).hexdigest()
    annotation = {'schema': SCHEMA + '/recovery', 'segment': segment.name,
                  'committed_bytes': cut, 'tail_bytes': len(raw) - cut,
                  'tail_sha256': hashlib.sha256(raw[cut:]).hexdigest(),
                  'segment_sha256': sha, 'gap_id': 'storage-recovery-' + sha}
    (path / 'recoveries' / (segment.name + '.json')).write_text(json.dumps(annotation))
    with pytest.raises((ValueError, RuntimeError)):
        list(iter_records(path))
    assert segment.read_bytes() == raw


def coverage_manifest():
    return {'start_ns': 1000, 'end_ns': 1100, 'duration_seconds': 0.0000001,
            'intervals_ns': {'books': 10, 'source': 25, 'metadata': 50}}


def committed_sample(stream, slot, start, sequence=1, **changes):
    identifier = f'{stream}-{slot}-{sequence}'
    row = {'kind': 'sample', 'id': identifier, 'stream': stream, 'slot': slot,
           'requested_ns': start+1, 'received_ns': start+2,
           'available_ns': start+3, 'valid': True, 'clock_consistent': True}
    row.update(changes)
    frame_hash = hashlib.sha256(identifier.encode()).hexdigest()
    return [
        {'record': row, 'sequence': sequence, 'frame_sha256': frame_hash},
        {'record': {'kind': 'sample_commit', 'id': 'ack-'+identifier,
                    'sample_id': identifier, 'sample_sequence': sequence,
                    'sample_frame_sha256': frame_hash, 'committed_ns': start+4},
         'sequence': sequence+1, 'frame_sha256': 'b'*64},
    ]


def test_coverage_counts_missing_slots_after_restart_without_backfill():
    from terminal.prediction_lab.acquisition import coverage
    manifest = coverage_manifest()
    rows = committed_sample('books', 0, 1000)
    rows += committed_sample('books', 8, 1080, 3)
    rows += committed_sample('source', 0, 1000, 5)
    rows.insert(2, {'record': {'kind': 'worker_start'}, 'sequence': 3,
                    'frame_sha256': 'c'*64})
    result = coverage(manifest, rows, 1100)
    assert result['streams']['books']['expected_completed_slots'] == 10
    assert result['streams']['books']['on_time_valid_slots'] == 2
    assert result['streams']['books']['missed_or_invalid_slots'] == 8
    assert result['streams']['source']['expected_completed_slots'] == 4
    assert result['streams']['source']['on_time_valid_slots'] == 1
    assert result['streams']['source']['missed_or_invalid_slots'] == 3
    assert result['streams']['metadata']['missed_or_invalid_slots'] == 2
    assert result['reliability_gate_passed'] is False


@pytest.mark.parametrize('fault', ['missing_ack', 'wrong_hash', 'wrong_sequence',
                                  'wrong_sample', 'future_request', 'early_request',
                                  'late_commit', 'clock_uncertain', 'invalid',
                                  'received_before_request'])
def test_invalid_or_unbound_samples_never_qualify(fault):
    from terminal.prediction_lab.acquisition import coverage
    rows = committed_sample('books', 0, 1000)
    sample, ack = rows[0]['record'], rows[1]['record']
    if fault == 'missing_ack':
        rows.pop()
    elif fault == 'wrong_hash':
        ack['sample_frame_sha256'] = 'c'*64
    elif fault == 'wrong_sequence':
        ack['sample_sequence'] = 999
    elif fault == 'wrong_sample':
        ack['sample_id'] = 'other'
    elif fault == 'future_request':
        sample.update(requested_ns=1011, received_ns=1012, available_ns=1013)
        ack['committed_ns'] = 1014
    elif fault == 'early_request':
        sample['requested_ns'] = 999
    elif fault == 'late_commit':
        ack['committed_ns'] = 1010
    elif fault == 'clock_uncertain':
        sample['clock_consistent'] = False
    elif fault == 'invalid':
        sample['valid'] = False
    else:
        sample['received_ns'] = 1000
    result = coverage(coverage_manifest(), rows, 1100)
    assert result['streams']['books']['on_time_valid_slots'] == 0
    assert result['streams']['books']['missed_or_invalid_slots'] == 10


def test_duplicate_ack_and_open_interval_do_not_inflate_current_coverage():
    from terminal.prediction_lab.acquisition import coverage
    rows = committed_sample('books', 0, 1000)
    rows.append(deepcopy(rows[-1]))
    pending = coverage(coverage_manifest(), rows, 1005)
    assert pending['streams']['books']['expected_completed_slots'] == 0
    assert pending['streams']['books']['on_time_valid_slots'] == 0
    assert pending['streams']['books']['coverage_fraction'] is None
    finished = coverage(coverage_manifest(), rows, 1010)
    assert finished['streams']['books']['on_time_valid_slots'] == 1
    assert finished['errors']['orphan_commit'] == 1


def test_clock_discontinuity_disqualifies_full_gate_even_with_all_slots():
    from terminal.prediction_lab.acquisition import coverage
    end = 259200 * 1_000_000_000
    manifest = {'start_ns': 0, 'end_ns': end, 'duration_seconds': 259200,
                'intervals_ns': {'books': end//2, 'source': end//2, 'metadata': end//2}}
    rows = []
    for stream in manifest['intervals_ns']:
        for slot in range(2):
            rows += committed_sample(stream, slot, slot*(end//2), len(rows)+1)
    assert coverage(manifest, rows, end)['full_72_hour_gate_passed'] is True
    rows.append({'record': {'kind': 'clock_gap'}, 'sequence': len(rows)+1,
                 'frame_sha256': 'd'*64})
    result = coverage(manifest, rows, end)
    assert result['clock_discontinuities'] == 1
    assert result['full_72_hour_gate_passed'] is False


def test_source_generation_highwater_survives_reconstructed_restart():
    from terminal.prediction_lab.acquisition import Coverage
    manifest = coverage_manifest()
    first = {'generated_at': '2026-11-27T12:00:00+00:00',
             'issued_at': '2026-11-27T11:50:00+00:00', 'forecast_sha256': 'first',
             'target_vectors': {'2026-11-28': ['40']}}
    rollback = {**first, 'generated_at': '2026-11-27T11:55:00+00:00',
                'forecast_sha256': 'older'}
    rows = committed_sample('source', 0, 1000, forecast=first)
    rows += committed_sample('source', 1, 1025, 3, forecast=rollback)
    tracker = Coverage(manifest)
    for row in rows:
        tracker.ingest(row)
    assert tracker.last_forecast == first


def test_metadata_quarantine_survives_restart_and_needs_valid_refresh():
    from terminal.prediction_lab.acquisition import Coverage
    manifest = coverage_manifest()
    manifest['end_ns'] = 1200
    target = '2026-11-28'
    roster = {'target_date': target, 'tokens': {'1': {'outcome': 'YES'}}}
    rows = committed_sample('metadata', 0, 1000, roster=roster, target_date=target)
    rows += committed_sample('metadata', 1, 1050, 3, valid=False,
                             receipt={'status': 200}, error='changed rules', target_date=target)
    restored = Coverage(manifest)
    for row in rows:
        restored.ingest(row)
    assert restored.rosters[target]['quarantined'] is True
    for row in committed_sample('metadata', 2, 1100, 5, roster=roster, target_date=target):
        restored.ingest(row)
    assert not restored.rosters[target].get('quarantined', False)


def synthetic_frozen_manifest(path):
    from terminal.prediction_lab.acquisition import SCHEMA, SOURCE_FILES, INTERVALS
    path.mkdir()
    (path/'source').mkdir()
    (path/'preflight').mkdir()
    content = b'# Synthetic manifest-integrity fixture. Never executed.\n'
    source_hashes = {}
    for name in SOURCE_FILES:
        (path/'source'/name).write_bytes(content)
        source_hashes[name] = hashlib.sha256(content).hexdigest()
    roster = {'target_date': '2026-11-28', 'tokens': {}}
    forecast = {'fixture': True}
    preflight = {}
    for name, value in [('initial-roster.json', roster), ('forecast-summary.json', forecast)]:
        raw = json.dumps(value).encode()
        (path/'preflight'/name).write_bytes(raw)
        preflight[name] = {'bytes': len(raw), 'sha256': hashlib.sha256(raw).hexdigest()}
    review = {'status': 'approved_for_canary', 'source_hashes': source_hashes,
              'scope': 'invented software fixture only'}
    raw = json.dumps(review).encode()
    (path/'review.json').write_bytes(raw)
    manifest = {'schema': SCHEMA, 'id': 'synthetic', 'start_ns': 0,
                'end_ns': 60_000_000_000, 'duration_seconds': 60,
                'intervals_ns': INTERVALS, 'source_hashes': source_hashes,
                'review_sha256': hashlib.sha256(raw).hexdigest(),
                'preflight_files': preflight, 'initial_roster': roster,
                'initial_forecast': forecast}
    save_manifest_fixture(path, manifest)
    return manifest


def save_manifest_fixture(path, value):
    raw = json.dumps(value).encode()
    (path/'manifest.json').write_bytes(raw)
    (path/'manifest.sha256').write_text(hashlib.sha256(raw).hexdigest())


@pytest.mark.parametrize('change', ['deadline', 'source', 'preflight', 'review_source_binding'])
def test_frozen_integrity_rejects_changed_deadline_inputs_or_review(tmp_path, change):
    from terminal.prediction_lab.acquisition import verify_manifest
    path = tmp_path/'trial'
    manifest = synthetic_frozen_manifest(path)
    assert verify_manifest(path)['id'] == 'synthetic'
    if change == 'deadline':
        manifest['duration_seconds'] = 120
        manifest['end_ns'] = 120_000_000_000
        (path/'manifest.json').write_text(json.dumps(manifest))
    elif change == 'source':
        (path/'source'/'acquisition.py').write_text('# replaced\n')
    elif change == 'preflight':
        (path/'preflight'/'forecast-summary.json').write_text('{"fixture":false}')
    else:
        review = json.loads((path/'review.json').read_text())
        review['source_hashes']['acquisition.py'] = 'a'*64
        raw = json.dumps(review).encode()
        (path/'review.json').write_bytes(raw)
        manifest['review_sha256'] = hashlib.sha256(raw).hexdigest()
        save_manifest_fixture(path, manifest)
    with pytest.raises(ValueError):
        verify_manifest(path)


def test_supplied_stream_client_is_reused_and_not_closed_between_samples():
    from terminal.prediction_lab.acquisition import _fetch
    meta, book = book_fixture()
    target = '2026-11-28'
    roster = {'target_date': target, 'tokens': meta}
    class Client:
        calls = 0
        closed = False
        def request(self, *args, **kwargs):
            assert not self.closed
            self.calls += 1
            return {'body': b'[]', 'data': [deepcopy(book)], 'error': None,
                    'receipt': {'status': 200}}
        def close(self):
            self.closed = True
    client = Client()
    for _ in range(2):
        result = _fetch('books', roster, {}, target, client=client)
        assert result['valid'] is True
    assert client.calls == 2
    assert client.closed is False


def test_trial_start_cannot_make_old_or_unknown_initial_metadata_fresh():
    from terminal.prediction_lab.acquisition import Coverage
    manifest = coverage_manifest()
    target = '2026-11-28'
    manifest['initial_roster'] = {'target_date': target, 'tokens': {}}
    tracker = Coverage(manifest)
    assert tracker.last_roster_time.get(target, 0) == 0
