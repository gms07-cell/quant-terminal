"""No-network checks for concurrent collection and immutable research inputs."""
import copy
import queue
import threading
import time
from pathlib import Path
import pytest

from terminal.prediction_lab import window2_capture as capture, window2_study as store
from terminal.prediction_lab.event_experiments import NEWS


def frozen_spec(selection=None):
    from terminal.prediction_lab.window2_replay import BOOK_POLICY
    return {'schema': 'prediction-lab/announcement-window-study-v2',
            'capture': copy.deepcopy(capture.CAPTURE_SPEC), 'book_policy': copy.deepcopy(BOOK_POLICY),
            'news': copy.deepcopy(NEWS), 'real_orders': 0, 'paid_services': False,
            'selection_canonical_sha256': store.sha(store.encoded(selection or {}))}


def test_slow_source_does_not_block_other_feed_and_clients_close():
    stop = threading.Event()
    slow_started = threading.Event()
    slow_release = threading.Event()
    inbox = queue.Queue(maxsize=4)
    errors = []
    control = {'end_mono': time.monotonic() + 5}
    class Client:
        closed = False
        def close(self): self.closed = True
    slow, fast = Client(), Client()
    def slow_request(client):
        slow_started.set()
        assert slow_release.wait(3)
        return {'provider': 'slow'}
    workers = [threading.Thread(target=capture._poll_worker,
                args=('slow', 30, slow_request, slow, inbox, stop, control, errors)),
               threading.Thread(target=capture._poll_worker,
                args=('fast', 30, lambda c: {'provider': 'fast'}, fast, inbox, stop, control, errors))]
    try:
        workers[0].start()
        assert slow_started.wait(1)
        workers[1].start()
        name, result = inbox.get(timeout=1)
        assert name == 'fast' and result == {'provider': 'fast'}
        stop.set()
        slow_release.set()
    finally:
        stop.set(); slow_release.set()
        for worker in workers:
            if worker.ident is not None: worker.join(timeout=3)
    assert not errors and slow.closed and fast.closed
    assert not any(worker.is_alive() for worker in workers)


def test_worker_exception_remains_visible_and_stops_capture():
    stop = threading.Event()
    errors = []
    class Client:
        closed = False
        def close(self): self.closed = True
    client = Client()
    def fail(_): raise ValueError('fixture transport failure')
    capture._poll_worker('fixture', 5, fail, client, queue.Queue(), stop,
                         {'end_mono': time.monotonic()+1}, errors)
    assert stop.is_set() and client.closed and 'fixture transport failure' in errors[0]


def test_informative_selection_never_uses_liquidity_or_later_return():
    event = {'original_source_verified': True, 'is_correction': False, 'is_backfill': False,
             'capture_trigger_eligible': True, 'newly_excluded_market_ids': ['m'], 'signals': {'m': 'NO'}}
    assert not capture.eligible(event, 899999, 0, 7200000, None)
    assert capture.eligible(event, 900000, 0, 7200000, None)
    assert not capture.eligible(event, 900000, 0, 7200000, event)
    assert not capture.eligible({**event, 'newly_excluded_market_ids': []}, 900000, 0, 7200000, None)
    assert not capture.eligible({**event, 'is_backfill': True}, 900000, 0, 7200000, None)
    assert not capture.eligible(event, 5400001, 0, 7200000, None)


@pytest.mark.parametrize('rows', [
    [{'asset_id': 'a'}, {'asset_id': 'a'}],
    [{'asset_id': 'a'}],
    [{'asset_id': 'a'}, {'asset_id': 'b'}, {'asset_id': 'c'}],
    [{'asset_id': 'a'}, None],
    {'asset_id': 'a'},
])
def test_duplicate_missing_or_foreign_batch_identity_rejected(rows):
    assert capture.book_batch_index({'data': rows}, ['a', 'b']) == ({}, 'book_batch_identity_invalid')


def test_exact_batch_identity_accepted_without_inventing_sides():
    rows = [{'asset_id': 'b', 'asks': []}, {'asset_id': 'a', 'bids': []}]
    indexed, error = capture.book_batch_index({'data': rows}, ['a', 'b'])
    assert error is None and indexed == {'b': rows[0], 'a': rows[1]}


def test_throttled_feed_honors_retry_after_and_bounds_missing_header():
    assert capture.retry_delay({'receipt': {'status': 429, 'headers': {'Retry-After': '120'}}}) == 120
    assert capture.retry_delay({'receipt': {'status': 503, 'headers': {}}}) == 60
    assert capture.retry_delay({'receipt': {'status': 200, 'headers': {'Retry-After': '120'}}}) == 0
    assert capture.retry_delay({'receipt': {'status': 429, 'headers': {'Retry-After': '-1'}}}) == 60


def fixture_collect(tmp_path, monkeypatch, mutate_analysis=False):
    selection = {'synthetic': True}
    monkeypatch.setattr(capture, 'validate', lambda a, b: None)
    def fake(destination, selected, config, progress):
        # Every source, including the analyzer, must predate acquisition.
        for name in store.ANALYSIS:
            assert (destination.parent/'source'/name).is_file()
        destination.mkdir()
        store.write_json(destination/'manifest.json', {'synthetic': True})
        progress({'status': 'running', 'synthetic': True})
        if mutate_analysis:
            (destination.parent/'source/window2_replay.py').write_text('changed fixture')
        return {'summary': {'status': 'completed', 'synthetic': True, 'real_orders': 0}}
    monkeypatch.setattr(capture, 'capture', fake)
    return store.collect(tmp_path, 'fixture-v2', frozen_spec(selection), selection)


def test_frozen_analysis_before_collection_and_immutable_session(tmp_path, monkeypatch):
    result = fixture_collect(tmp_path, monkeypatch)
    assert result['status'] == 'completed'
    assert store.inspect(tmp_path, 'fixture-v2')['artifact_integrity'] == 'verified'
    with pytest.raises(FileExistsError):
        store.collect(tmp_path, 'fixture-v2', frozen_spec({'synthetic': True}), {'synthetic': True})


def test_source_mutation_keeps_failed_attempt(tmp_path, monkeypatch):
    result = fixture_collect(tmp_path, monkeypatch, mutate_analysis=True)
    assert result['status'] == 'failed' and 'Source changed' in result['error']
    assert store.inspect(tmp_path, 'fixture-v2')['status'] == 'failed'


def test_selection_tampering_fails_before_capture(tmp_path, monkeypatch):
    monkeypatch.setattr(capture, 'validate', lambda a, b: None)
    with pytest.raises(ValueError, match='Selection'):
        store.collect(tmp_path, 'tampered', frozen_spec({'synthetic': 1}), {'synthetic': 2})
    assert not (tmp_path/store.POOL/'sessions/tampered').exists()


def test_new_spec_cannot_relax_freshness_or_change_delays():
    value = frozen_spec()
    value['book_policy']['max_depth_age_ms'] = 99999
    with pytest.raises(ValueError): store.validate_spec(value)
    value = frozen_spec()
    value['news']['delays_seconds'] = [1]
    with pytest.raises(ValueError): store.validate_spec(value)


def test_v1_and_v2_share_the_same_storage_lock(tmp_path):
    from terminal.prediction_lab import window_study as old
    with old.writing(tmp_path, old.SESSION_CAP):
        with pytest.raises(ValueError, match='writer'):
            with store.writing(tmp_path, store.RUN_CAP):
                raise AssertionError('parallel writer admitted')
