"""No-network transport isolation and bounded shutdown regression tests."""
from copy import deepcopy
from types import SimpleNamespace
import queue
import pytest

from terminal.prediction_lab import window4_capture as capture, window3_capture

SELECTION = {'markets': [{'id': 'm', 'tokens': {'YES': 'y', 'NO': 'n'}}],
             'sources': [{'id': 'fixture'}]}


class Clock:
    now = 1.0
    def monotonic(self): return self.now
    def time_ns(self): return int(self.now * 1e9)
    def stamp(self): return {'wall_ns': self.time_ns(), 'monotonic_ns': self.time_ns(), 'utc': 'fixture'}


class Stop:
    def __init__(self, clock): self.clock, self.stopped = clock, False
    def is_set(self): return self.stopped
    def set(self): self.stopped = True
    def wait(self, seconds=0):
        self.clock.now += max(0, seconds)
        return self.stopped


class Tape:
    failure = None
    def __init__(self, fail=None): self.rows, self.fail = [], fail
    def row(self, stream, value):
        if self.fail and self.fail(stream, value):
            raise capture.window_tape.TapeError('fixture storage full')
        self.rows.append((stream, deepcopy(value)))
        return {'recorded_at': capture.core.stamp()}
    def http(self, value): self.rows.append(('http', value))
    def flush(self): pass
    def seal(self, status, summary): return {'status': status, 'summary': deepcopy(summary)}


def wire_fixture(monkeypatch, factory, deadline=100, fail=None):
    import websockets.sync.client
    clock = Clock()
    monkeypatch.setattr(capture, 'time', clock)
    monkeypatch.setattr(capture.core, 'stamp', clock.stamp)
    monkeypatch.setattr(capture.ssl, 'create_default_context', lambda **kw: None)
    monkeypatch.setattr(websockets.sync.client, 'connect', lambda *a, **kw: factory(clock))
    return clock, Stop(clock), Tape(fail), {'started_ms': 1000, 'end_mono': deadline}, {'frames': 0, 'errors': []}


class Broken:
    def __enter__(self): raise OSError('fixture stream unavailable')
    def __exit__(self, *args): return False


def test_eight_failures_disable_only_ws_and_preserve_other_worker_budget(monkeypatch):
    clock, stop, tape, control, stats = wire_fixture(monkeypatch, lambda clock: Broken())
    capture._websocket(tape, SELECTION, stop, control, stats)
    assert stats['attempts'] == 8 and stats['permanently_disabled']
    assert not stop.is_set() and control['end_mono'] == 100
    gap = [row for stream, row in tape.rows if stream == 'gaps'][-1]
    assert gap['terminal'] and gap['open_ended'] and gap['end_ms'] <= clock.time_ns() // 1000000
    assert stats['websocket_execution_ready'] is False
    class Client:
        closed = False
        def close(self): self.closed = True
    client = Client(); inbox = queue.Queue(maxsize=100); errors = []
    capture._poll_worker('independent-rest', 2, lambda c: {'data': 'observed'}, client, inbox, stop, control, errors)
    assert inbox.qsize() > 1 and not errors and client.closed and not stop.is_set()
    assert clock.monotonic() == control['end_mono']


def test_eighth_healthy_connection_reaches_normal_deadline_without_exhaustion(monkeypatch):
    calls = []
    class Healthy:
        def __init__(self, clock): self.clock = clock
        def __enter__(self): return self
        def __exit__(self, *args): return False
        def send(self, value): pass
        def recv(self, timeout): self.clock.now += timeout; raise TimeoutError()
    def factory(clock):
        calls.append(True)
        return Broken() if len(calls) < 8 else Healthy(clock)
    clock, stop, tape, control, stats = wire_fixture(monkeypatch, factory, deadline=20)
    capture._websocket(tape, SELECTION, stop, control, stats)
    assert len(calls) == 8 and not stop.is_set()
    assert not stats['permanently_disabled'] and stats['status'] == 'stopped'
    assert not any(row.get('terminal') for stream, row in tape.rows if stream == 'gaps')


@pytest.mark.parametrize('storage_origin', ['disconnect', 'native_tape'])
def test_storage_failure_still_stops_every_worker(monkeypatch, storage_origin):
    class Full:
        def __enter__(self): raise capture.window_tape.TapeError('fixture native tape full')
        def __exit__(self, *args): return False
    factory = (lambda clock: Full()) if storage_origin == 'native_tape' else (lambda clock: Broken())
    fail = (lambda stream, value: stream == 'connections') if storage_origin == 'disconnect' else None
    clock, stop, tape, control, stats = wire_fixture(monkeypatch, factory, fail=fail)
    capture._websocket(tape, SELECTION, stop, control, stats)
    assert stop.is_set() and stats['attempts'] == 1
    assert not stats['permanently_disabled']


def test_terminal_gap_admission_failure_is_fatal(monkeypatch):
    clock, stop, tape, control, stats = wire_fixture(monkeypatch, lambda clock: Broken(),
        fail=lambda stream, value: value.get('event') == 'permanently_disabled')
    capture._websocket(tape, SELECTION, stop, control, stats)
    assert stop.is_set() and stats['attempts'] == 8
    assert any('Terminal WS gap retention failed' in error for error in stats['errors'])


def test_gap_closes_at_observed_end_without_claiming_recovery():
    tape = Tape(); stats = {'permanently_disabled': True, 'permanent_gap_start_ms': 1000,
                            'disabled_at_ms': 1100, 'disabled_reason': 'websocket_reconnect_budget_exhausted'}
    capture._close_disabled_stream_gap(tape, SELECTION, stats, 2500)
    stream, gap = tape.rows[-1]
    assert stream == 'gaps' and gap['end_ms'] == 2500 and gap['start_ms'] == 1000
    assert gap['terminal'] and gap['open_ended'] is False
    assert stats['websocket_execution_ready'] is False and stats['independent_rest_news_continued_ms'] == 1400
    with pytest.raises(ValueError, match='precedes'):
        capture._close_disabled_stream_gap(tape, SELECTION, stats, 999)


def test_only_version_and_ws_exhaustion_policy_change_in_frozen_capture():
    value = deepcopy(capture.CAPTURE_SPEC)
    assert value.pop('ws_exhaustion_policy') == 'disable_ws_keep_independent_rest_and_news'
    value['schema'] = window3_capture.CAPTURE_SPEC['schema']
    assert value == window3_capture.CAPTURE_SPEC
    assert capture.eligible.__code__.co_code == window3_capture.eligible.__code__.co_code


def test_capture_keeps_news_and_rest_and_seals_disabled_gap(monkeypatch, tmp_path):
    from terminal.prediction_lab import window3_sources
    tape = Tape(); clients = []
    class Client:
        def __init__(self): self.closed = False; clients.append(self)
        def close(self): self.closed = True
        def request(self, *a, **kw): return {'receipt': {'status': 200, 'body_sha256': 'a'*64}, 'data': []}
    class Tracker:
        def __init__(self, source): pass
        def observe(self, name, response):
            return {'state': {'primary_status': 'baseline', 'feeds': {}}, 'comparison_rows': [], 'errors': [], 'candidates': []}
    def disabled(tape, selection, stop, control, stats):
        now = capture.core.stamp()['wall_ns'] // 1000000
        stats.update(permanently_disabled=True, permanent_gap_start_ms=now, disabled_at_ms=now,
                     disabled_reason='websocket_reconnect_budget_exhausted', attempts=8)
        stats['errors'].append('fixture WebSocket disabled')
    monkeypatch.setattr(capture, 'validate', lambda *a: None)
    monkeypatch.setattr(capture.window_tape, 'WindowTapeWriter', lambda *a, **kw: tape)
    monkeypatch.setattr(capture.market_sources, 'PublicClient', Client)
    monkeypatch.setattr(capture.market_sources, 'preflight_event', lambda *a, **kw: {'valid': True, 'markets': [], 'responses': []})
    monkeypatch.setattr(capture.reward_sources, 'normalize_poly_book', lambda *a: {'received_ms': 1, 'request_start_ms': 0, 'valid': False})
    monkeypatch.setattr(window3_sources, 'Window3PublicClient', Client)
    monkeypatch.setattr(window3_sources, 'ComparisonTracker', Tracker)
    monkeypatch.setattr(window3_sources, 'feed_specs', lambda *a: [{'id': 'fixture-news', 'url': 'unused', 'poll_interval_seconds': 5}])
    monkeypatch.setattr(capture, '_websocket', disabled)
    spec = {**capture.CANARY_SPEC, 'absolute_seconds': .1, 'discovery_seconds': .1}
    result = capture.capture(tmp_path/'unused', SELECTION, spec)['summary']
    assert result['status'] == 'no_event' and result['book_views'] >= 2 and result['source_polls'] >= 1
    assert result['ws']['permanent_gap_end_ms'] == result['ended_ms']
    assert result['ws']['websocket_execution_ready'] is False
    assert all(client.closed for client in clients)
