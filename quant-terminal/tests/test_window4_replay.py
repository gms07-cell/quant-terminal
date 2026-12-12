"""Permanent WS loss cannot become executable through REST or future evidence."""
from copy import deepcopy
import pytest

from terminal.prediction_lab import window4_replay as replay
from terminal.prediction_lab import window3_books as books, window3_replay, window4_capture, window3_sources

SELECTION = {'markets': [{'id': 'm', 'tokens': {'YES': 'y', 'NO': 'n'}}], 'sources': [{'id': 'fixture'}]}


def row(sequence, stream, value, at):
    return {'sequence': sequence, 'stream': stream, 'value': value,
            'recorded_at': {'wall_ns': at*1000000, 'monotonic_ns': at*1000000}}


def disable(sequence=1, received_at=1500, **change):
    value = {'event': 'permanently_disabled', 'connection_id': 'connection-8', 'attempts': 8,
             'reason': 'websocket_reconnect_budget_exhausted', 'at': {'wall_ns': received_at*1000000}, **change}
    return row(sequence, 'connections', value, received_at)


def gap(sequence=2, start=1400, end=1500, at=1501, open_ended=True, **change):
    return row(sequence, 'gaps', {'start_ms': start, 'end_ms': end, 'scope': 'all',
        'token_ids': ['y', 'n'], 'terminal': True, 'open_ended': open_ended,
        'reason': 'websocket_reconnect_budget_exhausted', **change}, at)


def instance():
    result = replay.StreamReplay(SELECTION, [1001, 1501, 2000, 3000], 1000, 3000)
    native = {'event_type': 'book', 'received_ms': 1000, 'available_ms': 1001, 'exchange_ms': 999,
              'market_id': 'm', 'connection_id': 'connection-1', 'sequence': 1,
              'subscription_started_ms': 900, 'fresh_subscription_snapshot': True,
              'source_sha256': 'a'*64, 'bids': [['.4', '100']], 'asks': [['.6', '100']]}
    for token, state in result.state.items(): books._apply(state, [{**native, 'id': token, 'token_id': token}])
    return result


def test_disable_immediately_invalidates_before_gap_append():
    r = instance(); assert books._observation(r.state['y'], 1400)['valid']
    r.consume(disable())
    assert not books._observation(r.state['y'], 1501)['valid']
    r.consume(gap())
    r.consume(gap(3, end=3000, at=3000, open_ended=False))
    output = r.finish()
    assert output['reconstruction_quality']['ws_permanently_disabled'] is True
    assert output['reconstruction_quality']['ws_terminal_gap']['end_ms'] == 3000


def test_rest_evidence_remains_independent_after_permanent_ws_disable():
    r = instance(); r.consume(disable()); r.consume(gap())
    checkpoint = {'id': 'rest-y', 'kind': 'rest_snapshot', 'token_id': 'y', 'market_id': 'm',
                  'received_ms': 1800, 'available_ms': 1801, 'request_started_ms': 1700,
                  'exchange_ms': 1799, 'source_sha256': 'b'*64, 'valid': True, 'independent': True,
                  'bids': [['.4', '100']], 'asks': [['.6', '100']], 'min_order_size': '5', 'tick_size': '.01'}
    books._checkpoint(r.rest_state['y'], checkpoint)
    assert books._observation(r.rest_state['y'], 1801)['valid']
    assert not books._observation(r.state['y'], 1801)['valid']


@pytest.mark.parametrize('stream,value', [('ws_frames', {}), ('connections', {'event': 'subscribed'})])
def test_frames_or_subscriptions_cannot_reopen_disabled_stream(stream, value):
    r = instance(); r.consume(disable()); r.consume(gap())
    with pytest.raises(ValueError, match='permanent'):
        r.consume(row(3, stream, value, 1700))


def test_open_permanent_gap_cannot_finish_as_complete_evidence():
    r = instance(); r.consume(disable()); r.consume(gap())
    with pytest.raises(ValueError, match='closing endpoint'): r.finish()


@pytest.mark.parametrize('change', [{'attempts': 7}, {'connection_id': 'connection-7'},
    {'reason': 'silently stopped'}, {'at': {'wall_ns': 1600000000}}])
def test_terminal_disable_requires_exact_budget_and_causal_endpoint(change):
    r = instance()
    with pytest.raises(ValueError, match='disable'): r.consume(disable(**change))


def test_gap_cannot_be_projected_beyond_recorded_time_or_moved():
    r = instance(); r.consume(disable())
    with pytest.raises(ValueError, match='causal'): r.consume(gap(end=7200000))
    r = instance(); r.consume(disable()); r.consume(gap())
    with pytest.raises(ValueError, match='start changed'):
        r.consume(gap(3, start=1450, end=3000, at=3000, open_ended=False))


def test_closed_gap_cannot_be_closed_again():
    r = instance(); r.consume(disable()); r.consume(gap())
    r.consume(gap(3, end=3000, at=3000, open_ended=False))
    with pytest.raises(ValueError, match='already closed'):
        r.consume(gap(4, end=3000, at=3000, open_ended=False))


def test_v4_source_audit_uses_same_v3_tracker_and_v4_controller(monkeypatch):
    monkeypatch.setattr(window3_sources, 'feed_specs', lambda source: [])
    monkeypatch.setattr(window3_sources, 'ComparisonTracker', lambda source: object())
    inspect = {'header': {'metadata': {'spec': deepcopy(window4_capture.CAPTURE_SPEC), 'selection': SELECTION}},
               'manifest': {'summary': {}}}
    audit = replay.SourceAudit('unused', inspect)
    assert audit.sources is window3_sources and audit.controller is window4_capture
    assert replay.BOOK_POLICY == window3_replay.BOOK_POLICY
    assert replay.experiments.NEWS == window3_replay.experiments.NEWS
