"""Independent causal/structural witnesses; synthetic unless explicitly retained."""
from copy import deepcopy
from decimal import Decimal
import hashlib
import importlib
import json
from pathlib import Path
from datetime import datetime, timezone

import pytest


def books():
    return importlib.import_module('terminal.prediction_lab.window3_books')


def event(kind='book', at=100, **extra):
    return {'id': f'{kind}-{at}', 'event_type': kind, 'market_id': 'm', 'token_id': 'y',
            'received_ms': at, 'available_ms': at + 1, 'exchange_ms': at - 1,
            'connection_id': 'c', 'sequence': at, 'source_sha256': 'a' * 64,
            'clock_mode': 'live_receipt', 'bids': [['.4', '100']], 'asks': [['.6', '100']],
            **extra}


def state(path='ws'):
    b = books()
    s = b._new('y')
    s.update(market_id='m', book_path=path)
    b.apply_metadata(s, {'market_id': 'm', 'observed_ms': 80, 'available_ms': 81,
                        'valid': True, 'source_sha256': 'b' * 64})
    return s


def view(s, at):
    return books()._observation(s, at, require_metadata=True)


def update(at=150, **extra):
    return event('price_change', at, price='.4', size='100', side='BUY',
                 best_bid='.4', best_ask='.6', **extra)


def rest(at=100, **extra):
    return {**event(at=at), 'kind': 'rest_snapshot', 'request_started_ms': at-20,
            'valid': True, 'independent': True, 'min_order_size': '5',
            'min_order_size_unit': 'shares', 'tick_size': '.01', **extra}


@pytest.mark.parametrize('bids,asks,reason', [([], [['.6', '100']], 'no_bid'),
    ([['.4', '100']], [], 'no_ask'), ([], [], 'both_empty')])
def test_absent_side_is_structural_data_but_not_two_sided_execution(bids, asks, reason):
    b = books(); s = state()
    b._apply(s, [event(bids=bids, asks=asks)])
    row = view(s, 101)
    assert s['initialized'] and s['failure'] is None
    assert row['state_valid'] is True and row['valid'] is False
    assert reason in row['reasons']


def test_native_update_can_add_missing_side_without_inventing_it():
    b = books(); s = state()
    b._apply(s, [event(bids=[])])
    assert view(s, 101)['valid'] is False
    b._apply(s, [update()])
    assert s['bids'] == {Decimal('.4'): Decimal(100)}
    assert view(s, 151)['valid'] is True


def test_remove_last_bid_retains_empty_side_and_blocks_execution():
    b = books(); s = state()
    b._apply(s, [event()])
    row = event('price_change', 150, price='.4', size='0', side='BUY', best_bid='0', best_ask='.6')
    b._apply(s, [row])
    assert s['bids'] == {} and s['best_bid'] is None
    assert view(s, 151)['state_valid'] is True and view(s, 151)['valid'] is False


def test_quote_ahead_of_depth_does_not_rewrite_accepted_depth():
    b = books(); s = state(); b._apply(s, [event()])
    old = deepcopy(s['bids']), deepcopy(s['asks'])
    b._apply(s, [event('best_bid_ask', 150, exchange_ms=120, best_bid='.45', best_ask='.6')])
    assert (s['bids'], s['asks']) == old
    assert view(s, 151)['valid'] is False
    b._apply(s, [event('price_change', 160, exchange_ms=120, side='BUY', price='.45', size='10', best_bid='.45', best_ask='.6')])
    assert view(s, 161)['valid'] is True
    assert s['bids'][Decimal('.45')] == Decimal(10)


def test_regressed_depth_venue_update_cannot_resolve_pending_quote():
    b = books(); s = state(); b._apply(s, [event()])
    b._apply(s, [event('best_bid_ask', 150, exchange_ms=120, best_bid='.45', best_ask='.6')])
    b._apply(s, [event('price_change', 160, exchange_ms=98, side='BUY', price='.45', size='10', best_bid='.45', best_ask='.6')])
    assert view(s, 161)['valid'] is False


@pytest.mark.parametrize('venue', [119, 121])
def test_exact_quote_completion_uses_causal_receipt_not_shared_venue_id(venue):
    # Actual retained frames2086/2087 have venue stamps1208/1207 but causal receipts.
    b = books(); s = state(); b._apply(s, [event()])
    b._apply(s, [event('best_bid_ask', 150, exchange_ms=120, best_bid='.45', best_ask='.6')])
    earlier = view(s, 155)
    b._apply(s, [event('price_change', 160, exchange_ms=venue, side='BUY', price='.45', size='10', best_bid='.45', best_ask='.6')])
    assert earlier['valid'] is False
    assert view(s, 161)['valid'] is True


def test_expired_pending_quote_cannot_be_repaired_by_late_delta():
    b = books(); s = state(); b._apply(s, [event()])
    b._apply(s, [event('best_bid_ask', 150, exchange_ms=120, best_bid='.45', best_ask='.6')])
    b._apply(s, [event('price_change', 5151, exchange_ms=120, side='BUY', price='.45', size='10', best_bid='.45', best_ask='.6')])
    assert view(s, 5152)['valid'] is False


def test_pending_quote_conflict_cannot_partially_mutate_depth():
    b = books(); s = state(); b._apply(s, [event()])
    before = deepcopy(s['bids']), deepcopy(s['asks'])
    b._apply(s, [event('best_bid_ask', 150, exchange_ms=120, best_bid='.45', best_ask='.6')])
    b._apply(s, [event('price_change', 160, exchange_ms=120, side='BUY', price='.43', size='10', best_bid='.43', best_ask='.6')])
    assert (s['bids'], s['asks']) == before
    assert view(s, 161)['valid'] is False


def test_malformed_atomic_batch_never_changes_accepted_depth():
    b = books(); s = state(); b._apply(s, [event()])
    before = deepcopy(s['bids']), deepcopy(s['asks'])
    batch = [event('price_change', 150, side='BUY', price='.45', size='10', best_bid='.45', best_ask='.6'),
             event('price_change', 150, side='BUY', price='.46', size='10', best_bid='.9', best_ask='.6')]
    b._apply(s, batch)
    assert (s['bids'], s['asks']) == before and view(s, 151)['valid'] is False


def test_heartbeat_and_trade_never_refresh_depth():
    b = books(); s = state(); b._apply(s, [event()])
    b._apply(s, [event('heartbeat', 6000, exchange_ms=None)])
    b._apply(s, [event('last_trade_price', 6100, price='.5', size='2', side='BUY')])
    row = view(s, 6200)
    assert row['depth_received_ms'] == row['quote_received_ms'] == 100
    assert row['transport_fresh'] is True and row['valid'] is False


def test_rest_snapshot_does_not_repair_stream_gap():
    b = books(); s = state(); b._apply(s, [event()])
    b._quarantine(s, 'explicit_recording_gap_requires_resync'); s['gap_end_ms'] = 140
    before = deepcopy(s)
    b._checkpoint(s, rest(150))
    assert s == before and view(s, 151)['valid'] is False


def test_delta_after_integrity_failure_needs_full_snapshot():
    b = books(); s = state(); b._apply(s, [event()])
    b._quarantine(s, 'explicit_recording_gap_requires_resync'); s['gap_end_ms'] = 140
    b._apply(s, [update()])
    assert view(s, 151)['valid'] is False
    b._apply(s, [event(at=200, connection_id='new', subscription_started_ms=180,
                       fresh_subscription_snapshot=True)])
    assert view(s, 201)['valid'] is True


def test_invalid_latest_rest_does_not_fall_back_to_previous_good():
    b = books(); s = state('rest'); b._checkpoint(s, rest())
    b._checkpoint(s, rest(150, valid=False))
    assert view(s, 151)['valid'] is False


def test_resolved_contract_cannot_reopen():
    b = books(); s = state('rest'); b._checkpoint(s, rest())
    b.apply_metadata(s, {'market_id': 'm', 'observed_ms': 120, 'available_ms': 121,
                        'valid': False, 'source_sha256': 'c'*64,
                        'eligibility_status': 'resolved', 'eligibility_verified': True})
    b.apply_metadata(s, {'market_id': 'm', 'observed_ms': 140, 'available_ms': 141,
                        'valid': True, 'source_sha256': 'd'*64})
    b._checkpoint(s, rest(150))
    assert view(s, 151)['valid'] is False and s['market_resolved'] is True


def health_fixture():
    from terminal.prediction_lab.window3_wire import StreamHealth
    selection = {'markets':[{'id':'m','condition_id':'m','tokens':{'YES':'y'}}]}
    h = StreamHealth(selection)
    def consume(payload, at, seq, connection='first', start=50):
        raw = payload if isinstance(payload,str) else json.dumps(payload)
        return h.consume(raw, {'wall_ns':at*1000000,'monotonic_ns':at*1000000}, connection, seq, start)
    def native(venue=99, bid='.4'):
        return {'event_type':'book','asset_id':'y','market':'m','timestamp':str(venue),
                'bids':[{'price':bid,'size':'100'}], 'asks':[{'price':'.6','size':'100'}]}
    return h,consume,native


def test_live_reconnect_cannot_accept_older_conflicting_snapshot():
    h,consume,native = health_fixture()
    assert not consume(native(),100,1)['resync_required']
    result = consume(native(98,'.3'),200,1,'new',180)
    assert result['resync_required']
    assert 'older_snapshot_conflicts_with_observed_depth' in result['reasons']
    assert h.state['y']['bids'] == {Decimal('.4'):Decimal(100)}
    assert not books()._observation(h.state['y'],201)['valid']


def test_live_heartbeat_is_not_snapshot_or_depth_refresh():
    h,consume,native = health_fixture()
    assert consume('PONG',5051,1)['resync_required']
    h,consume,native = health_fixture()
    assert not consume(native(),100,1)['resync_required']
    assert not consume('PONG',10000,2)['resync_required']
    assert h.state['y']['depth_received_ms'] == 100
    assert not books()._observation(h.state['y'],10001)['valid']


def test_live_gap_recovery_requires_new_full_snapshot_and_cannot_change_past():
    h,consume,native = health_fixture()
    consume(native(),100,1)
    assert consume('PONG',110,3)['resync_required']
    consume('PONG',200,1,'new',180)
    past = books()._observation(h.state['y'],201)
    assert past['valid'] is False
    assert not consume(native(220),230,2,'new',180)['resync_required']
    assert books()._observation(h.state['y'],231)['valid'] is True
    assert past['valid'] is False


def test_actual_retained_bba_preserves_both_prices():
    p = Path(__file__).resolve().parents[1] / 'research/strategy-campaign-20261129/review/retained-bba-fixture.json'
    fixture = json.loads(p.read_text()); v = fixture['row']['value']; payload = json.loads(v['raw_text'])
    assert hashlib.sha256(v['raw_text'].encode()).hexdigest() == v['body_sha256']
    wire = importlib.import_module('terminal.prediction_lab.window3_wire')
    events, _ = wire.normalize_ws_frame(payload, fixture['selection'], v['id'], v['network_received_at'],
        v['body_sha256'], v['connection_id'], v['frame_sequence'], v['subscription_started_ms'])
    raw = payload if isinstance(payload, list) else [payload]
    expected = {r['asset_id']: r for r in raw if r['event_type'] == 'best_bid_ask'}
    actual = {e['token_id']: e for e in events if e['event_type'] == 'best_bid_ask'}
    assert actual.keys() == expected.keys() and actual
    for token, row in actual.items():
        assert Decimal(str(row['best_bid'])) == Decimal(expected[token]['best_bid'])
        assert Decimal(str(row['best_ask'])) == Decimal(expected[token]['best_ask'])


def source():
    from terminal.prediction_lab.window3_sources import METAR_URLS
    return {'id': 'independent-rksi', 'kind': 'awc_metar_observation', 'station': 'RKSI',
            'city_date': '2026-11-29', 'url': METAR_URLS['RKSI']['json'],
            'raw_url': METAR_URLS['RKSI']['raw'], 'market_ids': ['m3', 'm4'],
            'brackets': [{'market_id': 'm3', 'lower': 3, 'upper': 3},
                         {'market_id': 'm4', 'lower': 4, 'upper': 4}]}


def stamp(text):
    return int(datetime.fromisoformat(text.replace('Z', '+00:00')).timestamp()*1000)


BASE = stamp('2026-11-28T23:10:00Z')
UPDATE = stamp('2026-11-28T23:35:00Z')


def metar(text='2026-11-28T23:00:00Z', value=3, correction=False):
    date = datetime.fromisoformat(text.replace('Z', '+00:00'))
    raw = f"METAR RKSI {date.strftime('%d%H%MZ')}{' COR' if correction else ''} 02004KT CAVOK {value:02d}/M07 Q1029 NOSIG"
    return {'icaoId': 'RKSI', 'obsTime': int(date.timestamp()), 'receiptTime': text,
            'rawOb': raw, 'temp': value, 'metarType': 'METAR'}


def source_response(provider, records, at, *, error=None):
    from terminal.prediction_lab import window3_sources as w
    if provider == 'awc_json': body = json.dumps(records).encode()
    elif provider == 'awc_raw': body = '\n'.join(r['rawOb'] for r in records).encode()
    else:
        r = records[-1]
        body = (datetime.fromtimestamp(r['obsTime'], timezone.utc).strftime('%Y/%m/%d %H:%M')
                + '\n' + r['rawOb'].removeprefix('METAR ') + '\n').encode()
    clock = lambda x: {'wall_ns': x*1000000, 'monotonic_ns': (x+5000)*1000000}
    return {'body': body, 'data': None, 'error': error, 'receipt': {
        'url': next(f['url'] for f in w.feed_specs(source()) if f['id'] == provider),
        'body_sha256': hashlib.sha256(body).hexdigest(), 'status': 503 if error else 200,
        'error': error, 'requested_at': clock(at-100), 'received_at': clock(at), 'headers': {}}}


def source_tracker():
    from terminal.prediction_lab import window3_sources as w
    tracker = w.ComparisonTracker(source())
    result = tracker.observe('awc_json', source_response('awc_json', [metar()], BASE))
    assert not result['candidates']
    return tracker


def test_primary_signal_does_not_wait_for_delayed_secondary():
    tracker = source_tracker()
    rows = [metar(), metar('2026-11-28T23:30:00Z', 4)]
    result = tracker.observe('awc_json', source_response('awc_json', rows, UPDATE))
    assert len(result['candidates']) == 1
    candidate = deepcopy(result['candidates'][0])
    assert candidate['signals'] == {'m3': 'NO'}
    assert candidate['source_available_ms'] == UPDATE+1
    assert candidate['raw_source_sha256'] is None
    assert candidate['independent_corroboration_at_decision'] is False
    confirmation = tracker.observe('awc_raw', source_response('awc_raw', rows, UPDATE+65000))
    assert confirmation['candidates'] == []
    assert confirmation['state']['primary_candidates'][candidate['id']] == candidate
    proof = confirmation['state']['corroborations'][candidate['id']]
    assert proof['comparison_available_ms'] >= UPDATE+65001
    assert proof['wait_after_primary_ms'] == 65000
    assert proof['changes_primary_decision'] is False


def test_early_noaa_cannot_become_primary_event():
    tracker = source_tracker(); rows = [metar(), metar('2026-11-28T23:30:00Z', 4)]
    result = tracker.observe('noaa_tgftp', source_response('noaa_tgftp', rows, UPDATE))
    assert not result['candidates'] and result['state']['primary']['known_max'] == 3


def test_invalid_embedded_temperature_never_creates_fast_signal():
    tracker = source_tracker(); wrong = metar('2026-11-28T23:30:00Z', 4); wrong['temp'] = 7
    result = tracker.observe('awc_json', source_response('awc_json', [metar(), wrong], UPDATE))
    assert not result['candidates'] and result['errors']
    assert result['state']['primary']['known_max'] == 3


def test_failed_primary_receipt_does_not_use_old_good_body_as_new():
    tracker = source_tracker(); rows = [metar(), metar('2026-11-28T23:30:00Z', 4)]
    result = tracker.observe('awc_json', source_response('awc_json', rows, UPDATE, error='HTTP503'))
    assert not result['candidates'] and result['state']['primary']['known_max'] == 3


def test_correction_reopening_does_not_recycle_exclusion():
    tracker = source_tracker()
    for at, value in [(UPDATE, 4), (UPDATE+1000, 3)]:
        result = tracker.observe('awc_json', source_response('awc_json', [metar(value=value, correction=True)], at))
        assert result['candidates'] and result['candidates'][0]['is_correction']
        assert not result['candidates'][0]['capture_trigger_eligible']
    rows = [metar(value=3, correction=True), metar('2026-11-28T23:30:00Z', 4)]
    result = tracker.observe('awc_json', source_response('awc_json', rows, UPDATE+2000))
    assert result['candidates'][0]['signals'] == {}
    assert not result['candidates'][0]['capture_trigger_eligible']


def test_later_contradiction_is_retained_without_rewriting_primary():
    tracker = source_tracker(); rows = [metar(), metar('2026-11-28T23:30:00Z', 4)]
    result = tracker.observe('awc_json', source_response('awc_json', rows, UPDATE))
    candidate = deepcopy(result['candidates'][0])
    different = [metar(), metar('2026-11-28T23:30:00Z', 3, True)]
    result = tracker.observe('awc_raw', source_response('awc_raw', different, UPDATE+2000))
    assert not result['candidates']
    assert result['state']['primary_candidates'][candidate['id']] == candidate
    proof = result['state']['corroborations'][candidate['id']]
    assert proof['exact_raw_seen'] is False
    assert proof['first_contradiction_available_ms'] == UPDATE+2001
