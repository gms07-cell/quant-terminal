"""Synthetic delivery ordering, proof bounds and immutable source selection."""
from copy import deepcopy
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path

import pytest

from terminal.prediction_lab import window2_sources as w


def ms(text): return int(datetime.fromisoformat(text.replace('Z', '+00:00')).timestamp()*1000)
B = ms('2026-11-28T23:10:00Z')
N = ms('2026-11-28T23:35:00Z')


def source():
    return {'id': 'rksi-test', 'kind': 'awc_metar_observation', 'station': 'RKSI',
            'city_date': '2026-11-29', 'url': w.METAR_URLS['RKSI']['json'],
            'raw_url': w.METAR_URLS['RKSI']['raw'], 'market_ids': ['m3', 'm4', 'm5'],
            'brackets': [{'market_id': 'm'+str(i), 'lower': i, 'upper': i} for i in (3, 4, 5)]}


def report(clock='2026-11-28T23:00:00Z', temp=3, correction=False):
    at = datetime.fromisoformat(clock.replace('Z', '+00:00'))
    raw = 'METAR RKSI '+at.strftime('%d%H%MZ')+(' COR' if correction else '')+' 10005KT CAVOK '+str(temp).zfill(2)+'/M05 Q1028'
    return {'icaoId': 'RKSI', 'obsTime': int(at.timestamp()), 'receiptTime': clock,
            'rawOb': raw, 'temp': temp, 'metarType': 'METAR'}


def response(provider, reports, at, *, body=None, error=None):
    if body is None:
        if provider == 'awc_json': body = json.dumps(reports).encode()
        elif provider == 'awc_raw': body = '\n'.join(r['rawOb'] for r in reports).encode()
        else:
            row = reports[-1]; header = datetime.fromtimestamp(row['obsTime'], timezone.utc).strftime('%Y/%m/%d %H:%M')
            body = (header+'\n'+row['rawOb'].removeprefix('METAR ')+'\n').encode()
    url = {f['id']: f['url'] for f in w.feed_specs(source())}[provider]
    stamp = lambda x: {'wall_ns': x*1000000, 'monotonic_ns': (x+5000)*1000000}
    return {'body': body, 'data': None, 'error': error, 'receipt': {'url': url,
        'status': 503 if error else 200, 'error': error, 'body_sha256': hashlib.sha256(body).hexdigest(),
        'requested_at': stamp(at-100), 'received_at': stamp(at), 'headers': {'Age': '0', 'Date': 'retained-header'}}}


def baseline(order=('awc_json', 'awc_raw', 'noaa_tgftp')):
    tracker = w.ComparisonTracker(source())
    for i, provider in enumerate(order):
        result = tracker.observe(provider, response(provider, [report()], B+i*100))
        assert result['candidates'] == [] and result['errors'] == []
    return tracker


@pytest.mark.parametrize('order', [('awc_json', 'awc_raw', 'noaa_tgftp'), ('awc_raw', 'noaa_tgftp', 'awc_json')])
def test_baseline_is_left_censored_and_not_an_event(order):
    tracker = baseline(order)
    assert tracker.state['primary']['known_max'] == 3
    record = next(iter(tracker.state['reports'].values()))
    assert len(record['providers']) == 3
    assert all(p['left_censored'] and p['first_seen_lower_ms'] is None for p in record['providers'].values())


@pytest.mark.parametrize('first,second', [('awc_raw', 'awc_json'), ('awc_json', 'awc_raw')])
def test_primary_ready_after_either_order_of_exact_raw_json(first, second):
    tracker = baseline(); rows = [report(), report('2026-11-28T23:30:00Z', 4)]
    before = tracker.observe(first, response(first, rows, N))
    assert before['candidates'] == []
    final = tracker.observe(second, response(second, rows, N+100))
    assert len(final['candidates']) == 1
    candidate = final['candidates'][0]
    assert candidate['signals'] == {'m3': 'NO'} and candidate['capture_trigger_eligible']
    assert candidate['source_available_ms'] == N+101
    assert not candidate['secondary_source_used_for_settlement']


def test_secondary_early_report_cannot_trigger_primary_trade():
    tracker = baseline(); rows = [report(), report('2026-11-28T23:30:00Z', 4)]
    result = tracker.observe('noaa_tgftp', response('noaa_tgftp', rows, N))
    assert result['candidates'] == []
    assert tracker.state['primary']['known_max'] == 3
    tracker.observe('awc_json', response('awc_json', [report()], N+100))
    tracker.observe('awc_raw', response('awc_raw', rows, N+150))
    result = tracker.observe('awc_json', response('awc_json', rows, N+200))
    pairs = result['comparison_rows'][0]['comparisons']
    assert any(p['interval_order'] == 'noaa_tgftp_observed_interval_before_awc_json' for p in pairs)
    assert all(not p['global_publication_order_verified'] for p in pairs)


def test_errors_do_not_narrow_first_seen_interval():
    tracker = baseline(); old_success = tracker.state['feeds']['awc_json']['last_success_received_ms']
    bad = tracker.observe('awc_json', response('awc_json', [], N-100, error='HTTP503'))
    assert bad['errors']
    rows = [report(), report('2026-11-28T23:30:00Z', 4)]
    update = tracker.observe('awc_json', response('awc_json', rows, N))
    proof = update['comparison_rows'][0]['providers']['awc_json']
    assert proof['first_seen_lower_ms'] == old_success
    assert proof['failed_polls_since_previous_success'] == 1


def test_unchanged_original_cannot_retrigger_after_warmup():
    tracker = baseline(); rows = [report(), report('2026-11-28T23:30:00Z', 4)]
    tracker.observe('awc_json', response('awc_json', rows, N))
    ready = response('awc_raw', rows, N+100)
    assert tracker.observe('awc_raw', ready)['candidates'][0]['signals'] == {'m3': 'NO'}
    assert tracker.observe('awc_raw', ready)['candidates'] == []
    assert tracker.observe('awc_json', response('awc_json', rows, N+900000))['candidates'] == []


def test_no_signal_original_stays_in_denominator():
    tracker = baseline(); rows = [report(), report('2026-11-28T23:30:00Z', 2)]
    tracker.observe('awc_raw', response('awc_raw', rows, N))
    candidate = tracker.observe('awc_json', response('awc_json', rows, N+100))['candidates'][0]
    assert candidate['signals'] == {} and not candidate['capture_trigger_eligible']
    assert candidate['original_source_verified']


def test_first_seen_correction_and_backfill_abstain():
    for new in [report('2026-11-28T23:30:00Z', 4, True), report('2026-11-28T22:30:00Z', 4)]:
        tracker = baseline(); rows = [report(), new]
        tracker.observe('awc_raw', response('awc_raw', rows, N))
        candidate = tracker.observe('awc_json', response('awc_json', rows, N+100))['candidates'][0]
        assert not candidate['capture_trigger_eligible']
        assert candidate['is_correction'] or candidate['is_backfill']


def test_generation_and_clock_rollbacks_cannot_reduce_known_high():
    tracker = baseline(); rows = [report(), report('2026-11-28T23:30:00Z', 4)]
    tracker.observe('awc_raw', response('awc_raw', rows, N))
    tracker.observe('awc_json', response('awc_json', rows, N+100))
    assert tracker.observe('awc_json', response('awc_json', [report()], N+200))['errors']
    assert tracker.state['primary']['known_max'] == 4


def test_correction_reopening_cannot_recycle_already_known_exclusion():
    tracker = baseline()
    # A correction to the known report excludes m3, but cannot trigger trading.
    for at, temp in [(N, 4), (N+1000, 3)]:
        rows = [report(temp=temp, correction=True)]
        tracker.observe('awc_raw', response('awc_raw', rows, at))
        update = tracker.observe('awc_json', response('awc_json', rows, at+100))
        assert update['candidates'][0]['is_correction']
        assert not update['candidates'][0]['capture_trigger_eligible']
    rows = [report(temp=3, correction=True), report('2026-11-28T23:30:00Z', 4)]
    tracker.observe('awc_raw', response('awc_raw', rows, N+2000))
    candidate = tracker.observe('awc_json', response('awc_json', rows, N+2100))['candidates'][0]
    assert candidate['signals'] == {} and not candidate['capture_trigger_eligible']
    assert candidate['previously_ever_excluded_market_ids'] == ['m3']
    assert tracker.observe('awc_json', response('awc_json', rows, N-100))['errors']
    assert tracker.state['primary']['known_max'] == 4


@pytest.mark.parametrize('body', [b'', b'<html>unavailable</html>', b'METAR RKSI 282330Z malformed',
    b'METAR RKSI 282300Z 10005KT CAVOK 03/M05 Q1028\nMETAR RKSI 282330Z malformed',
    b'METAR RKSI 282330Z 10005KT CAVOK 04/M05 Q1028 RMK T00'])
def test_raw_malformed_response_cannot_prove_absence(body):
    tracker = baseline(); old = tracker.state['feeds']['awc_raw']['last_success_received_ms']
    result = tracker.observe('awc_raw', response('awc_raw', [], N, body=body))
    assert result['errors']
    assert tracker.state['feeds']['awc_raw']['last_success_received_ms'] == old


def test_malformed_selected_day_json_row_does_not_advance_success():
    tracker = baseline(); old = tracker.state['feeds']['awc_json']['last_success_received_ms']
    bad = report('2026-11-28T23:30:00Z', 4); bad['temp'] = 5
    result = tracker.observe('awc_json', response('awc_json', [report(), bad], N))
    assert result['errors'] and tracker.state['feeds']['awc_json']['last_success_received_ms'] == old


def test_prefix_normalization_does_not_erase_corrections():
    plain = report()['rawOb']; expected = w.report_fingerprint(plain, source(), B)
    other = w.report_fingerprint(plain.removeprefix('METAR ')+' =', source(), B)
    assert expected['report_key'] == other['report_key']
    corrected = w.report_fingerprint(plain.replace('2300Z', '2300Z COR'), source(), B)
    assert corrected['report_key'] != expected['report_key']


def test_exact_allowlist_and_polling_budget():
    assert {x['id']: x['poll_interval_seconds'] for x in w.feed_specs(source())} == {'awc_json': 5, 'awc_raw': 5, 'noaa_tgftp': 60}
    assert w.allowed('GET', w.NOAA_URLS['RKSI'])
    assert not w.allowed('POST', w.NOAA_URLS['RKSI'])
    assert not w.allowed('GET', w.NOAA_URLS['RKSI']+'?nocache=1')
    assert not w.allowed('POST', 'https://clob.polymarket.com/order', {})


def test_actual_selection_is_baseline_and_next_two_higher_price_independent():
    folder = Path(__file__).resolve().parents[1].joinpath('research/announcement-window-20261128/sources')
    metadata = json.loads((folder/'seoul-metadata.body').read_bytes())
    receipt = json.loads((folder/'seoul-metadata.receipt.json').read_bytes())
    observed = json.loads((folder/'selection-baseline.json').read_bytes())
    a = w.select_event(metadata, receipt, observed, station='RKSI', city_date='2026-11-29')
    assert [m['bracket_lower'] for m in a['markets']] == [3, 4, 5]
    for m in metadata['markets']: m['outcomePrices'] = '["0.999","0.001"]'
    b = w.select_event(metadata, receipt, observed, station='RKSI', city_date='2026-11-29')
    assert a == b and a['source_baseline_for_selection_only']['known_max'] == 3
