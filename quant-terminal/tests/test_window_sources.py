import copy
from datetime import datetime, timezone

import pytest

from terminal.prediction_lab import window_sources as w, event_sources as e


def ms(value):
    return int(datetime.fromisoformat(value.replace('Z', '+00:00')).timestamp()*1000)


def source(station='RKSI', day='2026-11-28'):
    return {'id': 'test', 'kind': 'awc_metar_observation', 'station': station, 'city_date': day,
        'url': w.METAR_URLS[station]['json'], 'raw_url': w.METAR_URLS[station]['raw'],
        'market_ids': ['9', '10', '11'], 'brackets': [{'market_id': str(n), 'lower': n, 'upper': n} for n in (9, 10, 11)]}


def report(at='2026-11-27T22:30:00Z', temperature=10, station='RKSI', extra=''):
    stamp = datetime.fromtimestamp(ms(at)/1000, timezone.utc).strftime('%d%H%M')
    text = f'METAR {station} {stamp}Z 32006KT CAVOK {temperature:02d}/00 Q1014 {extra}'.strip()
    return {'icaoId': station, 'obsTime': ms(at)//1000, 'receiptTime': at,
            'metarType': 'METAR', 'rawOb': text, 'temp': temperature}


def responses(rows, at='2026-11-27T23:10:00Z', src=None):
    src = src or source(); now = ms(at)
    def response(raw, url, end):
        return {'body': raw, 'receipt': {'url': url, 'status': 200, 'error': None,
            'body_sha256': e.digest(raw), 'requested_at': {'wall_ns': (end-10)*1000000, 'monotonic_ns': (end-10)*1000000},
            'received_at': {'wall_ns': end*1000000, 'monotonic_ns': end*1000000}}}
    return response(e.encode(rows), src['url'], now), response(('\n'.join(x['rawOb'] for x in rows)+'\n').encode(), src['raw_url'], now+10)


def baseline(src=None):
    src = src or source(); row = report(station=src['station'])
    a,b = responses([row], src=src)
    state,events = w.interpret_metar_response(src,a,raw_response=b)
    assert not events
    return row,state


def test_original_update_without_new_information_is_not_a_signal():
    src=source(); old,state=baseline()
    new=report('2026-11-27T23:00:00Z',7)
    a,b=responses([old,new],'2026-11-27T23:15:00Z')
    assert w.needs_raw_corroboration(src,a,state)
    with pytest.raises(ValueError,match='corroboration'):w.interpret_metar_response(src,a,state)
    state2,events=w.interpret_metar_response(src,a,state,raw_response=b)
    x=events[0]
    assert x['original_source_verified'] and x['capture_trigger_eligible'] and not x['is_correction']
    assert x['signals']=={} and x['incremental_signal']=='no_new_bracket_information'
    assert x['known_max_before']==x['known_max_after']==10
    assert x['announcement_ms']>x['raw_corroboration_received_ms']
    assert not x['publication_time_verified'] and x['provisional']
    assert not w.needs_raw_corroboration(src,a,state2)


def test_signal_only_for_newly_excluded_bracket_and_no_duplicate_event():
    src=source();old,state=baseline();new=report('2026-11-27T23:00:00Z',11)
    a,b=responses([old,new],'2026-11-27T23:15:00Z')
    next_state,events=w.interpret_metar_response(src,a,state,raw_response=b)
    assert events[0]['signals']=={'10':'NO'}  #9 was already known excluded.
    a,_=responses([old,new],'2026-11-27T23:15:05Z')
    _,events=w.interpret_metar_response(src,a,next_state)
    assert events==[]


def test_raw_proof_and_clock_corruption_fail_closed():
    src=source();old,state=baseline();new=report('2026-11-27T23:00:00Z',11)
    a,b=responses([old,new],'2026-11-27T23:15:00Z');bad=copy.deepcopy(b)
    bad['body']=old['rawOb'].encode();bad['receipt']['body_sha256']=e.digest(bad['body'])
    with pytest.raises(ValueError,match='corroborate'):w.interpret_metar_response(src,a,state,raw_response=bad)
    a['receipt']['received_at']['monotonic_ns']-=1000000000
    with pytest.raises(ValueError,match='clock'):w.interpret_metar_response(src,a,state,raw_response=b)


@pytest.mark.parametrize('change',['speci','future_observation','future_provider','partial_T','json_disagreement','wrong_station'])
def test_bad_single_report_is_not_admitted(change):
    src=source();r=report()
    if change=='speci':r['rawOb']=r['rawOb'].replace('METAR','SPECI');r['metarType']='SPECI'
    elif change=='future_observation':r=report('2026-11-28T01:00:00Z')
    elif change=='future_provider':r['receiptTime']='2026-11-28T01:00:00Z'
    elif change=='partial_T':r['rawOb']+=' RMK T010000XX'
    elif change=='json_disagreement':r['temp']=9.4
    elif change=='wrong_station':r['icaoId']='KLGA'
    a,_=responses([r])
    with pytest.raises(ValueError,match='no valid'):w.parse_reports(src,a)


def test_local_date_and_exact_rounding():
    src=source('KLGA','2026-11-27');r=report('2026-11-27T04:51:00Z',10,'KLGA')
    a,_=responses([r],src=src)
    with pytest.raises(ValueError,match='no valid'):w.parse_reports(src,a)
    from decimal import Decimal
    assert w._rounded(Decimal('16.5'),'C')==17
    assert w._rounded(Decimal('-8.5'),'C')==-8
    assert w._rounded(Decimal('-22.5'),'F')==-8


def test_correction_backfill_and_conflicts_cannot_trigger_original_bulletin():
    src=source();old,state=baseline();correction=copy.deepcopy(old)
    correction['rawOb']=correction['rawOb'].replace('10/00','09/00')+' COR';correction['temp']=9
    a,b=responses([correction],'2026-11-27T23:15:00Z')
    new,events=w.interpret_metar_response(src,a,state,raw_response=b)
    assert events[0]['is_correction'] and not events[0]['capture_trigger_eligible']
    a,b=responses([old],'2026-11-27T23:15:05Z')
    with pytest.raises(ValueError,match='rollback'):w.interpret_metar_response(src,a,new,raw_response=b)
    earlier=report('2026-11-27T22:00:00Z',11)
    a,b=responses([old,earlier],'2026-11-27T23:15:00Z')
    _,events=w.interpret_metar_response(src,a,state,raw_response=b)
    assert events[0]['is_backfill'] and not events[0]['capture_trigger_eligible']
    a,_=responses([old,correction])
    with pytest.raises(ValueError,match='ambiguous'):w.parse_reports(src,a)


def test_source_allowlist_has_no_credential_or_order_route():
    assert w.allowed('GET',w.METAR_URLS['RKSI']['raw'])
    assert not w.allowed('POST',w.METAR_URLS['RKSI']['raw'])
    assert not w.allowed('GET',w.METAR_URLS['RKSI']['raw']+'&key=secret')
    assert not w.allowed('POST','https://clob.polymarket.com/order',{})


def test_first_seen_COR_is_a_correction_even_with_new_timestamp():
    src=source();old,state=baseline();new=report('2026-11-27T23:00:00Z',11,extra='COR')
    a,b=responses([old,new],'2026-11-27T23:15:00Z')
    _,events=w.interpret_metar_response(src,a,state,raw_response=b)
    assert events[0]['is_correction'] and not events[0]['capture_trigger_eligible']
