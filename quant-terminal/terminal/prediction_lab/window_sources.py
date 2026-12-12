"""Bounded original AWC bulletin evidence and provisional, incremental signals.

No report timestamp is treated as its first public availability. Exact rules
are pinned for two inspected airport/day families; forecasts are not settlement.
"""
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_FLOOR
import re
from zoneinfo import ZoneInfo

from . import acquisition_sources as core
from . import event_sources

MAX_RESPONSE = 2_000_000
CONFIG = {
    'KLGA': {'timezone': 'America/New_York', 'unit': 'F', 'name': 'LaGuardia Airport (KLGA)',
             'template_sha256': '51a900e92fad8d9a4886b7d2bd325ca97b7732894ce29a66c7fc90b4cf9129c7'},
    'RKSI': {'timezone': 'Asia/Seoul', 'unit': 'C', 'name': 'Incheon Intl Airport (RKSI)',
             'template_sha256': '645de2c5022591c41361d267dced35aa92607b1b40f4e830e913e09ae68a5763'},
}
METAR_URLS = {s: {fmt: f'https://aviationweather.gov/api/data/metar?ids={s}&format={fmt}&hours=30'
                   for fmt in ('json', 'raw')} for s in CONFIG}
AWC_URLS = frozenset(url for pair in METAR_URLS.values() for url in pair.values())


def allowed(method, url, payload=None):
    return (method == 'GET' and payload is None and url in AWC_URLS) or event_sources.allowed(method, url, payload)


class WindowPublicClient(event_sources.PublicClient):
    def request(self, name, method, url, payload=None):
        if url not in AWC_URLS:
            return super().request(name, method, url, payload)
        if not allowed(method, url, payload):
            raise ValueError('AWC is read-only GET on fixed source URLs')
        receipt = {'name': name, 'method': method, 'url': url, 'request_json': None,
                   'requested_at': core.stamp(), 'read_only': True, 'status': None}
        raw, data, error = b'', None, None
        try:
            with self.session.get(url, timeout=(3, 5), stream=True, allow_redirects=False,
                    headers={'Accept-Encoding': 'identity', 'User-Agent': 'QuantTerminal-Free-AWC-Research/1.0'}) as response:
                receipt['status'] = response.status_code
                receipt['headers'] = {k: v[:1000] for k, v in response.headers.items()
                    if k.lower() in ('date', 'age', 'cache-control', 'expires', 'last-modified', 'etag', 'content-type')}
                raw = response.raw.read(MAX_RESPONSE + 1, decode_content=False)
                if len(raw) > MAX_RESPONSE:
                    raw = raw[:MAX_RESPONSE]
                    raise ValueError('AWC byte bound; prefix retained')
                if response.status_code != 200:
                    raise ValueError(f'HTTP {response.status_code}')
                if response.headers.get('Content-Encoding', 'identity') not in ('identity', ''):
                    raise ValueError('encoded AWC response refused')
                if '&format=json&' in url:
                    data = core.decode(raw)
        except Exception as exc:
            error = f'{type(exc).__name__}: {str(exc)[:250]}'
        receipt.update(received_at=core.stamp(), body_sha256=event_sources.digest(raw), bytes=len(raw), error=error)
        receipt['duration_ms'] = (receipt['received_at']['monotonic_ns'] - receipt['requested_at']['monotonic_ns']) / 1e6
        return {'body': raw, 'data': data, 'receipt': receipt, 'error': error}


def validate_source(source):
    station = source.get('station')
    if source.get('kind') != 'awc_metar_observation' or station not in CONFIG:
        raise ValueError('unsupported primary weather source')
    if source.get('url') != METAR_URLS[station]['json'] or source.get('raw_url') != METAR_URLS[station]['raw']:
        raise ValueError('source URL/station mismatch')
    if date.fromisoformat(source['city_date']).isoformat() != source['city_date']:
        raise ValueError('exact local observation date required')
    brackets = source.get('brackets', [])
    if not 1 <= len(brackets) <= 3 or len({b['market_id'] for b in brackets}) != len(brackets):
        raise ValueError('one to three unique exact brackets required')
    if set(source.get('market_ids', [])) != {b['market_id'] for b in brackets}:
        raise ValueError('source market mapping mismatch')
    for bracket in brackets:
        lo, hi = bracket.get('lower'), bracket.get('upper')
        if any(x is not None and type(x) is not int for x in (lo, hi)) or (lo is not None and hi is not None and lo > hi):
            raise ValueError('invalid bracket bounds')
    return CONFIG[station]


def _clock(receipt, name):
    value = receipt[name]
    if type(value.get('wall_ns')) is not int or type(value.get('monotonic_ns')) is not int:
        raise ValueError('missing actual receipt clocks')
    return value['wall_ns'] // 1_000_000


def _response(response, url):
    receipt, raw = response['receipt'], response['body']
    if (response.get('error') or receipt.get('error') or receipt.get('status') != 200
            or receipt.get('url') != url or not isinstance(raw, bytes) or len(raw) > MAX_RESPONSE
            or receipt.get('body_sha256') != event_sources.digest(raw)):
        raise ValueError('invalid original source response')
    start, end = _clock(receipt, 'requested_at'), _clock(receipt, 'received_at')
    mono = (receipt['received_at']['monotonic_ns'] - receipt['requested_at']['monotonic_ns']) / 1e6
    if start > end or mono < 0 or abs((end-start) - mono) > 250:
        raise ValueError('source clock discontinuity')
    return raw, receipt, end


def _iso_ms(value):
    parsed = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if parsed.tzinfo is None:
        raise ValueError('source timezone missing')
    return int(parsed.timestamp() * 1000)


def _rounded(celsius, unit):
    value = celsius if unit == 'C' else celsius * Decimal(9) / 5 + 32
    return int((value + Decimal('.5')).to_integral_value(rounding=ROUND_FLOOR))


def parse_reports(source, response):
    config = validate_source(source)
    raw, receipt, received = _response(response, source['url'])
    payload = core.decode(raw)
    if not isinstance(payload, list) or not 1 <= len(payload) <= 400:
        raise ValueError('AWC report count bound or empty baseline')
    reports, rejected, raw_versions = {}, [], {}
    for value in payload:
        if isinstance(value, dict) and value.get('icaoId') == source['station'] and type(value.get('obsTime')) is int:
            key = value['obsTime']
            text = value.get('rawOb')
            if key in raw_versions and raw_versions[key] != text:
                raise ValueError('ambiguous versions in same source response')
            raw_versions[key] = text
        try:
            text = value['rawOb']
            if not isinstance(text, str) or len(text) > 10000 or '\n' in text or '\r' in text:
                raise ValueError('invalid raw report')
            match = re.match(r'^(?:(METAR|SPECI)\s+)?(?:COR\s+)?([A-Z]{4})\s+(\d{6})Z(?:\s|$)', text)
            if not match or match[2] != source['station'] or value.get('icaoId') != source['station']:
                raise ValueError('wrong station or raw header')
            if match[1] == 'SPECI' or value.get('metarType') == 'SPECI':
                raise ValueError('SPECI excluded')
            observed = value['obsTime']
            if type(observed) is not int or observed <= 0:
                raise ValueError('invalid observation clock')
            observed_ms = observed * 1000
            at = datetime.fromtimestamp(observed, timezone.utc)
            if at.strftime('%d%H%M') != match[3] or observed_ms > received or received-observed_ms > 32*86400000:
                raise ValueError('raw/JSON observation clock disagreement or future report')
            if at.astimezone(ZoneInfo(config['timezone'])).date().isoformat() != source['city_date']:
                raise ValueError('outside station local day')
            body, *remarks = re.split(r'\sRMK\s', text, maxsplit=1)
            groups = [x.rstrip('=') for x in (remarks[0].split() if remarks else [])
                      if x == 'T' or re.match(r'T\d', x)]
            if groups:
                if len(groups) != 1 or not re.fullmatch(r'T[01]\d{3}[01]\d{3}', groups[0]):
                    raise ValueError('malformed hourly T remark')
                group = groups[0]; temp = Decimal(group[2:5]) / 10 * (-1 if group[1] == '1' else 1)
                basis = 'hourly_T_remark'
            else:
                groups = [x for x in body.split() if re.fullmatch(r'M?\d{2}/(?:M?\d{2}|/{0,2})', x)]
                if len(groups) != 1:
                    raise ValueError('missing or ambiguous temperature')
                temp = Decimal(groups[0].split('/')[0].replace('M', '-')); basis = 'whole_C_body_fallback'
            if value.get('temp') is not None and Decimal(str(value['temp'])) != temp:
                raise ValueError('raw/JSON temperature disagreement')
            provider = _iso_ms(value['receiptTime']) if value.get('receiptTime') else None
            if provider is not None and provider > received:
                raise ValueError('future provider receipt clock')
            ident = source['station'] + ':' + str(observed_ms)
            row = {'observation_id': ident, 'observed_ms': observed_ms, 'raw_text': text,
                'report_sha256': event_sources.digest(text.encode()), 'temperature_c': str(temp),
                'rounded_temperature': _rounded(temp, config['unit']), 'temperature_unit': config['unit'],
                'temperature_basis': basis, 'provider_receipt_ms': provider,
                'is_correction': bool(re.search(r'\bCOR\b', text))}
            if ident in reports and reports[ident]['report_sha256'] != row['report_sha256']:
                raise ValueError('conflicting same-observation versions')
            reports[ident] = row
        except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
            rejected.append({'raw_text': value.get('rawOb') if isinstance(value, dict) else None, 'reason': str(exc)})
            if 'conflicting same-observation' in str(exc):
                raise ValueError('ambiguous versions in same source response') from exc
    if not reports:
        raise ValueError('no valid routine reports for pinned local day')
    return reports, rejected, receipt, received


def needs_raw_corroboration(source, response, previous=None):
    reports, _, _, _ = parse_reports(source, response)
    old = (previous or {}).get('reports', {})
    return previous is None or any(k not in old or old[k]['report_sha256'] != v['report_sha256'] for k, v in reports.items())


def interpret_metar_response(source, response, previous=None, raw_response=None):
    reports, rejected, receipt, received = parse_reports(source, response)
    previous = deepcopy(previous) if previous is not None else None
    if previous and (previous.get('station') != source['station'] or previous.get('city_date') != source['city_date']):
        raise ValueError('previous source identity mismatch')
    old = previous['reports'] if previous else {}
    if previous and (received < previous['received_ms'] or receipt['received_at']['monotonic_ns'] < previous['received_monotonic_ns']):
        raise ValueError('source receipt rollback')
    if previous and abs((received-previous['received_ms']) -
            (receipt['received_at']['monotonic_ns']-previous['received_monotonic_ns'])/1e6) > 250:
        raise ValueError('between-poll wall/monotonic discontinuity')
    if set(old) - set(reports):
        raise ValueError('previous report disappeared without explicit withdrawal')
    changed = [row for ident, row in reports.items() if ident not in old or old[ident]['report_sha256'] != row['report_sha256']]
    raw_sha = raw_receipt_ms = None
    if previous is None or changed:
        if raw_response is None:
            raise ValueError('new source generation requires original raw corroboration')
        raw, raw_receipt, raw_receipt_ms = _response(raw_response, source['raw_url'])
        lines = set(raw.decode('utf-8').splitlines())
        required = reports.values() if previous is None else changed
        if any(row['raw_text'] not in lines for row in required):
            raise ValueError('raw endpoint does not corroborate exact new report')
        raw_sha = raw_receipt['body_sha256']
    known_max = max(row['rounded_temperature'] for row in reports.values())
    before_max = previous['known_max'] if previous else None
    old_excluded = {b['market_id'] for b in source['brackets'] if b['upper'] is not None and before_max is not None and b['upper'] < before_max}
    excluded = {b['market_id'] for b in source['brackets'] if b['upper'] is not None and b['upper'] < known_max}
    newly_excluded = sorted(excluded-old_excluded) if previous else []
    history = deepcopy(previous.get('version_hashes', {})) if previous else {}
    for row in changed:
        ident = row['observation_id']; seen = history.setdefault(ident, [])
        if row['report_sha256'] in seen:
            raise ValueError('previous report version reappeared; rollback ambiguity')
        seen.append(row['report_sha256'])
    events = []
    if previous and changed:
        # One endpoint generation, not one supposedly independent event per report.
        ready_floor = max(received, raw_receipt_ms or received) + 1
        event_id = 'awc:' + source['station'] + ':' + event_sources.digest(event_sources.encode(
            sorted((row['observation_id'], row['report_sha256']) for row in changed)))
        prior_latest = max(row['observed_ms'] for row in old.values())
        backfill = any(row['observation_id'] not in old and row['observed_ms'] <= prior_latest for row in changed)
        correction = any(row['is_correction'] or row['observation_id'] in old for row in changed)
        events.append({'id': event_id, 'market_ids': source['market_ids'],
            'source_kind': 'official_metar_observation', 'verification_status': 'verified_original_source_update',
            'original_source_verified': True, 'report_id': event_id,
            'source_url': source['url'],
            'observed_ms': max(row['observed_ms'] for row in changed),
            'provider_receipt_ms': max((row['provider_receipt_ms'] for row in changed if row['provider_receipt_ms'] is not None), default=None),
            'announcement_ms': ready_floor, 'source_available_ms': ready_floor,
            'received_ms': received, 'raw_corroboration_received_ms': raw_receipt_ms,
            'source_sha256': receipt['body_sha256'], 'previous_source_sha256': previous['source_sha256'],
            'raw_source_sha256': raw_sha, 'first_seen_lower_ms': previous['received_ms'],
            'first_seen_upper_ms': received, 'bounds_scope': 'local_successful_poll_versions_not_global_publication',
            'publication_time_verified': False, 'global_first_public_time_verified': False,
            'provisional': True, 'final_settlement_verified': False,
            'changed_reports': changed, 'known_max_before': before_max, 'known_max_after': known_max,
            'temperature_unit': CONFIG[source['station']]['unit'],
            'previously_excluded_market_ids': sorted(old_excluded), 'newly_excluded_market_ids': newly_excluded,
            'incremental_signal': 'new_provisional_bracket_exclusion' if newly_excluded else 'no_new_bracket_information',
            'signals': {m: 'NO' for m in newly_excluded},
            'signal_basis': 'new_observed_running_high_exceeds_bracket_upper; corrections may invalidate it',
            'is_correction': correction,
            'is_backfill': backfill,
            'capture_trigger_eligible': not backfill and not correction,
            'full_day_coverage_verified': False})
    state = {'schema': 'awc-source-state-v1', 'valid': True, 'station': source['station'], 'city_date': source['city_date'],
        'source_sha256': receipt['body_sha256'], 'raw_source_sha256': raw_sha,
        'received_ms': received, 'received_monotonic_ns': receipt['received_at']['monotonic_ns'],
        'request_started_ms': _clock(receipt, 'requested_at'), 'known_max': known_max,
        'reports': reports, 'version_hashes': history, 'rejected_reports': rejected,
        'baseline_only': previous is None, 'full_day_coverage_verified': False,
        'observed_routine_count': len(reports), 'no_global_publication_claim': True}
    return state, events


def select_event(metadata, receipt, baseline, *, station, city_date):
    config = CONFIG[station]; day = date.fromisoformat(city_date)
    following = datetime.combine(day + timedelta(days=1), datetime.min.time(), ZoneInfo(config['timezone'])) + timedelta(hours=3)
    resolution = f'https://aviationweather.gov/api/data/metar?ids={station}&format=raw&date={following.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}&hours=30'
    label = day.strftime("%d %b '%y").lstrip('0'); rules = metadata['description']
    prefix = f"This market will resolve to the temperature range that contains the highest temperature reported at {config['name']} on {label}."
    if (not rules.startswith(prefix) or metadata.get('resolutionSource') != resolution
            or rules.count(label) != 1 or rules.count(resolution) != 1
            or event_sources.digest(rules.replace(label, '{OBSERVATION_DATE}').replace(resolution, '{RESOLUTION_URL}').encode()) != config['template_sha256']):
        raise ValueError('unreviewed exact airport/date/unit/rule template')
    candidates = []
    for m in metadata['markets']:
        title = m['groupItemTitle']; unit = config['unit']
        low = high = None
        match = re.fullmatch(r'(-?\d+)°'+unit+r' or below', title)
        if match: high = int(match[1])
        else:
            match = re.fullmatch(r'(-?\d+)°'+unit+r' or higher', title)
            if match: low = int(match[1])
            else:
                match = re.fullmatch(r'(-?\d+)(?:-(-?\d+))?°'+unit, title)
                if not match: raise ValueError('unrecognized bracket')
                low = int(match[1]); high = int(match[2] or match[1])
        if m.get('description') != rules or m.get('resolutionSource') != resolution:
            raise ValueError('market rule differs from event')
        tokens = m['positionIds'] if m['version'] == 'v2' else core.decode(m['clobTokenIds'])
        record = {'id': m['conditionId'], 'condition_id': m['conditionId'], 'gamma_market_id': str(m['id']),
            'slug': m['slug'], 'version': m['version'], 'tokens': dict(zip(('YES', 'NO'), map(str, tokens))),
            'outcome_labels': {'YES': 'Yes', 'NO': 'No'}, 'question': m['question'], 'rules': rules,
            'rules_sha256': event_sources.digest(rules.encode()), 'bracket_lower': low, 'bracket_upper': high,
            'temperature_unit': unit, 'station': station, 'city_date': city_date,
            'metadata_source_sha256': receipt['body_sha256'], 'metadata_observed_ms': _clock(receipt, 'received_at'),
            'fee_model': m.get('feeSchedule'), 'tick_size': m['orderPriceMinTickSize'],
            'min_order_size': m['orderMinSize'], 'min_order_size_unit': 'USDC'}
        event_sources.validate_market(m, record); candidates.append(record)
    candidates.sort(key=lambda m: float('-inf') if m['bracket_lower'] is None else m['bracket_lower'])
    high = baseline['known_max']
    indexes = [i for i,m in enumerate(candidates) if (m['bracket_lower'] is None or m['bracket_lower'] <= high)
               and (m['bracket_upper'] is None or high <= m['bracket_upper'])]
    if len(indexes) != 1: raise ValueError('baseline high does not map uniquely')
    i = indexes[0]; start = min(max(0, i-1), len(candidates)-3); selected = candidates[start:start+3]
    source = {'id': 'awc-'+station.lower()+'-'+city_date, 'kind': 'awc_metar_observation', 'station': station,
        'city_date': city_date, 'url': METAR_URLS[station]['json'], 'raw_url': METAR_URLS[station]['raw'],
        'market_ids': [m['id'] for m in selected], 'brackets': [{'market_id': m['id'], 'lower': m['bracket_lower'],
            'upper': m['bracket_upper']} for m in selected], 'poll_interval_seconds': 5}
    validate_source(source)
    return {'id': 'awc-'+station.lower()+'-'+city_date, 'kind': 'receipt_triggered_official_observation',
        'markets': selected, 'sources': [source], 'source_baseline_for_selection_only': baseline,
        'selection_rule': 'Observed baseline-high bracket and immediate lower/upper neighbours; no market price or return selection.',
        'requires_new_collector_baseline': True, 'no_real_trades': True, 'provisional_source': True}
