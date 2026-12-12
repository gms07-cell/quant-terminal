"""Bounded public NYC forecast and Polymarket observation adapters.

Only read-only endpoints are admitted. This module never places orders, infers
settlement from prices or turns a forecast into a calibrated trading signal.
"""
from __future__ import annotations

from datetime import date, datetime, time as day_time, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import re
import time
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

import requests

FORECAST_URL = 'https://api.weather.gov/gridpoints/OKX/37,46/forecast/hourly'
POINTS_URL = 'https://api.weather.gov/points/40.7792,-73.88'
BOOKS_URL = 'https://clob.polymarket.com/books'
ZONE = ZoneInfo('America/New_York')
STATION = 'KLGA'
RULE_TEMPLATE_SHA256 = '0981b8c098042400cdc1a5d51e3e3854a08b97c9dbf3b729ebec0b3d4b90d0a4'
MAX_BYTES = 2_000_000
MAX_TOKENS = 6
DOCS = {
    'books': 'https://docs.polymarket.com/market-data/prices-order-books',
    'metadata': 'https://docs.polymarket.com/market-data/market-details',
    'fees': 'https://docs.polymarket.com/trading/fees',
    'source': 'https://www.weather.gov/documentation/services-web-api',
}


def stamp():
    wall = time.time_ns()
    return {'utc': datetime.fromtimestamp(wall / 1e9, timezone.utc).isoformat(),
            'wall_ns': wall, 'monotonic_ns': time.monotonic_ns()}


def utc(value):
    if not isinstance(value, str):
        raise ValueError('timestamp required')
    at = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if at.tzinfo is None:
        raise ValueError('timezone required')
    return at.astimezone(timezone.utc)


def number(value):
    if value is None or isinstance(value, bool) or len(str(value)) > 100:
        raise ValueError('invalid decimal')
    try:
        result = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ValueError('invalid decimal') from exc
    if not result.is_finite():
        raise ValueError('nonfinite decimal')
    return result


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'),
                                     allow_nan=False).encode()).hexdigest()


def decode(raw):
    def pairs(items):
        value = {}
        for key, entry in items:
            if key in value:
                raise ValueError('duplicate JSON key')
            value[key] = entry
        return value
    def constant(_):
        raise ValueError('nonfinite JSON constant')
    return json.loads(raw, object_pairs_hook=pairs, parse_constant=constant)


def iso_date(value):
    parsed = date.fromisoformat(value)
    if parsed.isoformat() != value:
        raise ValueError('exact ISO date required')
    return parsed


def target_date(at):
    return (utc(at).astimezone(ZONE).date() + timedelta(days=1)).isoformat()


def event_url(target):
    value = iso_date(target)
    return ('https://gamma-api.polymarket.com/events/slug/highest-temperature-in-nyc-on-'
            f'{value.strftime("%B").lower()}-{value.day}-{value.year}')


def _allowed(method, url, payload):
    if method == 'GET' and url in (FORECAST_URL, POINTS_URL) and payload is None:
        return True
    if method == 'GET' and payload is None:
        part = urlsplit(url)
        return (part.scheme == 'https' and part.netloc == 'gamma-api.polymarket.com'
                and not part.query and not part.fragment
                and re.fullmatch(r'/events/slug/highest-temperature-in-nyc-on-[a-z]+-[0-9]{1,2}-[0-9]{4}', part.path) is not None)
    return (method == 'POST' and url == BOOKS_URL and isinstance(payload, list)
            and 1 <= len(payload) <= MAX_TOKENS
            and all(isinstance(x, dict) and set(x) == {'token_id'}
                    and isinstance(x['token_id'], str)
                    and re.fullmatch(r'[0-9]{1,80}', x['token_id']) for x in payload)
            and len({x['token_id'] for x in payload}) == len(payload))


class PublicClient:
    """One bounded attempt, no redirects/auth/retries; caller owns backoff.

    A separate client belongs to each worker thread. Error bodies are retained.
    The timeout is requests' connect/read timeout, not a hard wall-time guarantee;
    the collector must reject responses completing after its sampling deadline.
    """
    def __init__(self, timeout=(3, 5), max_bytes=MAX_BYTES, session=None):
        if type(max_bytes) is not int or not 1 <= max_bytes <= MAX_BYTES:
            raise ValueError('response bound')
        self.timeout, self.max_bytes = timeout, max_bytes
        self.session = session or requests.Session()
        self.session.trust_env = False

    def close(self):
        self.session.close()

    def request(self, name, method, url, payload=None, timeout=None):
        if not _allowed(method, url, payload):
            raise ValueError('endpoint or method is not an admitted read-only observation')
        receipt = {'name': str(name)[:100], 'method': method, 'url': url,
                   'request_json': payload, 'requested_at': stamp(), 'read_only': True,
                   'status': None, 'no_orders': True}
        body, data, error = b'', None, None
        try:
            with self.session.request(method, url, json=payload,
                    headers={'User-Agent': 'QuantTerminal-Free-Local-Research/1.0',
                             'Accept-Encoding': 'identity', 'Accept': 'application/json'},
                    timeout=timeout or self.timeout, allow_redirects=False, stream=True) as response:
                receipt['status'] = response.status_code
                receipt['headers'] = {str(k)[:200]: str(v)[:4000] for k, v in response.headers.items()}
                body = response.raw.read(self.max_bytes + 1, decode_content=False)
                receipt['received_at'] = stamp()
                receipt['bytes'] = len(body)
                receipt['body_sha256'] = hashlib.sha256(body).hexdigest()
                if len(body) > self.max_bytes:
                    raise ValueError('response exceeds byte bound')
                if response.headers.get('Content-Encoding', 'identity').lower() not in ('', 'identity'):
                    raise ValueError('unexpected encoded HTTP body')
                data = decode(body)
                if response.status_code != 200:
                    raise ValueError(f'HTTP {response.status_code}')
        except Exception as exc:
            error = f'{type(exc).__name__}: {str(exc)[:300]}'
        receipt['parsed_at'] = stamp()
        receipt['error'] = error
        receipt['duration_seconds'] = (receipt['parsed_at']['monotonic_ns'] - receipt['requested_at']['monotonic_ns']) / 1e9
        return {'receipt': receipt, 'body': body, 'data': data, 'error': error}


def _contains_station(geometry):
    if not isinstance(geometry, dict) or geometry.get('type') != 'Polygon':
        return False
    rings = geometry.get('coordinates')
    if not isinstance(rings, list) or len(rings) != 1 or not 4 <= len(rings[0]) <= 30:
        return False
    ring = rings[0]
    if ring[0] != ring[-1]:
        return False
    x, y, inside = Decimal('-73.88'), Decimal('40.77917'), False
    for a, b in zip(ring, ring[1:]):
        if len(a) != 2 or len(b) != 2:
            return False
        x1, y1 = map(number, a); x2, y2 = map(number, b)
        if (y1 > y) != (y2 > y) and x < (x2 - x1) * (y - y1) / (y2 - y1) + x1:
            inside = not inside
    return inside


def parse_forecast(payload, received_utc=None):
    if not isinstance(payload, dict) or not _contains_station(payload.get('geometry')):
        raise ValueError('forecast grid does not contain KLGA')
    props = payload.get('properties', {})
    if props.get('forecastGenerator') != 'HourlyForecastGenerator':
        raise ValueError('forecast family changed')
    issued, generated = utc(props.get('updateTime')), utc(props.get('generatedAt'))
    if issued > generated or (received_utc and generated > utc(received_utc)):
        raise ValueError('future or inconsistent forecast timestamps')
    source = props.get('periods')
    if not isinstance(source, list) or not 1 <= len(source) <= 240:
        raise ValueError('forecast period bound')
    periods = []
    for row in source:
        start, end = utc(row.get('startTime')), utc(row.get('endTime'))
        if end - start != timedelta(hours=1):
            raise ValueError('hourly period duration')
        temperature = number(row.get('temperature'))
        if row.get('temperatureUnit') == 'C':
            temperature = temperature * 9 / 5 + 32
        elif row.get('temperatureUnit') != 'F':
            raise ValueError('unknown temperature unit')
        if not -150 <= temperature <= 150:
            raise ValueError('temperature bounds')
        periods.append({'start': start.isoformat(), 'end': end.isoformat(), 'temperature_f': str(temperature)})
    periods.sort(key=lambda row: row['start'])
    if any(a['end'] != b['start'] for a, b in zip(periods, periods[1:])):
        raise ValueError('duplicate or discontinuous hourly periods')
    groups = {}
    for row in periods:
        key = utc(row['start']).astimezone(ZONE).date().isoformat()
        groups.setdefault(key, []).append(row)
    highs, vectors, coverage = {}, {}, {}
    for key, rows in groups.items():
        day = iso_date(key)
        start = datetime.combine(day, day_time.min, ZONE).astimezone(timezone.utc)
        end = datetime.combine(day + timedelta(days=1), day_time.min, ZONE).astimezone(timezone.utc)
        expected = int((end - start).total_seconds() / 3600)
        complete = len(rows) == expected and utc(rows[0]['start']) == start and utc(rows[-1]['end']) == end
        coverage[key] = {'observed_hours': len(rows), 'expected_hours': expected, 'complete': complete}
        if complete:
            vectors[key] = [row['temperature_f'] for row in rows]
            highs[key] = str(max(number(value) for value in vectors[key]))
    return {'generated_at': generated.isoformat(), 'issued_at': issued.isoformat(),
            'version_id': generated.isoformat(), 'forecast_sha256': digest(periods),
            'forecast_high_f_by_date': highs, 'target_vectors': vectors,
            'complete_dates': sorted(highs), 'coverage': coverage,
            'station': STATION, 'timezone': str(ZONE), 'source_url': FORECAST_URL,
            'predictor_not_settlement': True, 'global_first_publication_verified': False}


def classify_forecast(previous, current, target=None):
    """Caller persists observations; a new process starts with a baseline.

    Rollbacks and same-generation revisions must not replace the last accepted
    generation high-water mark in the calling collector.
    """
    if previous is None:
        return {'classification': 'baseline', 'new_source_generation': False, 'target_vector_changed': False}
    before, after = utc(previous['generated_at']), utc(current['generated_at'])
    changed = previous['forecast_sha256'] != current['forecast_sha256']
    vector_changed = bool(target and target in previous.get('target_vectors', {})
                          and target in current.get('target_vectors', {})
                          and previous['target_vectors'][target] != current['target_vectors'][target])
    issuance_rollback = utc(current['issued_at']) < utc(previous['issued_at'])
    label = ('generation_rollback' if after < before else
             'issuance_rollback' if issuance_rollback else
             'same_generation_revision' if after == before and changed else
             'unchanged' if after == before else 'new_source_generation')
    return {'classification': label, 'new_source_generation': after > before and not issuance_rollback,
            'target_vector_changed': vector_changed, 'forecast_content_changed': changed,
            'signal_eligible': False, 'global_first_publication_verified': False}


def _array(value):
    return decode(value) if isinstance(value, str) else value


def _bounds(title):
    match = re.fullmatch(r'(-?\d+)°F or below', title)
    if match:
        return None, int(match[1])
    match = re.fullmatch(r'(-?\d+)°F or higher', title)
    if match:
        return int(match[1]), None
    match = re.fullmatch(r'(-?\d+)-(-?\d+)°F', title)
    if match and int(match[1]) <= int(match[2]):
        return int(match[1]), int(match[2])
    raise ValueError('unknown temperature bucket')


def _rules(text, target):
    day = iso_date(target)
    shown = day.strftime("%d %b '%y").lstrip('0')
    prefix = f'This market will resolve to the temperature range that contains the highest temperature reported at LaGuardia Airport (KLGA) on {shown}.'
    at = datetime.combine(day + timedelta(days=1), day_time(3), ZONE).astimezone(timezone.utc)
    source = f'https://aviationweather.gov/api/data/metar?ids=KLGA&format=raw&date={at.strftime("%Y-%m-%dT%H:%M:%SZ")}&hours=30'
    if not isinstance(text, str) or not text.startswith(prefix) or text.count(shown) != 1 or text.count(source) != 1:
        raise ValueError('unverified rule date or station')
    normalized = text.replace(shown, '{OBSERVATION_DATE}').replace(source, '{RESOLUTION_URL}').replace('LaGuardia Airport (KLGA)', '{STATION_NAME}')
    if hashlib.sha256(normalized.encode()).hexdigest() != RULE_TEMPLATE_SHA256:
        raise ValueError('unreviewed rule template')
    return source


def _fee(market):
    schedule = market.get('feeSchedule')
    if not isinstance(schedule, dict) or not isinstance(market.get('feesEnabled'), bool):
        raise ValueError('unknown per-market fee schedule')
    rate, exponent = number(schedule.get('rate')), number(schedule.get('exponent'))
    if not 0 <= rate <= 1 or exponent != 1 or schedule.get('takerOnly') is not True:
        raise ValueError('unsupported fee parameters')
    if market['feesEnabled'] != (rate > 0):
        raise ValueError('fee enabled/rate conflict')
    return {'fees_enabled': market['feesEnabled'], 'rate': str(rate), 'exponent': str(exponent),
            'taker_only': True, 'currency': 'USDC', 'fee_parameters_observed': True,
            'raw_fee_schedule': schedule, 'documentation': DOCS['fees'],
            'rounding_and_match_fragmentation_unverified': True, 'rebate_assumed': '0'}


def select_markets(event, target_date, forecast_high, max_markets=3):
    day = iso_date(target_date)
    high = number(forecast_high)
    if not -150 <= high <= 150 or type(max_markets) is not int or not 1 <= max_markets <= 3:
        raise ValueError('selection bound')
    if not isinstance(event, dict) or event.get('slug') != event_url(target_date).rsplit('/', 1)[1] or event.get('eventDate') != target_date:
        raise ValueError('event identity/date mismatch')
    if event.get('title') != f'Highest temperature in NYC on {day.strftime("%B")} {day.day}?':
        raise ValueError('event title mismatch')
    if event.get('active') is not True or event.get('closed') is not False or event.get('enableOrderBook') is not True:
        raise ValueError('event not open')
    if event.get('version') not in ('v1', 'v2'):
        raise ValueError('unsupported event protocol')
    if event.get('negRisk') is not True or event.get('enableNegRisk') is not True or not isinstance(event.get('negRiskAugmented'), bool):
        raise ValueError('event risk structure mismatch')
    source = _rules(event.get('description'), target_date)
    if event.get('resolutionSource') != source:
        raise ValueError('event source mismatch')
    raw = event.get('markets')
    if not isinstance(raw, list) or not 3 <= len(raw) <= 14:
        raise ValueError('market count bound')
    if event.get('maxMarketCount') is not None and event['maxMarketCount'] != len(raw):
        raise ValueError('incomplete advertised market registry')
    markets, identities, conditions, all_tokens = [], set(), set(), set()
    for item in raw:
        market_id, condition = str(item.get('id')), item.get('conditionId')
        if not re.fullmatch(r'[0-9]{1,30}', market_id) or market_id in identities or not isinstance(condition, str) or not re.fullmatch(r'0x[0-9a-fA-F]{64}', condition) or condition in conditions:
            raise ValueError('invalid or duplicate market identity')
        if item.get('version') != event['version'] or any(item.get(k) is not v for k, v in [('active', True), ('closed', False), ('acceptingOrders', True), ('enableOrderBook', True)]):
            raise ValueError('market not open or protocol mismatch')
        if item.get('negRisk') is not True or item.get('negRiskOther', False) is not False:
            raise ValueError('market risk structure mismatch')
        if item.get('description') != event['description'] or item.get('resolutionSource') != source:
            raise ValueError('market rule/source mismatch')
        labels = _array(item.get('outcomes'))
        assets = _array(item.get('positionIds') if item['version'] == 'v2' else item.get('clobTokenIds'))
        if labels != ['Yes', 'No'] or not isinstance(assets, list) or len(assets) != 2:
            raise ValueError('outcome schema')
        assets = [str(x) for x in assets]
        if any(not re.fullmatch(r'[0-9]{1,80}', x) for x in assets) or len(set(assets)) != 2 or set(assets) & all_tokens:
            raise ValueError('invalid or duplicate asset')
        if item['version'] == 'v2' and item.get('clobTokenIds') is not None and list(map(str, _array(item['clobTokenIds']))) != assets:
            raise ValueError('conflicting legacy and protocol asset identities')
        lower, upper = _bounds(item.get('groupItemTitle', ''))
        if any(v is not None and abs(v) > 200 for v in (lower, upper)):
            raise ValueError('bucket bound')
        wording = item['groupItemTitle'] if lower is None or upper is None else 'between ' + item['groupItemTitle']
        if item.get('question') != f'Will the highest temperature in New York City be {wording} on {day.strftime("%B")} {day.day}?':
            raise ValueError('question/bucket/date mismatch')
        tick, minimum = number(item.get('orderPriceMinTickSize')), number(item.get('orderMinSize'))
        if not 0 < tick < 1 or not 0 < minimum < 1_000_000:
            raise ValueError('trading constraint bounds')
        rule_hash = hashlib.sha256(item['description'].encode()).hexdigest()
        market = {'market_id': market_id, 'condition_id': condition, 'event_id': str(event['id']),
                  'target_date': target_date, 'question': item.get('question'), 'bucket': item['groupItemTitle'],
                  'bucket_lower_f': lower, 'bucket_upper_f': upper,
                  'protocol': item['version'], 'yes_asset_id': assets[0], 'no_asset_id': assets[1],
                  'rules': item['description'], 'rules_sha256': rule_hash, 'resolution_source': source,
                  'tick_size': str(tick), 'min_order_size': str(minimum), 'min_order_size_unit': 'USDC',
                  'trading_constraint_documentation': DOCS['metadata'], 'fee': _fee(item),
                  'neg_risk': item.get('negRisk'), 'neg_risk_augmented': event.get('negRiskAugmented'),
                  'end_date': item.get('endDate'), 'end_date_is_observation_cutoff': False}
        markets.append(market); identities.add(market_id); conditions.add(condition); all_tokens.update(assets)
    ordered = sorted(markets, key=lambda m: -1000 if m['bucket_lower_f'] is None else m['bucket_lower_f'])
    if ordered[0]['bucket_lower_f'] is not None or ordered[-1]['bucket_upper_f'] is not None:
        raise ValueError('missing open-ended buckets')
    if any(a['bucket_upper_f'] is None or b['bucket_lower_f'] is None or a['bucket_upper_f'] + 1 != b['bucket_lower_f'] for a, b in zip(ordered, ordered[1:])):
        raise ValueError('incomplete or overlapping partition')
    def key(m):
        lower, upper = m['bucket_lower_f'], m['bucket_upper_f']
        distance = max(Decimal(lower) - high, 0) if upper is None else max(high - Decimal(upper), 0) if lower is None else max(Decimal(lower) - high, high - Decimal(upper), 0)
        return distance, -1000 if lower is None else lower, m['market_id']
    selected = sorted(sorted(markets, key=key)[:max_markets], key=lambda m: -1000 if m['bucket_lower_f'] is None else m['bucket_lower_f'])
    tokens = {}
    for market in selected:
        for outcome, field in [('YES', 'yes_asset_id'), ('NO', 'no_asset_id')]:
            token = market[field]
            tokens[token] = {**market, 'token_id': token, 'outcome': outcome}
    return {'event_id': str(event['id']), 'target_date': target_date, 'slug': event['slug'],
            'forecast_high_f': str(high), 'selected_markets': selected, 'tokens': tokens,
            'selected_market_count': len(selected), 'all_market_count': len(markets),
            'selection_basis': 'nearest three integer temperature buckets to first complete-day forecast high; lower bucket then market ID breaks ties; identities locked until next local day',
            'source_url': event_url(target_date), 'rules_template_sha256': RULE_TEMPLATE_SHA256,
            'arbitrage_certified': False}


def validate_refresh(frozen, fresh):
    if any(frozen.get(k) != fresh.get(k) for k in ('event_id', 'target_date', 'slug', 'forecast_high_f')) or set(frozen['tokens']) != set(fresh['tokens']):
        raise ValueError('pinned roster identity changed')
    for token, before in frozen['tokens'].items():
        after = fresh['tokens'][token]
        if any(before.get(k) != after.get(k) for k in ('market_id', 'condition_id', 'token_id', 'outcome', 'protocol', 'rules_sha256', 'neg_risk', 'neg_risk_augmented')):
            raise ValueError('pinned contract identity or rule changed')
    return fresh


def validate_books(payload, expected_tokens):
    if not isinstance(expected_tokens, dict) or not 1 <= len(expected_tokens) <= MAX_TOKENS:
        raise ValueError('expected token bound')
    if not isinstance(payload, list) or len(payload) != len(expected_tokens):
        raise ValueError('missing or extra book responses')
    identities = [str(row.get('asset_id')) for row in payload if isinstance(row, dict)]
    if len(identities) != len(payload) or len(set(identities)) != len(identities) or set(identities) != set(expected_tokens):
        raise ValueError('duplicate unknown or missing response assets')
    rows = []
    for item in payload:
        token = str(item['asset_id']); meta = expected_tokens[token]; reasons = []
        result = {'token_id': token, 'market_id': meta['market_id'], 'condition_id': meta['condition_id'],
                  'protocol': meta['protocol'], 'outcome': meta['outcome'], 'rules_sha256': meta['rules_sha256'],
                  'provider_timestamp': item.get('timestamp'), 'provider_hash': item.get('hash'),
                  'tick_size': item.get('tick_size'), 'min_order_size': item.get('min_order_size'),
                  'min_order_size_unit': 'USDC', 'bids': [], 'asks': [], 'sampled': True,
                  'continuity_known': False, 'executable_fill_verified': False}
        try:
            if item.get('market') != meta['condition_id']:
                raise ValueError('condition identity mismatch')
            tick, minimum = number(item.get('tick_size')), number(item.get('min_order_size'))
            if not 0 < tick < 1 or not 0 < minimum < 1_000_000:
                raise ValueError('invalid book constraints')
            if tick != number(meta['tick_size']) or minimum != number(meta['min_order_size']):
                raise ValueError('book metadata constraint mismatch')
            for side in ('bids', 'asks'):
                levels = item.get(side)
                if not isinstance(levels, list) or len(levels) > 5000:
                    raise ValueError('depth level bound')
                seen, parsed = set(), []
                for level in levels:
                    price, size = number(level.get('price')), number(level.get('size'))
                    if not 0 <= price <= 1 or not 0 < size <= Decimal('1e15') or price in seen:
                        raise ValueError('invalid or duplicate price level')
                    seen.add(price); parsed.append({'price': str(price), 'size': str(size)})
                result[side] = sorted(parsed, key=lambda level: number(level['price']), reverse=side == 'bids')
            if result['bids'] and result['asks'] and number(result['bids'][0]['price']) >= number(result['asks'][0]['price']):
                raise ValueError('crossed or locked book')
        except (ValueError, TypeError, AttributeError) as exc:
            reasons.append(str(exc))
        result['valid'] = not reasons; result['invalid_reasons'] = reasons
        result['liquidity_state'] = ('two_sided' if result['bids'] and result['asks'] else
                                     'one_sided' if result['bids'] or result['asks'] else 'empty') if result['valid'] else 'invalid'
        rows.append(result)
    return sorted(rows, key=lambda row: row['token_id'])
