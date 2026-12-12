"""Independent free METAR delivery receipts and incremental primary evidence.

AWC remains the market's original source. NOAA is a separate delivery path,
not independent meteorological truth or a substitute settlement authority.
"""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
import re
from zoneinfo import ZoneInfo

from . import window_sources as legacy
from . import event_sources

MAX_RESPONSE = 2_000_000
MAX_TRACKED_REPORTS = 512
FEED_IDS = ('awc_json', 'awc_raw', 'noaa_tgftp')
POLL_SECONDS = {'awc_json': 5, 'awc_raw': 5, 'noaa_tgftp': 60}
NOAA_URLS = {station: 'https://tgftp.nws.noaa.gov/data/observations/metar/stations/'+station+'.TXT'
             for station in legacy.CONFIG}
WEATHER_URLS = legacy.AWC_URLS | frozenset(NOAA_URLS.values())
METAR_URLS = legacy.METAR_URLS
validate_source = legacy.validate_source


def feed_specs(source):
    validate_source(source)
    urls = {'awc_json': source['url'], 'awc_raw': source['raw_url'],
            'noaa_tgftp': NOAA_URLS[source['station']]}
    return [{'id': p, 'kind': p, 'url': urls[p], 'poll_interval_seconds': POLL_SECONDS[p],
             'settlement_source': p.startswith('awc_'), 'read_only': True} for p in FEED_IDS]


def allowed(method, url, payload=None):
    return (method == 'GET' and payload is None and url in WEATHER_URLS) or legacy.allowed(method, url, payload)


class Window2PublicClient(legacy.WindowPublicClient):
    def request(self, name, method, url, payload=None):
        if url not in WEATHER_URLS:
            return super().request(name, method, url, payload)
        if not allowed(method, url, payload):
            raise ValueError('Weather delivery is fixed-URL public GET only')
        receipt = {'name': name, 'method': method, 'url': url, 'request_json': None,
                   'requested_at': legacy.core.stamp(), 'read_only': True, 'status': None}
        raw, data, error = b'', None, None
        try:
            with self.session.get(url, timeout=(3, 5), stream=True, allow_redirects=False,
                    headers={'Accept-Encoding': 'identity', 'User-Agent': 'QuantTerminal-Free-METAR-Research/2.0'}) as response:
                receipt['status'] = response.status_code
                receipt['headers'] = {k: v[:1000] for k, v in response.headers.items()
                    if k.lower() in ('date', 'age', 'cache-control', 'expires', 'last-modified', 'etag', 'content-type', 'retry-after')}
                raw = response.raw.read(MAX_RESPONSE + 1, decode_content=False)
                if len(raw) > MAX_RESPONSE:
                    raw = raw[:MAX_RESPONSE]
                    raise ValueError('Response byte bound; prefix retained')
                if response.status_code != 200:
                    raise ValueError('HTTP '+str(response.status_code))
                if response.headers.get('Content-Encoding', 'identity') not in ('identity', ''):
                    raise ValueError('Encoded response refused')
                if '&format=json&' in url:
                    data = legacy.core.decode(raw)
        except Exception as exc:
            error = type(exc).__name__+': '+str(exc)[:250]
        receipt.update(received_at=legacy.core.stamp(), body_sha256=event_sources.digest(raw), bytes=len(raw), error=error)
        receipt['duration_ms'] = (receipt['received_at']['monotonic_ns'] - receipt['requested_at']['monotonic_ns']) / 1e6
        return {'body': raw, 'data': data, 'receipt': receipt, 'error': error}


def report_fingerprint(text, source, received_ms, *, observed_ms=None):
    """Strip presentation-only METAR prefix/spacing, never COR or content."""
    if not isinstance(text, str) or len(text) > 10000:
        raise ValueError('Invalid raw bulletin text')
    canonical = ' '.join(text.strip().rstrip('=').split())
    if canonical.startswith('METAR '):
        canonical = canonical[6:]
    if canonical.startswith('SPECI '):
        raise ValueError('SPECI excluded')
    header = re.match(r'^(?:COR )?([A-Z]{4}) (\d{2})(\d{2})(\d{2})Z(?: |$)', canonical)
    if not header or header[1] != source['station']:
        raise ValueError('Report station/header mismatch')
    local_start = datetime.fromisoformat(source['city_date']).replace(tzinfo=ZoneInfo(legacy.CONFIG[source['station']]['timezone']))
    first, last = local_start.astimezone(timezone.utc), (local_start+timedelta(days=1)).astimezone(timezone.utc)
    candidates = []
    for day in sorted({first.date(), last.date()}):
        if day.day == int(header[2]):
            try:
                at = datetime(day.year, day.month, day.day, int(header[3]), int(header[4]), tzinfo=timezone.utc)
            except ValueError as exc:
                raise ValueError('Invalid report clock') from exc
            if first <= at < last:
                candidates.append(int(at.timestamp()*1000))
    if len(candidates) != 1:
        raise ValueError('Outside station local day')
    at = candidates[0]
    if at > received_ms or observed_ms is not None and at != observed_ms:
        raise ValueError('Future or inconsistent report clock')
    # A header alone is not usable temperature evidence. Validate the same
    # temperature groups as the frozen primary parser without inventing a
    # synthetic HTTP response or a primary-source receipt for another feed.
    body, *remarks = re.split(r'\sRMK\s', canonical, maxsplit=1)
    groups = [x.rstrip('=') for x in (remarks[0].split() if remarks else [])
              if x == 'T' or re.match(r'T\d', x)]
    if groups:
        if len(groups) != 1 or not re.fullmatch(r'T[01]\d{3}[01]\d{3}', groups[0]):
            raise ValueError('Malformed hourly temperature remark')
    elif len([x for x in body.split() if re.fullmatch(r'M?\d{2}/(?:M?\d{2}|/{0,2})', x)]) != 1:
        raise ValueError('Missing or ambiguous report temperature')
    sha = event_sources.digest(canonical.encode())
    return {'report_key': source['station']+':'+str(at)+':'+sha,
            'observation_id': source['station']+':'+str(at), 'observed_ms': at,
            'canonical_report_sha256': sha, 'canonical_text': canonical,
            'raw_report_sha256': event_sources.digest(text.encode()),
            'is_correction': bool(re.search(r'\bCOR\b', canonical))}


def parse_delivery(source, provider_id, response):
    endpoints = {f['id']: f['url'] for f in feed_specs(source)}
    if provider_id not in endpoints:
        raise ValueError('Unselected delivery provider')
    raw, receipt, received = legacy._response(response, endpoints[provider_id])
    reports, rejected = {}, []
    if provider_id == 'awc_json':
        parsed, rejected, _, _ = legacy.parse_reports(source, response)
        for row in parsed.values():
            value = report_fingerprint(row['raw_text'], source, received, observed_ms=row['observed_ms'])
            value['provider_receipt_ms'] = row['provider_receipt_ms']
            reports[value['report_key']] = value
    else:
        text = raw.decode('utf-8')
        if provider_id == 'noaa_tgftp':
            lines = text.splitlines()
            if not 2 <= len(lines) <= 20:
                raise ValueError('NOAA station file shape')
            header = datetime.strptime(lines[0].strip(), '%Y/%m/%d %H:%M').replace(tzinfo=timezone.utc)
            at = int(header.timestamp()*1000)
            if at > received:
                raise ValueError('Future NOAA observation header')
            values = [(' '.join(lines[1:]), at)]
        else:
            lines = text.splitlines()
            if len(lines) > 400:
                raise ValueError('Raw report count bound')
            values = [(line, None) for line in lines if line.strip()]
        for text, at in values:
            try:
                value = report_fingerprint(text, source, received, observed_ms=at)
                reports[value['report_key']] = value
            except ValueError as exc:
                rejected.append({'raw_text': text, 'reason': str(exc)})
    expected_exclusions = {'SPECI excluded', 'outside station local day', 'Outside station local day'}
    malformed = [r['reason'] for r in rejected if r['reason'] not in expected_exclusions]
    if malformed:
        raise ValueError('Malformed bulletin prevents successful absence proof: '+malformed[0])
    if not reports:
        raise ValueError('No usable routine reports for pinned station/day')
    versions = {}
    for value in reports.values():
        ident = value['observation_id']
        if ident in versions and versions[ident] != value['report_key']:
            raise ValueError('Conflicting report versions in one response')
        versions[ident] = value['report_key']
    return reports, rejected, receipt, received


def _receipt_id(receipt):
    return event_sources.digest(event_sources.encode(receipt))


def _comparison(value):
    out = deepcopy(value); out['comparisons'] = []
    providers = sorted(value['providers'])
    for i, a in enumerate(providers):
        for b in providers[i+1:]:
            x, y = value['providers'][a], value['providers'][b]
            censored = x['first_seen_lower_ms'] is None or y['first_seen_lower_ms'] is None
            order = 'left_censored' if censored else 'overlapping_observed_intervals'
            if not censored and x['first_seen_upper_ms'] < y['first_seen_lower_ms']:
                order = a+'_observed_interval_before_'+b
            elif not censored and y['first_seen_upper_ms'] < x['first_seen_lower_ms']:
                order = b+'_observed_interval_before_'+a
            out['comparisons'].append({'provider_a': a, 'provider_b': b,
                'b_minus_a_first_receipt_ms': None if censored else y['first_seen_upper_ms']-x['first_seen_upper_ms'],
                'interval_order': order, 'global_publication_order_verified': False,
                'independent_origin_verified': False})
    out['comparison_scope'] = 'same_bulletin_independent_delivery_requests_not_independent_weather_measurement'
    return out


class ComparisonTracker:
    """One serialized consumer for independently completed HTTP requests."""
    def __init__(self, source, state=None):
        validate_source(source)
        self.source = deepcopy(source)
        self.state = deepcopy(state) if state is not None else {
            'schema': 'weather-source-comparison-v2', 'station': source['station'], 'city_date': source['city_date'],
            'feeds': {}, 'reports': {}, 'primary': None, 'primary_status': 'awaiting_baseline',
            'primary_processed_json_receipt_id': None, 'primary_last_pair_id': None,
            'ever_excluded_market_ids': [], 'primary_failures': 0, 'primary_updates': 0,
            'global_first_publication_verified': False}
        if (self.state.get('station'), self.state.get('city_date')) != (source['station'], source['city_date']):
            raise ValueError('Comparison state identity mismatch')
        self.latest = {}

    def observe(self, provider_id, response):
        if provider_id not in FEED_IDS:
            raise ValueError('Unselected delivery provider')
        state = self.state; rows, errors, candidates = [], [], []
        feed = state['feeds'].setdefault(provider_id, {'polls': 0, 'failures': 0, 'successes': 0,
            'last_success_received_ms': None, 'last_success_sha256': None, 'failures_since_success': 0,
            'last_attempt_id': None, 'versions': {}})
        receipt = response['receipt']; rid = _receipt_id(receipt)
        if rid == feed['last_attempt_id']:
            return {'state': deepcopy(state), 'comparison_rows': [], 'candidates': [], 'errors': []}
        feed['polls'] += 1
        try:
            received = legacy._clock(receipt, 'received_at'); mono = receipt['received_at']['monotonic_ns']
            if 'last_attempt_received_ms' in feed:
                if received < feed['last_attempt_received_ms'] or mono < feed['last_attempt_monotonic_ns']:
                    raise ValueError('Provider receipt rollback')
                if abs((received-feed['last_attempt_received_ms']) - (mono-feed['last_attempt_monotonic_ns'])/1e6) > 250:
                    raise ValueError('Provider clock discontinuity')
            feed.update(last_attempt_id=rid, last_attempt_received_ms=received, last_attempt_monotonic_ns=mono)
            reports, rejected, _, received = parse_delivery(self.source, provider_id, response)
            latest = max((v['observed_ms'] for v in reports.values()), default=None)
            if latest is not None and feed.get('latest_observed_ms') is not None and latest < feed['latest_observed_ms']:
                raise ValueError('Provider generation rollback')
            for key, value in reports.items():
                old = feed['versions'].get(value['observation_id'])
                if old is not None and old != key and provider_id in state['reports'].get(key, {}).get('providers', {}):
                    raise ValueError('Provider report version rollback')
            additions = set(reports)-set(state['reports'])
            if len(state['reports'])+len(additions) > MAX_TRACKED_REPORTS:
                raise ValueError('Comparison report budget exceeded')
            for key, value in reports.items():
                record = state['reports'].setdefault(key, {**deepcopy(value), 'providers': {}})
                if provider_id not in record['providers']:
                    record['providers'][provider_id] = {'first_seen_lower_ms': feed['last_success_received_ms'],
                        'first_seen_upper_ms': received, 'left_censored': feed['last_success_received_ms'] is None,
                        'previous_success_sha256': feed['last_success_sha256'],
                        'response_sha256': receipt['body_sha256'], 'raw_report_sha256': value['raw_report_sha256'],
                        'requested_ms': legacy._clock(receipt, 'requested_at'),
                        'provider_receipt_ms': value.get('provider_receipt_ms'),
                        'failed_polls_since_previous_success': feed['failures_since_success'],
                        'headers': deepcopy(receipt.get('headers', {})),
                        'bounds_scope': 'local_successful_endpoint_versions_not_global_publication'}
                    rows.append(_comparison(record))
                feed['versions'][value['observation_id']] = key
            feed.update(last_success_received_ms=received, last_success_sha256=receipt['body_sha256'],
                successes=feed['successes']+1, failures_since_success=0, latest_observed_ms=latest,
                last_report_count=len(reports), last_rejected_count=len(rejected), last_error=None)
            self.latest[provider_id] = response
        except (ValueError, TypeError, KeyError, UnicodeDecodeError) as exc:
            error = {'provider_id': provider_id, 'response_sha256': receipt.get('body_sha256'),
                     'kind': 'delivery_error', 'error': type(exc).__name__+': '+str(exc)}
            feed.update(failures=feed['failures']+1, failures_since_success=feed['failures_since_success']+1, last_error=error)
            errors.append(error)
        if 'awc_json' in self.latest and 'awc_raw' in self.latest:
            json_response, raw_response = self.latest['awc_json'], self.latest['awc_raw']
            json_id, raw_id = _receipt_id(json_response['receipt']), _receipt_id(raw_response['receipt'])
            pair = event_sources.digest((json_id+raw_id).encode())
            if json_id != state['primary_processed_json_receipt_id'] and pair != state['primary_last_pair_id']:
                state['primary_last_pair_id'] = pair
                try:
                    primary, updates = legacy.interpret_metar_response(self.source, json_response, state['primary'], raw_response)
                    already = set(state['ever_excluded_market_ids'])
                    for candidate in updates:
                        fresh = sorted(set(candidate['newly_excluded_market_ids'])-already)
                        candidate.update(newly_excluded_market_ids=fresh, signals={m: 'NO' for m in fresh},
                            previously_ever_excluded_market_ids=sorted(already),
                            incremental_signal='new_provisional_bracket_exclusion' if fresh else 'no_new_bracket_information',
                            capture_trigger_eligible=bool(candidate['capture_trigger_eligible'] and fresh),
                            trigger_policy='first_new_previously_unexcluded_primary_bracket; corrections_backfills_abstain',
                            secondary_source_used_for_settlement=False)
                        candidate['comparison_report_keys'] = [report_fingerprint(r['raw_text'], self.source,
                            candidate['received_ms'], observed_ms=r['observed_ms'])['report_key'] for r in candidate['changed_reports']]
                        candidates.append(candidate)
                    already.update(b['market_id'] for b in self.source['brackets']
                                   if b['upper'] is not None and b['upper'] < primary['known_max'])
                    state.update(primary=primary, primary_processed_json_receipt_id=json_id,
                        primary_status='verified_update' if updates else 'baseline_or_unchanged',
                        primary_updates=state['primary_updates']+len(updates), ever_excluded_market_ids=sorted(already))
                except (ValueError, KeyError, TypeError) as exc:
                    state.update(primary_status='uncorroborated_or_invalid_primary_update', primary_failures=state['primary_failures']+1)
                    errors.append({'provider_id': 'awc_primary_pair', 'kind': 'primary_corroboration_pending_or_invalid',
                        'error': str(exc), 'json_sha256': json_response['receipt']['body_sha256'],
                        'raw_sha256': raw_response['receipt']['body_sha256']})
        return {'state': deepcopy(state), 'comparison_rows': rows, 'candidates': candidates, 'errors': errors}


def select_event(metadata, receipt, baseline, *, station, city_date):
    """Reuse strict full-rule validation, recenter on baseline plus two higher."""
    legacy.select_event(metadata, receipt, baseline, station=station, city_date=city_date)
    unit = legacy.CONFIG[station]['unit']; brackets = []
    for market in metadata['markets']:
        label = market['groupItemTitle']
        m = re.fullmatch(r'(-?\d+)°'+unit+r' or below', label)
        if m: low, high = None, int(m[1])
        else:
            m = re.fullmatch(r'(-?\d+)°'+unit+r' or higher', label)
            if m: low, high = int(m[1]), None
            else:
                m = re.fullmatch(r'(-?\d+)(?:-(-?\d+))?°'+unit, label)
                if not m: raise ValueError('Unreviewed bracket syntax')
                low, high = int(m[1]), int(m[2] or m[1])
        brackets.append((low, high, str(market['id'])))
    brackets.sort(key=lambda b: float('-inf') if b[0] is None else b[0])
    known = baseline['known_max']
    matches = [i for i, (low, high, _) in enumerate(brackets)
               if (low is None or low <= known) and (high is None or known <= high)]
    if len(matches) != 1 or matches[0]+2 >= len(brackets):
        raise ValueError('Need baseline bracket and two higher feasible brackets')
    index = matches[0]; wanted = brackets[index:index+3]
    if any(a[1] is None or b[0] is None or a[1] >= b[0] for a, b in zip(wanted, wanted[1:])):
        raise ValueError('Nonordered or overlapping future brackets')
    # Recenter the already-reviewed helper; this arithmetic uses no market price.
    pivot = {**baseline, 'known_max': wanted[1][0]}
    selected = legacy.select_event(metadata, receipt, pivot, station=station, city_date=city_date)
    if [m['gamma_market_id'] for m in selected['markets']] != [b[2] for b in wanted]:
        raise ValueError('Strict selection helper did not yield requested universe')
    selected.update(id='source-race-'+station.lower()+'-'+city_date,
        source_baseline_for_selection_only=deepcopy(baseline),
        selection_rule='Observed baseline-high bracket and next two higher still-feasible brackets; no price/outcome selection.',
        trigger_policy='new_primary_bracket_exclusion_only', comparison_is_not_independent_origin=True)
    selected['sources'][0]['comparison_feeds'] = feed_specs(selected['sources'][0])
    return selected
