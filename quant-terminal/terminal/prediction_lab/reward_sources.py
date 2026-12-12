"""Bounded, unauthenticated observations for the reward/hedge experiment.

Only market-data GETs and Polymarket's read-only POST /books are admitted.
Contract matching never uses prices. Similar wording is not payoff equivalence.
No account, order submission, signing, wallet or background-service capability.
"""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import time
from urllib.parse import urlsplit, parse_qs

import requests

from .acquisition_sources import decode, number, stamp

POLY = 'https://clob.polymarket.com'
GAMMA = 'https://gamma-api.polymarket.com'
KALSHI = 'https://external-api.kalshi.com/trade-api/v2'
MAX_BYTES = 32_000_000
MAX_RESPONSE = 1_000_000
CONTROL_RESERVE = 500_000
TERM_FIELDS = ('underlying', 'predicate', 'measurement_source', 'location',
               'observation_window', 'timezone', 'revision_policy',
               'cancellation_policy', 'payout_denomination')
USDC = '0x2791bca1f2de4661ed88a30c99a7a9449aa84174'


def encoded(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def sha256(raw):
    return hashlib.sha256(raw).hexdigest()


def _ms(value):
    at = datetime.fromisoformat(str(value).replace('Z', '+00:00'))
    if at.tzinfo is None:
        at = at.replace(tzinfo=timezone.utc)  # Reward dates are UTC calendar dates.
    return int(at.timestamp() * 1000)


def allowed_request(method, url, payload=None):
    """Exact endpoint allowlist; no arbitrary GETs, redirects or query keys."""
    part = urlsplit(url)
    if part.scheme != 'https' or part.fragment or part.username or part.password:
        return False
    if method == 'POST':
        return (url == POLY + '/books' and isinstance(payload, list)
                and 1 <= len(payload) <= 6
                and all(isinstance(x, dict) and set(x) == {'token_id'}
                        and isinstance(x['token_id'], str)
                        and re.fullmatch(r'[0-9]{1,80}', x['token_id']) for x in payload)
                and len({x['token_id'] for x in payload}) == len(payload))
    if method != 'GET' or payload is not None:
        return False
    query = parse_qs(part.query, keep_blank_values=True)
    if any(len(v) != 1 for v in query.values()):
        return False
    if part.netloc == 'gamma-api.polymarket.com':
        return not query and re.fullmatch(r'/markets/slug/[a-z0-9-]{1,200}', part.path) is not None
    if part.netloc == 'clob.polymarket.com':
        if re.fullmatch(r'/markets/0x[a-fA-F0-9]{64}', part.path):
            return not query
        return (part.path == '/fee-rate' and set(query) == {'token_id'}
                and re.fullmatch(r'[0-9]{1,80}', query['token_id'][0]) is not None)
    if part.netloc == 'external-api.kalshi.com':
        if re.fullmatch(r'/trade-api/v2/markets/[A-Z0-9.-]{1,100}/orderbook', part.path):
            return not query or (set(query) == {'depth'} and query['depth'][0] in ('20', '100'))
        return not query and re.fullmatch(r'/trade-api/v2/(markets|series)/[A-Z0-9.-]{1,100}', part.path) is not None
    return False


class PublicClient:
    """One bounded attempt per request, without authentication or retries."""
    def __init__(self, session=None, max_response=MAX_RESPONSE):
        if type(max_response) is not int or not 1 <= max_response <= MAX_RESPONSE:
            raise ValueError('response byte bound')
        self.session = session or requests.Session()
        self.session.trust_env = False
        self.max_response = max_response

    def close(self):
        self.session.close()

    def request(self, name, method, url, payload=None):
        if not allowed_request(method, url, payload):
            raise ValueError('not an allowed unauthenticated market-data request')
        receipt = {'name': name, 'method': method, 'url': url, 'request_json': payload,
                   'requested_at': stamp(), 'read_only': True, 'status': None}
        body, data, error = b'', None, None
        try:
            with self.session.request(method, url, json=payload, timeout=(3, 5),
                    allow_redirects=False, stream=True,
                    headers={'Accept-Encoding': 'identity', 'Accept': 'application/json',
                             'User-Agent': 'QuantTerminal-Free-Research/1.0'}) as response:
                receipt['status'] = response.status_code
                receipt['headers'] = {k: v[:1000] for k, v in response.headers.items()
                                      if k.lower() in ('date', 'content-type', 'content-encoding', 'etag')}
                body = response.raw.read(self.max_response + 1, decode_content=False)
                if len(body) > self.max_response:
                    body = body[:self.max_response]
                    raise ValueError('response exceeds byte bound; retained prefix only')
                if response.headers.get('Content-Encoding', 'identity') not in ('identity', ''):
                    raise ValueError('encoded response refused')
                if response.status_code != 200:
                    raise ValueError(f'HTTP {response.status_code}')
                data = decode(body)
        except Exception as exc:
            error = f'{type(exc).__name__}: {str(exc)[:250]}'
        receipt.update(received_at=stamp(), body_sha256=sha256(body), bytes=len(body), error=error)
        receipt['duration_ms'] = (receipt['received_at']['monotonic_ns'] -
                                  receipt['requested_at']['monotonic_ns']) / 1e6
        return {'receipt': receipt, 'body': body, 'data': data, 'error': error}


def audit_match(poly_terms, hedge_terms):
    """Compare source-extracted terms, independently of order-book prices.

    Equal fields still require a separate human/reviewer payoff proof. This
    scanner deliberately cannot promote text similarity into verified exactness.
    """
    missing, mismatches = [], []
    for key in TERM_FIELDS:
        left, right = poly_terms.get(key), hedge_terms.get(key)
        if left is None or right is None or left == '' or right == '':
            missing.append(key)
        elif left != right:
            mismatches.append({'field': key, 'polymarket': left, 'hedge': right})
    return {'status': 'approximate' if mismatches else 'unverified',
            'eligible_exact_hedge': False, 'mismatches': mismatches,
            'unverified_fields': missing,
            'reason': 'Payoff equivalence requires rule evidence and independent review; prices are not proof.'}


def scan_hedges(selection):
    return [{'market_id': x['id'], 'hedge_market_id': x.get('hedge_match', {}).get('market_id'),
             **audit_match(x.get('settlement_terms', {}),
                           x.get('hedge_match', {}).get('settlement_terms', {}))}
            for x in selection['markets']]


def normalize_settings(data, observed_ms, source_sha256=None):
    """Normalize only currently active USDC allocations; retain every raw config."""
    rows = data.get('clobRewards', data.get('rewards_config', []))
    if not isinstance(rows, list) or len(rows) > 100:
        raise ValueError('invalid reward allocations')
    active = []
    for row in rows:
        start = _ms(row.get('startDate', row.get('start_date')))
        end = _ms(row.get('endDate', row.get('end_date'))) if row.get('endDate', row.get('end_date')) else None
        rate = number(row.get('rewardsDailyRate', row.get('rate_per_day')))
        asset = str(row.get('assetAddress', row.get('asset_address', ''))).lower()
        if end is not None and end <= start or rate < 0:
            raise ValueError('invalid allocation bounds')
        if start <= observed_ms and (end is None or observed_ms < end):
            if asset != USDC:
                raise ValueError('unsupported reward denomination; conversion is not assumed')
            active.append((start, end, rate))
    minimum = number(data.get('rewardsMinSize', data.get('rewards_min_size')))
    spread = number(data.get('rewardsMaxSpread', data.get('rewards_max_spread')))
    if minimum <= 0 or not 0 < spread <= 100:
        raise ValueError('invalid reward size/spread')
    fee = data.get('feeSchedule')
    fee_model = {'known': False, 'observed_ms': observed_ms, 'source_sha256': source_sha256}
    if data.get('feesEnabled') is False:
        fee_model.update(known=True, rate=0, exponent=1, taker_only=True)
    elif isinstance(fee, dict) and data.get('feesEnabled') is True:
        rate, exponent = number(fee.get('rate')), number(fee.get('exponent'))
        if not 0 <= rate <= 1 or not 0 <= exponent <= 10 or type(fee.get('takerOnly')) is not bool:
            raise ValueError('invalid fee schedule')
        fee_model.update(known=True, rate=float(rate), exponent=float(exponent), taker_only=fee['takerOnly'])
    accepting = data.get('acceptingOrders') is True and data.get('active') is True and data.get('closed') is False
    return {'rate_per_day': float(sum(x[2] for x in active)), 'min_size': float(minimum),
            'max_spread_cents': float(spread), 'observed_ms': observed_ms,
            'active_from_ms': max((x[0] for x in active), default=observed_ms),
            'active_to_ms': min((x[1] for x in active if x[1] is not None), default=253402214400000),
            'open_ended_allocation': any(x[1] is None for x in active),
            'active': bool(active), 'valid': accepting, 'raw_config': rows,
            'source_sha256': source_sha256, 'version': sha256(encoded(rows)),
            'min_age_ms': None, 'min_age_status': 'requires market-specific non-sport verification',
            'fee_model': fee_model,
            'accepting_orders': accepting}


def _levels(rows, reverse=False, scale=1):
    if not isinstance(rows, list) or len(rows) > 2000:
        raise ValueError('invalid depth size')
    levels, seen = [], set()
    for row in rows:
        p, q = (row.get('price'), row.get('size')) if isinstance(row, dict) else row
        price, size = number(p) / number(scale), number(q)
        if not 0 < price < 1 or size <= 0 or price in seen:
            raise ValueError('invalid/duplicate book level')
        seen.add(price)
        levels.append([float(price), float(size)])
    return sorted(levels, key=lambda x: x[0], reverse=reverse)


def _base_observation(receipt, market_id, venue, token_id):
    return {'market_id': market_id, 'venue': venue, 'token_id': token_id,
            'request_start_ms': receipt['requested_at']['wall_ns'] // 1_000_000,
            'received_ms': receipt['received_at']['wall_ns'] // 1_000_000,
            'request_start_monotonic_ns': receipt['requested_at']['monotonic_ns'],
            'received_monotonic_ns': receipt['received_at']['monotonic_ns'],
            'request_duration_ms': receipt['duration_ms'],
            'source_sha256': receipt['body_sha256'], 'exchange_ms': None,
            'valid': False, 'bids': [], 'asks': []}


def normalize_poly_book(data, receipt, market, token_id):
    out = _base_observation(receipt, market['id'], 'polymarket', token_id)
    try:
        if receipt.get('error'):
            raise ValueError(receipt['error'])
        if data.get('asset_id') != token_id or data.get('market') != market['condition_id']:
            raise ValueError('book identity mismatch')
        bids, asks = _levels(data.get('bids'), True), _levels(data.get('asks'))
        if bids and asks and bids[0][0] >= asks[0][0]:
            raise ValueError('crossed book')
        exchange_ms = int(data['timestamp']) if data.get('timestamp') is not None else None
        if exchange_ms is not None and exchange_ms > out['received_ms'] + 2000:
            raise ValueError('future exchange timestamp')
        tick, minimum = number(data.get('tick_size')), number(data.get('min_order_size'))
        if tick <= 0 or tick > 1 or minimum <= 0:
            raise ValueError('invalid tick/minimum')
        out.update(bids=bids, asks=asks, exchange_ms=exchange_ms,
                   tick_size=float(tick), min_order_size=float(minimum),
                   valid=True, quote_available=bool(bids and asks),
                   snapshot_semantics='current GET snapshot; exchange timestamp may be last update')
    except (ValueError, TypeError, KeyError) as exc:
        out.update(error=str(exc)[:300], quote_available=False)
    return out


def normalize_kalshi_book(data, receipt, ticker):
    result = []
    try:
        if receipt.get('error'):
            raise ValueError(receipt['error'])
        if isinstance(data.get('orderbook_fp'), dict):
            book, scale = data['orderbook_fp'], 1
            yes, no = book.get('yes_dollars'), book.get('no_dollars')
        else:
            book, scale = data['orderbook'], 100
            yes, no = book.get('yes'), book.get('no')
        bids = {'YES': _levels(yes or [], True, scale), 'NO': _levels(no or [], True, scale)}
        if bids['YES'] and bids['NO'] and bids['YES'][0][0] + bids['NO'][0][0] >= 1:
            raise ValueError('crossed complementary book')
        for side, other in (('YES', 'NO'), ('NO', 'YES')):
            out = _base_observation(receipt, ticker, 'kalshi', ticker + ':' + side)
            asks = sorted([[float(1 - number(p)), q] for p, q in bids[other]])
            out.update(bids=bids[side], asks=asks, valid=True,
                       quote_available=bool(bids[side] and asks),
                       asks_derived_from_opposite_bids=True,
                       snapshot_semantics='current REST depth; no exchange timestamp supplied')
            result.append(out)
    except (ValueError, TypeError, KeyError) as exc:
        for side in ('YES', 'NO'):
            out = _base_observation(receipt, ticker, 'kalshi', ticker + ':' + side)
            out.update(error=str(exc)[:300], quote_available=False)
            result.append(out)
    return result


class CaptureWriter:
    def __init__(self, path, limit):
        self.path, self.limit, self.bytes = Path(path), limit, 0
        if self.path.exists() or self.path.is_symlink():
            raise ValueError('capture destination must not exist')
        if any(p.is_symlink() for p in self.path.parents):
            raise ValueError('symlink capture parent refused')
        self.path.mkdir(parents=True)
        (self.path / 'raw').mkdir()

    def write(self, name, body, append=False, control=False):
        maximum = self.limit if control else self.limit - CONTROL_RESERVE
        if self.bytes + len(body) > maximum:
            raise ValueError('capture storage limit reached')
        path = self.path / name
        if path.is_symlink():
            raise ValueError('symlink refused')
        with path.open('ab' if append else 'xb') as handle:
            handle.write(body)
            handle.flush()
        self.bytes += len(body)

    def row(self, name, row):
        self.write(name, encoded(row) + b'\n', append=True)

    def response(self, response):
        receipt, body = response['receipt'], response['body']
        raw_name = 'raw/' + sha256(body) + '.bin'
        if not (self.path / raw_name).exists():
            self.write(raw_name, body)
        receipt['raw_path'] = raw_name
        self.row('receipts.jsonl', receipt)


def _validate_selection(selection):
    markets = selection.get('markets')
    if not isinstance(markets, list) or not 1 <= len(markets) <= 3:
        raise ValueError('one to three markets required')
    ids, tokens = set(), set()
    for market in markets:
        if market['id'] in ids or not re.fullmatch(r'0x[a-fA-F0-9]{64}', market['condition_id']):
            raise ValueError('duplicate/invalid market identity')
        ids.add(market['id'])
        for side in ('YES', 'NO'):
            token = market['tokens'][side]
            if token in tokens or not re.fullmatch(r'[0-9]{1,80}', token):
                raise ValueError('duplicate/invalid token')
            tokens.add(token)
        if not allowed_request('GET', GAMMA + '/markets/slug/' + market['slug']):
            raise ValueError('invalid market slug')
        hedge = market.get('hedge_match', {})
        if hedge.get('market_id') and not allowed_request('GET', KALSHI + '/markets/' + hedge['market_id'] + '/orderbook'):
            raise ValueError('invalid hedge ticker')
        if hedge.get('status') in ('exact', 'verified', 'verified_exact'):
            raise ValueError('this bounded pilot does not admit externally verified hedges')


def capture(destination, selection, spec, *, client_factory=PublicClient, clock=time):
    """Record a fixed 300–600s trial; no catch-up data or fabricated fresh quotes.

    Book requests within each cycle run in parallel with distinct HTTP sessions.
    Receipt timestamps are individual, not backdated to a nominal cycle time.
    A completed request past the deadline is retained but invalidated. Network
    timeout is connect/read, so shutdown can exceed deadline by one request.
    """
    _validate_selection(selection)
    duration = spec.get('duration_seconds', 360)
    interval = spec.get('book_interval_seconds', 2)
    settings_interval = spec.get('settings_interval_seconds', 30)
    maximum = spec.get('max_bytes', MAX_BYTES)
    if type(duration) is not int or not 300 <= duration <= 600:
        raise ValueError('duration must be 300–600 seconds')
    if interval != 2 or settings_interval != 30 or type(maximum) is not int or not 1_000_000 <= maximum <= MAX_BYTES:
        raise ValueError('unsupported cadence or storage cap')
    writer = CaptureWriter(destination, maximum)
    writer.write('selection.json', encoded(selection))
    writer.write('spec.json', encoded(spec))
    markets = selection['markets']
    ticks = sorted({m.get('hedge_match', {}).get('market_id') for m in markets} - {None})
    clients = {name: client_factory() for name in ['poly', 'settings', *ticks]}
    start = stamp()
    started_ms, start_mono = start['wall_ns'] // 1_000_000, clock.monotonic()
    deadline, next_cycle, next_settings = start_mono + duration, start_mono, start_mono
    manifest = {'schema': 'reward-capture-v1', 'status': 'running', 'started_ms': started_ms,
                'start': start, 'duration_seconds': duration, 'book_interval_seconds': interval,
                'settings_interval_seconds': settings_interval, 'max_bytes': maximum,
                'selection_sha256': sha256(encoded(selection)), 'no_real_trades': True,
                'free_public_only': True, 'observation_count': 0, 'settings_count': 0,
                'failures': 0, 'missed_cycles': 0, 'cycle_count': 0}
    token_map = {m['tokens'][side]: m for m in markets for side in ('YES', 'NO')}
    try:
        with ThreadPoolExecutor(max_workers=4) as pool:
            while clock.monotonic() < deadline:
                now = clock.monotonic()
                if now < next_cycle:
                    clock.sleep(min(next_cycle - now, deadline - now))
                    continue
                cycle_started_ms = time.time_ns() // 1_000_000
                jobs = [('poly', pool.submit(clients['poly'].request, 'poly-books', 'POST', POLY + '/books',
                        [{'token_id': token} for token in token_map]))]
                for ticker in ticks:
                    jobs.append((ticker, pool.submit(clients[ticker].request, ticker + '-book', 'GET',
                                  KALSHI + '/markets/' + ticker + '/orderbook?depth=100')))
                observations = []
                for name, job in jobs:
                    response = job.result()
                    writer.response(response)
                    receipt = response['receipt']
                    if name == 'poly':
                        data = response['data']
                        by_token = {x.get('asset_id'): x for x in data if isinstance(x, dict)} if isinstance(data, list) else {}
                        if isinstance(data, list) and len(by_token) != len(data):
                            receipt['error'] = 'duplicate/malformed batch token'
                        observations.extend(normalize_poly_book(by_token.get(token, {}), receipt, market, token)
                                            for token, market in token_map.items())
                    else:
                        observations.extend(normalize_kalshi_book(response['data'] or {}, receipt, name))
                received = [o['received_ms'] for o in observations]
                skew = max(received) - min(received) if received else None
                for observation in observations:
                    observation.update(cycle=manifest['cycle_count'], cycle_started_ms=cycle_started_ms,
                                       cross_venue_skew_ms=skew)
                    clock_delta_ms = ((observation['received_ms'] - started_ms) -
                                      (observation['received_monotonic_ns'] - start['monotonic_ns']) / 1e6)
                    observation['wall_clock_discontinuity_ms'] = clock_delta_ms
                    if abs(clock_delta_ms) > 250:
                        observation.update(valid=False, error='wall/monotonic clock discontinuity exceeds250ms')
                    if clock.monotonic() > deadline:
                        observation.update(valid=False, error='response completed beyond capture deadline')
                    writer.row('observations.jsonl', observation)
                    manifest['observation_count'] += 1
                    manifest['failures'] += not observation['valid']
                manifest['cycle_count'] += 1
                if clock.monotonic() >= next_settings and clock.monotonic() < deadline:
                    for market in markets:
                        if clock.monotonic() >= deadline:
                            break
                        response = clients['settings'].request('settings-' + market['id'], 'GET',
                                        GAMMA + '/markets/slug/' + market['slug'])
                        writer.response(response)
                        receipt = response['receipt']
                        observed_ms = receipt['received_at']['wall_ns'] // 1_000_000
                        try:
                            data = response['data'] or {}
                            if response['error'] or data.get('conditionId') != market['condition_id']:
                                raise ValueError(response['error'] or 'settings identity mismatch')
                            settings = normalize_settings(data, observed_ms, receipt['body_sha256'])
                            settings.update(min_age_ms=market['reward_settings'].get('min_age_ms'),
                                            min_age_status=market['reward_settings'].get('min_age_status'))
                            if clock.monotonic() > deadline:
                                raise ValueError('settings completed beyond capture deadline')
                        except (TypeError, KeyError, ValueError) as exc:
                            settings = {'valid': False, 'active': False, 'rate_per_day': 0,
                                        'observed_ms': observed_ms, 'error': str(exc)[:300],
                                        'source_sha256': receipt['body_sha256']}
                            manifest['failures'] += 1
                        settings['market_id'] = market['id']
                        writer.row('settings.jsonl', settings)
                        manifest['settings_count'] += 1
                    next_settings += settings_interval
                    if next_settings <= clock.monotonic():
                        next_settings = clock.monotonic() + settings_interval
                next_cycle += interval
                now = clock.monotonic()
                if next_cycle < now:
                    skipped = int((now - next_cycle) // interval) + 1
                    manifest['missed_cycles'] += skipped
                    writer.row('gaps.jsonl', {'after_cycle': manifest['cycle_count'] - 1,
                                             'missed_cycles': skipped, 'received_ms': time.time_ns() // 1_000_000,
                                             'reason': 'request cycle exceeded cadence; no catch-up'})
                    next_cycle += skipped * interval
        manifest['status'] = 'completed'
    except Exception as exc:
        manifest.update(status='failed', error=f'{type(exc).__name__}: {str(exc)[:400]}')
    finally:
        for client in clients.values():
            client.close()
    manifest['end'] = stamp()
    manifest['actual_ended_ms'] = manifest['end']['wall_ns'] // 1_000_000
    manifest['planned_end_ms'] = started_ms + duration * 1000
    manifest['ended_ms'] = min(manifest['actual_ended_ms'], manifest['planned_end_ms'])
    manifest['end_ms'] = manifest['ended_ms']
    manifest['elapsed_seconds'] = clock.monotonic() - start_mono
    files = []
    for path in sorted(writer.path.rglob('*')):
        if path.is_file():
            raw = path.read_bytes()
            files.append({'path': str(path.relative_to(writer.path)), 'bytes': len(raw), 'sha256': sha256(raw)})
    manifest['files'] = files
    manifest['bytes_before_manifest'] = writer.bytes
    writer.write('manifest.json', encoded(manifest), control=True)
    return manifest


def load_capture(path):
    """Verify every frozen artifact and parse the same hashed bytes."""
    root = Path(path)
    if root.is_symlink():
        raise ValueError('symlink capture refused')
    manifest = decode((root / 'manifest.json').read_bytes())
    files = {}
    for entry in manifest['files']:
        relative = Path(entry['path'])
        if relative.is_absolute() or '..' in relative.parts:
            raise ValueError('unsafe manifest path')
        target = root / relative
        if target.is_symlink() or any(p.is_symlink() for p in target.parents):
            raise ValueError('symlink artifact refused')
        raw = target.read_bytes()
        if len(raw) != entry['bytes'] or sha256(raw) != entry['sha256']:
            raise ValueError('capture artifact hash mismatch: ' + str(relative))
        files[str(relative)] = raw
    selection = decode(files['selection.json'])
    if sha256(files['selection.json']) != manifest['selection_sha256']:
        raise ValueError('selection hash mismatch')
    def rows(name):
        return [decode(line) for line in files.get(name, b'').splitlines() if line]
    observations, receipts = rows('observations.jsonl'), rows('receipts.jsonl')
    raw_hashes = {r['body_sha256'] for r in receipts}
    if any(o['source_sha256'] not in raw_hashes for o in observations):
        raise ValueError('observation lacks source receipt')
    return {'markets': selection['markets'], 'observations': observations,
            'start_ms': manifest['started_ms'], 'end_ms': manifest['ended_ms'],
            'started_ms': manifest['started_ms'], 'ended_ms': manifest['ended_ms'],
            'actual_ended_ms': manifest.get('actual_ended_ms', manifest['ended_ms']),
            'settings_history': rows('settings.jsonl'), 'receipts': receipts,
            'gaps': rows('gaps.jsonl'), 'manifest': manifest, 'spec': decode(files['spec.json']),
            'hedge_scan': scan_hedges(selection)}
