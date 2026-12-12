"""Read-only, bounded sources for event-aware prediction-market evidence.

Public market observations, official release receipts and Polygon transaction
receipts have separate timing/identity semantics. Nothing here submits orders.
"""
from __future__ import annotations

from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
from urllib.parse import urlsplit

import requests

from . import acquisition_sources as core
from . import fill_sources

MAX_RESPONSE = 2_000_000
RPC_URLS = ('https://polygon-bor-rpc.publicnode.com', 'https://polygon-rpc.com')
EXCHANGES = {
    '0xe111180000d2663c0091e4f400237545b87b996b': {'position_system': 'CTF', 'domain_version': '2'},
    '0xe2222d279d744050d28e00520010520000310f59': {'position_system': 'CTF_negative_risk', 'domain_version': '2'},
    '0xe3333700ca9d93003f00f0f71f8515005f6c00aa': {'position_system': 'PolymarketV2', 'domain_version': '3'},
    '0x4bfb41d5b3570defd03c39a9a4d8de6bd8b8982e': {'position_system': 'legacy_CTF', 'domain_version': '1'},
    '0xc5d563a36ae78145c45a50134d48a1215220f80a': {'position_system': 'legacy_CTF_negative_risk', 'domain_version': '1'},
}
OFFICIAL = {
    'https://api.weather.gov/gridpoints/OKX/37,46/forecast/hourly',
    'https://www.federalreserve.gov/feeds/press_monetary.xml',
    'https://www.federalreserve.gov/monetarypolicy/fomccalendars.htm',
    'https://www.bea.gov/news/schedule/full',
}


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def allowed(method, url, payload=None):
    part = urlsplit(url)
    if part.scheme != 'https' or part.query or part.fragment or part.username or part.password:
        return False
    if method == 'POST' and url == core.BOOKS_URL:
        return core._allowed(method, url, payload)
    if method == 'POST' and url in RPC_URLS:
        if not isinstance(payload, dict) or set(payload) != {'jsonrpc', 'id', 'method', 'params'} or payload['jsonrpc'] != '2.0':
            return False
        params = payload['params']
        if payload['method'] == 'eth_chainId':
            return params == []
        if payload['method'] == 'eth_getTransactionReceipt':
            return isinstance(params, list) and len(params) == 1 and re.fullmatch(r'0x[0-9a-fA-F]{64}', str(params[0])) is not None
        return False
    if method != 'GET' or payload is not None:
        return False
    if url in OFFICIAL:
        return True
    if part.netloc == 'gamma-api.polymarket.com':
        return re.fullmatch(r'/(markets|events)/slug/[a-z0-9-]{1,200}', part.path) is not None
    if part.netloc == 'www.bls.gov':
        return (re.fullmatch(r'/schedule/20[2-3][0-9]/(0[1-9]|1[0-2])_sched.htm', part.path) is not None
                or re.fullmatch(r'/news.release/(archives/)?(empsit|cpi|ppi|jolts)(_[0-9]{8})?.(htm|txt)', part.path) is not None)
    if part.netloc == 'www.federalreserve.gov':
        return re.fullmatch(r'/newsevents/pressreleases/monetary20[2-3][0-9][0-9]{4}a.htm', part.path) is not None
    if part.netloc == 'www.bea.gov':
        return re.fullmatch(r'/news/20[2-3][0-9]/[a-z0-9-]{1,180}', part.path) is not None
    return False


class PublicClient:
    def __init__(self, session=None):
        self.session = session or requests.Session()
        self.session.trust_env = False

    def close(self):
        self.session.close()

    def request(self, name, method, url, payload=None):
        if not allowed(method, url, payload):
            raise ValueError('request is outside public read-only endpoint allowlist')
        receipt = {'name': name, 'method': method, 'url': url, 'request_json': payload,
                   'requested_at': core.stamp(), 'read_only': True, 'status': None}
        body, data, error = b'', None, None
        try:
            with self.session.request(method, url, json=payload, timeout=(3, 5), stream=True,
                    allow_redirects=False, headers={'Accept-Encoding': 'identity',
                    'User-Agent': 'QuantTerminal-Free-Event-Research/1.0'}) as response:
                receipt['status'] = response.status_code
                receipt['headers'] = {k: v[:1000] for k, v in response.headers.items()
                                      if k.lower() in ('date', 'etag', 'last-modified', 'content-type')}
                body = response.raw.read(MAX_RESPONSE + 1, decode_content=False)
                if len(body) > MAX_RESPONSE:
                    body = body[:MAX_RESPONSE]
                    raise ValueError('response byte limit; retained prefix only')
                if response.headers.get('Content-Encoding', 'identity') not in ('identity', ''):
                    raise ValueError('encoded response refused')
                if response.status_code != 200:
                    raise ValueError(f'HTTP {response.status_code}')
                if body.lstrip().startswith((b'{', b'[')):
                    data = core.decode(body)
        except Exception as exc:
            error = f'{type(exc).__name__}: {str(exc)[:250]}'
        receipt.update(received_at=core.stamp(), body_sha256=digest(body), bytes=len(body), error=error)
        receipt['duration_ms'] = (receipt['received_at']['monotonic_ns'] - receipt['requested_at']['monotonic_ns']) / 1e6
        return {'body': body, 'data': data, 'receipt': receipt, 'error': error}


def validate_market(metadata, pinned):
    """Require the pinned outcome identities, protocol and rules before use."""
    if not isinstance(metadata, dict) or metadata.get('conditionId') != pinned['condition_id']:
        raise ValueError('condition identity mismatch')
    if any(metadata.get(k) is not v for k, v in [('active', True), ('closed', False), ('acceptingOrders', True), ('enableOrderBook', True)]):
        raise ValueError('market is not active and accepting orders')
    if metadata.get('version') not in ('v1', 'v2') or metadata['version'] != pinned['version']:
        raise ValueError('market protocol changed or unsupported')
    field = 'positionIds' if metadata['version'] == 'v2' else 'clobTokenIds'
    value = metadata.get(field)
    tokens = core.decode(value) if isinstance(value, str) else value
    if not isinstance(tokens, list) or list(map(str, tokens)) != [pinned['tokens']['YES'], pinned['tokens']['NO']]:
        raise ValueError('outcome token identities changed')
    labels = metadata.get('outcomes')
    labels = core.decode(labels) if isinstance(labels, str) else labels
    expected = pinned.get('outcome_labels', {'YES': 'Yes', 'NO': 'No'})
    if labels != [expected['YES'], expected['NO']]:
        raise ValueError('outcome meaning/order changed')
    if pinned.get('rules_sha256') and digest(metadata.get('description', '').encode()) != pinned['rules_sha256']:
        raise ValueError('resolution rules changed')
    fee = metadata.get('feeSchedule')
    fee_known = metadata.get('feesEnabled') is False
    if isinstance(fee, dict) and metadata.get('feesEnabled') is True:
        try:
            fee_known = (0 <= core.number(fee['rate']) <= 1 and
                         0 <= core.number(fee['exponent']) <= 10 and type(fee['takerOnly']) is bool)
        except (KeyError, ValueError, TypeError):
            fee_known = False
    return {'valid': True, 'market_id': pinned['id'], 'fee_model': fee,
            'fees_enabled': metadata.get('feesEnabled'), 'rewards': metadata.get('clobRewards', []),
            'rewards_min_size': metadata.get('rewardsMinSize'), 'rewards_max_spread_cents': metadata.get('rewardsMaxSpread'),
            'tick_size': metadata.get('orderPriceMinTickSize'), 'min_order_size': metadata.get('orderMinSize'),
            'min_order_size_unit': 'USDC', 'protocol': metadata['version'],
            'fee_known': fee_known}


def preflight_event(event, destination=None, client=None):
    owned = client is None; client = client or PublicClient()
    result = {'id': event['id'], 'markets': [], 'valid': True, 'responses': []}
    try:
        for market in event['markets']:
            response = client.request('metadata-' + market['gamma_market_id'], 'GET',
                                      'https://gamma-api.polymarket.com/markets/slug/' + market['slug'])
            result['responses'].append(response)
            try:
                if response['error']:
                    raise ValueError(response['error'])
                record = validate_market(response['data'], market)
            except ValueError as exc:
                record = {'valid': False, 'market_id': market['id'], 'error': str(exc)}
                result['valid'] = False
            record.update(observed_ms=response['receipt']['received_at']['wall_ns'] // 1_000_000,
                          source_sha256=response['receipt']['body_sha256'])
            result['markets'].append(record)
        if destination is not None:
            dest = Path(destination); dest.mkdir(parents=True, exist_ok=False)
            for i, response in enumerate(result['responses']):
                (dest / f'{i}.body').write_bytes(response['body'])
                (dest / f'{i}.receipt.json').write_bytes(encode(response['receipt']))
            (dest / 'preflight.json').write_bytes(encode({k: v for k, v in result.items() if k != 'responses'}))
        return result
    finally:
        if owned:
            client.close()


def normalize_ws_frame(data, selection, frame_id, received, source_sha256,
                       connection_id, sequence, subscription_started_ms, prior_depth_tokens=None):
    """Preserve native message boundaries and both token views atomically."""
    mapping = {'tokens': {token: {'condition_id': m['condition_id'], 'market_id': m['id']}
                         for m in selection['markets'] for token in m['tokens'].values()}}
    entries = data if isinstance(data, list) else [data]
    prior = prior_depth_tokens if prior_depth_tokens is not None else set()
    events, trades = fill_sources.normalize_ws_frame(data, selection=mapping, frame_id=frame_id,
                                                    received=received, source_sha256=source_sha256)
    for row in events + trades:
        wire_id = row.get('wire_event_id', row['id'])
        message_index, index = map(int, wire_id.rsplit(':', 2)[-2:])
        raw = entries[message_index]
        kind = raw['event_type']
        batch_size = len(raw['price_changes']) if kind == 'price_change' else 1
        row.update(frame_id=frame_id, sequence=sequence, native_frame_known=True,
                   frame_message_index=message_index, connection_id=connection_id,
                   subscription_started_ms=subscription_started_ms)
        if kind == 'price_change':
            row.update(batch_id=frame_id + ':' + str(message_index), batch_index=index,
                       batch_size=batch_size, batch_source='native_ws_price_change')
        if kind == 'book':
            row['fresh_subscription_snapshot'] = row['token_id'] not in prior
        if kind in ('book', 'price_change'):
            prior.add(row['token_id'])
    return events, trades


def official_observation(source, response, previous=None):
    receipt = response['receipt']; at = receipt['received_at']['wall_ns'] // 1_000_000
    row = {'source_id': source['id'], 'source_url': source['url'], 'received_ms': at,
           'available_ms': at + 1, 'request_started_ms': receipt['requested_at']['wall_ns'] // 1_000_000,
           'source_sha256': receipt['body_sha256'], 'market_ids': source['market_ids'], 'valid': False,
           'global_first_publication_verified': False}
    if response['error']:
        row['error'] = response['error']; return row, None
    if source['kind'] == 'nws_forecast':
        parsed = core.parse_forecast(response['data'], receipt['received_at']['utc'])
        comparison = core.classify_forecast(previous.get('parsed') if previous else None, parsed, source['target_date'])
        row.update(valid=True, parsed=parsed, **comparison)
        if comparison['new_source_generation'] and comparison['target_vector_changed'] and previous:
            return row, {'id': source['id'] + '-' + row['source_sha256'], 'market_ids': source['market_ids'],
                         'announcement_ms': at + 1, 'verification_status': 'official_target_forecast_change_first_observed_locally',
                         'source_sha256': row['source_sha256'], 'previous_source_sha256': previous['source_sha256'],
                         'first_seen_interval_ms': [previous['received_ms'], at],
                         'publisher_generated_at': parsed['generated_at'], 'predictor_not_settlement': True,
                         'actual_first_public_time_verified': False}
        return row, None
    # A byte change or a publisher-supplied timestamp alone cannot verify a
    # new scheduled release. Retain it for a source-specific interpreter.
    row.update(valid=True, classification='baseline' if previous is None else
               'unchanged' if previous['source_sha256'] == row['source_sha256'] else 'uninterpreted_content_change',
               release_interpretation_verified=False)
    return row, None


def build_schedule_roster(destination, spec):
    """Freeze distinct official event candidates; candidates are not usable tapes."""
    records = spec.get('events', [])
    if not 1 <= len(records) <= 20:
        raise ValueError('schedule candidate bound')
    ids, instants = set(), set()
    for event in records:
        identity = event['id']; instant = event['scheduled_release_ms']
        if identity in ids or (event['family'], instant) in instants or type(instant) is not int:
            raise ValueError('duplicate or invalid independent announcement')
        if not event.get('schedule_source_url') or not re.fullmatch(r'[0-9a-f]{64}', event.get('schedule_source_sha256', '')):
            raise ValueError('official schedule provenance missing')
        ids.add(identity); instants.add((event['family'], instant))
        event['window_start_ms'] = instant - 900_000
        event['window_end_ms'] = instant + 1_800_000
        event['usable_window_verified'] = False
    output = {'schema': 'official-event-milestone-roster-v1', 'created_utc': datetime.now(timezone.utc).isoformat(),
              'goal_independent_usable_windows': 10, 'usable_windows_verified': 0,
              'candidate_count': len(records), 'events': records,
              'gate': 'Each event needs active exact-rule mapping, first-public source bounds, book/trade continuity and independent review.',
              'no_real_trades': True}
    path = Path(destination)
    with path.open('xb') as handle:
        handle.write(encode(output))
    return output


def classify_receipt(receipt, expected_hash):
    """Preserve every exchange-domain log with tx+log-index identity.

    ABI signatures are not guessed. Unverified event layouts remain undecoded;
    no maker/taker or direction claim follows merely from an exchange address.
    """
    if not isinstance(receipt, dict) or receipt.get('transactionHash', '').lower() != expected_hash.lower():
        raise ValueError('receipt transaction mismatch')
    if receipt.get('status') != '0x1' or not re.fullmatch(r'0x[0-9a-fA-F]{64}', receipt.get('blockHash', '')):
        raise ValueError('failed/unmined receipt')
    if not isinstance(receipt.get('logs'), list) or len(receipt['logs']) > 2000:
        raise ValueError('receipt log bound')
    seen, logs = set(), []
    for raw in receipt['logs']:
        address = str(raw.get('address', '')).lower()
        if address not in EXCHANGES:
            continue
        if raw.get('removed') is True or raw.get('transactionHash', '').lower() != expected_hash.lower():
            raise ValueError('removed or mismatching exchange log')
        if (not re.fullmatch(r'0x[0-9a-fA-F]+', str(raw.get('logIndex', '')))
                or raw.get('blockHash', '').lower() != receipt['blockHash'].lower()
                or raw.get('blockNumber') != receipt.get('blockNumber')):
            raise ValueError('exchange log block identity/index mismatch')
        index = int(raw['logIndex'], 16)
        if index in seen:
            raise ValueError('duplicate transaction/log index')
        seen.add(index)
        logs.append({'id': '137:' + expected_hash.lower() + ':' + str(index), 'chain_id': 137,
                     'transaction_hash': expected_hash.lower(),
                     'log_index': index, 'block_hash': receipt['blockHash'], 'exchange_address': address,
                     **EXCHANGES[address], 'topics': raw.get('topics'), 'data': raw.get('data'),
                     'event_kind': 'exchange_log_abi_unverified', 'direction_verified': False,
                     'maker_aggregation_verified': False, 'block_finality_verified': False})
    return {'chain_id': 137, 'transaction_hash': expected_hash, 'exchange_logs': logs,
            'unique_log_identity_verified': True, 'direction_verified': False,
            'decode_status': 'blocked_pending_verified_protocol_specific_ABI',
            'chain_clock_kind': 'block_inclusion_not_CLOB_match_time'}


def enrich_trade_receipts(destination, tx_hashes, spec=None):
    spec = spec or {}; hashes = list(dict.fromkeys(tx_hashes))
    if not 1 <= len(hashes) <= 5 or any(not re.fullmatch(r'0x[0-9a-fA-F]{64}', h) for h in hashes):
        raise ValueError('one to five transaction hashes required')
    root = Path(destination); root.mkdir(parents=True, exist_ok=False)
    client = PublicClient(); results = []; total = 0
    try:
        for rpc in RPC_URLS:
            chain = client.request('chain-id', 'POST', rpc, {'jsonrpc': '2.0', 'id': 1, 'method': 'eth_chainId', 'params': []})
            raw = chain['body']; total += len(raw)
            tag = str(len(list(root.glob('*.body'))))
            (root / (tag + '.body')).write_bytes(raw); (root / (tag + '.receipt.json')).write_bytes(encode(chain['receipt']))
            if chain['error'] or not isinstance(chain['data'], dict) or chain['data'].get('result') != '0x89':
                results.append({'rpc': rpc, 'status': 'blocked', 'reason': chain['error'] or 'Polygon chain identity unverified'})
                continue
            for tx in hashes:
                if total + MAX_RESPONSE > 10_000_000:
                    results.append({'transaction_hash': tx, 'rpc': rpc, 'status': 'blocked',
                                    'reason': 'RPC response budget admission refused before request'})
                    break
                response = client.request('transaction-receipt', 'POST', rpc,
                    {'jsonrpc': '2.0', 'id': 2, 'method': 'eth_getTransactionReceipt', 'params': [tx]})
                total += len(response['body'])
                tag = str(len(list(root.glob('*.body'))))
                (root / (tag + '.body')).write_bytes(response['body']); (root / (tag + '.receipt.json')).write_bytes(encode(response['receipt']))
                try:
                    if response['error'] or not response['data'].get('result'):
                        raise ValueError(response['error'] or 'receipt unavailable')
                    result = classify_receipt(response['data']['result'], tx)
                    result.update(rpc=rpc, source_sha256=response['receipt']['body_sha256'], status='receipt_retained_decode_blocked')
                except (ValueError, TypeError, KeyError) as exc:
                    result = {'transaction_hash': tx, 'rpc': rpc, 'status': 'blocked', 'reason': str(exc)}
                results.append(result)
            break  # One working provider, never paid/authenticated fallback.
    finally:
        client.close()
    report = {'schema': 'public-onchain-enrichment-v1', 'results': results, 'raw_bytes': total,
              'no_real_trades': True, 'direction_verified': False, 'maker_aggregation_verified': False}
    (root / 'report.json').write_bytes(encode(report)); return report


def normalize_legacy_tape(raw_tape_path):
    """Recover native frame membership from verified old raw evidence only."""
    from . import pendulum
    old = fill_sources.load_capture(raw_tape_path)
    root = pendulum._no_symlink(raw_tape_path)
    inventory = {entry['path']: entry for entry in old['manifest']['files']}
    def read(name):
        entry = inventory[name]
        return pendulum._read_bytes(pendulum._safe_path(root, name), entry['bytes'],
                                   expected_size=entry['bytes'], expected_sha=entry['sha256'])
    def rows(name):
        return [core.decode(line) for line in read(name).splitlines() if line] if name in inventory else []
    selected = core.decode(read('selection.json'))
    markets = []
    old_to_new = {}
    for market in old['markets']:
        old_to_new[market['id']] = market['condition_id']
        markets.append({**market, 'gamma_market_id': market['id'], 'id': market['condition_id']})
    selection = {'markets': markets}
    opened = {row['attempt']: row for row in rows('connections.jsonl') if row.get('event') == 'connected'}
    expected_tokens = {t for m in markets for t in m['tokens'].values()}
    priors, book_events, trades = {}, [], []
    print_seen = set()
    for receipt in rows('receipts.jsonl'):
        if receipt.get('method') != 'WEBSOCKET_RECEIVE':
            continue
        name = receipt['raw_path']; raw = read(name)
        if digest(raw) != receipt['body_sha256']:
            raise ValueError('legacy frame hash mismatch')
        if raw in (b'PONG', b'PING'):
            continue
        attempt = receipt['attempt']; connection = 'legacy-connection-' + str(attempt)
        known = opened.get(attempt)
        subscription_proven = bool(known and set(known.get('subscription', [])) == expected_tokens)
        subscription = known['at']['wall_ns'] // 1_000_000 if subscription_proven else 0
        frame_id = connection + ':' + str(receipt['frame_number']) + ':' + receipt['body_sha256']
        events, prints = normalize_ws_frame(core.decode(raw), selection, frame_id,
            receipt['received_at'], receipt['body_sha256'], connection, receipt['frame_number'],
            subscription, priors.setdefault(connection, set()))
        if not subscription_proven:
            for event in events:
                event['fresh_subscription_snapshot'] = False
        prints, _ = fill_sources.novel_prints(prints, print_seen)
        book_events.extend(events); trades.extend(prints)
    checkpoints = []
    for i, row in enumerate(old['observations']):
        checkpoints.append({**row, 'id': 'legacy-rest-' + str(i),
            'market_id': old_to_new[row['market_id']], 'kind': 'rest_snapshot',
            'request_started_ms': row['request_start_ms'], 'available_ms': row['received_ms'] + 1,
            'source_sha256': row['source_sha256'], 'independent': True, 'connection_id': None})
    result = {**old, 'markets': markets, 'book_events': book_events, 'trades': trades,
              'checkpoints': checkpoints, 'observations': checkpoints,
              'native_frames_recovered_from_pinned_raw': True}
    result['events'] = [{**e, 'market_ids': [old_to_new.get(m, m) for m in e['market_ids']]} for e in old['events']]
    return result
