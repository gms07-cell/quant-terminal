"""Public trade/book/news tapes and a read-only Pendulum announcement adapter.

Trade prints are observations, never our fills. Public WS side is retained as
raw evidence; unjoined rows do not acquire verified aggressor labels. REST
trade timestamps are block seconds, not fabricated matching-engine times.
"""
from __future__ import annotations

import collections
import hashlib
import json
from pathlib import Path
import ssl
import threading
import time

import certifi

from . import acquisition_sources as public
from . import reward_sources as rewards
from . import pendulum

WS_URL = 'wss://ws-subscriptions-clob.polymarket.com/ws/market'
MAX_BYTES = 32_000_000
MAX_FRAME = 2_000_000
MAX_FRAMES = 50_000
SIDE_PAPER = 'https://arxiv.org/html/2610.06412v1'


def _json(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _stamp():
    return public.stamp()


def _ms(stamp):
    return stamp['wall_ns'] // 1_000_000


def _levels(value):
    return rewards._levels(value)


def _canonical_decimal(value):
    """Exact bounded numeric identity, without context rounding or expansion."""
    parsed = public.number(value)
    sign, digits, exponent = parsed.as_tuple()
    digits = list(digits)
    if not any(digits):
        return [0, [0], 0]
    while len(digits) > 1 and digits[-1] == 0:
        digits.pop(); exponent += 1
    return [sign, digits, exponent]


def trade_observation(row, *, event_id, received_ms, available_ms, source_sha256,
                      clock_mode, identity_status='feed_event_not_exchange_fill_id'):
    """A feed event can aggregate makers and is not a unique individual fill."""
    out = {'id': str(event_id), 'market_id': row.get('market_id', row.get('market')),
           'token_id': str(row.get('token_id', row.get('asset_id', ''))),
           'price': row.get('price'), 'size': row.get('size'),
           'side_raw': row.get('side'), 'aggressor_side': 'UNKNOWN',
           'side_semantics_verified': False, 'side_evidence': 'unjoined_public_print',
           'paper_supported_side_interpretation': row.get('side'), 'side_paper_url': SIDE_PAPER,
           'exchange_ms': row.get('exchange_ms', row.get('timestamp')),
           'received_ms': received_ms, 'available_ms': available_ms,
           'source_sha256': source_sha256, 'clock_mode': clock_mode,
           'transaction_hash': row.get('transaction_hash'), 'identity_status': identity_status,
           'individual_maker_fills_observed': False, 'exact_queue_order_verified': False,
           'derived_mirror': bool(row.get('derived_mirror')), 'valid': False}
    try:
        price, size = public.number(out['price']), public.number(out['size'])
        if not 0 < price < 1 or size <= 0 or out['side_raw'] not in ('BUY', 'SELL'):
            raise ValueError('trade price/size/side invalid or absent')
        if out['derived_mirror']:
            raise ValueError('derived mirror is not another trade')
        exchange = int(out['exchange_ms'])
        if exchange < 0 or exchange > received_ms + 2000 or available_ms < received_ms:
            raise ValueError('trade timestamp invalid')
        out.update(price=str(price), size=str(size), exchange_ms=exchange, valid=True)
    except (TypeError, ValueError) as exc:
        out['error'] = str(exc)
    return out


def deduplicate_trades(rows):
    """Conflicting stable feed IDs fail closed; tx hashes are never used alone."""
    by_id, duplicate_count = {}, 0
    for row in rows:
        key = row.get('id')
        if not isinstance(key, str) or not key:
            raise ValueError('trade lacks feed event identity')
        if key in by_id:
            if _json(row) != _json(by_id[key]):
                raise ValueError('conflicting trade event identity')
            duplicate_count += 1
        else:
            by_id[key] = row
    return list(by_id.values()), duplicate_count


def normalize_ws_frame(data, *, selection, frame_id, received, source_sha256):
    """Decode only selected outcomes, without synthesizing complementary prints."""
    entries = data if isinstance(data, list) else [data]
    if len(entries) > 1000:
        raise ValueError('WS message count bound')
    tokens = selection['tokens']
    events, trades = [], []
    received_ms = _ms(received)
    for ordinal, row in enumerate(entries):
        if not isinstance(row, dict):
            raise ValueError('WS row object required')
        kind = row.get('event_type')
        if kind not in ('book', 'price_change', 'last_trade_price', 'best_bid_ask',
                        'tick_size_change', 'market_resolved', 'new_market'):
            raise ValueError('unknown WS event type')
        if kind == 'price_change':
            changes = row.get('price_changes')
            if not isinstance(changes, list) or len(changes) > 1000:
                raise ValueError('price-change bound')
        else:
            changes = [row]
        for index, change in enumerate(changes):
            token = str(change.get('asset_id', ''))
            if token not in tokens:
                if kind in ('new_market', 'market_resolved'):
                    continue
                raise ValueError('unsubscribed token in WS frame')
            market = tokens[token]
            if row.get('market') != market['condition_id']:
                raise ValueError('WS condition/token mismatch')
            event = {'id': f'{frame_id}:{ordinal}:{index}', 'event_type': kind,
                     'market_id': market['market_id'], 'condition_id': market['condition_id'],
                     'token_id': token, 'received_ms': received_ms,
                     'available_ms': received_ms + 1, 'received_monotonic_ns': received['monotonic_ns'],
                     'exchange_ms': int(row['timestamp']), 'source_sha256': source_sha256,
                     'side': change.get('side'), 'price': change.get('price'), 'size': change.get('size'),
                     'transaction_hash': row.get('transaction_hash'), 'derived_mirror': False,
                     'clock_mode': 'live_receipt', 'valid': True}
            if event['exchange_ms'] > received_ms + 2000:
                raise ValueError('WS exchange timestamp in future')
            if kind == 'book':
                event.update(bids=_levels(row.get('bids')), asks=_levels(row.get('asks')))
            elif kind == 'price_change':
                p, q = public.number(event['price']), public.number(event['size'])
                if not 0 < p < 1 or q < 0 or event['side'] not in ('BUY', 'SELL'):
                    raise ValueError('invalid absolute-size update')
                event.update(best_bid=change.get('best_bid'), best_ask=change.get('best_ask'),
                             update_semantics='absolute_level_size_not_trade_volume')
            if kind == 'last_trade_price':
                trade = trade_observation(event, event_id=event['id'], received_ms=received_ms,
                    available_ms=received_ms + 1, source_sha256=source_sha256, clock_mode='live_receipt')
                trade['wire_event_id'] = event['id']
                economic_identity = [trade[k] for k in ('market_id', 'token_id', 'exchange_ms',
                    'transaction_hash', 'side_raw', 'price', 'size')]
                if trade['valid']:
                    economic_identity[-2:] = [_canonical_decimal(trade['price']),
                                              _canonical_decimal(trade['size'])]
                trade['id'] = 'ws-print-v2-' + _sha(_json(economic_identity))
                trade['identity_version'] = 'ws-economic-fingerprint-v2-exact-decimals'
                trade['identity_status'] = 'economic_fingerprint; indistinguishable_legitimate_prints_may_collide'
                trades.append(trade)
            else:
                events.append(event)
    return events, trades


def novel_prints(trades, seen):
    """Conservative volume lower bound across reconnects/repackaged frames.

    This suppresses indistinguishable repeat prints, which can also suppress
    legitimate identical executions. Raw frames remain available for audit.
    """
    output, suppressed = [], 0
    for trade in trades:
        if trade['id'] in seen:
            suppressed += 1
        else:
            seen.add(trade['id']); output.append(trade)
    return output, suppressed


def _markets(selection):
    result = []
    for m in selection['selected_markets']:
        fee = m.get('fee', {})
        result.append({'id': m['market_id'], 'condition_id': m['condition_id'],
                       'tokens': {'YES': m['yes_asset_id'], 'NO': m['no_asset_id']},
                       'tick_size': m['tick_size'], 'min_order_size': m['min_order_size'],
                       'min_order_size_unit': m.get('min_order_size_unit'),
                       'fee_model': {'known': fee.get('fee_parameters_observed') is True,
                                     'rate': fee.get('rate'), 'exponent': fee.get('exponent'),
                                     'taker_only': fee.get('taker_only')},
                       'question': m['question']})
    return result


class _Writer(rewards.CaptureWriter):
    def __init__(self, path, limit):
        self.lock = threading.RLock()
        super().__init__(path, limit)

    def write(self, *args, **kwargs):
        with self.lock:
            return super().write(*args, **kwargs)

    def row(self, *args, **kwargs):
        with self.lock:
            return super().row(*args, **kwargs)

    def response(self, *args, **kwargs):
        with self.lock:
            return super().response(*args, **kwargs)


def _ws_worker(writer, selection, stop, deadline, result, started):
    from websockets.sync.client import connect
    tokens = list(selection['tokens'])
    attempts, frame_count = 0, 0
    fingerprint_seen = set()
    print_fingerprints = set()
    started_gap = time.time_ns() // 1_000_000
    while not stop.is_set() and time.monotonic() < deadline and attempts < 3:
        attempts += 1
        try:
            with connect(WS_URL, ssl=ssl.create_default_context(cafile=certifi.where()),
                         proxy=None, open_timeout=5, close_timeout=1, ping_interval=None,
                         compression=None, max_size=MAX_FRAME, max_queue=8) as ws:
                ws.send(json.dumps({'assets_ids': tokens, 'type': 'market'}))
                opened = _stamp()
                writer.row('connections.jsonl', {'event': 'connected', 'attempt': attempts,
                                                'at': opened, 'subscription': tokens})
                writer.row('gaps.jsonl', {'start_ms': started_gap, 'end_ms': _ms(opened),
                                         'scope': 'websocket', 'reason': 'connect_or_reconnect_no_backfill'})
                next_ping, last_pong = time.monotonic() + 10, time.monotonic()
                while not stop.is_set() and time.monotonic() < deadline:
                    if time.monotonic() >= next_ping:
                        ws.send('PING'); next_ping += 10
                    if time.monotonic() - last_pong > 25:
                        raise ValueError('application heartbeat missing')
                    before = _stamp()
                    try:
                        frame = ws.recv(timeout=min(.5, max(.001, deadline - time.monotonic())))
                    except TimeoutError:
                        continue
                    received = _stamp()
                    raw = frame.encode() if isinstance(frame, str) else frame
                    digest = _sha(raw)
                    receipt = {'name': 'ws-frame', 'method': 'WEBSOCKET_RECEIVE', 'url': WS_URL,
                               'requested_at': before, 'received_at': received, 'body_sha256': digest,
                               'duration_ms': (received['monotonic_ns'] - before['monotonic_ns']) / 1e6,
                               'bytes': len(raw), 'error': None, 'attempt': attempts,
                               'frame_number': frame_count, 'read_only': True}
                    writer.response({'receipt': receipt, 'body': raw})
                    drift = ((_ms(received) - _ms(started)) -
                             (received['monotonic_ns'] - started['monotonic_ns']) / 1e6)
                    if abs(drift) > 250:
                        raise ValueError('WS wall/monotonic discontinuity exceeds250ms')
                    frame_count += 1
                    if frame_count > MAX_FRAMES:
                        raise ValueError('WS frame limit')
                    if frame in ('PONG', b'PONG'):
                        last_pong = time.monotonic()
                        continue
                    if time.monotonic() > deadline:
                        continue
                    data = public.decode(raw)
                    # Same exact raw message repeated is retained in receipts,
                    # but not counted twice as event/volume. This can undercount
                    # indistinguishable legitimate events: identity is not proven.
                    if digest in fingerprint_seen:
                        result['duplicate_frames'] += 1
                        continue
                    fingerprint_seen.add(digest)
                    events, trades = normalize_ws_frame(data, selection=selection,
                        frame_id=digest, received=received, source_sha256=digest)
                    trades, suppressed = novel_prints(trades, print_fingerprints)
                    result['ambiguous_repeat_prints_suppressed'] += suppressed
                    for event in events:
                        writer.row('book-events.jsonl', event)
                    for trade in trades:
                        writer.row('trades.jsonl', trade)
                    result['book_events'] += len(events)
                    result['trade_prints'] += len(trades)
        except Exception as exc:
            result['errors'].append(f'{type(exc).__name__}: {str(exc)[:250]}')
            started_gap = time.time_ns() // 1_000_000
            try:
                writer.row('connections.jsonl', {'event': 'disconnected', 'at': _stamp(),
                                                'attempt': attempts, 'error': result['errors'][-1]})
            except ValueError:
                stop.set()
            if 'storage limit' in str(exc) or 'frame limit' in str(exc):
                stop.set()
            stop.wait(min(2, max(0, deadline - time.monotonic())))
    result['frames'] = frame_count
    if time.monotonic() < deadline and not stop.is_set():
        writer.row('gaps.jsonl', {'start_ms': started_gap,
                                 'end_ms': time.time_ns() // 1_000_000 + int((deadline - time.monotonic()) * 1000),
                                 'scope': 'websocket', 'reason': 'reconnect_budget_exhausted'})


def capture(destination, selection, spec):
    """Independent bounded foreground capture; never changes a live collector."""
    duration = spec.get('duration_seconds', 600)
    maximum = spec.get('max_bytes', MAX_BYTES)
    if type(duration) is not int or not 60 <= duration <= 1800:
        raise ValueError('bounded60–1800second capture required')
    if maximum != MAX_BYTES or spec.get('book_interval_seconds', 2) != 2 or spec.get('source_interval_seconds', 5) != 5:
        raise ValueError('fixed32MB/2secondbooks/5secondsource protocol required')
    if not 1 <= len(selection.get('selected_markets', [])) <= 3 or not 2 <= len(selection.get('tokens', {})) <= 6:
        raise ValueError('selected market/token bound')
    public.iso_date(selection['target_date'])
    for token, meta in selection['tokens'].items():
        if token not in (meta['yes_asset_id'], meta['no_asset_id']):
            raise ValueError('token roster mismatch')
    writer = _Writer(destination, maximum)
    writer.write('selection.json', _json(selection)); writer.write('spec.json', _json(spec))
    started = _stamp(); start_mono = time.monotonic(); deadline = start_mono + duration
    manifest = {'schema': 'announcement-fill-tape-v1', 'status': 'running',
                'started_ms': _ms(started), 'planned_end_ms': _ms(started) + duration * 1000,
                'start': started, 'max_bytes': maximum, 'no_real_trades': True,
                'free_public_only': True, 'coverage_verified': False,
                'selection_sha256': _sha(_json(selection)), 'observations': 0,
                'source_observations': 0, 'announcements': 0, 'errors': [],
                'ws': {'book_events': 0, 'trade_prints': 0, 'duplicate_frames': 0,
                       'ambiguous_repeat_prints_suppressed': 0, 'errors': []}}
    stop = threading.Event()
    worker = threading.Thread(target=_ws_worker, args=(writer, selection, stop, deadline, manifest['ws'], started), daemon=True)
    worker.start()
    client = public.PublicClient(max_bytes=MAX_FRAME)
    next_books = next_source = start_mono
    previous = None; previous_received = None
    models = {m['id']: m for m in _markets(selection)}
    try:
        while time.monotonic() < deadline and not stop.is_set():
            now = time.monotonic()
            if now >= next_books:
                response = client.request('books', 'POST', public.BOOKS_URL,
                                           [{'token_id': token} for token in selection['tokens']])
                response['receipt']['duration_ms'] = response['receipt']['duration_seconds'] * 1000
                writer.response(response)
                by_token = {x.get('asset_id'): x for x in response['data'] if isinstance(x, dict)} if isinstance(response['data'], list) else {}
                for token, meta in selection['tokens'].items():
                    row = rewards.normalize_poly_book(by_token.get(token, {}), response['receipt'], models[meta['market_id']], token)
                    row.update(available_ms=row['received_ms'] + 1, quote_received_ms=row['received_ms'],
                               depth_received_ms=row['received_ms'], clock_mode='live_receipt',
                               min_order_size_unit=meta.get('min_order_size_unit'),
                               min_order_unit_evidence=meta.get('trading_constraint_documentation'),
                               market_protocol=meta.get('protocol'),
                               metadata_observed_ms=selection.get('metadata_observed_ms'))
                    drift = ((row['received_ms'] - manifest['started_ms']) -
                             (row['received_monotonic_ns'] - started['monotonic_ns']) / 1e6)
                    row['wall_clock_discontinuity_ms'] = drift
                    if abs(drift) > 250 or time.monotonic() > deadline:
                        row.update(valid=False, error='clock_discontinuity_or_capture_deadline')
                    writer.row('observations.jsonl', row); manifest['observations'] += 1
                next_books += 2
                if next_books < time.monotonic():
                    writer.row('gaps.jsonl', {'start_ms': manifest['started_ms'] + int((next_books - start_mono) * 1000),
                                             'end_ms': time.time_ns() // 1_000_000, 'scope': 'rest_books',
                                             'reason': 'poll_cycle_overran; no catch-up'})
                    next_books = time.monotonic() + 2
            if time.monotonic() >= next_source and time.monotonic() < deadline:
                response = client.request('official-forecast', 'GET', public.FORECAST_URL)
                writer.response(response)
                receipt = response['receipt']; at = _ms(receipt['received_at'])
                source_row = {'received_ms': at, 'source_sha256': receipt['body_sha256'],
                              'source_url': public.FORECAST_URL, 'valid': False}
                try:
                    if response['error']:
                        raise ValueError(response['error'])
                    drift = ((at - manifest['started_ms']) -
                             (receipt['received_at']['monotonic_ns'] - started['monotonic_ns']) / 1e6)
                    if abs(drift) > 250 or time.monotonic() > deadline:
                        raise ValueError('news clock_discontinuity_or_capture_deadline')
                    parsed = public.parse_forecast(response['data'], receipt['received_at']['utc'])
                    classification = public.classify_forecast(previous, parsed, selection['target_date'])
                    source_row.update(valid=True, parsed=parsed, **classification)
                    if classification.get('new_source_generation') and classification.get('target_vector_changed') and previous_received is not None:
                        event = {'id': 'nws-' + receipt['body_sha256'], 'market_ids': list(models),
                                 'announcement_ms': at + 1, 'available_ms': at + 1,
                                 'verification_status': 'verified_official_target_forecast_change_first_observed_locally',
                                 'source_sha256': receipt['body_sha256'], 'source_url': public.FORECAST_URL,
                                 'previous_source_sha256': previous.get('raw_sha256'),
                                 'first_seen_interval_ms': [previous_received, at],
                                 'actual_first_public_time_verified': False, 'global_earliest_source_verified': False,
                                 'publisher_generated_at': parsed['generated_at'],
                                 'publisher_issued_at': parsed['issued_at'],
                                 'predictor_not_settlement': True, 'target_date': selection['target_date']}
                        writer.row('events.jsonl', event); manifest['announcements'] += 1
                    if classification['classification'] in ('baseline', 'unchanged', 'new_source_generation'):
                        previous = {**parsed, 'raw_sha256': receipt['body_sha256']}; previous_received = at
                except (TypeError, ValueError, KeyError) as exc:
                    source_row['error'] = str(exc)[:300]
                    manifest['errors'].append(str(exc)[:300])
                writer.row('news.jsonl', source_row); manifest['source_observations'] += 1
                next_source += 5
                if next_source < time.monotonic():
                    next_source = time.monotonic() + 5
            stop.wait(max(0, min(.1, next_books - time.monotonic(), next_source - time.monotonic(), deadline - time.monotonic())))
        manifest['status'] = 'completed' if not stop.is_set() else 'failed'
    except Exception as exc:
        manifest.update(status='failed'); manifest['errors'].append(f'{type(exc).__name__}: {str(exc)[:300]}')
    finally:
        stop.set(); worker.join(timeout=8); client.close()
    if worker.is_alive():
        # The WS thread has bounded connect/receive/close operations. Never
        # seal while it could still mutate evidence.
        raise RuntimeError('WS worker did not stop; tape remains explicitly unsealed')
    ended = _stamp()
    manifest.update(actual_ended_ms=_ms(ended), ended_ms=min(_ms(ended), manifest['planned_end_ms']),
                    elapsed_seconds=time.monotonic() - start_mono, end=ended)
    manifest['files'] = [{'path': str(p.relative_to(writer.path)), 'bytes': p.stat().st_size,
                          'sha256': _sha(p.read_bytes())} for p in sorted(writer.path.rglob('*')) if p.is_file()]
    manifest['bytes_before_manifest'] = writer.bytes
    writer.write('manifest.json', _json(manifest), control=True)
    return manifest


def load_capture(path):
    root = pendulum._no_symlink(path)
    manifest = public.decode(pendulum._read_bytes(root / 'manifest.json', 500_000))
    if manifest.get('schema') != 'announcement-fill-tape-v1':
        raise ValueError('unsupported tape schema')
    if pendulum._tree_bytes(root) > MAX_BYTES:
        raise ValueError('tape exceeds byte bound')
    files = {}
    for entry in manifest['files']:
        target = pendulum._safe_path(root, entry['path'])
        files[entry['path']] = pendulum._read_bytes(target, MAX_BYTES,
            expected_size=entry['bytes'], expected_sha=entry['sha256'])
    selection = public.decode(files['selection.json'])
    if _sha(files['selection.json']) != manifest['selection_sha256']:
        raise ValueError('selection hash mismatch')
    def rows(name):
        return [public.decode(raw) for raw in files.get(name, b'').splitlines() if raw]
    trades, duplicates = deduplicate_trades(rows('trades.jsonl'))
    return {'markets': _markets(selection), 'events': rows('events.jsonl'),
            'observations': rows('observations.jsonl'), 'trades': trades,
            'book_events': rows('book-events.jsonl'), 'gaps': rows('gaps.jsonl'),
            'news': rows('news.jsonl'), 'manifest': manifest,
            'start_ms': manifest['started_ms'], 'end_ms': manifest['ended_ms'],
            'duplicate_trade_rows': duplicates, 'coverage_verified': False,
            'identity_limitation': 'raw-frame fingerprints can suppress indistinguishable legitimate duplicate prints'}


def load_archive_capture(bundle, roster, window_before_ms=60_000, window_after_ms=130_000):
    """Reuse the already inspected three-event archive, with full-hour warmup.

    Historical fees/ticks/minima remain unknown. Grid sampling never refreshes
    source receipt ages; BBA does not refresh depth. No archived outcome enters
    the normalized contract/announcement objects used by the strategy.
    """
    if window_before_ms != 60_000 or window_after_ms not in (130_000, 180_000):
        raise ValueError('unsupported frozen announcement window')
    roster_path = pendulum._no_symlink(roster)
    roster_raw = pendulum._read_bytes(roster_path, 2_000_000)
    source_roster = public.decode(roster_raw)
    announcements = source_roster['events']
    if len(announcements) != 3 or sum(len(x['markets']) for x in announcements) != 21:
        raise ValueError('expected frozen3event/21contract roster')
    info_raw = pendulum._read_bytes(Path(bundle) / 'bundle.json', 2_000_000)
    bundle_hash = _sha(info_raw)
    condition_ids = [m['condition_id'] for event in announcements for m in event['markets']]
    loaded = pendulum.load_bundle_events(bundle, market_ids=condition_ids)
    markets, events, observations, trades, book_events = [], [], [], [], []
    for event in announcements:
        anchor = event['release_epoch_ms']; low = anchor - window_before_ms; high = anchor + window_after_ms
        ids = {m['condition_id'] for m in event['markets']}
        token_owner = {m[key]: m['condition_id'] for m in event['markets'] for key in ('token_yes', 'token_no')}
        # Include the full supplied prior hour(s); filtering starts only after
        # causal reconstruction, so T-60 initialization cannot look ahead.
        selected = [r for r in loaded['events'] if r['market_id'] in ids and r['available_ms'] <= high]
        cutoffs = set(range(low, high + 1, 1000))
        for row in selected:
            if row['event_type'] == 'last_trade_price' and low <= row['available_ms'] <= high:
                for delta in (-1, 0, 1000, 5000, 10000, 30000, 60000):
                    cutoff = row['available_ms'] + delta
                    if low <= cutoff <= high:
                        cutoffs.add(cutoff)
        frames = pendulum.replay_cutoffs(selected, sorted(cutoffs),
                                         token_ids=list(token_owner), max_quote_age_ms=5000, max_depth_age_ms=5000)
        for market in event['markets']:
            markets.append({'id': market['condition_id'], 'condition_id': market['condition_id'],
                            'gamma_market_id': market['market_id'],
                            'tokens': {'YES': market['token_yes'], 'NO': market['token_no']},
                            'fee_model': {'known': False, 'reason': 'historical fee version unavailable'},
                            'historical_metadata_verified': False, 'tick_size': None, 'min_order_size': None,
                            'min_order_size_unit': None, 'question': market['question']})
        events.append({'id': event['id'], 'market_ids': sorted(ids), 'announcement_ms': anchor,
                       'verification_status': 'dated_primary_content_declared_minute_not_first_public_second',
                       'source_sha256': event['source_sha256'], 'source_url': event['source_url'],
                       'actual_first_public_time_verified': False,
                       'original_content_at_release_verified': False,
                       'declared_time_precision_seconds': event['declared_time_precision_seconds'],
                       'reuse_classification': 'previously_inspected_retrospective_development_roster'})
        seen_states = set()
        for frame in frames:
            for token, state in frame['tokens'].items():
                quote_at, depth_at = state['quote_received_ms'], state['last_depth_received_ms']
                available = max([x + 1 for x in (quote_at, depth_at) if x is not None], default=frame['cutoff_ms'])
                valid = state['quote_valid'] and state['depth_valid']
                # Invalidity observed at a later sample must not travel back in
                # time and overwrite an earlier valid state.
                if not valid:
                    available = frame['cutoff_ms'] + 1
                row = {'id': f"archive:{event['id']}:{token}:{frame['cutoff_ms']}",
                       'market_id': token_owner[token], 'token_id': token, 'venue': 'polymarket',
                       'received_ms': quote_at if quote_at is not None else frame['cutoff_ms'],
                       'available_ms': available, 'quote_received_ms': quote_at,
                       'depth_received_ms': depth_at, 'sampled_at_ms': frame['cutoff_ms'],
                       'bids': state['bids'], 'asks': state['asks'], 'valid': valid,
                       'source_sha256': bundle_hash, 'clock_mode': 'archive_receipt_derived',
                       'coverage_verified': False, 'reasons': state['reasons'],
                       'historical_metadata_verified': False}
                if not valid:
                    row['invalidity_available_ms'] = frame['cutoff_ms']
                    row['invalidity_clock_basis'] = 'derived_state_checked_using_inputs_already_available_at_sample_cutoff'
                fingerprint = _sha(_json({k: v for k, v in row.items() if k not in ('id', 'sampled_at_ms')}))
                if fingerprint not in seen_states:
                    observations.append(row); seen_states.add(fingerprint)
        for row in selected:
            if not low <= row['available_ms'] <= high:
                continue
            if row['event_type'] == 'last_trade_price':
                trades.append(trade_observation(row, event_id=row['id'], received_ms=row['received_ms'],
                    available_ms=row['available_ms'], source_sha256=bundle_hash, clock_mode='archive_receipt_derived',
                    identity_status='primary_witness_hour_rowordinal; aggregate_print_not_individualfill'))
            elif row['event_type'] in ('book', 'price_change', 'best_bid_ask'):
                book_events.append({**row, 'source_sha256': bundle_hash})
    trades, duplicates = deduplicate_trades(trades)
    return {'markets': markets, 'events': events, 'observations': observations, 'trades': trades,
            'book_events': book_events, 'gaps': [], 'coverage_verified': False,
            'start_ms': min(e['announcement_ms'] for e in events) - window_before_ms,
            'end_ms': max(e['announcement_ms'] for e in events) + window_after_ms,
            'archive_quality': loaded['quality'], 'duplicate_trade_rows': duplicates,
            'bundle_sha256': bundle_hash, 'roster_sha256': _sha(roster_raw),
            'sampling_interval_ms': 1000, 'full_prior_hours_used_for_warmup': True,
            'extra_exact_cutoffs': 'Every selected print availability minus1ms and plus0/1/5/10/30/60seconds',
            'limitations': ['Archive continuity and clock synchronization unverified.',
                            'Declared release minute is not a verified first-public second.',
                            'Public print may aggregate makers; queue priority and fills unobserved.',
                            'Side raw retained; paper evidence is not per-row settlement verification.',
                            'Historical fee, tick and minimum-order versions unavailable.']}
