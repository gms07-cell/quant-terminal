"""Bounded event-window recorder. One foreground worker, one immutable segment.

The controller never waits days or extends a resumed deadline. A canary can
verify transport/activity but cannot count as an independent announcement.
"""
from __future__ import annotations

import collections
import gzip
import hashlib
import io
import json
from pathlib import Path
import ssl
import threading
import time
import zlib

import certifi

from . import event_sources as sources
from . import acquisition_sources as core
from . import fill_sources
from . import pendulum
from . import reward_sources

MAX_TAPE = 80_000_000
RESERVE = 2_000_000
MAX_DECODED = 600_000_000
MAX_LINE = 16_000_000
CHUNK_BYTES = 65_536
MAX_FRAMES = 200_000


def _gzip_bound(length):
    # Conservative DEFLATE worst-case bound, including gzip member overhead.
    return length + length // 1000 + 256


class Writer:
    def __init__(self, root, limit=MAX_TAPE, decoded_limit=MAX_DECODED, compress_jsonl=False):
        self.root = pendulum._no_symlink(root)
        if self.root.exists():
            raise ValueError('new immutable segment destination required')
        self.root.mkdir(parents=True)
        (self.root / 'raw').mkdir()
        self.limit, self.used, self.lock = limit, 0, threading.RLock()
        self.decoded_limit, self.decoded_used = decoded_limit, 0
        self.compress_jsonl, self.buffers, self.streams = compress_jsonl, {}, {}
        self.closed = False

    def _pending_bound(self, exclude=None):
        return sum(_gzip_bound(len(raw)) for name, raw in self.buffers.items() if raw and name != exclude)

    def _write(self, name, raw, append=False, control=False):
        if self.used + len(raw) > self.limit - (0 if control else RESERVE):
            raise ValueError('tape storage limit reached')
        path = pendulum._safe_path(self.root, name)
        with path.open('ab' if append else 'xb') as handle:
            handle.write(raw); handle.flush()
        self.used += len(raw)

    def put(self, name, raw, append=False, control=False):
        with self.lock:
            if self.used + self._pending_bound() + len(raw) > self.limit - (0 if control else RESERVE):
                raise ValueError('tape storage limit reached')
            if self.decoded_used + len(raw) > self.decoded_limit - (0 if control else RESERVE):
                raise ValueError('tape decoded storage limit reached')
            self._write(name, raw, append, control)
            self.decoded_used += len(raw)

    def row(self, name, value):
        raw = sources.encode(value) + b'\n'
        if len(raw) > MAX_LINE:
            raise ValueError('JSONL line decoded limit reached')
        if not self.compress_jsonl:
            self.put(name, raw, append=True)
            return
        if not name.endswith('.jsonl'):
            raise ValueError('compressed rows require JSONL logical path')
        with self.lock:
            if self.closed:
                raise ValueError('writer already sealed')
            combined = self.buffers.get(name, b'') + raw
            if self.decoded_used + len(raw) > self.decoded_limit - RESERVE:
                raise ValueError('tape decoded storage limit reached')
            if self.used + self._pending_bound(name) + _gzip_bound(len(combined)) > self.limit - RESERVE:
                raise ValueError('tape storage limit reached')
            if len(combined) >= CHUNK_BYTES:
                self._write(name + '.gz', gzip.compress(combined, compresslevel=3, mtime=0), append=True)
                self.buffers[name] = b''
            else:
                self.buffers[name] = combined
            info = self.streams.setdefault(name, {'decoded_bytes': 0, 'rows': 0, 'hash': hashlib.sha256()})
            info['decoded_bytes'] += len(raw); info['rows'] += 1; info['hash'].update(raw)
            self.decoded_used += len(raw)

    def close(self):
        with self.lock:
            for name, raw in self.buffers.items():
                if raw:
                    self._write(name + '.gz', gzip.compress(raw, compresslevel=3, mtime=0), append=True)
                    self.buffers[name] = b''
            self.closed = True

    def logical_metadata(self, path):
        if path.endswith('.jsonl.gz'):
            name = path[:-3]; info = self.streams[name]
            return {'compression': 'gzip', 'logical_path': name, 'decoded_bytes': info['decoded_bytes'],
                    'decoded_sha256': info['hash'].hexdigest(), 'rows': info['rows']}
        return {}

    def http(self, response):
        with self.lock:
            receipt = response['receipt']; raw = response['body']
            name = 'raw/' + sources.digest(raw) + '.bin'
            if not (self.root / name).exists():
                self.put(name, raw)
            receipt['raw_path'] = name
            self.row('http-receipts.jsonl', receipt)


def window_plan(event, spec, now_ms=None):
    now_ms = int(time.time() * 1000) if now_ms is None else now_ms
    mode = spec.get('mode', 'scheduled')
    if mode == 'operational_canary':
        duration = spec.get('duration_seconds', 600)
        if type(duration) is not int or not 60 <= duration <= 900:
            raise ValueError('canary must be60–900seconds')
        start, end = now_ms, now_ms + duration * 1000
    elif mode == 'scheduled':
        if event.get('schedule_verified') is not True or type(event.get('scheduled_release_ms')) is not int:
            raise ValueError('verified official schedule required')
        start, end = event['scheduled_release_ms'] - 900_000, event['scheduled_release_ms'] + 1_800_000
    else:
        raise ValueError('unsupported capture mode')
    prior = spec.get('resume_manifest')
    gap = None
    if prior:
        raw = pendulum._read_bytes(pendulum._no_symlink(prior), RESERVE)
        old = core.decode(raw)
        if (old.get('schema') not in ('event-window-capture-v1', 'event-window-capture-v2') or old.get('mode') != mode
                or old.get('event_id') != event['id']
                or old.get('selection_sha256') != sources.digest(sources.encode(event))):
            raise ValueError('resume event/selection mismatch')
        clocks = ('window_start_ms', 'window_end_ms', 'started_ms', 'actual_ended_ms')
        if any(type(old.get(key)) is not int for key in clocks):
            raise ValueError('resume requires complete integer clocks')
        old_start, old_end = old['window_start_ms'], old['window_end_ms']
        if not old_start <= old['started_ms'] < old_end or not old['started_ms'] <= old['actual_ended_ms'] <= now_ms:
            raise ValueError('inconsistent resume segment clocks')
        if mode == 'scheduled' and (old_start != start or old_end != end):
            raise ValueError('resume cannot change absolute official window')
        if mode == 'operational_canary' and not 60_000 <= old_end - old_start <= 900_000:
            raise ValueError('resume canary exceeds bounded window')
        if 'ended_ms' in old and (type(old['ended_ms']) is not int
                or old['ended_ms'] != min(old['actual_ended_ms'], old_end)):
            raise ValueError('resume canonical end is inconsistent')
        if 'planned_end_ms' in old and old['planned_end_ms'] != old_end:
            raise ValueError('resume planned deadline is inconsistent')
        start, end = old_start, old_end
        gap = {'start_ms': old['actual_ended_ms'], 'end_ms': now_ms,
               'scope': 'all', 'reason': 'between_immutable_segments_no_backfill'}
    status = 'pending' if now_ms < start else 'missed' if now_ms >= end else 'armed'
    return {'status': status, 'window_start_ms': start, 'window_end_ms': end,
            'remaining_ms': max(0, end - max(now_ms, start)), 'mode': mode,
            'announcement_count_eligible': mode == 'scheduled', 'resume_gap': gap}


def _websocket(writer, event, stop, deadline, stats, start_stamp, max_frames):
    from websockets.sync.client import connect
    tokens = [token for market in event['markets'] for token in market['tokens'].values()]
    print_seen, attempts = set(), 0
    gap_start = start_stamp['wall_ns'] // 1_000_000
    while not stop.is_set() and time.monotonic() < deadline and attempts < 5:
        attempts += 1
        connection = 'connection-' + str(attempts)
        try:
            with connect(fill_sources.WS_URL, ssl=ssl.create_default_context(cafile=certifi.where()),
                         proxy=None, open_timeout=5, close_timeout=1, ping_interval=None,
                         compression=None, max_size=2_000_000, max_queue=8) as ws:
                ws.send(json.dumps({'assets_ids': tokens, 'type': 'market'}))
                subscribed = core.stamp(); subscription_ms = subscribed['wall_ns'] // 1_000_000
                writer.row('connections.jsonl', {'event': 'subscribed', 'connection_id': connection,
                    'at': subscribed, 'tokens': tokens, 'requested_snapshot': True})
                writer.row('gaps.jsonl', {'start_ms': gap_start, 'end_ms': subscription_ms,
                    'scope': 'all', 'token_ids': tokens, 'connection_id': connection,
                    'reason': 'subscription_or_reconnect_requires_each_token_full_snapshot'})
                prior_depth, sequence = set(), 0
                next_ping, last_pong = time.monotonic() + 10, time.monotonic()
                while time.monotonic() < deadline and not stop.is_set():
                    if time.monotonic() >= next_ping:
                        ws.send('PING'); next_ping += 10
                    if time.monotonic() - last_pong > 25:
                        raise ValueError('WS application heartbeat missing')
                    try:
                        frame = ws.recv(timeout=min(.5, max(.001, deadline - time.monotonic())))
                    except TimeoutError:
                        continue
                    received = core.stamp(); sequence += 1
                    if stats['frames'] >= max_frames:
                        raise ValueError('WS frame count budget')
                    raw = frame.encode() if isinstance(frame, str) else frame
                    sha = sources.digest(raw)
                    frame_id = connection + ':' + str(sequence) + ':' + sha
                    writer.row('ws-frames.jsonl', {'id': frame_id, 'connection_id': connection,
                        'sequence': sequence, 'received_at': received, 'body_sha256': sha,
                        'bytes': len(raw), 'raw_text': raw.decode('utf-8'), 'read_only': True})
                    stats['frames'] += 1
                    now_ms = received['wall_ns'] // 1_000_000
                    drift = ((now_ms - start_stamp['wall_ns'] // 1_000_000) -
                             (received['monotonic_ns'] - start_stamp['monotonic_ns']) / 1e6)
                    if abs(drift) > 250:
                        raise ValueError('WS wall/monotonic discontinuity')
                    if frame in ('PONG', b'PONG'):
                        last_pong = time.monotonic()
                        writer.row('heartbeats.jsonl', {'received_ms': now_ms, 'available_ms': now_ms + 1,
                            'connection_id': connection, 'source_sha256': sha, 'kind': 'application_pong'})
                        continue
                    if time.monotonic() > deadline:
                        continue
                    events, trades = sources.normalize_ws_frame(core.decode(raw), event, frame_id,
                        received, sha, connection, sequence, subscription_ms, prior_depth)
                    trades, duplicates = fill_sources.novel_prints(trades, print_seen)
                    stats['ambiguous_duplicate_prints'] += duplicates
                    for row in events:
                        writer.row('book-events.jsonl', row)
                    for row in trades:
                        writer.row('trades.jsonl', row)
                    stats['book_events'] += len(events); stats['trades'] += len(trades)
        except Exception as exc:
            error = f'{type(exc).__name__}: {str(exc)[:250]}'
            stats['errors'].append(error); gap_start = time.time_ns() // 1_000_000
            try:
                writer.row('connections.jsonl', {'event': 'disconnected', 'at': core.stamp(),
                    'connection_id': connection, 'error': error})
                writer.row('gaps.jsonl', {'start_ms': gap_start, 'end_ms': gap_start + 1,
                    'scope': 'all', 'token_ids': tokens, 'connection_id': connection,
                    'reason': 'disconnect_invalidates_states_until_verified_resync'})
            except ValueError:
                stop.set()
            if 'storage limit' in error or 'count budget' in error:
                stop.set()
            stop.wait(min(2, max(0, deadline - time.monotonic())))
    if attempts >= 5 and time.monotonic() < deadline and not stop.is_set():
        writer.row('gaps.jsonl', {'start_ms': gap_start,
            'end_ms': time.time_ns() // 1_000_000 + int((deadline - time.monotonic()) * 1000),
            'scope': 'all', 'token_ids': tokens, 'reason': 'reconnect_budget_exhausted'})


def capture_event_window(destination, event, spec):
    if (spec.get('book_interval_seconds', 2) != 2 or spec.get('source_interval_seconds', 5) != 5
            or spec.get('metadata_interval_seconds', 60) != 60):
        raise ValueError('fixed2/5/60second evidence cadence required')
    plan = window_plan(event, spec)
    if plan['status'] != 'armed':
        return {**plan, 'event_id': event['id'], 'capture_started': False,
                'reason': 'worker must start within fixed official window; no long wait or automatic reschedule'}
    if not 1 <= len(event.get('markets', [])) <= 3 or spec.get('max_bytes', MAX_TAPE) != MAX_TAPE:
        raise ValueError('one to three markets and fixed80MB cap required')
    market_ids = {m['id'] for m in event['markets']}
    if len(market_ids) != len(event['markets']):
        raise ValueError('duplicate market')
    for source in event.get('sources', []):
        if not set(source['market_ids']) <= market_ids or not sources.allowed('GET', source['url']):
            raise ValueError('official source mapping outside pinned roster')
    compressed = spec.get('storage_format') == 'gzip-jsonl-v1'
    if compressed:
        if spec.get('max_decoded_bytes') != MAX_DECODED or spec.get('max_ws_frames') != MAX_FRAMES:
            raise ValueError('compressed capture requires explicit600MB decoded and200k frame limits')
    elif spec.get('storage_format') not in (None, 'plain-jsonl-v1'):
        raise ValueError('unsupported storage format')
    max_frames = MAX_FRAMES if compressed else 60_000
    writer = Writer(destination, compress_jsonl=compressed)
    writer.put('selection.json', sources.encode(event)); writer.put('spec.json', sources.encode(spec))
    writer.put('window.json', sources.encode(plan))
    start = core.stamp(); started_ms = start['wall_ns'] // 1_000_000
    deadline = time.monotonic() + max(0, (plan['window_end_ms'] - started_ms) / 1000)
    manifest = {'schema': 'event-window-capture-v2' if compressed else 'event-window-capture-v1',
        'storage_format': 'gzip-jsonl-v1' if compressed else 'plain-jsonl-v1',
        'max_decoded_bytes': MAX_DECODED, 'max_ws_frames': max_frames,
        'status': 'running', 'event_id': event['id'],
        'selection_sha256': sources.digest(sources.encode(event)), 'started_ms': started_ms,
        'window_start_ms': plan['window_start_ms'], 'window_end_ms': plan['window_end_ms'],
        'planned_end_ms': plan['window_end_ms'], 'mode': plan['mode'], 'no_real_trades': True,
        'free_public_only': True, 'max_bytes': MAX_TAPE, 'observations': 0, 'source_polls': 0,
        'official_changes': 0, 'errors': [], 'usable_announcement_windows': 0,
        'ws': {'frames': 0, 'book_events': 0, 'trades': 0, 'ambiguous_duplicate_prints': 0, 'errors': []}}
    if plan['resume_gap']:
        writer.row('gaps.jsonl', plan['resume_gap'])
    client = sources.PublicClient()
    preflight = sources.preflight_event(event, client=client)
    for response in preflight.pop('responses'):
        writer.http(response)
    writer.put('preflight.json', sources.encode(preflight))
    for setting in preflight['markets']:
        writer.row('settings.jsonl', setting)
    stop = threading.Event(); worker = None
    if not preflight['valid']:
        manifest.update(status='blocked_preflight', errors=['at least one frozen market is inactive or changed'])
    else:
        worker = threading.Thread(target=_websocket,
            args=(writer, event, stop, deadline, manifest['ws'], start, max_frames), daemon=True)
        worker.start()
        token_map = {token: m for m in event['markets'] for token in m['tokens'].values()}
        next_books = next_news = time.monotonic(); next_metadata = time.monotonic() + 60
        previous_sources = {}
        active = {m['id']: True for m in event['markets']}
        try:
            while time.monotonic() < deadline and not stop.is_set():
                if time.monotonic() >= next_books:
                    response = client.request('rest-books', 'POST', core.BOOKS_URL,
                                               [{'token_id': t} for t in token_map])
                    writer.http(response)
                    raw_books = response['data'] if isinstance(response['data'], list) else []
                    by_token = {b.get('asset_id'): b for b in raw_books if isinstance(b, dict)}
                    for token, market in token_map.items():
                        book = reward_sources.normalize_poly_book(by_token.get(token, {}), response['receipt'], market, token)
                        book.update(available_ms=book['received_ms'] + 1, min_order_size_unit='USDC',
                            clock_mode='live_receipt', quote_received_ms=book['received_ms'],
                            depth_received_ms=book['received_ms'], market_active=active[market['id']])
                        if not active[market['id']] or time.monotonic() > deadline:
                            book.update(valid=False, error='inactive_market_or_deadline')
                        drift = ((book['received_ms'] - started_ms) -
                            (book['received_monotonic_ns'] - start['monotonic_ns']) / 1e6)
                        if abs(drift) > 250:
                            book.update(valid=False, error='wall_monotonic_clock_discontinuity')
                        checkpoint = {**book, 'id': 'rest-' + str(manifest['observations']),
                            'kind': 'rest_snapshot', 'request_started_ms': book['request_start_ms'],
                            'independent': True, 'connection_id': None}
                        writer.row('checkpoints.jsonl', checkpoint)
                        # REST remains a separately labelled diagnostic; shared
                        # reconstruction owns whether a checkpoint repairs WS.
                        writer.row('observations.jsonl', {**book, 'source_kind': 'rest_checkpoint'})
                        manifest['observations'] += 1
                    next_books += 2
                    if next_books < time.monotonic():
                        writer.row('gaps.jsonl', {'start_ms': response['receipt']['requested_at']['wall_ns'] // 1_000_000,
                            'end_ms': time.time_ns() // 1_000_000, 'scope': 'rest', 'reason': 'REST cadence missed; no catch-up'})
                        next_books = time.monotonic() + 2
                if time.monotonic() >= next_news and time.monotonic() < deadline:
                    for source in event.get('sources', []):
                        response = client.request(source['id'], 'GET', source['url']); writer.http(response)
                        try:
                            row, change = sources.official_observation(source, response, previous_sources.get(source['id']))
                        except (ValueError, KeyError, TypeError) as exc:
                            row, change = {'source_id': source['id'], 'valid': False,
                                'received_ms': response['receipt']['received_at']['wall_ns'] // 1_000_000,
                                'error': str(exc)[:300]}, None
                        if time.monotonic() > deadline:
                            change = None; row.update(valid=False, error='source_completed_after_deadline')
                        writer.row('news.jsonl', row); manifest['source_polls'] += 1
                        if row.get('valid') and row.get('classification') not in ('same_generation_revision', 'issuance_rollback', 'generation_rollback'):
                            previous_sources[source['id']] = row
                        if change:
                            writer.row('events.jsonl', change); manifest['official_changes'] += 1
                    next_news += 5
                    if next_news < time.monotonic():
                        next_news = time.monotonic() + 5
                if time.monotonic() >= next_metadata and time.monotonic() < deadline:
                    refresh = sources.preflight_event(event, client=client)
                    for response in refresh['responses']:
                        writer.http(response)
                    for setting in refresh['markets']:
                        writer.row('settings.jsonl', setting); active[setting['market_id']] = setting['valid']
                    next_metadata += 60
                stop.wait(max(0, min(.1, deadline - time.monotonic(), next_books - time.monotonic(), next_news - time.monotonic())))
            manifest['status'] = 'completed' if not stop.is_set() else 'failed'
        except Exception as exc:
            manifest.update(status='failed'); manifest['errors'].append(f'{type(exc).__name__}: {str(exc)[:300]}')
        finally:
            stop.set(); worker.join(timeout=8)
    client.close()
    if worker and worker.is_alive():
        raise RuntimeError('WS worker did not stop; segment unsealed')
    writer.close()
    end = core.stamp(); manifest['actual_ended_ms'] = end['wall_ns'] // 1_000_000
    manifest['ended_ms'] = min(manifest['actual_ended_ms'], plan['window_end_ms'])
    manifest['activity_status'] = 'public_prints_observed' if manifest['ws']['trades'] else 'no_public_prints_observed'
    manifest['announcement_status'] = 'official_change_observed_requires_window_quality_audit' if manifest['official_changes'] else 'no_verified_announcement_in_window'
    manifest['files'] = [{'path': str(p.relative_to(writer.root)), 'bytes': p.stat().st_size,
        'sha256': sources.digest(p.read_bytes()), **writer.logical_metadata(str(p.relative_to(writer.root)))}
        for p in sorted(writer.root.rglob('*')) if p.is_file()]
    manifest['bytes_before_manifest'] = writer.used
    manifest['decoded_bytes_before_manifest'] = writer.decoded_used
    writer.put('manifest.json', sources.encode(manifest), control=True)
    return manifest


def _logical_rows(raw, item, remaining):
    """CRC-verified bounded concatenated gzip members; no partial success."""
    compressed = item.get('compression') == 'gzip'
    if item.get('compression') not in (None, 'gzip'):
        raise ValueError('unsupported manifest compression')
    expected = item.get('decoded_bytes', len(raw))
    if type(expected) is not int or expected < 0 or expected > remaining:
        raise ValueError('decoded storage limit or invalid size')
    stream = gzip.GzipFile(fileobj=io.BytesIO(raw), mode='rb') if compressed else io.BytesIO(raw)
    count, rows, pending, sha = 0, 0, b'', hashlib.sha256()
    try:
        while True:
            part = stream.read(min(CHUNK_BYTES, expected - count + 1))
            if not part:
                break
            count += len(part)
            if count > expected or count > remaining:
                raise ValueError('decoded storage limit or manifest size mismatch')
            sha.update(part); pending += part
            while b'\n' in pending:
                line, pending = pending.split(b'\n', 1)
                if len(line) + 1 > MAX_LINE:
                    raise ValueError('JSONL line decoded limit reached')
                rows += 1
                yield line
            if len(pending) > MAX_LINE:
                raise ValueError('JSONL line decoded limit reached')
    except (OSError, EOFError, zlib.error) as exc:
        raise ValueError('invalid or truncated gzip evidence') from exc
    finally:
        stream.close()
    if pending or count != expected:
        raise ValueError('incomplete JSONL or decoded size mismatch')
    if compressed and (sha.hexdigest() != item.get('decoded_sha256') or rows != item.get('rows')):
        raise ValueError('decoded hash or row count mismatch')


def load_capture(path):
    root = pendulum._no_symlink(path)
    manifest = core.decode(pendulum._read_bytes(root / 'manifest.json', RESERVE))
    if manifest.get('schema') not in ('event-window-capture-v1', 'event-window-capture-v2') or pendulum._tree_bytes(root) > MAX_TAPE:
        raise ValueError('invalid or over-budget event tape')
    files, data, logical_seen, decoded_total = {}, {}, set(), 0
    inventory_paths = [item['path'] for item in manifest['files']]
    actual_paths = {str(p.relative_to(root)) for p in root.rglob('*') if p.is_file()}
    if len(set(inventory_paths)) != len(inventory_paths) or actual_paths != set(inventory_paths) | {'manifest.json'}:
        raise ValueError('file roster does not match sealed tape')
    parsed = {'events.jsonl', 'news.jsonl', 'trades.jsonl', 'book-events.jsonl', 'observations.jsonl',
              'gaps.jsonl', 'settings.jsonl', 'checkpoints.jsonl', 'heartbeats.jsonl', 'connections.jsonl'}
    for item in manifest['files']:
        logical = item.get('logical_path', item['path'])
        if item.get('compression') and (not item['path'].endswith('.jsonl.gz')
                or logical != item['path'][:-3]):
            raise ValueError('invalid compressed logical path')
        if logical in logical_seen or item['path'] in files:
            raise ValueError('duplicate logical evidence path')
        logical_seen.add(logical); files[item['path']] = True
        raw = pendulum._read_bytes(pendulum._safe_path(root, item['path']), MAX_TAPE,
            expected_size=item['bytes'], expected_sha=item['sha256'])
        if logical.endswith('.jsonl'):
            rows = []
            for line in _logical_rows(raw, item, MAX_DECODED - decoded_total):
                if logical in parsed:
                    rows.append(core.decode(line))
            if logical in parsed:
                data[logical] = rows
            decoded_total += item.get('decoded_bytes', len(raw))
        else:
            decoded_total += len(raw)
            if decoded_total > MAX_DECODED:
                raise ValueError('total decoded storage limit reached')
            if logical == 'selection.json':
                data[logical] = raw
    if 'decoded_bytes_before_manifest' in manifest and decoded_total != manifest['decoded_bytes_before_manifest']:
        raise ValueError('aggregate decoded byte count mismatch')
    event = core.decode(data['selection.json'])
    if sources.digest(data['selection.json']) != manifest['selection_sha256']:
        raise ValueError('event selection hash mismatch')
    def rows(name):
        return data.get(name, [])
    trades, duplicate_count = fill_sources.deduplicate_trades(rows('trades.jsonl'))
    return {'markets': event['markets'], 'events': rows('events.jsonl'), 'news': rows('news.jsonl'),
        'trades': trades, 'book_events': rows('book-events.jsonl'), 'observations': rows('observations.jsonl'),
        'gaps': rows('gaps.jsonl'), 'settings': rows('settings.jsonl'), 'checkpoints': rows('checkpoints.jsonl'),
        'heartbeats': rows('heartbeats.jsonl'), 'connections': rows('connections.jsonl'), 'manifest': manifest,
        'start_ms': manifest['started_ms'], 'end_ms': manifest['ended_ms'], 'duplicate_trade_rows': duplicate_count,
        'coverage_verified': False, 'usable_announcement_windows': 0}
