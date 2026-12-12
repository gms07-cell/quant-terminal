"""Bounded collection with terminal WebSocket failure isolated from REST/news.

Each HTTP feed has an independent client and schedule. Original network clocks
and recorder admission clocks are retained separately. There is no order client.
"""
from __future__ import annotations

import json
import queue
import ssl
import threading
import time
from datetime import timezone
from email.utils import parsedate_to_datetime
import certifi

from . import acquisition_sources as core, event_sources as market_sources
from . import fill_sources, reward_sources, window_tape

CAPTURE_SPEC = {
    'schema': 'prediction-lab/announcement-window-capture-v4',
    'ws_exhaustion_policy': 'disable_ws_keep_independent_rest_and_news',
    'mode': 'first_validated_primary_bracket_exclusion',
    'lead_seconds': 900, 'post_seconds': 1800,
    'discovery_seconds': 5400, 'absolute_seconds': 7200,
    'book_interval_seconds': 2, 'source_interval_seconds': 5,
    'comparison_interval_seconds': 60, 'metadata_interval_seconds': 45,
    'heartbeat_seconds': 10, 'heartbeat_timeout_seconds': 25,
    'custom_feature_enabled': True, 'max_reconnect_attempts': 8,
    'max_markets': 3, 'max_ws_frames': 3000000,
    'max_physical_bytes': 768000000, 'max_decoded_bytes': 4000000000,
    'real_orders': 0, 'paid_services': False,
}


CANARY_SPEC = {**CAPTURE_SPEC, 'mode': 'readiness_only', 'lead_seconds': 0, 'post_seconds': 0,
               'discovery_seconds': 60, 'absolute_seconds': 60}


def validate(spec, selection):
    from . import window3_sources
    if spec not in (CAPTURE_SPEC, CANARY_SPEC):
        raise ValueError('Capture differs from frozen v4 failure-isolation design')
    if not 1 <= len(selection.get('markets', [])) <= 3 or len(selection.get('sources', [])) != 1:
        raise ValueError('One source mapping and one to three exact markets required')
    ids = {str(m['id']) for m in selection['markets']}
    tokens = [str(t) for m in selection['markets'] for t in m['tokens'].values()]
    if len(ids) != len(selection['markets']) or len(tokens) != len(set(tokens)):
        raise ValueError('Duplicate market or token identity')
    source = selection['sources'][0]
    window3_sources.validate_source(source)
    if set(map(str, source['market_ids'])) != ids:
        raise ValueError('Source/market mapping differs')
    feeds = window3_sources.feed_specs(source)
    expected = {'awc_json': 5, 'awc_raw': 5, 'noaa_tgftp': 60}
    if {feed['id']: feed['poll_interval_seconds'] for feed in feeds} != expected:
        raise ValueError('Unreviewed source cadence or provider set')
    return spec


def eligible(candidate, at, start, absolute_end, selected):
    return (selected is None and candidate.get('original_source_verified') is True
            and candidate.get('is_correction') is False and candidate.get('is_backfill') is False
            and candidate.get('capture_trigger_eligible') is True
            and bool(candidate.get('newly_excluded_market_ids')) and bool(candidate.get('signals'))
            and at >= start + 900000 and at <= start + 5400000
            and at + 1800000 <= absolute_end)


def selected_event(candidate, at):
    return {**candidate, 'id': 'observed-' + candidate['report_id'],
            'announcement_ms': at, 'source_available_ms': at, 'available_ms': at,
            'source_time_basis': 'local_recorder_availability',
            'global_first_publication_verified': False,
            'selected_window_start_ms': at - 900000, 'selected_window_end_ms': at + 1800000,
            'selection_policy': 'first_validated_primary_bracket_exclusion_after_15min_lead'}


def book_batch_index(response, tokens):
    """An ambiguous batch supplies no executable sample for any outcome."""
    values = response.get('data')
    if not isinstance(values, list) or any(not isinstance(v, dict) for v in values):
        return {}, 'book_batch_identity_invalid'
    identities = [str(v.get('asset_id')) for v in values]
    if len(identities) != len(set(identities)) or set(identities) != set(tokens):
        return {}, 'book_batch_identity_invalid'
    return dict(zip(identities, values)), None


def retry_delay(response):
    receipt = response.get('receipt', {})
    if receipt.get('status') not in (429, 503):
        return 0
    value = next((v for k, v in receipt.get('headers', {}).items() if k.lower() == 'retry-after'), None)
    try:
        delay = int(value)
    except (ValueError, TypeError):
        try:
            stamp = parsedate_to_datetime(value)
            if stamp.tzinfo is None:
                stamp = stamp.replace(tzinfo=timezone.utc)
            delay = stamp.timestamp() - receipt['received_at']['wall_ns']/1e9
        except (ValueError, TypeError, KeyError, OverflowError):
            delay = 60
    return max(60, delay)


def _websocket(tape, selection, stop, control, stats):
    from websockets.sync.client import connect
    from .window3_wire import StreamHealth
    health = StreamHealth(selection)
    tokens = [str(t) for m in selection['markets'] for t in m['tokens'].values()]
    attempts = 0
    gap_start = control['started_ms']
    stats.update(attempts=0, permanently_disabled=False, status='starting')
    while not stop.is_set() and time.monotonic() < control['end_mono'] and attempts < 8:
        attempts += 1
        stats.update(attempts=attempts, status='connecting')
        connection = 'connection-' + str(attempts)
        try:
            with connect(fill_sources.WS_URL, ssl=ssl.create_default_context(cafile=certifi.where()),
                         proxy=None, open_timeout=5, close_timeout=1, ping_interval=None,
                         compression=None, max_size=4000000, max_queue=8) as ws:
                ws.send(json.dumps({'assets_ids': tokens, 'type': 'market', 'custom_feature_enabled': True}))
                stamp = core.stamp()
                subscribed = stamp['wall_ns'] // 1000000
                stats['status'] = 'subscribed'
                tape.row('connections', {'event': 'subscribed', 'connection_id': connection,
                         'at': stamp, 'tokens': tokens, 'custom_feature_enabled': True})
                tape.row('gaps', {'start_ms': gap_start, 'end_ms': subscribed, 'scope': 'all',
                         'token_ids': tokens, 'connection_id': connection,
                         'reason': 'subscription_requires_fresh_full_snapshots'})
                sequence = 0
                next_ping = time.monotonic() + 10
                last_pong = time.monotonic()
                while not stop.is_set() and time.monotonic() < control['end_mono']:
                    if time.monotonic() >= next_ping:
                        ws.send('PING')
                        next_ping = time.monotonic() + 10
                    if time.monotonic() - last_pong > 25:
                        raise ValueError('WS application heartbeat missing')
                    try:
                        frame = ws.recv(timeout=min(.5, max(.001, control['end_mono'] - time.monotonic())))
                    except TimeoutError:
                        continue
                    received = core.stamp()
                    sequence += 1
                    raw = frame.encode() if isinstance(frame, str) else frame
                    digest = market_sources.digest(raw)
                    tape.row('ws_frames', {'id': f'{connection}:{sequence}:{digest}',
                             'connection_id': connection, 'frame_sequence': sequence,
                             'network_received_at': received, 'subscription_started_ms': subscribed,
                             'body_sha256': digest, 'bytes': len(raw), 'raw_text': raw.decode('utf-8'),
                             'read_only': True})
                    stats['frames'] += 1
                    if raw == b'PONG':
                        last_pong = time.monotonic()
                    result = health.consume(raw.decode('utf-8'), received, connection, sequence, subscribed)
                    if result.get('resync_required'):
                        tape.row('stream_health', {**result, 'connection_id': connection, 'at': received})
                        stats['resync_requests'] = stats.get('resync_requests', 0) + 1
                        raise ValueError('Book integrity requires fresh subscription: ' + str(result.get('reasons'))[:180])
        except Exception as exc:
            error = type(exc).__name__ + ': ' + str(exc)[:250]
            stats['errors'].append(error)
            gap_start = time.time_ns() // 1000000
            try:
                tape.row('connections', {'event': 'disconnected', 'connection_id': connection,
                         'at': core.stamp(), 'error': error})
                tape.row('gaps', {'start_ms': gap_start, 'end_ms': gap_start + 1, 'scope': 'all',
                         'token_ids': tokens, 'reason': 'disconnect_requires_verified_resync'})
            except Exception:
                stop.set()
            if isinstance(exc, window_tape.TapeError):
                stop.set()
            stop.wait(min(2, max(0, control['end_mono'] - time.monotonic())))
    # Reaching the ordinary deadline on the eighth healthy connection is not
    # an exhausted recovery budget. A disabled stream never stops healthy HTTP
    # workers, but inability to retain its gap is a shared fatal storage error.
    if attempts >= 8 and not stop.is_set() and time.monotonic() < control['end_mono']:
        stamp = core.stamp()
        disabled_at = stamp['wall_ns'] // 1000000
        reason = 'websocket_reconnect_budget_exhausted'
        stats['errors'].append('Reconnect attempt budget exhausted; WebSocket disabled')
        stats.update(status='permanently_disabled', permanently_disabled=True,
            disabled_at_ms=disabled_at, permanent_gap_start_ms=gap_start,
            disabled_reason=reason, websocket_execution_ready=False)
        try:
            tape.row('connections', {'event': 'permanently_disabled', 'at': stamp,
                'connection_id': connection, 'attempts': attempts, 'reason': reason,
                'independent_rest_news_continue': True})
            tape.row('gaps', {'start_ms': gap_start, 'end_ms': disabled_at,
                'scope': 'all', 'token_ids': tokens, 'reason': reason,
                'terminal': True, 'open_ended': True,
                'end_basis': 'last_observed_endpoint_not_recovery'})
        except Exception as exc:
            stats['errors'].append('Terminal WS gap retention failed: ' + type(exc).__name__ + ': ' + str(exc)[:200])
            stop.set()
    elif not stats.get('permanently_disabled'):
        stats['status'] = 'stopped'


def _close_disabled_stream_gap(tape, selection, stats, ended_ms):
    """Close an actually observed unavailable interval, never a projected one."""
    if not stats.get('permanently_disabled'):
        return
    start = stats['permanent_gap_start_ms']
    if ended_ms < start:
        raise ValueError('Permanent stream gap endpoint precedes its start')
    tokens = [str(t) for market in selection['markets'] for t in market['tokens'].values()]
    tape.row('gaps', {'start_ms': start, 'end_ms': ended_ms, 'scope': 'all',
        'token_ids': tokens, 'reason': stats['disabled_reason'], 'terminal': True,
        'open_ended': False, 'end_basis': 'capture_ended_without_stream_recovery'})
    stats.update(permanent_gap_end_ms=ended_ms,
                 independent_rest_news_continued_ms=max(0, ended_ms-stats['disabled_at_ms']),
                 websocket_execution_ready=False)


def _poll_worker(name, interval, request, client, inbox, stop, control, errors, initial_delay=0):
    """One in-flight call per feed. Slow feeds cannot block unrelated requests."""
    next_due = time.monotonic() + initial_delay
    try:
        while not stop.is_set() and time.monotonic() < control['end_mono']:
            if stop.wait(max(0, min(next_due - time.monotonic(), control['end_mono'] - time.monotonic()))):
                break
            if time.monotonic() >= control['end_mono']:
                break
            result = request(client)
            # Queue admission is bounded, and the original network timestamp survives.
            inbox.put((name, result), timeout=2)
            next_due += interval
            if next_due < time.monotonic():
                next_due = time.monotonic() + interval
            next_due = max(next_due, time.monotonic() + retry_delay(result))
    except Exception as exc:
        errors.append(name + ': ' + type(exc).__name__ + ': ' + str(exc)[:250])
        stop.set()
    finally:
        client.close()


def capture(destination, selection, spec, progress=None):
    from . import window3_sources
    validate(spec, selection)
    started = core.stamp()
    start = started['wall_ns'] // 1000000
    absolute_end = start + spec['absolute_seconds'] * 1000
    control = {'started_ms': start, 'end_mono': time.monotonic() + spec['absolute_seconds']}
    tape = window_tape.WindowTapeWriter(destination, metadata={'selection': selection, 'spec': spec},
        deadline_ms=absolute_end, limits={'max_duration_ms': spec['absolute_seconds'] * 1000, 'max_ws_frames': 3000000})
    summary = {'status': 'running', 'started_ms': start, 'absolute_end_ms': absolute_end,
        'selected_event': None, 'book_views': 0, 'source_polls': 0, 'source_feed_polls': {},
        'invalid_book_views': 0, 'two_sided_book_views': 0,
        'source_feed_failures': {}, 'primary_status': 'awaiting_baseline',
        'original_updates': 0, 'no_signal_updates': 0, 'informative_updates': 0,
        'errors': [], 'ws': {'frames': 0, 'errors': []}, 'real_orders': 0,
        'paid_services': False, 'coverage_verified': False}
    stop = threading.Event()
    workers = []
    inbox = queue.Queue(maxsize=32)
    source = selection['sources'][0]
    tracker = window3_sources.ComparisonTracker(source)
    token_map = {str(t): m for m in selection['markets'] for t in m['tokens'].values()}
    preflight_client = market_sources.PublicClient()

    def launch(name, interval, request, client, initial_delay=0):
        thread = threading.Thread(target=_poll_worker,
            args=(name, interval, request, client, inbox, stop, control, summary['errors'], initial_delay), daemon=True)
        workers.append(thread)
        thread.start()

    def consume(name, value):
        if name == 'metadata':
            for response in value['responses']:
                tape.http(response)
            for settings in value['markets']:
                tape.row('settings', settings)
            return
        tape.http(value)
        if name == 'books':
            indexed, batch_error = book_batch_index(value, token_map)
            for token, market in token_map.items():
                book = reward_sources.normalize_poly_book(indexed.get(token, {}), value['receipt'], market, token)
                if batch_error:
                    book.update(valid=False, quote_available=False, error=batch_error)
                book.update(id='rest-' + str(summary['book_views']), kind='rest_snapshot', independent=True,
                    request_started_ms=book['request_start_ms'], network_received_ms=book['received_ms'],
                    clock_mode='live_receipt', min_order_size_unit='shares')
                tape.row('checkpoints', book)
                summary['book_views'] += 1
                summary['invalid_book_views'] += int(book.get('valid') is not True)
                summary['two_sided_book_views'] += int(book.get('valid') is True and book.get('quote_available') is True)
            return
        outcome = tracker.observe(name, value)
        tape.row('source_observations', {'provider_id': name,
            'response_sha256': value['receipt']['body_sha256'], 'state': outcome['state'],
            'comparison_rows': outcome['comparison_rows'], 'errors': outcome['errors']})
        summary['source_polls'] += 1
        summary['source_feed_polls'][name] = summary['source_feed_polls'].get(name, 0) + 1
        state = outcome['state']
        summary['primary_status'] = state.get('primary_status')
        summary['latest_primary_high'] = (state.get('primary') or {}).get('known_max')
        summary['source_feed_failures'] = {p: v.get('failures', 0) for p, v in state.get('feeds', {}).items()}
        for candidate in outcome['candidates']:
            record = tape.row('source_candidates', candidate)
            at = record['recorded_at']['wall_ns'] // 1000000 + 1
            if candidate.get('original_source_verified') and not candidate.get('is_correction'):
                summary['original_updates'] += 1
            summary['informative_updates' if candidate.get('newly_excluded_market_ids') else 'no_signal_updates'] += 1
            if spec['mode'] != 'readiness_only' and eligible(candidate, at, start, absolute_end, summary['selected_event']):
                event = selected_event(candidate, at)
                tape.row('selected_event', event)
                summary['selected_event'] = event
                control['end_mono'] = min(control['end_mono'], time.monotonic() +
                    max(0, (event['selected_window_end_ms'] - time.time_ns() // 1000000) / 1000))

    try:
        preflight = market_sources.preflight_event(selection, client=preflight_client)
        consume('metadata', preflight)
        tape.row('preflight', {k: v for k, v in preflight.items() if k != 'responses'})
        if not preflight['valid']:
            raise ValueError('Frozen market preflight failed')
        ws = threading.Thread(target=_websocket,
            args=(tape, selection, stop, control, summary['ws']), daemon=True)
        workers.append(ws)
        ws.start()
        launch('books', 2, lambda c: c.request('rest-books', 'POST', core.BOOKS_URL,
            [{'token_id': t} for t in token_map]), market_sources.PublicClient())
        launch('metadata', 45, lambda c: market_sources.preflight_event(selection, client=c),
               market_sources.PublicClient(), initial_delay=45)
        for feed in window3_sources.feed_specs(source):
            launch(feed['id'], feed['poll_interval_seconds'],
                   lambda c, f=feed: c.request(f['id'], 'GET', f['url']), window3_sources.Window3PublicClient())
        next_progress = time.monotonic()
        while not stop.is_set() and time.monotonic() < control['end_mono']:
            if summary['selected_event'] is None and time.time_ns() // 1000000 >= start + spec['discovery_seconds'] * 1000:
                break
            try:
                name, value = inbox.get(timeout=.1)
                consume(name, value)
            except queue.Empty:
                pass
            if time.monotonic() >= next_progress:
                if progress:
                    progress(dict(summary, observed_at_utc=core.stamp()['utc'], queue_depth=inbox.qsize()))
                tape.flush()
                next_progress = time.monotonic() + 30
        summary['status'] = 'failed' if stop.is_set() else ('completed' if summary['selected_event'] else 'no_event')
        summary['canary_only'] = spec['mode'] == 'readiness_only'
    except Exception as exc:
        summary['status'] = 'failed'
        summary['errors'].append(type(exc).__name__ + ': ' + str(exc)[:500])
    finally:
        stop.set()
        for worker in workers:
            worker.join(timeout=12)
        preflight_client.close()
    if any(worker.is_alive() for worker in workers):
        raise RuntimeError('Capture worker did not stop; retained unsealed tail')
    if summary['errors'] or tape.failure:
        summary['status'] = 'failed'
    # In-flight calls completed during shutdown are retained as tail evidence.
    # They cannot create a selected event beyond the fixed selection deadline.
    while not inbox.empty():
        name, value = inbox.get_nowait()
        responses = value['responses'] if name == 'metadata' else [value]
        try:
            for response in responses:
                tape.http(response)
            tape.row('shutdown_tail', {'feed': name, 'reason': 'received_after_capture_loop_no_decision_use'})
        except window_tape.TapeError as exc:
            summary['status'] = 'failed'
            summary['shutdown_tail_unretained_responses'] = summary.get('shutdown_tail_unretained_responses', 0) + len(responses)
            if 'shutdown_tail_error' not in summary:
                summary['shutdown_tail_error'] = str(exc)[:250]
    summary['ended_ms'] = time.time_ns() // 1000000
    try:
        _close_disabled_stream_gap(tape, selection, summary['ws'], summary['ended_ms'])
    except Exception as exc:
        summary['status'] = 'failed'
        summary['errors'].append('Terminal WS gap closure failed: ' + type(exc).__name__ + ': ' + str(exc)[:250])
    event = summary['selected_event']
    summary['full_45minute_time_span'] = bool(event and start <= event['selected_window_start_ms']
        and summary['ended_ms'] >= event['selected_window_end_ms'] and summary['status'] == 'completed')
    if event and not summary['full_45minute_time_span']:
        summary['status'] = 'failed'
    manifest = tape.seal(summary['status'], summary=summary)
    if progress:
        progress(summary)
    return {'summary': summary, 'manifest': manifest}
