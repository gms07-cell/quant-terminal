"""Fixed-window, read-only prediction collection and local launchd supervision.

The worker uses frozen source, never submits orders, retains all admitted samples
and counts absent slots against an immutable schedule. Live status is a checkpoint;
the verify command reconstructs it from checksummed durable evidence.
"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone
import fcntl
import hashlib
import importlib.metadata
import importlib.util
import json
import math
import os
from pathlib import Path
import plistlib
import queue
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import types

from . import acquisition_sources as sources
from . import acquisition_store as storage

POOL = Path('output/prediction-collection')
POOL_CAP = 768_000_000
EVIDENCE_CAP = 752_000_000
DISK_FLOOR = 5_000_000_000
SOURCE_FILES = ('acquisition.py', 'acquisition_sources.py', 'acquisition_store.py')
INTERVALS = {'books': 2_000_000_000, 'source': 15_000_000_000, 'metadata': 600_000_000_000}
ID = re.compile(r'[A-Za-z0-9_-]{1,100}\Z')
SCHEMA = 'prediction-lab/reliability-trial-v1'


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def utc(ns):
    return datetime.fromtimestamp(ns / 1e9, timezone.utc).isoformat()


def atomic(path, value):
    path = storage._path(path)
    raw = encode(value)
    if len(raw) > 2_000_000:
        raise ValueError('control metadata bound')
    temp = path.with_name(path.name + '.tmp')
    fd = storage._open(temp, os.O_CREAT | os.O_TRUNC | os.O_WRONLY)
    with os.fdopen(fd, 'wb') as output:
        output.write(raw); output.flush(); os.fsync(output.fileno())
    os.replace(temp, path)
    storage._sync_directory(path.parent)


def read(path):
    return sources.decode(storage._read(path, 2_000_000))


def folder(root, identifier):
    if not isinstance(identifier, str) or not ID.fullmatch(identifier):
        raise ValueError('invalid collection id')
    return storage._path(Path(root) / POOL / identifier)


def expected_slots(start_ns, end_ns, interval_ns, now_ns):
    if any(type(x) is not int for x in (start_ns, end_ns, interval_ns, now_ns)):
        raise ValueError('integer schedule required')
    if end_ns <= start_ns or interval_ns <= 0:
        raise ValueError('invalid schedule')
    elapsed = max(0, min(now_ns, end_ns) - start_ns)
    result = elapsed // interval_ns
    if now_ns >= end_ns and (end_ns - start_ns) % interval_ns:
        result += 1
    return result


class Coverage:
    """Pair actual stored frames with post-fsync acknowledgements.

    The ack can be stored later; its timestamp is the measured upper bound on
    raw-frame durability, read only AFTER append/fsync returned. No counter can
    qualify a missing or differently hashed sample.
    """
    def __init__(self, manifest):
        self.manifest = manifest
        self.pending = {}
        self.success = {s: set() for s in manifest['intervals_ns']}
        self.attempted = {s: set() for s in manifest['intervals_ns']}
        self.errors = Counter()
        self.empty_sides = 0
        self.source_changes = 0
        self.clock_gaps = 0
        self.starts = 0
        self.last_slot = {s: -1 for s in manifest['intervals_ns']}
        self.last_forecast = manifest.get('initial_forecast')
        initial = manifest.get('initial_roster')
        self.rosters = {initial['target_date']: initial} if initial else {}
        # A trial start is not a new metadata receipt. Await a recorded live refresh.
        self.last_roster_time = {initial['target_date']: 0} if initial else {}

    def ingest(self, frame):
        row = frame['record']
        kind = row.get('kind')
        if kind == 'worker_start':
            self.starts += 1
        elif kind == 'clock_gap':
            self.clock_gaps += 1
        elif kind == 'source_change':
            self.source_changes += 1
        elif kind == 'sample':
            stream, slot = row.get('stream'), row.get('slot')
            if stream not in self.success or type(slot) is not int or slot < 0:
                raise ValueError('invalid sample slot')
            self.last_slot[stream] = max(self.last_slot[stream], slot)
            self.attempted[stream].add(slot)
            self.pending[row['id']] = (row, frame['sequence'], frame['frame_sha256'])
            if len(self.pending) > 1000:
                # Missing acks remain failed; do not let a corrupt stream grow memory.
                self.pending.pop(next(iter(self.pending)))
        elif kind == 'sample_commit':
            pending = self.pending.pop(row.get('sample_id'), None)
            if pending is None:
                self.errors['orphan_commit'] += 1
                return
            sample, sequence, frame_hash = pending
            stream, slot = sample['stream'], sample['slot']
            if row.get('sample_sequence') != sequence or row.get('sample_frame_sha256') != frame_hash:
                self.errors['commit_reference_mismatch'] += 1
                return
            m = self.manifest
            start = m['start_ns'] + slot * m['intervals_ns'][stream]
            end = min(m['end_ns'], start + m['intervals_ns'][stream])
            moments = [sample.get('requested_ns'), sample.get('received_ns'),
                       sample.get('available_ns'), row.get('committed_ns')]
            semantic_source_ok = True
            if stream == 'source' and isinstance(sample.get('forecast'),dict):
                semantic_source_ok = sources.classify_forecast(self.last_forecast,sample['forecast'])['classification'] not in (
                    'generation_rollback','issuance_rollback','same_generation_revision')
            timing = (all(type(x) is int for x in moments) and start < end
                      and start <= moments[0] <= moments[1] <= moments[2] <= moments[3] < end
                      and sample.get('clock_consistent') is True)
            if sample.get('valid') is True and timing and semantic_source_ok:
                self.success[stream].add(slot)
                if stream == 'books':
                    self.empty_sides += sample.get('empty_sides', 0)
            else:
                self.errors[str(sample.get('error') or 'late_or_clock_uncertain')[:180]] += 1
            # Preserve causally received context even when it arrived late for the slot.
            if sample.get('valid') is True and sample.get('clock_consistent') is True:
                if stream == 'source' and isinstance(sample.get('forecast'), dict) and semantic_source_ok:
                    self.last_forecast = sample['forecast']
                if stream == 'metadata' and isinstance(sample.get('roster'), dict):
                    target = sample['roster']['target_date']
                    self.rosters[target] = sample['roster']
                    self.last_roster_time[target] = sample['available_ns']
            elif stream == 'metadata' and sample.get('receipt',{}).get('status') == 200:
                target = sample.get('target_date')
                if target in self.rosters:
                    self.rosters[target] = {**self.rosters[target], 'quarantined': True}

    def report(self, now_ns):
        m = self.manifest
        result = {}
        for stream, interval in m['intervals_ns'].items():
            expected = expected_slots(m['start_ns'], m['end_ns'], interval, now_ns)
            valid = sum(slot < expected for slot in self.success[stream])
            attempted = sum(slot < expected for slot in self.attempted[stream])
            result[stream] = {'expected_completed_slots': expected, 'on_time_valid_slots': valid,
                              'attempted_slots': attempted, 'missed_or_invalid_slots': expected - valid,
                              'coverage_fraction': valid / expected if expected else None,
                              'interval_seconds': interval / 1e9}
        complete = now_ns >= m['end_ns']
        passed = complete and self.clock_gaps == 0 and all(
            result[s]['coverage_fraction'] is not None and result[s]['coverage_fraction'] >= .99
            for s in ('books', 'source'))
        return {'streams': result, 'window_complete': complete,
                'seventy_two_hour_test': m['duration_seconds'] == 259200,
                'reliability_gate_passed': passed,
                'full_72_hour_gate_passed': passed and m['duration_seconds'] == 259200,
                'worker_starts': self.starts, 'clock_discontinuities': self.clock_gaps,
                'source_change_candidates': self.source_changes, 'qualifying_news_events': 0,
                'valid_empty_book_sides_observed': self.empty_sides,
                'errors': dict(self.errors.most_common(20)),
                'denominator': 'Every completed fixed UTC slot, including downtime; no backfill',
                'commit_semantics': 'Upper bound read after raw fsync, retained in a separate acknowledged frame',
                'actual_fills': 0, 'real_orders': 0}


def coverage(manifest, records, now_ns):
    state = Coverage(manifest)
    for frame in records:
        state.ingest(frame)
    return state.report(now_ns)


def verify_manifest(path):
    raw = storage._read(path/'manifest.json',2_000_000)
    if sha(raw) != storage._read(path/'manifest.sha256',100).decode().strip():
        raise ValueError('frozen trial manifest changed')
    manifest = sources.decode(raw)
    if manifest.get('schema') != SCHEMA or manifest.get('intervals_ns') != INTERVALS:
        raise ValueError('unknown collection schedule')
    if (type(manifest.get('start_ns')) is not int or type(manifest.get('end_ns')) is not int
            or manifest['end_ns'] - manifest['start_ns'] != manifest['duration_seconds'] * 1_000_000_000
            or not 60 <= manifest['duration_seconds'] <= 259200):
        raise ValueError('invalid fixed trial deadline')
    if set(manifest.get('source_hashes', {})) != set(SOURCE_FILES):
        raise ValueError('incomplete frozen collector source')
    for name, digest in manifest['source_hashes'].items():
        if sha(storage._read(path / 'source' / name, 500_000)) != digest:
            raise ValueError('frozen collector changed: ' + name)
    if sha(storage._read(path / 'review.json', 2_000_000)) != manifest['review_sha256']:
        raise ValueError('review binding changed')
    review = read(path/'review.json')
    if review.get('source_hashes') != manifest['source_hashes'] or review.get('status') not in ('approved_for_canary','approved_for_production'):
        raise ValueError('review does not approve frozen code')
    if manifest['duration_seconds']==259200 and review['status']!='approved_for_production':
        raise ValueError('production review required')
    if (manifest['duration_seconds']!=259200 and
            manifest['duration_seconds']>review.get('maximum_canary_seconds',180)):
        raise ValueError('canary exceeds reviewed duration')
    for name,item in manifest['preflight_files'].items():
        if Path(name).name!=name:
            raise ValueError('unsafe preflight filename')
        body=storage._read(path/'preflight'/name,2_000_000)
        if len(body)!=item['bytes'] or sha(body)!=item['sha256']:
            raise ValueError('frozen preflight changed')
    if (read(path/'preflight'/'initial-roster.json')!=manifest['initial_roster']
            or read(path/'preflight'/'forecast-summary.json')!=manifest['initial_forecast']):
        raise ValueError('initial acquisition context binding mismatch')
    return manifest


def current_code():
    return {name: sha((Path(__file__).parent / name).read_bytes()) for name in SOURCE_FILES}


def prepare(root, identifier, preflight, review_file, seconds=259200):
    pool = storage._path(Path(root)/POOL); pool.mkdir(parents=True, exist_ok=True)
    with (pool/'.worker.lock').open('a+b') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return _prepare(root, identifier, preflight, review_file, seconds)


def _prepare(root, identifier, preflight, review_file, seconds):
    if type(seconds) is not int or not 60 <= seconds <= 259200:
        raise ValueError('duration must be 60..259200 seconds')
    root, preflight = Path(root), storage._path(preflight)
    path = folder(root, identifier)
    if path.exists():
        raise ValueError('trial already exists; never overwrite frozen evidence')
    review = read(review_file)
    if review.get('status') not in ('approved_for_canary', 'approved_for_production'):
        raise ValueError('independent reviewed source required')
    if seconds == 259200 and review['status'] != 'approved_for_production':
        raise ValueError('72-hour trial requires reviewed live canary capacity evidence')
    if seconds!=259200 and seconds>review.get('maximum_canary_seconds',180):
        raise ValueError('canary exceeds reviewed duration')
    hashes = current_code()
    if review.get('source_hashes') != hashes:
        raise ValueError('review does not bind current collector code')
    roster = read(preflight / 'initial-roster.json')
    forecast = read(preflight / 'forecast-summary.json')
    now = time.time_ns()
    if roster.get('target_date') != sources.target_date(utc(now)) or len(roster.get('tokens', {})) != 6:
        raise ValueError('preflight roster is stale or incomplete')
    pool = storage._path(root / POOL); pool.mkdir(parents=True, exist_ok=True)
    existing_bytes = storage.stats(pool)['used_bytes']
    if existing_bytes + 20_000_000 > POOL_CAP:
        raise ValueError('acquisition pool has insufficient control/evidence capacity')
    if shutil.disk_usage(pool).free < DISK_FLOOR + POOL_CAP:
        raise ValueError('insufficient physical disk headroom')
    path.mkdir(); (path / 'source').mkdir(); (path / 'preflight').mkdir()
    for name in SOURCE_FILES:
        raw = storage._read(Path(__file__).parent / name, 500_000)
        if sha(raw) != hashes[name]:
            raise ValueError('source changed during freeze')
        (path / 'source' / name).write_bytes(raw)
    (path / 'source' / '__init__.py').write_text('')
    copied = {}
    total = 0
    for item in sorted(preflight.iterdir()):
        if item.is_dir():
            continue
        raw = storage._read(item, 2_000_000); total += len(raw)
        if total > 8_000_000:
            raise ValueError('preflight byte bound')
        (path / 'preflight' / item.name).write_bytes(raw)
        copied[item.name] = {'bytes': len(raw), 'sha256': sha(raw)}
    review_raw = storage._read(review_file, 2_000_000)
    (path / 'review.json').write_bytes(review_raw)
    start = time.time_ns() + 10_000_000_000
    manifest = {'schema': SCHEMA, 'id': identifier, 'start_ns': start,
                'end_ns': start + seconds * 1_000_000_000, 'duration_seconds': seconds,
                'start_utc': utc(start), 'end_utc': utc(start + seconds * 1_000_000_000),
                'intervals_ns': INTERVALS, 'initial_roster': roster,
                'initial_forecast': forecast, 'source_hashes': hashes,
                'review_sha256': sha(review_raw), 'preflight_files': copied,
                'pool_cap_bytes': POOL_CAP, 'evidence_cap_bytes': EVIDENCE_CAP-existing_bytes,
                'disk_floor_bytes': DISK_FLOOR, 'max_worker_starts': 20,
                'selection': 'Next NYC local day; first full-day forecast, nearest three buckets, fixed identities',
                'retention': 'All admitted observations, unchanged bodies deduplicated, no deletion',
                'python': sys.version, 'dependencies': {p: importlib.metadata.version(p) for p in ('requests','urllib3','certifi')},
                'real_orders': 0, 'paid_services': False}
    atomic(path / 'manifest.json', manifest)
    checksum=path/'manifest.sha256'
    checksum.write_text(sha(encode(manifest))+'\n')
    with checksum.open('rb') as handle:os.fsync(handle.fileno())
    storage._sync_directory(path)
    atomic(path / 'status.json', {'state': 'prepared', 'heartbeat_ns': time.time_ns(),
                                  'counts': {}, 'manifest_sha256': sha(encode(manifest)), 'real_orders': 0})
    return {'id': identifier, 'state': 'prepared', 'path': str(path),
            'start_utc': manifest['start_utc'], 'end_utc': manifest['end_utc'], 'real_orders': 0}


def _fetch(stream, roster, forecast, target, client=None):
    result = {'body': b'', 'valid': False, 'error': None}
    owned_client = client is None
    client = client or sources.PublicClient()
    try:
        if stream == 'books':
            if not roster or roster.get('target_date') != target or roster.get('quarantined'):
                raise ValueError('roster_unavailable_or_quarantined')
            reply = client.request('books', 'POST', sources.BOOKS_URL,
                                   [{'token_id': token} for token in sorted(roster['tokens'])], timeout=(1, 1))
        elif stream == 'source':
            reply = client.request('source', 'GET', sources.FORECAST_URL, timeout=(3, 5))
        else:
            reply = client.request('metadata', 'GET', sources.event_url(target), timeout=(3, 5))
        result.update(body=reply['body'], receipt=reply['receipt'])
        if reply['error']:
            raise ValueError(reply['error'])
        if stream == 'books':
            rows = sources.validate_books(reply['data'], roster['tokens'])
            result['valid'] = all(row['valid'] for row in rows)
            result['error'] = None if result['valid'] else 'invalid_book_structure'
            result['empty_sides'] = sum(not row[side] for row in rows for side in ('bids','asks'))
            result['book_count'] = len(rows)
            result['roster_sha256'] = sha(encode(roster))
            result['target_date'] = target
        elif stream == 'source':
            result['forecast'] = sources.parse_forecast(reply['data'], reply['receipt']['received_at']['utc'])
            result['valid'] = True
        else:
            if roster and roster.get('target_date') == target:
                high = roster['forecast_high_f']
            else:
                high = (forecast or {}).get('forecast_high_f_by_date', {}).get(target)
                if high is None:
                    raise ValueError('full_day_forecast_unavailable')
            selected = sources.select_markets(reply['data'], target, high)
            if roster and roster.get('target_date') == target:
                sources.validate_refresh(roster, selected)
            result.update(roster=selected, valid=True)
    except Exception as exc:
        result.update(valid=False, error=f'{type(exc).__name__}: {str(exc)[:250]}')
    finally:
        if owned_client:
            client.close()
    result['ready_at'] = sources.stamp()
    return result


def _sample(stream, slot, target, roster, forecast, inbox, client=None, deadline_ns=None):
    started = sources.stamp()
    try:
        if deadline_ns is not None and time.time_ns()>=deadline_ns:
            raise ValueError('trial_deadline_reached_before_request')
        result = _fetch(stream, roster, forecast, target, client)
    except BaseException as exc:
        result = {'body': b'', 'valid': False, 'error': f'{type(exc).__name__}: {str(exc)[:200]}',
                  'ready_at': sources.stamp()}
    result.update(stream=stream, slot=slot, dispatched_at=started, target_date=target)
    inbox.put(result)


def run_worker(path, *, keep_awake=True):
    path = storage._path(path)
    with (path.parent/'.worker.lock').open('a+b') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        return _run_worker(path, keep_awake=keep_awake)


def _run_worker(path, *, keep_awake=True):
    """One process attempt. Daemon HTTP threads cannot hold the deadline open."""
    path = storage._path(path)
    manifest = verify_manifest(path)
    if manifest['python'] != sys.version or any(importlib.metadata.version(p) != v for p,v in manifest['dependencies'].items()):
        raise ValueError('frozen runtime dependencies changed')
    evidence = path / 'evidence'
    tracker = Coverage(manifest)
    roster = manifest['initial_roster']
    forecast = manifest['initial_forecast']
    stop = threading.Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda *_: stop.set())
    caffeinate = None
    code, reason = 0, 'fixed_deadline'
    inbox, active = queue.Queue(maxsize=3), {}
    worker_start = time.time_ns()
    boot_mono, boot_wall = time.monotonic_ns(), worker_start
    monotonic_deadline = boot_mono + max(0,manifest['end_ns']-worker_start)
    clock_epoch = 0
    first_source = True
    previous_source = None
    last_status = 0
    with storage.SegmentStore(evidence, cap_bytes=manifest['evidence_cap_bytes'], reserve_bytes=8_000_000,
                              disk_floor_bytes=DISK_FLOOR) as store:
        for frame in storage.iter_records(evidence, include_body=False):
            tracker.ingest(frame)
        if tracker.last_forecast:
            forecast = tracker.last_forecast
        target = sources.target_date(utc(worker_start))
        if target in tracker.rosters:
            roster = tracker.rosters[target]
        last_dispatched = dict(tracker.last_slot)

        def append(row, body=None, *, deduplicate=False, diagnostic=False):
            info = store.append(row, body, deduplicate=deduplicate, diagnostic=diagnostic)
            tracker.ingest({'record': row, **info})
            return info

        def checkpoint(state):
            current = time.time_ns()
            status = {'state': state, 'id': manifest['id'], 'pid': os.getpid(),
                      'heartbeat_ns': current, 'heartbeat_utc': utc(current),
                      'start_utc': manifest['start_utc'], 'end_utc': manifest['end_utc'],
                      'stop_reason': reason if state != 'running' else None,
                      'coverage': tracker.report(current),
                      'storage': store.status(), 'current_target_date': sources.target_date(utc(current)),
                      'selected_tokens': len(roster.get('tokens', {})) if roster else 0,
                      'books_waiting_for_metadata': (not roster or roster.get('quarantined',False)
                          or roster.get('target_date')!=sources.target_date(utc(current))
                          or current-tracker.last_roster_time.get(roster.get('target_date'),0)>1_200_000_000_000),
                      'idle_sleep_assertion': caffeinate is not None and caffeinate.poll() is None,
                      'inflight_streams': list(active), 'real_orders': 0}
            status['slot_counts'] = {s: {'success': len(tracker.success[s]), 'attempted': len(tracker.attempted[s])}
                                     for s in INTERVALS}
            atomic(path / 'status.json', status)

        if time.time_ns() >= manifest['end_ns']:
            checkpoint('completed'); return 0
        if tracker.starts >= manifest['max_worker_starts']:
            reason = 'restart_budget_exhausted'; checkpoint('stopped'); return 0
        append({'id': f'worker-start-{tracker.starts+1}', 'kind': 'worker_start',
                'at_ns': worker_start, 'pid': os.getpid(), 'resume': tracker.starts > 0}, diagnostic=True)
        if keep_awake and sys.platform == 'darwin':
            remaining = max(1, math.ceil((manifest['end_ns'] - time.time_ns()) / 1e9))
            caffeinate = subprocess.Popen(['/usr/bin/caffeinate', '-i', '-t', str(remaining), '-w', str(os.getpid())],
                                          stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        # One serialized client per stream reuses TLS/HTTP connections; no session
        # is used by concurrent requests. Requests themselves remain daemon tasks.
        clients={stream:sources.PublicClient() for stream in INTERVALS}
        try:
            while True:
                now, mono = time.time_ns(), time.monotonic_ns()
                if stop.is_set() or (path / 'stop-request.json').exists():
                    reason = 'user_stop_request'; break
                if abs(now - (boot_wall + mono - boot_mono)) > 1_000_000_000:
                    clock_epoch += 1
                    append({'id': f'clock-{tracker.starts}-{clock_epoch}', 'kind': 'clock_gap',
                            'at_ns': now, 'expected_wall_ns': boot_wall + mono - boot_mono}, diagnostic=True)
                    boot_wall, boot_mono = now, mono
                    for task in active.values():
                        task['clock_fault'] = True
                if now >= manifest['end_ns'] or mono >= monotonic_deadline:
                    if now < manifest['end_ns']:
                        reason = 'monotonic_deadline_clock_uncertain'
                    break
                while not inbox.empty():
                    result = inbox.get_nowait()
                    stream, slot = result.pop('stream'), result.pop('slot')
                    task = active.pop(stream, {})
                    body = result.pop('body')
                    receipt = result.get('receipt', {})
                    requested = receipt.get('requested_at', result['dispatched_at'])
                    received = receipt.get('received_at', result['ready_at'])
                    available = result['ready_at']
                    wall_delta = available['wall_ns'] - requested['wall_ns']
                    mono_delta = available['monotonic_ns'] - requested['monotonic_ns']
                    classification = None
                    if stream == 'source' and result['valid']:
                        classification = sources.classify_forecast(forecast,result['forecast'],result['target_date'])
                        result['source_classification'] = classification
                        if classification['classification'] in ('generation_rollback','issuance_rollback','same_generation_revision'):
                            result['valid'] = False
                            result['error'] = classification['classification']
                    row = {**result, 'id': f'{stream}-{slot}-{tracker.starts}', 'kind': 'sample',
                           'stream': stream, 'slot': slot, 'requested_ns': requested['wall_ns'],
                           'received_ns': received['wall_ns'], 'available_ns': available['wall_ns'],
                           'clock_consistent': not task.get('clock_fault') and abs(wall_delta-mono_delta) <= 1_000_000_000}
                    if stream=='books':
                        row['metadata_available_ns']=task.get('metadata_available_ns')
                    info = append(row, body, deduplicate=stream != 'books')
                    committed_ns, committed_mono = time.time_ns(), time.monotonic_ns()
                    ack = {'id': 'ack-' + row['id'], 'kind': 'sample_commit', 'sample_id': row['id'],
                           'sample_sequence': info['sequence'], 'sample_frame_sha256': info['frame_sha256'],
                           'committed_ns': committed_ns, 'committed_monotonic_ns': committed_mono}
                    append(ack)
                    if row['valid'] and row['clock_consistent']:
                        if stream == 'source':
                            next_forecast = row['forecast']
                            if (not first_source and classification.get('new_source_generation')
                                    and classification.get('target_vector_changed')):
                                append({'id': 'change-' + row['id'], 'kind': 'source_change',
                                        'source_sample_id': row['id'], 'previous_source_sample_id': previous_source,
                                        'classification': classification, 'available_ns': row['available_ns'],
                                        'target_date': row['target_date'], 'first_publication_verified': False,
                                        'economic_signal': False})
                            first_source = False; previous_source = row['id']; forecast = next_forecast
                        elif stream == 'metadata':
                            roster = row['roster']
                    elif stream == 'metadata' and receipt.get('status') == 200 and roster and roster.get('target_date') == result['target_date']:
                        roster = {**roster, 'quarantined': True} if roster else None
                if any(now-task['dispatched_ns'] > 30_000_000_000 for task in active.values()):
                    reason, code = 'network_thread_wall_timeout_restart', 75; break
                if now >= manifest['start_ns']:
                    target = sources.target_date(utc(now))
                    for stream, interval in INTERVALS.items():
                        now=time.time_ns()
                        if now>=manifest['end_ns'] or time.monotonic_ns()>=monotonic_deadline:
                            break
                        slot = (now-manifest['start_ns']) // interval
                        if stream in active or slot <= last_dispatched[stream]:
                            continue
                        current_roster = roster if roster and roster.get('target_date') == target else None
                        metadata_at=tracker.last_roster_time.get(target,0)
                        if stream=='books' and (not current_roster or current_roster.get('quarantined')
                                                or metadata_at<=0 or now-metadata_at>1_200_000_000_000):
                            # Wait within this slot for a valid refresh. If it never
                            # arrives, the fixed denominator retains the missed slot.
                            continue
                        last_dispatched[stream] = slot
                        active[stream] = {'slot': slot, 'dispatched_ns': now, 'clock_fault': False,
                                          'metadata_available_ns':metadata_at}
                        thread = threading.Thread(target=_sample, args=(stream,slot,target,current_roster,forecast,inbox,clients[stream],manifest['end_ns']), daemon=True)
                        thread.start()
                if now-last_status >= 5_000_000_000:
                    if storage.stats(path.parent)['used_bytes'] > POOL_CAP-1_000_000:
                        reason = 'whole_pool_capacity_stop'; break
                    checkpoint('running'); last_status = now
                stop.wait(.05)
        except (storage.StorageFull, OSError) as exc:
            reason = f'storage_stop: {type(exc).__name__}: {str(exc)[:150]}'
        except Exception as exc:
            reason = f'worker_error: {type(exc).__name__}: {str(exc)[:150]}'
            code = 75
        finally:
            for stream,client in clients.items():
                if stream not in active:
                    client.close()
            if caffeinate is not None:
                caffeinate.terminate()
            try:
                append({'id': f'worker-stop-{tracker.starts}', 'kind': 'worker_stop', 'at_ns': time.time_ns(),
                        'reason': reason, 'exit_code': code, 'inflight_streams': list(active)}, diagnostic=True)
            except (OSError, ValueError):
                pass
            checkpoint('completed' if reason == 'fixed_deadline' else 'restarting' if code else 'stopped')
    return code


def load_frozen(path):
    manifest = verify_manifest(path)
    name = '_prediction_collection_' + manifest['id'].replace('-', '_')
    package = types.ModuleType(name); package.__path__ = []
    sys.modules[name] = package
    snapshots={filename:storage._read(path/'source'/filename,500_000) for filename in SOURCE_FILES}
    if any(sha(raw)!=manifest['source_hashes'][filename] for filename,raw in snapshots.items()):
        raise ValueError('source changed while loading frozen worker')
    for filename in ('acquisition_sources.py','acquisition_store.py','acquisition.py'):
        module_name=name+'.'+Path(filename).stem
        module=types.ModuleType(module_name)
        module.__file__=str(path/'source'/filename)
        module.__package__=name
        sys.modules[module_name]=module
        # Compile precisely the byte snapshot that matched its frozen checksum.
        exec(compile(snapshots[filename],module.__file__,'exec'),module.__dict__)
        setattr(package,Path(filename).stem,module)
    return sys.modules[name+'.acquisition']


def label(root):
    return 'local.quantterminal.prediction-collection.' + sha(str(Path(root).resolve()).encode())[:12]


def launchctl(*args, check=True):
    result = subprocess.run(['/bin/launchctl', *args], capture_output=True, text=True, timeout=15)
    if check and result.returncode:
        raise RuntimeError((result.stderr or result.stdout)[:500])
    return result


def start(root, identifier):
    root = Path(root).resolve(); path = folder(root, identifier)
    manifest = verify_manifest(path)
    if sys.platform != 'darwin':
        raise ValueError('this supervisor requires macOS launchd')
    if time.time_ns() >= manifest['end_ns'] or (path/'stop-request.json').exists():
        raise ValueError('trial expired or explicitly stopped')
    pool = storage._path(root/POOL)
    with (pool / '.control.lock').open('a+b') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        target = f'gui/{os.getuid()}/{label(root)}'
        active_path = pool/'active.json'
        if active_path.exists():
            previous_id = read(active_path)['id']
            if previous_id != identifier:
                previous_path = folder(root,previous_id)
                previous = verify_manifest(previous_path)
                if time.time_ns() < previous['end_ns'] and not (previous_path/'stop-request.json').exists():
                    raise ValueError('previous trial has not reached its deadline or been explicitly stopped')
        loaded = launchctl('print', target, check=False)
        if loaded.returncode == 0:
            current = read(pool/'active.json')
            if current['id'] == identifier and 'state = running' in loaded.stdout:
                return {'state': 'already_running', 'id': identifier}
            if 'state = running' in loaded.stdout:
                raise ValueError('another collection worker is running')
            launchctl('bootout', target)
        spec = {'Label': label(root), 'ProgramArguments': [str(root.parent/'.venv/bin/python'), '-B', '-u',
                str(root/'terminal.py'), 'lab','collection','worker','--id',identifier],
                'WorkingDirectory': str(root), 'RunAtLoad': True,
                'KeepAlive': {'SuccessfulExit': False}, 'ThrottleInterval': 30,
                'ProcessType': 'Background', 'Nice': 5,
                'StandardOutPath': str(path/'launcher.log'), 'StandardErrorPath': str(path/'launcher.log'),
                'EnvironmentVariables': {'PYTHONDONTWRITEBYTECODE':'1','PYTHONUNBUFFERED':'1'}}
        raw = plistlib.dumps(spec)
        agent_path = Path.home()/'Library/LaunchAgents'/(label(root)+'.plist')
        agent_path.parent.mkdir(parents=True, exist_ok=True)
        if agent_path.is_symlink():
            raise ValueError('LaunchAgent path is a symlink')
        if agent_path.exists():
            previous = plistlib.loads(agent_path.read_bytes())
            if previous.get('Label') != label(root):
                raise ValueError('unexpected existing LaunchAgent')
        (path/'launchd.plist').write_bytes(raw)
        agent_path.write_bytes(raw)
        atomic(pool/'active.json', {'id':identifier, 'manifest_sha256':sha(encode(manifest)),
                                   'launch_agent':str(agent_path), 'launch_plist_sha256':sha(raw)})
        launchctl('bootstrap', f'gui/{os.getuid()}', str(agent_path))
    return {'state':'launch_requested','id':identifier,'start_utc':manifest['start_utc'],
            'end_utc':manifest['end_utc'],'launch_agent':str(agent_path),'real_orders':0}


def status(root, identifier=None, *, verify=False):
    root = Path(root)
    if identifier is None:
        active = root/POOL/'active.json'
        if not active.exists():
            return {'state':'not_started','real_orders':0}
        identifier = read(active)['id']
    path = folder(root, identifier); manifest = verify_manifest(path)
    result = read(path/'status.json')
    now = time.time_ns()
    if verify:
        result['coverage'] = coverage(manifest, storage.iter_records(path/'evidence',include_body=False),now)
        result['evidence_integrity'] = 'full_segment_chain_verified'
    elif 'coverage' in result:
        # Increase elapsed denominator even if the last worker checkpoint is stale.
        for stream, interval in INTERVALS.items():
            row = result['coverage']['streams'][stream]
            expected = expected_slots(manifest['start_ns'],manifest['end_ns'],interval,now)
            row['expected_completed_slots'] = expected
            row['missed_or_invalid_slots'] = max(0,expected-row['on_time_valid_slots'])
            row['coverage_fraction'] = row['on_time_valid_slots']/expected if expected else None
        result['coverage']['window_complete'] = now >= manifest['end_ns']
        result['coverage']['full_72_hour_gate_passed'] = False
        result['coverage']['reliability_gate_passed'] = False
        result['evidence_integrity'] = 'checkpoint_only; run collection verify for final gate'
    result.update(id=identifier,start_utc=manifest['start_utc'],end_utc=manifest['end_utc'],
                  heartbeat_age_seconds=max(0,(now-result.get('heartbeat_ns',0))/1e9),
                  seconds_remaining=max(0,(manifest['end_ns']-now)/1e9),
                      pool=storage.stats(root/POOL,POOL_CAP),pool_cap_bytes=POOL_CAP,
                  liveness_claim='Recorded heartbeat; current process not probed',
                  paid_services=False,real_orders=0)
    if result.get('state') == 'running' and result['heartbeat_age_seconds'] > 20:
        result['state'] = 'stale_heartbeat'
    return result


def request_stop(root, identifier):
    path = folder(root,identifier); verify_manifest(path)
    atomic(path/'stop-request.json',{'requested_ns':time.time_ns(),'reason':'user_stop'})
    return {'id':identifier,'state':'stop_requested','real_orders':0}


def worker_entry(root, identifier):
    """Called only by the CLI. Expected crash/recovery exits are explicit."""
    path = folder(root,identifier)
    try:
        module = load_frozen(path)
        code = module.run_worker(path)
    except BlockingIOError:
        print(json.dumps({'state':'another_worker_owns_pool','id':identifier}))
        raise SystemExit(0)
    except Exception as exc:
        # Fail closed on startup/schema/corruption failures; no infinite launchd loop.
        failure = {'state':'failed','id':identifier,'heartbeat_ns':time.time_ns(),
                   'stop_reason':f'{type(exc).__name__}: {str(exc)[:500]}','real_orders':0}
        try:
            atomic(path/'status.json',failure)
        except (ValueError,OSError):
            pass
        print(json.dumps(failure))
        raise SystemExit(0)
    raise SystemExit(code)
