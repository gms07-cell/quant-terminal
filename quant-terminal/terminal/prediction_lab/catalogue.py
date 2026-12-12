"""Read-only capability/evidence catalogue. Runtime records are not liveness proofs."""
from __future__ import annotations

from datetime import datetime, timezone
import gzip
import hashlib
import json
from pathlib import Path
import re

CAPTURE = Path('research/news-pce-ready-2026-11-25/experiments/announcement-clean-20261126-repair1')
AUDIT_SHA = '829174eabadfc351771be4b461da42d8714e3dd8682507359c2a617976b85a51'
LAB = Path('output/prediction-lab')
MAX_LAB_BYTES = 64_000_000


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def digest(raw):
    return hashlib.sha256(raw).hexdigest()


def read_json(path, limit=2_000_000, expected=None):
    from .episodes import _path
    path = _path(path)
    with path.open('rb') as handle:
        raw = handle.read(limit + 1)
    if len(raw) > limit:
        raise ValueError('Metadata exceeds size limit')
    if expected and digest(raw) != expected:
        raise ValueError('Metadata checksum mismatch: ' + path.name)
    from .episodes import decode
    return decode(raw)


def contained(base, identifier):
    from .episodes import _path
    base = _path(base).resolve()
    if not isinstance(identifier, str) or not re.fullmatch(r'[A-Za-z0-9_-]{1,120}', identifier):
        raise ValueError('Invalid lab identifier')
    path = base / identifier
    if any(p.is_symlink() for p in (path, *path.parents)) or not path.resolve().is_relative_to(base) or not path.is_dir():
        raise ValueError('Unknown lab identifier')
    return path


def inventory_bytes(path):
    """Logical retained bytes including reserves; never follows directory symlinks."""
    from .episodes import _path
    path = _path(path)
    total = 0
    if not Path(path).exists():
        return total
    for folder, dirs, files in __import__('os').walk(path, followlinks=False):
        if any((Path(folder)/d).is_symlink() for d in dirs):
            raise ValueError('symlink directories are not allowed in the lab store')
        for name in files:
            item = Path(folder) / name
            if item.is_symlink():
                raise ValueError('Symlinks are not allowed in the lab store')
            total += item.stat().st_size
    return total


def capture_evidence(root):
    """Small pinned independent audit; no expensive journal replay on UI refresh."""
    base = Path(root) / CAPTURE
    if not base.exists():
        return {'integrity': 'not_installed', 'process_liveness_checked': False}
    try:
        audit = read_json(base / 'review/FINAL-AUDIT.json', expected=AUDIT_SHA)
        status = read_json(base / 'capture/status.json')
        source = audit['source']
        book = audit['book_capture']
        start = datetime.fromisoformat(status['started_at']['utc'])
        stop = datetime.fromisoformat(status['heartbeat_at']['utc'])
        duration = (stop - start).total_seconds()
        if duration <= 0:
            raise ValueError('Invalid capture duration')
        return {
            'id': 'announcement-clean-20261126-repair1',
            'integrity': 'independent_audit_checksum_verified',
            'raw_journal_verified_this_read': False,
            'recorded_state': status['status'], 'process_liveness_checked': False,
            'started_at': start.isoformat(), 'ended_at': stop.isoformat(),
            'stop_reason': status.get('stop_reason'),
            'duration_seconds': duration,
            'snapshots': book['total_normalized_snapshots'],
            'book_batches': book['successful_complete_batches'],
            'source_receipts': source['responses'],
            'source_versions': source['unique_canonical_bodies'],
            'qualifying_events': source['events'],
            'source_poll_median_seconds': source['poll_receipt_gap_seconds']['p50'],
            'book_max_gap_seconds': book['availability_gap_seconds']['max'],
            'first_global_publication_verified': source['first_global_publication_verified'],
            'original_publisher_version_verified': source['original_publisher_version_verified'],
            'live_delay_tests': audit['delay_test_status']['comparisons'],
            'recorded_storage': status['storage'],
            'journal_committed_bytes': status['journal_committed_bytes'],
            'projected_journal_bytes_per_day': round(status['journal_committed_bytes'] / duration * 86400),
            'projection_is_guarantee': False,
            'report_path': str(CAPTURE / 'REPORT.md'),
            'audit_path': str(CAPTURE / 'review/FINAL-AUDIT.json'),
            'limitations': audit['limitations'],
        }
    except (OSError, ValueError, KeyError, TypeError) as exc:
        return {'id': 'announcement-clean-20261126-repair1', 'integrity': 'unavailable',
                'error': str(exc), 'process_liveness_checked': False}


def episode_list(root):
    from .episodes import load_manifest
    base = Path(root) / LAB / 'episodes'
    rows = []
    for path in sorted(base.glob('*/manifest.json'))[:100]:
        try:
            folder = contained(base, path.parent.name)
            data = load_manifest(folder, verify=False)
            rows.append({key: data.get(key) for key in (
                'episode_id', 'data_kind', 'independent_event_id', 'counts', 'claims',
                'limitations', 'provenance', 'title', 'start_ns', 'end_ns')})
            rows[-1].update(id=path.parent.name, integrity='manifest_only',
                           full_verification_command='lab verify --id ' + path.parent.name)
        except (OSError, ValueError, KeyError, TypeError) as exc:
            rows.append({'id': path.parent.name, 'integrity': 'failed', 'error': str(exc)})
    return rows


def episode_detail(root, identifier, token_id=None, limit=240):
    from .episodes import load_manifest, iter_records
    folder = contained(Path(root) / LAB / 'episodes', identifier)
    manifest = load_manifest(folder, verify=False)
    # The reader checks the exact bytes before use; no unverified copy is displayed.
    contracts, sources, events, fees, settlements, books = [], [], [], [], [], []
    limit = max(1, min(int(limit), 1000))
    total_books = 0
    selected_token = token_id
    for row in iter_records(folder, verify=True, expected_manifest=manifest):
        kind = row['kind']
        if kind == 'contract' and selected_token is None:
            selected_token = row['token_id']
        target = {'contract': contracts, 'source': sources, 'event': events,
                  'fee': fees, 'settlement': settlements}.get(kind)
        # The browser cannot represent all nanosecond integers as exact numbers.
        # Preserve the original numeric field for CLI consumers.
        if target is not None and len(target) < 500:
            target.append({**row, 'available_ns_exact': str(row['available_ns'])})
        if kind == 'book' and row.get('token_id') == selected_token:
            total_books += 1
            if len(books) < limit:
                books.append({k: row.get(k) for k in (
                    'id', 'available_ns', 'received_ns', 'utc', 'token_id', 'market_id',
                    'valid', 'source_ref', 'bids', 'asks', 'tick_size', 'min_order_size')})
                books[-1]['available_ns_exact'] = str(row['available_ns'])
    return {'manifest': manifest, 'integrity': 'verified', 'contracts': contracts,
            'selected_token_id': selected_token,
            'sources': sources, 'events': events, 'fees': fees, 'settlements': settlements,
            'books': books, 'book_rows_returned': len(books), 'book_rows_matched': total_books,
            'book_preview_truncated': total_books > len(books),
            'preview_policy': 'First matching observations; use CLI for the complete episode',
            'actual_fills': 0, 'real_orders': 0}


def overview(root):
    from .. import prediction_results, basket_results
    capture = capture_evidence(root)
    episodes = episode_list(root)
    from .studies import run_list
    runs = run_list(root)
    from .acquisition import status as collection_status
    try:
        collection = collection_status(root)
    except (OSError,ValueError,KeyError,TypeError) as exc:
        collection = {'state':'evidence_unavailable','error':str(exc),'real_orders':0}
    source_summary = 'No verified historical recording is installed.'
    coverage_summary = 'No verified historical recording is installed.'
    if capture.get('integrity') == 'independent_audit_checksum_verified':
        source_summary = (f"Archived recording: {capture['source_receipts']} responses, "
                          f"{capture['source_versions']} distinct versions, "
                          f"{capture['qualifying_events']} qualifying events.")
        coverage_summary = f"Archived recording: {capture['duration_seconds'] / 60:.1f} minutes of sampled REST books."
    capabilities = [
        ('episode_format', 'Implemented', 'Versioned local receipt-ordered records and integrity checks.', 'PML-02'),
        ('retained_import', 'Implemented', 'Read-only compatibility import of the stopped WJR capture.', 'PML-02'),
        ('binary_taker_replay', 'Implemented; model dependent', 'Funded token ledger, as-of fees, depth and delayed redemption.', 'PML-05'),
        ('storage_tools', 'Offline tools', 'Inventory, deduplication and lossless archive checks; no automatic deletion.', 'PML-03'),
        ('source_readiness', 'Bounded NYC roster', 'Official hourly predictor, pinned next-day contracts and explicit source rollback checks; no calibrated trading signal.', 'PML-04'),
        ('unattended_collection', collection['state'], 'Reviewed bounded local collector; see its current heartbeat and elapsed-slot coverage. The 72-hour gate is separate.', 'PML-04'),
        ('news_signal', 'Not calibrated', 'Release timing and interpretation must be checked separately for each event.', 'PML-06'),
        ('relation_proofs', 'Offline scenarios', 'Enumerate payouts and stress partial fills and independent voids.', 'PML-07'),
        ('maker_execution', 'Offline scenarios', 'Test queue and hedge assumptions. Actual fill priority remains unknown.', 'PML-08'),
        ('event_workbench', 'Read-only', 'Inspect episodes, source timing, simulated ledgers and blockers.', 'PML-09'),
    ]
    blockers = [
        {'id': 'source_yield', 'owner': 'Source acquisition workstream', 'depends_on': ['PML-03'],
         'test': 'Prospective source roster produces identifiable independent updates with matched controls.',
         'evidence': source_summary},
        {'id': 'continuous_coverage', 'owner': 'Acquisition reliability workstream', 'depends_on': ['PML-03', 'PML-04'],
         'test': '72-hour armed-window record with >=99% valid coverage; downtime included.',
         'evidence': coverage_summary},
        {'id': 'economic_validation', 'owner': 'Research evaluation workstream', 'depends_on': ['PML-04', 'PML-05'],
         'test': 'Frozen baseline/cost study, independent event groups and untouched future evaluation.',
         'evidence': 'Synthetic software cases cannot supply empirical returns.'},
        {'id': 'maker_semantics', 'owner': 'Execution workstream', 'depends_on': ['PML-05', 'verified trade tape'],
         'test': 'Queue/cancel-race fixtures and inventory-inclusive scenario comparisons.',
         'evidence': 'No own fills or real orders will be used to validate this model.'},
    ]
    historical = prediction_results.overview(root)
    basket = basket_results.overview(root)
    base = Path(root) / LAB
    used = inventory_bytes(base)
    return {
        'schema': 'prediction-lab/catalogue-v1', 'generated_at': datetime.now(timezone.utc).isoformat(),
        'classification': 'Evidence catalogue; no profit or execution certification',
        'capture': capture, 'collection':collection, 'episodes': episodes, 'runs': runs,
        'capabilities': [dict(id=a, status=b, description=c, ticket=d) for a,b,c,d in capabilities],
        'blockers': blockers,
        'historical_studies': historical.get('studies', []),
        'basket_studies': basket.get('studies', []),
        'storage': {'scope': str(LAB), 'logical_bytes': used, 'cap_bytes': MAX_LAB_BYTES,
                    'headroom_bytes': MAX_LAB_BYTES-used, 'legacy_pool_is_separate': True,
                    'automatic_retention_deletion': False},
        'funnel': {'new_qualifying_announcements_latest_capture': capture.get('qualifying_events'),
                   'imported_recorded_episodes': sum(e.get('data_kind') == 'recorded' for e in episodes),
                   'software_fixture_episodes': sum(e.get('data_kind') == 'synthetic' for e in episodes),
                   'independent_eligible_news_events': 0,
                   'profitable_strategies_established': 0},
        'stale_narratives': [],
        'real_orders': 0, 'paid_services': False,
    }
