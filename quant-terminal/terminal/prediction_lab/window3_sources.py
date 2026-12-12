"""Official primary-source timing with separately retained delayed corroboration.

No synthetic raw response, backdated confirmation or final-settlement claim.
"""
from copy import deepcopy
from . import window_sources as legacy, window2_sources as delivery, event_sources
from .window_sources import parse_reports, _clock, CONFIG

feed_specs = delivery.feed_specs
validate_source = delivery.validate_source
Window3PublicClient = delivery.Window2PublicClient
METAR_URLS = delivery.METAR_URLS

def interpret_primary_response(source, response, previous=None):
    # A malformed in-day report must not be silently omitted from the running
    # high, even when other entries in the same response parse successfully.
    delivery.parse_delivery(source, 'awc_json', response)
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
        event_id = 'awc-primary:' + source['station'] + ':' + event_sources.digest(event_sources.encode(
            sorted((row['observation_id'], row['report_sha256']) for row in changed)))
        prior_latest = max(row['observed_ms'] for row in old.values())
        backfill = any(row['observation_id'] not in old and row['observed_ms'] <= prior_latest for row in changed)
        correction = any(row['is_correction'] or row['observation_id'] in old for row in changed)
        events.append({'id': event_id, 'market_ids': source['market_ids'],
            'source_kind': 'official_metar_observation', 'verification_status': 'official_json_embedded_raw_consistent_primary' , 'source_path': 'primary_json', 'independent_corroboration_at_decision': False,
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
    state = {'schema': 'awc-primary-source-state-v3', 'valid': True, 'station': source['station'], 'city_date': source['city_date'],
        'source_sha256': receipt['body_sha256'], 'raw_source_sha256': raw_sha,
        'received_ms': received, 'received_monotonic_ns': receipt['received_at']['monotonic_ns'],
        'request_started_ms': _clock(receipt, 'requested_at'), 'known_max': known_max,
        'reports': reports, 'version_hashes': history, 'rejected_reports': rejected,
        'baseline_only': previous is None, 'full_day_coverage_verified': False,
        'observed_routine_count': len(reports), 'no_global_publication_claim': True}
    return state, events


class ComparisonTracker:
    """Primary JSON decisions and asynchronous same-report corroboration.

    The v2 path still independently recomputes the strict two-format policy.
    Confirmation records describe information available now, never rewrite a
    candidate previously emitted to the tape.
    """
    def __init__(self, source, state=None):
        validate_source(source)
        self.source = deepcopy(source)
        self.strict = delivery.ComparisonTracker(source, (state or {}).get('strict_state'))
        self.primary = deepcopy((state or {}).get('primary'))
        self.ever = set((state or {}).get('ever_excluded_market_ids', []))
        self.fast = deepcopy((state or {}).get('primary_candidates', {}))
        self.confirmations = deepcopy((state or {}).get('corroborations', {}))
        self.strict_candidates = deepcopy((state or {}).get('strict_candidates', []))
        self.primary_updates = (state or {}).get('primary_updates', 0)
        self.primary_failures = (state or {}).get('primary_failures', 0)
        self.last_json_id = (state or {}).get('primary_processed_json_receipt_id')
        self.state = deepcopy(state) if state else {}

    def observe(self, provider_id, response):
        strict = self.strict.observe(provider_id, response)
        errors, candidates = list(strict['errors']), []
        status = self.state.get('primary_status', 'awaiting_primary_baseline')
        for item in strict['candidates']:
            self.strict_candidates.append(deepcopy(item))
        if len(self.strict_candidates) > delivery.MAX_TRACKED_REPORTS:
            raise ValueError('Strict comparison candidate budget exceeded')
        rid = delivery._receipt_id(response['receipt'])
        feed = strict['state']['feeds'].get(provider_id, {})
        if provider_id == 'awc_json' and rid != self.last_json_id:
            self.last_json_id = rid
            try:
                # Successful original-response parsing is required. Failed or
                # rolled-back delivery cannot fall through to an older response.
                if feed.get('last_error') or feed.get('last_success_sha256') != response['receipt']['body_sha256']:
                    raise ValueError('Primary delivery failed or rolled back')
                primary, updates = interpret_primary_response(self.source, response, self.primary)
                for candidate in updates:
                    fresh = sorted(set(candidate['newly_excluded_market_ids']) - self.ever)
                    candidate.update(newly_excluded_market_ids=fresh, signals={m:'NO' for m in fresh},
                        previously_ever_excluded_market_ids=sorted(self.ever),
                        incremental_signal='new_provisional_bracket_exclusion' if fresh else 'no_new_bracket_information',
                        capture_trigger_eligible=bool(candidate['capture_trigger_eligible'] and fresh),
                        trigger_policy='first_new_primary_bracket; corrections_backfills_abstain',
                        secondary_source_used_for_settlement=False)
                    candidate['comparison_report_keys'] = [delivery.report_fingerprint(r['raw_text'], self.source,
                        candidate['received_ms'], observed_ms=r['observed_ms'])['report_key'] for r in candidate['changed_reports']]
                    self.fast[candidate['id']] = deepcopy(candidate)
                    candidates.append(candidate)
                if len(self.fast) > delivery.MAX_TRACKED_REPORTS:
                    raise ValueError('Primary candidate budget exceeded')
                self.ever.update(b['market_id'] for b in self.source['brackets']
                    if b['upper'] is not None and b['upper'] < primary['known_max'])
                self.primary = primary
                self.primary_updates += len(updates)
                status = 'verified_primary_update' if updates else 'baseline_or_unchanged'
            except (ValueError, KeyError, TypeError) as exc:
                self.primary_failures += 1
                status = 'invalid_primary_update'
                errors.append({'provider_id':'awc_json_primary', 'kind':'primary_validation_error',
                    'error':str(exc), 'source_sha256':response['receipt'].get('body_sha256')})
        now = legacy._clock(response['receipt'], 'received_at') + 1
        reports = strict['state']['reports']
        for identity, candidate in self.fast.items():
            keys = candidate['comparison_report_keys']
            matched = [reports.get(k, {}).get('providers', {}).get('awc_raw') for k in keys]
            existing = self.confirmations.get(identity)
            if matched and all(matched) and not (existing and existing.get('exact_raw_seen')):
                first = max(x['first_seen_upper_ms'] for x in matched) + 1
                self.confirmations[identity] = {'primary_candidate_id':identity,
                    'exact_raw_seen':True, 'raw_response_first_available_ms':first,
                    'comparison_available_ms':now, 'primary_source_available_ms':candidate['source_available_ms'],
                    'wait_after_primary_ms':max(0, first - candidate['source_available_ms']),
                    'changes_primary_decision':False, 'independent_origin_verified':False,
                    'raw_response_sha256s':sorted({x['response_sha256'] for x in matched})}
            # An explicitly different version for the same observation is a
            # contradiction/revision, never inferred from a merely delayed feed.
            raw_versions = strict['state']['feeds'].get('awc_raw', {}).get('versions', {})
            conflicts = [k for k in keys if raw_versions.get(reports[k]['observation_id']) not in (None, k)]
            if conflicts:
                record = self.confirmations.setdefault(identity, {'primary_candidate_id':identity,
                    'exact_raw_seen':False, 'changes_primary_decision':False})
                record.setdefault('first_contradiction_available_ms', now)
                record['conflicting_report_keys'] = conflicts
        self.state = {**deepcopy(strict['state']), 'schema':'weather-primary-comparison-v3',
            'strict_state':deepcopy(strict['state']), 'primary':deepcopy(self.primary),
            'primary_status':status, 'primary_updates':self.primary_updates,
            'primary_failures':self.primary_failures, 'ever_excluded_market_ids':sorted(self.ever),
            'primary_processed_json_receipt_id':self.last_json_id,
            'primary_candidates':deepcopy(self.fast), 'corroborations':deepcopy(self.confirmations),
            'strict_candidates':deepcopy(self.strict_candidates),
            'source_policy':'internally_validated_official_json; asynchronous_raw_confirmation',
            'secondary_source_used_for_settlement':False}
        return {'state':deepcopy(self.state), 'comparison_rows':strict['comparison_rows'],
            'candidates':candidates, 'errors':errors}

