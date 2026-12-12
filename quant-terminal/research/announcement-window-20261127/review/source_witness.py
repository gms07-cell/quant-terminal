"""Independent, streaming witness for retained official-source generations.

This is review evidence, not a trading interpreter. It intentionally does not
import window_sources or window_capture. Tape integrity shares the separately
adversarially tested storage reader. Source and candidate logic is recomputed.
"""
from __future__ import annotations
import argparse
from collections import Counter, OrderedDict
from datetime import datetime, timezone
from decimal import Decimal, ROUND_FLOOR
import hashlib
import json
from pathlib import Path
import re
import sys
from zoneinfo import ZoneInfo

ROOT = Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path: sys.path.insert(0, str(ROOT))
from terminal.prediction_lab import window_tape

MAX_BODY = 2_000_000
MAX_POLLS = 3000
MAX_GENERATIONS = 500
MAX_VERSION_HASHES = 10_000
STATIONS = {'RKSI': ('Asia/Seoul', 'C'), 'KLGA': ('America/New_York', 'F')}


class WitnessError(ValueError):
    pass


def require(ok, message):
    if not ok: raise WitnessError(message)


def digest(data): return hashlib.sha256(data).hexdigest()
def canonical(value): return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)
def ms(stamp):
    require(isinstance(stamp, dict) and type(stamp.get('wall_ns')) is int and type(stamp.get('monotonic_ns')) is int,
            'missing receipt clock pair')
    return stamp['wall_ns'] // 1_000_000


def iso_ms(text):
    value = datetime.fromisoformat(text.replace('Z', '+00:00'))
    require(value.tzinfo is not None, 'provider time lacks timezone')
    return int(value.timestamp() * 1000)


def validate_receipt(receipt, body, url, recorded_ms):
    require(receipt.get('url') == url and receipt.get('status') == 200 and not receipt.get('error')
            and receipt.get('method') == 'GET' and receipt.get('read_only') is True, 'unsuccessful/non-read-only source HTTP')
    require(len(body) <= MAX_BODY and digest(body) == receipt.get('body_sha256'), 'source body bound/hash mismatch')
    start, end = ms(receipt['requested_at']), ms(receipt['received_at'])
    mono = (receipt['received_at']['monotonic_ns'] - receipt['requested_at']['monotonic_ns']) / 1_000_000
    require(start <= end <= recorded_ms and mono >= 0 and abs(end-start-mono) <= 250, 'source receipt clock invalid')
    return end


def decode_reports(source, body, received):
    """Independent parser: tokenize the raw line, then compare JSON fields."""
    zone, unit = STATIONS[source['station']]
    def pairs(items):
        result={}
        for key,value in items:
            require(key not in result,'duplicate source JSON key')
            result[key]=value
        return result
    def constant(_): raise WitnessError('nonfinite source JSON value')
    values = json.loads(body,object_pairs_hook=pairs,parse_constant=constant)
    require(isinstance(values, list) and 0 < len(values) <= 400, 'source report count bound')
    versions, reports, rejected = {}, {}, Counter()
    for value in values:
        if isinstance(value, dict) and value.get('icaoId') == source['station'] and type(value.get('obsTime')) is int:
            ident = value['obsTime']
            require(ident not in versions or versions[ident] == value.get('rawOb'), 'conflicting report versions in one response')
            versions[ident] = value.get('rawOb')
        try:
            require(isinstance(value, dict), 'non-object report')
            raw = value['rawOb']
            require(isinstance(raw, str) and len(raw) <= 10000 and '\n' not in raw and '\r' not in raw, 'invalid raw line')
            words = raw.split()
            require(words and words[0] != 'SPECI' and value.get('metarType') != 'SPECI', 'special observation')
            pos = 1 if words[0] == 'METAR' else 0
            if words[pos] == 'COR': pos += 1
            require(words[pos] == source['station'] == value.get('icaoId'), 'station differs')
            observation = value['obsTime']
            require(type(observation) is int and observation > 0, 'invalid observation timestamp')
            at = datetime.fromtimestamp(observation, timezone.utc)
            require(words[pos+1] == at.strftime('%d%H%MZ') and observation*1000 <= received, 'raw observation clock differs/future')
            require(at.astimezone(ZoneInfo(zone)).date().isoformat() == source['city_date'], 'outside local day')
            pieces = raw.split(' RMK ', 1)
            tgroups = [x.rstrip('=') for x in pieces[1].split() if x == 'T' or re.match(r'T\d', x)] if len(pieces) == 2 else []
            if tgroups:
                require(len(tgroups) == 1 and re.fullmatch(r'T[01][0-9]{3}[01][0-9]{3}', tgroups[0]), 'malformed hourly temperature')
                t = tgroups[0]; temperature = Decimal(t[2:5]) / 10
                if t[1] == '1': temperature = -temperature
            else:
                groups = [x for x in pieces[0].split() if re.fullmatch(r'M?[0-9]{2}/(?:M?[0-9]{2}|/{0,2})', x)]
                require(len(groups) == 1, 'missing/ambiguous whole-degree temperature')
                temperature = Decimal(groups[0].split('/')[0].replace('M', '-'))
            if value.get('temp') is not None: require(Decimal(str(value['temp'])) == temperature, 'JSON temperature differs')
            provider = iso_ms(value['receiptTime']) if value.get('receiptTime') else None
            require(provider is None or provider <= received, 'future provider receipt')
            converted = temperature if unit == 'C' else temperature*Decimal(9)/5+32
            rounded = int((converted+Decimal('.5')).to_integral_value(rounding=ROUND_FLOOR))
            key = source['station'] + ':' + str(observation*1000)
            reports[key] = {'observation_id':key, 'observed_ms':observation*1000, 'raw_text':raw,
                'report_sha256':digest(raw.encode()), 'rounded_temperature':rounded,
                'provider_receipt_ms':provider, 'is_correction':'COR' in words}
        except (KeyError, IndexError, TypeError, ValueError, ArithmeticError) as exc:
            rejected[str(exc)] += 1
    require(reports, 'no valid same-day routine observations')
    return reports, dict(rejected)


def derive(source, response, raw_response, previous, version_history):
    receipt, body, sequence, recorded = response
    received = validate_receipt(receipt, body, source['url'], recorded)
    reports, rejected = decode_reports(source, body, received)
    old = previous['reports'] if previous else {}
    if previous:
        require(received >= previous['received_ms'], 'source receipt rollback')
        mono_delta = (receipt['received_at']['monotonic_ns']-previous['received_monotonic_ns'])/1_000_000
        require(mono_delta >= 0 and abs(received-previous['received_ms']-mono_delta) <= 250, 'between-poll source clock discontinuity')
        require(set(old) <= set(reports), 'old observation vanished')
    changed = [r for key,r in reports.items() if key not in old or r['report_sha256'] != old[key]['report_sha256']]
    raw_sha = raw_received = None
    if previous is None or changed:
        require(raw_response is not None and raw_response[2] > sequence, 'fresh raw corroboration missing')
        rr, rb, _, rrecorded = raw_response
        raw_received = validate_receipt(rr, rb, source['raw_url'], rrecorded)
        require(ms(rr['requested_at'])>=received and raw_received >= received, 'raw corroboration predates JSON generation')
        lines = set(rb.decode('utf-8').splitlines())
        require(all(r['raw_text'] in lines for r in (reports.values() if previous is None else changed)), 'raw does not corroborate exact report')
        raw_sha = rr['body_sha256']
    maximum = max(r['rounded_temperature'] for r in reports.values())
    excluded = lambda high: {b['market_id'] for b in source['brackets'] if b['upper'] is not None and b['upper'] < high}
    new_excluded = sorted(excluded(maximum)-excluded(previous['known_max'])) if previous else []
    for row in changed:
        seen = version_history.setdefault(row['observation_id'], set())
        require(row['report_sha256'] not in seen, 'old version reappeared')
        seen.add(row['report_sha256'])
    state = {'reports':reports,'received_ms':received,'received_monotonic_ns':receipt['received_at']['monotonic_ns'],
             'known_max':maximum,'source_sha256':receipt['body_sha256']}
    expected = None
    if previous and changed:
        latest = max(r['observed_ms'] for r in old.values())
        correction = any(r['is_correction'] or r['observation_id'] in old for r in changed)
        backfill = any(r['observation_id'] not in old and r['observed_ms'] <= latest for r in changed)
        expected = {'source_sha256':receipt['body_sha256'],'previous_source_sha256':previous['source_sha256'],
            'raw_source_sha256':raw_sha,'received_ms':received,'raw_corroboration_received_ms':raw_received,
            'first_seen_lower_ms':previous['received_ms'],'first_seen_upper_ms':received,
            'observed_ms':max(r['observed_ms'] for r in changed),
            'provider_receipt_ms':max((r['provider_receipt_ms'] for r in changed if r['provider_receipt_ms'] is not None),default=None),
            'known_max_before':previous['known_max'],'known_max_after':maximum,
            'is_correction':correction,'is_backfill':backfill,'capture_trigger_eligible':not correction and not backfill,
            'signals':{m:'NO' for m in new_excluded},'newly_excluded_market_ids':new_excluded,
            'incremental_signal':'new_provisional_bracket_exclusion' if new_excluded else 'no_new_bracket_information',
            'changed_reports':sorted((r['observation_id'],r['report_sha256']) for r in changed)}
    return state, expected, rejected


def verify(tape_path, *, selection=None, expected_event=None):
    inspection = window_tape.inspect_tape(tape_path, verify=False)
    header = inspection['header']; metadata = header['metadata']; frozen = metadata['selection']
    design=metadata.get('spec',{})
    require(all(design.get(k)==v for k,v in {'lead_seconds':900,'post_seconds':1800,
        'discovery_seconds':5400,'absolute_seconds':7200,'real_orders':0,'paid_services':False}.items()),
        'capture design differs from witness window policy')
    if selection is not None: require(canonical(selection)==canonical(frozen), 'supplied selection differs from frozen roster')
    selection = frozen
    require(len(selection.get('sources',[])) == 1, 'one source required')
    source = selection['sources'][0]
    require(source.get('station') in STATIONS, 'unreviewed station')
    require(set(source['market_ids'])=={m['id'] for m in selection['markets']}
        =={b['market_id'] for b in source['brackets']},'source market mapping differs')
    for fmt,key in [('json','url'),('raw','raw_url')]:
        require(source[key] == f"https://aviationweather.gov/api/data/metar?ids={source['station']}&format={fmt}&hours=30", 'source URL differs')
    summary = inspection['manifest'].get('summary', {})
    start = summary.get('started_ms',header['started_ms'])
    require(type(start) is int and 0 <= header['started_ms']-start < 1000, 'capture start/header mismatch')
    absolute = start+7_200_000
    require(summary.get('absolute_end_ms',absolute)==absolute, 'absolute capture deadline differs')
    caches = OrderedDict(); latest_json=latest_raw=previous=pending=first=selected=None
    versions={}; counts=Counter(); generations=[]; rejected=Counter(); last_news=0; previous_record=0
    for envelope in window_tape.iter_rows(tape_path):
        counts['canonical_rows']+=1
        stream,value,seq = envelope['stream'],envelope['value'],envelope['sequence']
        recorded = ms(envelope['recorded_at']); require(recorded>=previous_record,'recording clock rollback');previous_record=recorded
        if stream == 'http_receipts' and value.get('url') in (source['url'],source['raw_url']):
            counts['source_http_responses']+=1
            require(counts['source_http_responses']<=MAX_POLLS*2,'source HTTP witness bound')
            ref=value['body_ref'];key=ref['sha256']
            require(ref==inspection['blobs'].get(key),'HTTP reference differs from verified blob roster')
            if key not in caches:
                caches[key]=window_tape.read_blob(tape_path,ref,max_bytes=MAX_BODY)
                if len(caches)>4:caches.popitem(last=False)
            body=caches[key]
            response=(value,body,seq,recorded)
            if value['url']==source['url']:latest_json=response
            else:latest_raw=response
        elif stream == 'news':
            counts['news_polls']+=1;require(counts['news_polls']<=MAX_POLLS,'news witness bound')
            require(pending is None,'derived source generation lacks candidate record')
            require(latest_json is not None and latest_json[2]>last_news,'news has no fresh HTTP receipt')
            last_news=seq
            require(value.get('source_sha256')==latest_json[0]['body_sha256'],'news source hash differs')
            try:state,candidate,reasons=derive(source,latest_json,latest_raw,previous,{k:set(v) for k,v in versions.items()})
            except (ValueError,KeyError,TypeError,ArithmeticError) as exc:
                require(value.get('valid') is False,'source record asserts validity despite independent rejection: '+str(exc))
                counts['invalid_source_polls']+=1;rejected[str(exc)]+=1;continue
            if value.get('valid') is not True:
                counts['conservatively_rejected_valid_source_polls']+=1;continue
            for key in ('known_max','received_ms','received_monotonic_ns'):
                require(value.get(key)==state[key], 'source state differs: '+key)
            actual_reports=value.get('reports',{})
            require(set(actual_reports)==set(state['reports']),'source report roster differs')
            for key,r in state['reports'].items():
                for field in ('report_sha256','observed_ms','rounded_temperature','is_correction'):
                    require(actual_reports[key].get(field)==r[field], 'source report interpretation differs: '+field)
                versions.setdefault(key,set()).add(r['report_sha256'])
            require(sum(len(v) for v in versions.values())<=MAX_VERSION_HASHES,'source version witness bound')
            counts['valid_source_polls']+=1
            if previous is None:counts['baselines']+=1
            previous=state;pending=candidate;rejected.update(reasons)
        elif stream == 'source_candidates':
            require(pending is not None,'candidate without independently derived source generation')
            require(len(generations)<MAX_GENERATIONS,'generation witness bound')
            for key,expected in pending.items():
                actual=value.get(key)
                if key=='changed_reports':actual=sorted((r['observation_id'],r['report_sha256']) for r in actual or [])
                require(actual==expected,'source candidate differs: '+key)
            require(value.get('original_source_verified') is True and value.get('publication_time_verified') is False
                and value.get('global_first_public_time_verified') is False and value.get('provisional') is True,
                'candidate overclaims original/publication/finality evidence')
            require(value.get('market_ids')==source['market_ids']
                and value.get('source_kind')=='official_metar_observation'
                and value.get('temperature_unit')==STATIONS[source['station']][1], 'candidate source/market/unit differs')
            source_floor=max(pending['received_ms'],pending['raw_corroboration_received_ms'])+1
            require(value.get('announcement_ms')==source_floor and value.get('source_available_ms')==source_floor,
                'candidate parser-ready floor differs from corroboration receipts')
            source_id='awc:'+source['station']+':'+digest(canonical(pending['changed_reports']).encode())
            require(value.get('id')==source_id and value.get('report_id')==source_id,'source candidate identity differs')
            available=recorded+1
            eligible=(pending['capture_trigger_eligible'] and start+900000<=available<=start+5400000 and available+1800000<=absolute)
            witness={k:v for k,v in pending.items() if k!='changed_reports'}
            witness.update(candidate_id=value['id'],candidate_sequence=seq,available_ms=available,eligible=eligible,
                changed_reports_count=len(pending['changed_reports']),
                changed_reports_sha256=digest(canonical(pending['changed_reports']).encode()))
            generations.append(witness);counts['source_generations']+=1
            if pending['signals']:counts['generations_with_incremental_signal']+=1
            if eligible and first is None:first=witness
            pending=None
        elif stream == 'selected_event':
            require(selected is None,'multiple selected events')
            require(first is not None,'selected event has no eligible source generation')
            require(value.get('report_id')==first['candidate_id'],'selected event is not first eligible generation')
            for key in ('announcement_ms','source_available_ms','available_ms'):
                require(value.get(key)==first['available_ms'],'selected event availability differs: '+key)
            require(value.get('selected_window_start_ms')==first['available_ms']-900000
                and value.get('selected_window_end_ms')==first['available_ms']+1800000,'selected45-minute boundaries differ')
            for key in ('source_sha256','raw_source_sha256','signals','is_correction','is_backfill','capture_trigger_eligible'):
                require(value.get(key)==first[key],'selected interpretation differs: '+key)
            require(recorded>=first['available_ms']-1,'selection precedes candidate availability')
            require(value.get('market_ids')==source['market_ids']
                and value.get('source_time_basis')=='local_recorder_availability'
                and value.get('global_first_publication_verified') is False,'selected event overclaims timing or mapping')
            selected=value;counts['selected_events']+=1
    require(pending is None,'last source generation lacks candidate record')
    require(counts['baselines']==1,'no single verified source baseline')
    require((first is None)==(selected is None),'first eligible source generation not selected')
    require(canonical(summary.get('selected_event'))==canonical(selected),'manifest selected event differs from tape')
    if expected_event is not None:require(canonical(expected_event)==canonical(selected),'expected event differs from tape')
    ended=summary.get('ended_ms')
    span=bool(selected and type(ended) is int and ended>=selected['selected_window_end_ms'] and inspection['status']=='completed')
    if summary.get('full_45minute_time_span') is True:require(span,'manifest falsely claims completed45-minute span')
    return {'schema':'independent-announcement-source-witness-v1','status':'verified_source_evidence',
        'witness_code_sha256':digest(Path(__file__).read_bytes()),'tape_manifest_sha256':digest((Path(tape_path)/'manifest.json').read_bytes()),
        'counts':dict(counts),'rejections':dict(rejected),'generations':generations,'selected_event':selected,
        'full_45minute_time_span':span,'book_coverage_verified':False,'global_first_publication_verified':False,
        'profitability_established':False,'real_orders':0,'scope':'Official-source identity/versions and local candidate selection only; orderbook coverage/economics require separate audit.'}


def main():
    parser=argparse.ArgumentParser();parser.add_argument('tape');parser.add_argument('--output',required=True);args=parser.parse_args()
    try:result=verify(args.tape)
    except Exception as exc:result={'status':'failed','error':type(exc).__name__+': '+str(exc),'real_orders':0}
    Path(args.output).write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps({k:v for k,v in result.items() if k not in ('generations','selected_event')}))
    return 0 if result['status']=='verified_source_evidence' else 1


if __name__=='__main__':raise SystemExit(main())
