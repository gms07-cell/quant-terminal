"""Bounded public Polymarket basket snapshots; never sends trading requests.

REST snapshots do not establish atomic execution or a continuous book history.
All acquisitions are new, exclusive directories; the loader verifies provenance.
"""
from __future__ import annotations

from collections import Counter
from datetime import datetime, timezone, timedelta
from decimal import Decimal, InvalidOperation
import hashlib
import json
import math
from pathlib import Path
import re
import time
from urllib.parse import urlencode, urlparse
import uuid

import requests

GAMMA = 'https://gamma-api.polymarket.com'
CLOB = 'https://clob.polymarket.com'
MAX_RESPONSE = 8_000_000
MAX_FILE = 100_000_000
SOURCES = ['https://docs.polymarket.com/api-reference/events/list-events',
           'https://docs.polymarket.com/market-data/discover-markets',
           'https://docs.polymarket.com/market-data/prices-order-books',
           'https://docs.polymarket.com/concepts/negative-risk']
LIMITATIONS = [
    'A bounded catalogue sample, not a complete or point-in-time market universe.',
    'REST snapshots do not reconstruct updates between reads or prove simultaneous fills.',
    'Exchange timestamps may describe last book changes; local receipt is not exchange freshness.',
    'Complete Gamma event membership is retained, but hidden/on-chain registry completeness is not independently verified.',
    'Rules, void payouts, fee mechanics, collateral and conversion paths need independent review; no executable-arbitrage claim.',
]


def _bytes(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def _sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _json(raw):
    def invalid(value):
        raise ValueError('Nonfinite JSON: '+value)
    def pairs(items):
        result = {}
        for key, value in items:
            if key in result:
                raise ValueError('Duplicate JSON key: '+key)
            result[key] = value
        return result
    return json.loads(raw, parse_constant=invalid, object_pairs_hook=pairs)


def _stamp():
    return datetime.now(timezone.utc).isoformat()


def _integer(value, low, high, name):
    if isinstance(value, bool) or not isinstance(value, int) or not low <= value <= high:
        raise ValueError(f'{name} must be an integer from {low} to {high}')


def _number(value, low, high, name):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or not low <= value <= high:
        raise ValueError(f'{name} must be finite and between {low} and {high}')


def _decimal(value, low=Decimal(0), high=Decimal('1e30'), positive=False):
    if isinstance(value, (bool, dict, list)) or value is None:
        raise ValueError('Invalid decimal')
    text = str(value)
    if len(text) > 80:
        raise ValueError('Decimal exceeds length limit')
    try:
        result = Decimal(text)
    except InvalidOperation as exc:
        raise ValueError('Invalid decimal') from exc
    if (not result.is_finite() or len(result.as_tuple().digits)>48 or
            not -18<=result.as_tuple().exponent<=30 or
            not low <= result <= high or (positive and result == 0)):
        raise ValueError('Decimal outside valid bounds')
    return format(result, 'f')


def _identifier(value):
    if not isinstance(value, str) or not re.fullmatch(r'[0-9]{1,100}', value):
        raise ValueError('Expected numeric provider identifier')
    return value


def _array(value):
    if isinstance(value, str):
        value = _json(value)
    if not isinstance(value, list):
        raise ValueError('Expected array')
    return value


def _date(value):
    if not isinstance(value, str):
        raise ValueError('Missing timezone-aware date')
    d = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if d.tzinfo is None:
        raise ValueError('Naive date')
    return d.astimezone(timezone.utc)


def _critical(event):
    """Hash rules/registry/fees/trading constraints, excluding quote/volume churn."""
    event_fields = ['id', 'title', 'description', 'negRisk', 'negRiskMarketID', 'negRiskAugmented',
                    'active', 'closed', 'archived', 'endDate']
    market_fields = ['id', 'question', 'description', 'groupItemTitle', 'groupItemThreshold',
                     'outcomes', 'version', 'clobTokenIds', 'positionIds', 'conditionId',
                     'negRisk', 'negRiskMarketID', 'negRiskOther', 'active', 'closed', 'archived',
                     'acceptingOrders', 'enableOrderBook', 'endDate', 'resolutionSource',
                     'feesEnabled', 'feeType', 'feeSchedule', 'makerBaseFee', 'takerBaseFee',
                     'orderMinSize', 'orderPriceMinTickSize', 'collateralToken', 'collateral',
                     'fallbackResolutionType', 'resolutionMechanism']
    return {**{k: event.get(k) for k in event_fields},
            'markets': sorted([{k: m.get(k) for k in market_fields} for m in event.get('markets', [])],
                              key=lambda m: str(m.get('id')))}


def normalize_event(event, raw_ref, start, end):
    if not isinstance(event, dict):
        raise ValueError('Event must be an object')
    eid = _identifier(str(event.get('id', '')))
    if event.get('active') is not True or event.get('closed') is not False or event.get('archived') is True:
        raise ValueError('event_not_open')
    if event.get('negRisk') is not True or event.get('negRiskAugmented') is not False:
        raise ValueError('not_explicit_non_augmented_negative_risk')
    if not start < _date(event.get('endDate')) <= end:
        raise ValueError('event_end_outside_frozen_30_day_window')
    group_id = event.get('negRiskMarketID')
    if not isinstance(group_id, str) or not re.fullmatch(r'0x[0-9a-fA-F]{64}', group_id):
        raise ValueError('missing_group_identity')
    children = event.get('markets')
    if not isinstance(children, list) or not 2 <= len(children) <= 6:
        raise ValueError('whole_registry_not_2_to_6_markets')
    markets, ids, assets = [], set(), set()
    for m in children:
        if not isinstance(m, dict):
            raise ValueError('invalid_registry_child')
        mid = _identifier(str(m.get('id', '')))
        if mid in ids:
            raise ValueError('duplicate_market_identity')
        ids.add(mid)
        if (m.get('active') is not True or m.get('closed') is not False or m.get('archived') is True
                or m.get('acceptingOrders') is not True or m.get('enableOrderBook') is not True):
            raise ValueError('whole_group_rejected_child_not_tradeable')
        if m.get('negRisk') is not True or m.get('negRiskMarketID') != group_id or m.get('negRiskOther') is True:
            raise ValueError('whole_group_rejected_registry_or_placeholder')
        version = m.get('version')
        if version not in ('v1', 'v2'):
            raise ValueError('unknown_protocol_version')
        outcomes = _array(m.get('outcomes'))
        if len(outcomes) != 2 or set(outcomes) != {'Yes', 'No'}:
            raise ValueError('ambiguous_binary_outcomes')
        tokens = _array(m.get('positionIds' if version == 'v2' else 'clobTokenIds'))
        if len(tokens) != 2:
            raise ValueError('missing_outcome_identifiers')
        tokens = [_identifier(t) for t in tokens]
        if len(set(tokens)) != 2 or any(t in assets for t in tokens):
            raise ValueError('duplicate_outcome_identity')
        assets.update(tokens)
        if not isinstance(m.get('conditionId'),str) or not re.fullmatch(r'0x[0-9a-fA-F]{64}',m['conditionId']):
            raise ValueError('missing_condition_identity')
        description = m.get('description')
        if not isinstance(description, str) or not description.strip():
            raise ValueError('missing_resolution_rules')
        markets.append({'market_id': mid, 'question': m.get('question'), 'version': version,
                        'condition_id': m.get('conditionId'), 'yes_asset_id': tokens[outcomes.index('Yes')],
                        'no_asset_id': tokens[outcomes.index('No')], 'rule_text': description,
                        'rule_sha256': _sha(description.encode()), 'resolution_source': m.get('resolutionSource'),
                        'metadata_raw_ref': raw_ref, 'fees_enabled': m.get('feesEnabled'),
                        'fee_schedule': m.get('feeSchedule'), 'fee_type': m.get('feeType'),
                        'fees_verified': False, 'fee_provenance': {'raw_ref': raw_ref,
                            'note': 'Raw provider schedule retained; rate/exponent/units and protocol application not independently verified.'},
                        'min_order_size': m.get('orderMinSize'), 'tick_size': m.get('orderPriceMinTickSize'),
                        'collateral': m.get('collateralToken', m.get('collateral'))})
    return {'group_id': group_id, 'event_id': eid, 'title': event.get('title'),
            'end_date': event.get('endDate'), 'neg_risk': True, 'augmented': False,
            'rules_verified': False, 'fees_verified': False, 'metadata_sha256': _sha(_bytes(_critical(event))),
            'metadata_raw_ref': raw_ref, 'registry_market_ids': sorted(ids),
            'registry_complete': 'All Gamma event children retained; protocol/hidden registry audit still required',
            'blockers': ['Contract exhaustiveness, void/cancel payouts and hidden registry unverified',
                         'Collateral, fee mechanics and conversion/redemption path not independently verified'],
            'markets': sorted(markets, key=lambda x: x['market_id'])}


class Acquisition:
    def __init__(self, root, kind, maximum):
        self.id = 'basket-'+kind+'-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')+'-'+uuid.uuid4().hex[:8]
        resolved_root=Path(root).resolve()
        self.base = resolved_root / 'cache/basket-research'
        ancestor=resolved_root
        for component in ('cache','basket-research'):
            ancestor=ancestor/component
            if ancestor.is_symlink() or (ancestor.exists() and not ancestor.is_dir()):
                raise ValueError('Acquisition ancestry must be directories, never symlinks')
            ancestor.mkdir(exist_ok=True)
        self.path = self.base / self.id
        self.path.mkdir(exist_ok=False)
        (self.path/'raw').mkdir()
        self.maximum, self.used, self.index = maximum, 0, 0
        self.artifacts, self.responses, self.errors = {}, [], []
        self.reserve = min(5_000_000, maximum//3)
        self.session = requests.Session()
        self.session.trust_env = False
        self.session.headers.update({'User-Agent': 'QuantTerminal-ReadOnly-BasketResearch/1.0'})

    def write(self, name, raw, reserve=None):
        if isinstance(raw, (dict, list)):
            raw = _bytes(raw)
        if reserve is None:
            reserve = max(self.reserve,len(_bytes(self.responses))+len(_bytes(self.errors))+120000)
        if self.used+len(raw)+reserve > self.maximum:
            raise ValueError('Acquisition byte cap reached')
        target = self.path/name
        if target.parent != self.path and target.parent != self.path/'raw':
            raise ValueError('Unsafe acquisition path')
        with target.open('xb') as f:
            f.write(raw)
        self.used += len(raw)
        self.artifacts[name] = {'sha256': _sha(raw), 'bytes': len(raw)}
        return name

    def fetch(self, url, *, body=None, timeout=10):
        parsed = urlparse(url)
        allowed = (parsed.scheme == 'https' and not parsed.fragment and not parsed.username and
                   ((parsed.netloc == 'gamma-api.polymarket.com' and
                     (parsed.path == '/events' or re.fullmatch(r'/events/[0-9]+', parsed.path))) or
                    (parsed.netloc == 'clob.polymarket.com' and parsed.path == '/books')))
        if not allowed or (body is not None and (parsed.netloc, parsed.path) != ('clob.polymarket.com','/books')):
            raise ValueError('Only public event metadata and read-only book batches are allowed')
        if self.index >= 1000:
            raise ValueError('Acquisition request-count cap reached')
        reserve=max(self.reserve,len(_bytes(self.responses))+len(_bytes(self.errors))+120000)
        if self.used+MAX_RESPONSE+reserve > self.maximum:
            # Limit each read to remaining capacity rather than exceed the disk budget.
            limit = self.maximum-self.used-reserve
        else:
            limit = MAX_RESPONSE
        if limit < 1024:
            raise ValueError('Acquisition byte cap reached')
        index = self.index
        self.index += 1
        start, mono = time.time(), time.monotonic()
        record = {'url':url,'method':'POST' if body is not None else 'GET','request_body':body,
                  'requested_at':start,'index':index}
        raw = bytearray()
        try:
            with self.session.request(record['method'], url, json=body, timeout=(min(5,timeout),timeout),
                                      stream=True, allow_redirects=False) as response:
                record['http_status'] = response.status_code
                record['response_date'] = response.headers.get('Date')
                record['content_type'] = response.headers.get('Content-Type')
                record['encoding'] = response.encoding
                for chunk in response.iter_content(65536):
                    if time.monotonic()-mono > timeout:
                        raise TimeoutError('Response time budget exceeded')
                    if len(raw)+len(chunk) > limit:
                        raise ValueError('Response exceeds remaining byte cap')
                    raw.extend(chunk)
                record['received_at'] = time.time()
                record['elapsed_seconds'] = time.monotonic()-mono
                raw_ref = f'raw/{index:06d}.response'
                self.write(raw_ref, bytes(raw))
                record['raw_ref'] = raw_ref
                if response.status_code != 200:
                    raise ValueError(f'HTTP {response.status_code}')
                value = _json(raw)
        except (Exception, KeyboardInterrupt) as exc:
            record.update(received_at=time.time(),elapsed_seconds=time.monotonic()-mono,
                          error=str(exc),error_type=type(exc).__name__)
            if 'raw_ref' not in record and raw:
                try:
                    record['raw_ref'] = self.write(f'raw/{index:06d}.partial', bytes(raw))
                    record['partial_body'] = True
                except ValueError:
                    record['body_not_retained_due_to_cap'] = True
            self.errors.append(dict(record))
            if isinstance(exc,KeyboardInterrupt):
                raise
            value = None
        finally:
            self.responses.append(record)
        return value, record

    def finish(self, kind, status, summary, extra=None):
        self.session.close()
        self.write('requests.json',self.responses,reserve=0)
        self.write('errors.json',self.errors,reserve=0)
        self.write('summary.json',{'status':status,**summary},reserve=0)
        manifest = {'schema_version':1,'dataset_id':self.id,'kind':kind,'status':status,
                    'created_at':summary.get('started_at'),'finished_at':_stamp(),
                    'artifacts':self.artifacts,'sources':SOURCES,'summary':summary,**(extra or {})}
        # A small final manifest is outside the payload cap, bounded by the fixed request count.
        with (self.path/'manifest.json').open('xb') as handle:
            handle.write(_bytes(manifest))
        return {'dataset_id':self.id,'status':status,'path':str(self.path),'summary':summary,
                'interrupted':summary.get('interrupted',False),
                'errors':self.errors,'manifest_sha256':_sha(_bytes(manifest))}


def discover(root, max_groups=3, max_events=100):
    _integer(max_groups,1,10,'max_groups')
    _integer(max_events,1,1000,'max_events')
    a = Acquisition(root,'universe',50_000_000)
    created = datetime.now(timezone.utc)
    end = created+timedelta(days=30)
    plan = {'max_groups':max_groups,'max_events':max_events,'date_start':created.isoformat(),
            'date_end':end.isoformat(),'acquisition_revision':2,
            'order':'negRisk,endDate,id descending then SHA256(group ID)',
            'provider_query':{'active':'true','closed':'false','order':'negRisk,endDate,id','ascending':'false'},
            'provider_neg_risk_filter':None,
            'selection_note':'No documented negative-risk query filter; stable provider ordering places the target universe first within the same catalogue cap. All rows still receive full client eligibility checks.',
            'versions_requested':['v1','v2'],'whole_registry_required':True,'max_market_count':6,
            'min_market_count':2,'endpoint':'/events','no_profit_or_volume_ranking':True}
    a.write('acquisition-spec.json',plan)
    seen, groups, excluded = set(), [], []
    status = 'completed'
    try:
        offset = 0
        candidates = []
        while len(seen) < max_events:
            params = [('active','true'),('closed','false'),('limit',str(min(100,max_events-len(seen)))),
                      ('offset',str(offset)),('order','negRisk,endDate,id'),('ascending','false'),
                      ('end_date_min',created.isoformat()),('end_date_max',end.isoformat()),
                      ('version','v1'),('version','v2')]
            rows, record = a.fetch(GAMMA+'/events?'+urlencode(params))
            if not isinstance(rows,list):
                status = 'partial' if seen else 'failed'
                break
            if not rows:
                break
            new = 0
            for event in rows[:max_events-len(seen)]:
                eid = str(event.get('id','')) if isinstance(event,dict) else ''
                if eid in seen:
                    continue
                seen.add(eid);new += 1
                try:
                    g = normalize_event(event,record['raw_ref'],created,end)
                    candidates.append(g)
                except (ValueError,TypeError,KeyError) as exc:
                    excluded.append({'event_id':eid,'reason':str(exc),'raw_ref':record.get('raw_ref'),
                                     'registry_market_ids':[str(m.get('id')) for m in event.get('markets',[]) if isinstance(m,dict)] if isinstance(event,dict) else []})
            offset += len(rows)
            if not new or len(rows) < min(100,max_events-(len(seen)-new)):
                break
        chosen_ids = set()
        for item in sorted(candidates,key=lambda g:_sha(('basket-v1:'+g['group_id']).encode())):
            if len(groups)>=max_groups:
                break
            if item['group_id'] in chosen_ids:
                continue
            event, record = a.fetch(GAMMA+'/events/'+item['event_id'])
            try:
                g = normalize_event(event,record['raw_ref'],created,end)
                if g['group_id'] != item['group_id']:
                    raise ValueError('group_identity_changed_during_discovery')
                groups.append(g);chosen_ids.add(g['group_id'])
            except (ValueError,TypeError,KeyError) as exc:
                excluded.append({'event_id':item['event_id'],'reason':str(exc),'raw_ref':record.get('raw_ref')})
        if not groups:
            status = 'failed' if a.errors else 'empty'
        elif a.errors:
            status = 'partial'
    except (Exception, KeyboardInterrupt) as exc:
        a.errors.append({'error':str(exc) or 'Interrupted by user','error_type':type(exc).__name__,'stage':'discovery'})
        status = 'partial' if groups else 'failed'
    universe = {'schema_version':1,'dataset_id':a.id,'created_at':created.isoformat(),'selection':plan,
                'groups':groups,'limitations':LIMITATIONS}
    a.write('universe.json',universe,reserve=0)
    a.write('excluded-events.json',excluded,reserve=0)
    return a.finish('universe',status,{'started_at':created.isoformat(),'events_inspected':len(seen),
                     'groups':len(groups),'markets':sum(len(g['markets']) for g in groups),
                     'excluded_events':len(excluded),'exclusion_reasons':dict(Counter(e['reason'] for e in excluded)),
                     'catalogue_cap_reached':len(seen)>=max_events,
                     'interrupted':any(e.get('error_type')=='KeyboardInterrupt' for e in a.errors)})


def _safe_folder(root, directory):
    base = Path(root).resolve()/'cache/basket-research'
    path = Path(directory)
    if not path.is_absolute():
        path = (base/path) if len(path.parts)==1 else Path(root).resolve()/path
    if path.name in ('universe.json','manifest.json'):
        path=path.parent
    # Reject symlinks before resolve, including any ancestor below root.
    for part in (path, *path.parents):
        if part.is_symlink():
            raise ValueError('Symlink in basket dataset path')
        if part == Path(root).resolve():
            break
    if path.resolve().parent != base.resolve() or not path.is_dir():
        raise ValueError('Dataset must be an immediate basket-research directory')
    return path.resolve()


def _load(root,directory,verify=True):
    folder = _safe_folder(root,directory)
    manifest_path=folder/'manifest.json'
    if manifest_path.is_symlink() or manifest_path.stat().st_size>2_000_000:
        raise ValueError('Invalid manifest')
    manifest=_json(manifest_path.read_bytes())
    if manifest.get('schema_version')!=1 or manifest.get('dataset_id')!=folder.name:
        raise ValueError('Dataset identity/schema mismatch')
    artifacts=manifest.get('artifacts')
    required={'universe.json','acquisition-spec.json','requests.json','errors.json','summary.json'}
    if manifest.get('kind')=='collection':
        required|={'snapshots.jsonl','source-manifest.json','source-universe.json','source-requests.json'}
    elif manifest.get('kind')!='universe':
        raise ValueError('Unknown dataset kind')
    if not isinstance(artifacts,dict) or not required<=artifacts.keys() or len(artifacts)>10000:
        raise ValueError('Mandatory provenance artifacts absent')
    total=0
    for name, item in artifacts.items():
        if (not isinstance(name,str) or len(name)>150 or '\\' in name or
                Path(name).is_absolute() or '..' in Path(name).parts):
            raise ValueError('Invalid artifact path')
        path=folder/name
        if any(p.is_symlink() for p in (path,*path.parents) if p != folder.parent):
            raise ValueError('Symlink artifact')
        if not path.resolve().is_relative_to(folder) or not path.is_file():
            raise ValueError('Missing or escaped artifact')
        size=path.stat().st_size
        if (not isinstance(item,dict) or item.get('bytes')!=size or size>MAX_FILE or
                not re.fullmatch(r'[a-f0-9]{64}',str(item.get('sha256','')))):
            raise ValueError('Invalid artifact metadata/size')
        total+=size
        if total>110_000_000:
            raise ValueError('Dataset exceeds loader byte budget')
        if verify and _sha(path.read_bytes())!=item['sha256']:
            raise ValueError('Artifact checksum mismatch: '+name)
    universe=_json((folder/'universe.json').read_bytes())
    validate_universe(universe)
    if universe['dataset_id']!=folder.name:
        raise ValueError('Universe identity mismatch')
    requests_log=_json((folder/'requests.json').read_bytes())
    if not isinstance(requests_log,list):
        raise ValueError('Invalid request provenance')
    for row in requests_log:
        if row.get('raw_ref') and row['raw_ref'] not in artifacts:
            raise ValueError('Response provenance missing from manifest')
    source_logs=_json((folder/'source-requests.json').read_bytes()) if manifest['kind']=='collection' else []
    records={row['raw_ref']:row for row in requests_log+source_logs if row.get('raw_ref')}
    selection=universe.get('selection',{})
    for group in universe['groups']:
        ref=group.get('metadata_raw_ref')
        if ref not in artifacts or ref not in records:
            raise ValueError('Group metadata provenance missing')
        record=records[ref]
        if record.get('url')!=GAMMA+'/events/'+group['event_id'] or record.get('http_status')!=200:
            raise ValueError('Group metadata must originate in a full event read')
        raw=_json((folder/ref).read_bytes())
        expected=normalize_event(raw,ref,_date(selection.get('date_start')),_date(selection.get('date_end')))
        if expected!=group:
            raise ValueError('Normalized group differs from source event')
    return folder,universe,manifest


def validate_universe(universe):
    if not isinstance(universe,dict) or universe.get('schema_version')!=1 or not isinstance(universe.get('groups'),list):
        raise ValueError('Invalid universe')
    if len(universe['groups'])>10:
        raise ValueError('Too many groups')
    groups,events,assets=set(),set(),set()
    for g in universe['groups']:
        if not isinstance(g,dict) or g.get('group_id') in groups or g.get('event_id') in events:
            raise ValueError('Duplicate/invalid group')
        groups.add(g.get('group_id'));events.add(g.get('event_id'))
        _identifier(g.get('event_id'))
        if not re.fullmatch(r'0x[0-9a-fA-F]{64}',str(g.get('group_id',''))) or not re.fullmatch(r'[a-f0-9]{64}',str(g.get('metadata_sha256',''))):
            raise ValueError('Invalid group identity/hash')
        if g.get('rules_verified') is not False or g.get('fees_verified') is not False:
            raise ValueError('Collector cannot attest independent rule/fee verification')
        markets=g.get('markets')
        if not isinstance(markets,list) or not 2<=len(markets)<=6:
            raise ValueError('Incomplete group registry')
        ids=[]
        for m in markets:
            ids.append(_identifier(m.get('market_id')))
            if m.get('version') not in ('v1','v2'):
                raise ValueError('Unknown protocol')
            for key in ('yes_asset_id','no_asset_id'):
                token=_identifier(m.get(key))
                if token in assets:
                    raise ValueError('Duplicate outcome asset')
                assets.add(token)
            if not isinstance(m.get('rule_text'),str) or _sha(m['rule_text'].encode())!=m.get('rule_sha256'):
                raise ValueError('Rule hash mismatch')
        if len(ids)!=len(set(ids)) or sorted(ids)!=g.get('registry_market_ids'):
            raise ValueError('Market registry mismatch')


def normalize_book(book, expected, record):
    if not isinstance(book,dict) or book.get('asset_id')!=expected:
        raise ValueError('Book asset identity mismatch')
    if not isinstance(book.get('hash'),str) or not 1<=len(book['hash'])<=200:
        raise ValueError('Missing book hash')
    timestamp=book.get('timestamp')
    # REST documentation declares Unix milliseconds, never guess ambiguous units.
    if timestamp is None:
        seconds=None
    elif isinstance(timestamp,bool) or not re.fullmatch(r'[0-9]{13}',str(timestamp)):
        raise ValueError('Book timestamp is not Unix milliseconds')
    else:
        seconds=int(timestamp)/1000
    levels={}
    for side in ('bids','asks'):
        if not isinstance(book.get(side),list) or len(book[side])>20000:
            raise ValueError('Invalid/oversize order book')
        rows=[];prices=set()
        for level in book[side]:
            if not isinstance(level,dict):
                raise ValueError('Malformed book level')
            p=_decimal(level.get('price'),high=Decimal(1))
            q=_decimal(level.get('size'),positive=True)
            if Decimal(p) in prices:
                raise ValueError('Duplicate book price level')
            prices.add(Decimal(p));rows.append([p,q])
        levels[side]=sorted(rows,key=lambda row:Decimal(row[0]),reverse=side=='bids')
    if levels['bids'] and levels['asks'] and Decimal(levels['bids'][0][0])>Decimal(levels['asks'][0][0]):
        raise ValueError('Crossed book')
    return {'asset_id':expected,'timestamp':seconds,'timestamp_raw':timestamp,
            'timestamp_unit':'unix_milliseconds','timestamp_semantics':'Provider book timestamp; last-change vs snapshot semantics unverified',
            'received_at':record['received_at'],'requested_at':record['requested_at'],
            'request_elapsed_seconds':record['elapsed_seconds'],**levels,
            'min_order_size':_decimal(book.get('min_order_size'),positive=True),
            'tick_size':_decimal(book.get('tick_size'),high=Decimal(1),positive=True),
            'hash':book.get('hash'),'condition_id':book.get('market'),'raw_ref':record['raw_ref']}


def collect(root, universe_path, duration_seconds=60, interval_seconds=5, max_bytes=50000000):
    _number(duration_seconds,1,900,'duration_seconds')
    _number(interval_seconds,1,60,'interval_seconds')
    _integer(max_bytes,1_000_000,100_000_000,'max_bytes')
    source_path,source,source_manifest=_load(root,universe_path,True)
    if source_manifest['kind']!='universe' or not source['groups']:
        raise ValueError('A nonempty discovery universe is required')
    source_raw_names=[name for name in source_manifest['artifacts'] if name.startswith('raw/')]
    source_size=sum(source_manifest['artifacts'][name]['bytes'] for name in source_raw_names)
    source_size+=(source_path/'universe.json').stat().st_size*2+(source_path/'manifest.json').stat().st_size+(source_path/'requests.json').stat().st_size
    if source_size+max_bytes//3+100000>=max_bytes:
        raise ValueError('Byte cap too small to retain source provenance and observations')
    a=Acquisition(root,'books',max_bytes)
    started=_stamp();start_mono=time.monotonic();deadline=start_mono+duration_seconds
    universe={**source,'dataset_id':a.id,'source_dataset_id':source['dataset_id']}
    a.write('universe.json',universe)
    a.write('source-universe.json',(source_path/'universe.json').read_bytes())
    a.write('source-manifest.json',(source_path/'manifest.json').read_bytes())
    a.write('source-requests.json',(source_path/'requests.json').read_bytes())
    for name in source_raw_names:
        a.write(name,(source_path/name).read_bytes())
    a.index=max([int(Path(name).name.split('.')[0]) for name in source_raw_names]+[-1])+1
    plan={'duration_seconds':duration_seconds,'interval_seconds':interval_seconds,'max_bytes':max_bytes,
          'source_dataset_id':source['dataset_id'],'source_manifest_sha256':_sha((source_path/'manifest.json').read_bytes()),
          'sampling':'One read-only batch per group; sequential groups; no continuity inference',
          'metadata_revalidation':'Full event after each batch; compare frozen rule/registry/status/fee hash'}
    a.write('acquisition-spec.json',plan)
    rows=[];cycle=0;status='completed';suspended=set()
    try:
        while time.monotonic()<deadline:
            cycle_start=time.monotonic()
            for group in universe['groups']:
                if time.monotonic()>=deadline:
                    break
                tokens=[m[k] for m in group['markets'] for k in ('yes_asset_id','no_asset_id')]
                row={'sample_id':f'{cycle}:{group["group_id"]}','group_id':group['group_id'],
                     'requested_at':time.time(),'received_at':None,'metadata_sha256':group['metadata_sha256'],
                     'metadata_changed':group['group_id'] in suspended,'books':[],'errors':[],
                     'requested_asset_ids':tokens}
                if group['group_id'] in suspended:
                    row['errors'].append('group_suspended_after_metadata_change')
                else:
                    remaining=max(0.1,deadline-time.monotonic())
                    books,record=a.fetch(CLOB+'/books',body=[{'token_id':t} for t in tokens],timeout=min(10,remaining))
                    row.update(requested_at=record['requested_at'],received_at=record['received_at'],
                               book_received_at=record['received_at'],
                               book_raw_ref=record.get('raw_ref'))
                    if not isinstance(books,list):
                        row['errors'].append('book_batch_failed: '+record.get('error','invalid response shape'))
                        books=[]
                    conditions={m[k]:m['condition_id'] for m in group['markets'] for k in ('yes_asset_id','no_asset_id')}
                    seen=set()
                    for book in books:
                        token=book.get('asset_id') if isinstance(book,dict) else None
                        try:
                            if token not in tokens or token in seen:
                                raise ValueError('Unexpected or duplicate asset in batch')
                            seen.add(token)
                            if book.get('market')!=conditions[token]:
                                raise ValueError('Book condition identity mismatch')
                            row['books'].append(normalize_book(book,token,record))
                        except (ValueError,KeyError,TypeError) as exc:
                            row['errors'].append(f'invalid_book:{token}: {exc}')
                    received={b['asset_id'] for b in row['books']}
                    row['missing_asset_ids']=[t for t in tokens if t not in received]
                    if row['missing_asset_ids']:
                        row['errors'].append('missing_outcome_books')
                    if time.monotonic()<deadline:
                        event,meta=a.fetch(GAMMA+'/events/'+group['event_id'],timeout=min(10,max(.1,deadline-time.monotonic())))
                        row['metadata_raw_ref']=meta.get('raw_ref')
                        row['metadata_received_at']=meta['received_at']
                        row['received_at']=max(row['received_at'],meta['received_at'])
                        if isinstance(event,dict) and isinstance(event.get('markets'),list):
                            current=_sha(_bytes(_critical(event)))
                            row['observed_metadata_sha256']=current
                            row['metadata_changed']=current!=group['metadata_sha256']
                            if row['metadata_changed']:
                                suspended.add(group['group_id'])
                                row['errors'].append('metadata_changed_group_suspended')
                        else:
                            row['metadata_changed']=True
                            row['errors'].append('metadata_revalidation_failed')
                    else:
                        row['metadata_changed']=True
                        row['errors'].append('metadata_revalidation_missed_deadline')
                row['received_at']=row['received_at'] or time.time()
                rows.append(row)
                # Append incrementally so interruption does not erase observations.
                raw=_bytes(row)+b'\n'
                if a.used+len(raw)+a.reserve>max_bytes:
                    raise ValueError('Acquisition byte cap reached')
                with (a.path/'snapshots.jsonl').open('ab') as handle:
                    handle.write(raw)
                a.used+=len(raw)
            cycle+=1
            delay=min(interval_seconds-(time.monotonic()-cycle_start),deadline-time.monotonic())
            if delay>0:
                time.sleep(delay)
    except (Exception, KeyboardInterrupt) as exc:
        a.errors.append({'error':str(exc) or 'Interrupted by user','error_type':type(exc).__name__,'stage':'collection'})
        status='partial' if rows else 'failed'
    finally:
        if not (a.path/'snapshots.jsonl').exists():
            (a.path/'snapshots.jsonl').touch(exist_ok=False)
        raw=(a.path/'snapshots.jsonl').read_bytes()
        a.artifacts['snapshots.jsonl']={'sha256':_sha(raw),'bytes':len(raw)}
    if any(r['errors'] for r in rows) or a.errors:
        status='partial' if rows else 'failed'
    summary={'started_at':started,'finished_at':_stamp(),'groups':len(universe['groups']),
             'samples':len(rows),'books':sum(len(r['books']) for r in rows),'cycles':cycle,
             'samples_with_errors':sum(bool(r['errors']) for r in rows),'suspended_groups':len(suspended),
             'elapsed_seconds':time.monotonic()-start_mono,
             'interrupted':any(e.get('error_type')=='KeyboardInterrupt' for e in a.errors),
             'source_dataset_id':source['dataset_id'],'bytes_retained':a.used,
             'limitations':LIMITATIONS}
    return a.finish('collection',status,summary)


def load_collection(root,directory,verify=True):
    folder,universe,manifest=_load(root,directory,verify)
    if manifest['kind']!='collection':
        raise ValueError('Expected a collection dataset')
    plan=_json((folder/'acquisition-spec.json').read_bytes())
    source_raw=(folder/'source-manifest.json').read_bytes()
    if _sha(source_raw)!=plan.get('source_manifest_sha256'):
        raise ValueError('Source manifest identity mismatch')
    source=_json((folder/'source-universe.json').read_bytes())
    source_manifest=_json(source_raw)
    expected=source_manifest.get('artifacts',{}).get('universe.json',{}).get('sha256')
    if source_manifest.get('dataset_id')!=source.get('dataset_id'):
        raise ValueError('Source dataset identity mismatch')
    if _sha((folder/'source-universe.json').read_bytes())!=expected:
        raise ValueError('Source universe provenance mismatch')
    for name,item in source_manifest.get('artifacts',{}).items():
        if name.startswith('raw/') and manifest['artifacts'].get(name)!=item:
            raise ValueError('Source raw provenance missing or altered')
    source_requests=(folder/'source-requests.json').read_bytes()
    if _sha(source_requests)!=source_manifest.get('artifacts',{}).get('requests.json',{}).get('sha256'):
        raise ValueError('Source request log mismatch')
    if source.get('dataset_id')!=universe.get('source_dataset_id') or source.get('groups')!=universe.get('groups'):
        raise ValueError('Frozen groups differ from source universe')
    request_records=_json((folder/'requests.json').read_bytes())
    requests_by_ref={r['raw_ref']:r for r in request_records if r.get('raw_ref')}
    raw_cache={}
    def raw_response(ref):
        if ref not in manifest['artifacts'] or ref not in requests_by_ref:
            raise ValueError('Observation provenance lacks request record')
        if ref not in raw_cache:
            try:
                raw_cache[ref]=_json((folder/ref).read_bytes())
            except (ValueError,UnicodeError):
                record=requests_by_ref[ref]
                if record.get('error') or record.get('http_status')!=200:
                    raw_cache[ref]=None
                else:
                    raise ValueError('Successful response has invalid JSON provenance')
        return raw_cache[ref],requests_by_ref[ref]
    snapshots=[];ids=set();groups={g['group_id']:g for g in universe['groups']}
    for line in (folder/'snapshots.jsonl').read_bytes().splitlines():
        row=_json(line)
        if not isinstance(row,dict) or row.get('sample_id') in ids or row.get('group_id') not in groups:
            raise ValueError('Duplicate or unknown sample identity')
        ids.add(row.get('sample_id'))
        group=groups[row['group_id']]
        if row.get('metadata_sha256')!=group['metadata_sha256']:
            raise ValueError('Snapshot group metadata mismatch')
        tokens={m[k] for m in group['markets'] for k in ('yes_asset_id','no_asset_id')}
        observed=set()
        if (not isinstance(row.get('requested_asset_ids'),list) or
                len(row['requested_asset_ids'])!=len(tokens) or set(row['requested_asset_ids'])!=tokens):
            raise ValueError('Requested snapshot registry mismatch')
        if not isinstance(row.get('errors'),list) or not isinstance(row.get('metadata_changed'),bool):
            raise ValueError('Missing observation gate metadata')
        for book in row.get('books',[]):
            if book.get('asset_id') not in tokens or book['asset_id'] in observed:
                raise ValueError('Unexpected/duplicate snapshot outcome')
            observed.add(book['asset_id'])
            expected_condition=next(m['condition_id'] for m in group['markets'] if book['asset_id'] in (m['yes_asset_id'],m['no_asset_id']))
            if book.get('condition_id')!=expected_condition:
                raise ValueError('Snapshot condition identity mismatch')
            raw,record=raw_response(book.get('raw_ref'))
            if record.get('url')!=CLOB+'/books' or record.get('method')!='POST' or record.get('http_status')!=200 or record.get('error') or not isinstance(raw,list):
                raise ValueError('Invalid book request provenance')
            matches=[value for value in raw if isinstance(value,dict) and value.get('asset_id')==book['asset_id']]
            if len(matches)!=1 or normalize_book(matches[0],book['asset_id'],record)!=book:
                raise ValueError('Normalized book differs from raw response/timing')
            if row['received_at']<book['received_at']:
                raise ValueError('Decision precedes book receipt')
        if not row['errors'] and observed!=tokens:
            raise ValueError('Incomplete snapshot incorrectly accepted')
        if 'missing_asset_ids' in row and set(row['missing_asset_ids'])!=tokens-observed:
            raise ValueError('Missing outcome registry mismatch')
        if row.get('metadata_raw_ref'):
            metadata,record=raw_response(row['metadata_raw_ref'])
            if record.get('url')!=GAMMA+'/events/'+group['event_id'] or record.get('method')!='GET':
                raise ValueError('Invalid metadata request provenance')
            if row.get('metadata_received_at')!=record['received_at'] or row['received_at']<record['received_at']:
                raise ValueError('Decision precedes metadata receipt')
            if record.get('http_status')==200 and not record.get('error') and isinstance(metadata,dict) and isinstance(metadata.get('markets'),list):
                actual=_sha(_bytes(_critical(metadata)))
                if row.get('observed_metadata_sha256')!=actual:
                    raise ValueError('Metadata hash differs from raw response')
                if not row['metadata_changed'] and actual!=group['metadata_sha256']:
                    raise ValueError('Changed metadata incorrectly accepted')
            elif not row['metadata_changed']:
                raise ValueError('Failed metadata revalidation incorrectly accepted')
        elif row['metadata_changed'] is False:
            raise ValueError('Missing metadata revalidation provenance')
        for key in ('requested_at','received_at'):
            _number(row.get(key),1,4102444800,key)
        if row['received_at']<row['requested_at']:
            raise ValueError('Receipt precedes request')
        snapshots.append(row)
        if len(snapshots)>10000:
            raise ValueError('Snapshot count exceeds bound')
    return {'universe':universe,'snapshots':snapshots,'manifest':manifest,
            'summary':_json((folder/'summary.json').read_bytes())}
