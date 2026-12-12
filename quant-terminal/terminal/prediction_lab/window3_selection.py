"""Bounded prospective rule-and-liquidity selection; never requests orders."""
from copy import deepcopy
from datetime import date, datetime, timezone
from decimal import Decimal as D
from pathlib import Path
import re
import time

from . import window3_sources as sources, window_sources as legacy
from . import event_sources, reward_sources, acquisition_sources as core
from .reward_study import identifier, write_json, write_bytes, encoded, sha

POLICY = {'schema':'window3-liquidity-selection-v1', 'probes':2, 'probe_spacing_seconds':2,
    'max_markets':3, 'test_shares':'10', 'capital':'1000', 'max_roster_markets':24,
    'minimums':'CLOB shares and Gamma USDC checked separately for NO entry and exit',
    'ordering':'still-feasible finite brackets ascending upper bound; no later replacement',
    'both_outcomes':'both sides with at least10 displayed shares at best prices',
    'other_strategies':'must independently verify their own minimums and capacity',
    'real_orders':0, 'paid_services':False}


def eligible_market(market, books):
    reasons = []
    for outcome, token in market['tokens'].items():
        b = books.get(token, {})
        if not b.get('valid') or not b.get('bids') or not b.get('asks'):
            reasons.append(outcome+':missing_or_invalid_side'); continue
        if D(str(b['bids'][0][1])) < 10 or D(str(b['asks'][0][1])) < 10:
            reasons.append(outcome+':insufficient_best_level_size')
        if D(str(b['min_order_size'])) > 10:
            reasons.append(outcome+':share_minimum_exceeds_test_size')
        if outcome == 'NO':
            minimum = D(str(market['min_order_size']))
            if any(D(str(b[side][0][0]))*10 < minimum for side in ('bids','asks')):
                reasons.append('NO:notional_minimum_not_met')
            fee = market.get('fee_model') or {}
            if not (fee.get('exponent') == 1 and fee.get('takerOnly') is True and 0 <= D(str(fee.get('rate',-1))) <= 1):
                reasons.append('NO:unsupported_or_missing_fees')
            else:
                p = D(str(b['asks'][0][0])); cost = 10*(p+D(str(fee['rate']))*p*(1-p))+D('.001')
                if cost > D(POLICY['capital']): reasons.append('NO:unfunded_entry')
    return reasons


def prepare(root, identity, station, city_date):
    identifier(identity)
    if station not in legacy.CONFIG: raise ValueError('Unreviewed station')
    day = date.fromisoformat(city_date)
    city = {'RKSI':'seoul', 'KLGA':'nyc'}[station]
    slug = f'highest-temperature-in-{city}-on-{day.strftime("%B").lower()}-{day.day}-{day.year}'
    destination = Path(root)/'research/strategy-campaign-20261129/news'/identity
    destination.mkdir(parents=True, exist_ok=False)
    write_json(destination/'policy.json', POLICY)
    write_json(destination/'source-pins.json', {name:sha((Path(__file__).parent/name).read_bytes())
        for name in ('window3_selection.py','window3_sources.py','window2_sources.py','window_sources.py',
                     'event_sources.py','reward_sources.py','acquisition_sources.py')})
    client = sources.Window3PublicClient()
    retained = []
    def request(name, method, url, payload=None):
        response = client.request(name, method, url, payload)
        write_bytes(destination/(name+'.body'), response['body'], 16000000)
        write_json(destination/(name+'.receipt.json'), response['receipt'])
        retained.append({'name':name,'body_sha256':response['receipt']['body_sha256']})
        if response['error']: raise ValueError(name+': '+response['error'])
        return response
    try:
        meta = request('event', 'GET', 'https://gamma-api.polymarket.com/events/slug/'+slug)
        if not isinstance(meta['data'],dict) or not 1 <= len(meta['data'].get('markets',[])) <= POLICY['max_roster_markets']:
            raise ValueError('Event roster shape or bound')
        temporary = {'id':'discovery-'+station, 'kind':'awc_metar_observation', 'station':station,
            'city_date':city_date, 'url':sources.METAR_URLS[station]['json'], 'raw_url':sources.METAR_URLS[station]['raw'],
            'market_ids':['discovery'], 'brackets':[{'market_id':'discovery','lower':None,'upper':None}]}
        initial = request('primary-baseline','GET',temporary['url'])
        baseline,_ = sources.interpret_primary_response(temporary,initial)
        # Reuse the complete exact-rule/identity validator for each finite pivot;
        # the union is the inspected roster, not a price-selected sample.
        roster = {}
        for m in meta['data']['markets']:
            label = m.get('groupItemTitle',''); match=re.fullmatch(r'(-?\d+)(?:-(-?\d+))?°'+legacy.CONFIG[station]['unit'],label)
            if not match: continue
            subset=legacy.select_event(meta['data'],meta['receipt'],{**baseline,'known_max':int(match[1])},station=station,city_date=city_date)
            roster.update({x['id']:x for x in subset['markets']})
        candidates=sorted((m for m in roster.values() if m['bracket_upper'] is not None and m['bracket_upper']>=baseline['known_max']),key=lambda m:m['bracket_upper'])
        probes=[]; reasons={m['id']:[] for m in candidates}
        for probe in range(2):
            books={}
            for offset in range(0,len(candidates),3):
                group=candidates[offset:offset+3]; owners={t:m for m in group for t in m['tokens'].values()}
                response=request(f'books-{probe}-{offset}', 'POST',core.BOOKS_URL,[{'token_id':t} for t in owners])
                from .window3_capture import book_batch_index
                indexed,error=book_batch_index(response,owners)
                if error: raise ValueError(error)
                for token,market in owners.items(): books[token]=reward_sources.normalize_poly_book(indexed[token],response['receipt'],market,token)
            probes.append(books)
            for market in candidates: reasons[market['id']].extend(f'probe{probe}:'+x for x in eligible_market(market,books))
            if probe==0: time.sleep(POLICY['probe_spacing_seconds'])
        selected=[m for m in candidates if not reasons[m['id']]][:3]
        write_json(destination/'liquidity-evidence.json',{'baseline':baseline,'roster':list(roster.values()),'probes':probes,'rejection_reasons':reasons},16000000)
        if not selected: raise ValueError('No still-feasible market passes both liquidity/minimum probes')
        source={**temporary,'id':'awc-'+station.lower()+'-'+city_date,'market_ids':[m['id'] for m in selected],
            'brackets':[{'market_id':m['id'],'lower':m['bracket_lower'],'upper':m['bracket_upper']} for m in selected], 'poll_interval_seconds':5}
        source['comparison_feeds']=sources.feed_specs(source)
        selection={'id':identity,'kind':'liquidity_qualified_primary_observation','markets':selected,'sources':[source],
            'source_baseline_for_selection_only':baseline,'requires_new_collector_baseline':True,
            'selection_policy':deepcopy(POLICY),'no_real_trades':True,'provisional_source':True,
            'selection_evidence_sha256':sha((destination/'liquidity-evidence.json').read_bytes())}
        write_json(destination/'selection.json',selection)
        result={'status':'selected','selection':str(destination/'selection.json'),'markets':len(selected),
            'brackets':[m['bracket_upper'] for m in selected],'selection_sha256':sha((destination/'selection.json').read_bytes()),
            'selection_canonical_sha256':sha(encoded(selection))}
    except Exception as exc:
        result={'status':'blocked_data','error':type(exc).__name__+': '+str(exc)}
    finally:
        client.close()
    result.update(policy=POLICY,created_at_utc=datetime.now(timezone.utc).isoformat(),retained=retained,real_orders=0,paid_services=False)
    write_json(destination/'report.json',result)
    return result
