"""Independent sealed-tape cutoff/metadata/source audit; no strategy imports."""
from collections import Counter
from copy import deepcopy
from decimal import Decimal as D,ROUND_FLOOR
import argparse
import json
from pathlib import Path
import sys
from actual2_common import ROOT,BOOKS,require,sha,encoded,ms,clocks,number,decode,read_response,successful,body_levels
from actual2_sources import SourceWitness
if str(ROOT) not in sys.path:sys.path.insert(0,str(ROOT))
from terminal.prediction_lab import window_tape

def book_batch(response,owners):
    received=ms(response['receipt']['received_at']);base={'received_ms':received,'request_started_ms':ms(response['receipt']['requested_at']),
        'network_received_ns':response['receipt']['received_at']['wall_ns'],
        'source_sha256':response['receipt']['body_sha256'],'receipt_sequence':response['sequence']}
    try:
        successful(response,BOOKS,'POST');wanted=response['receipt']['request_json']
        require(isinstance(wanted,list) and all(isinstance(x,dict) and set(x)=={'token_id'} for x in wanted),'request token shape')
        ids=[str(x['token_id']) for x in wanted];require(len(ids)==len(set(ids)) and set(ids)==set(owners),'request token roster')
        payload=decode(response['body']);require(isinstance(payload,list) and all(isinstance(v,dict) for v in payload),'response token shape')
        ids=[str(v.get('asset_id')) for v in payload];require(len(ids)==len(set(ids)) and set(ids)==set(owners),'response token roster')
    except (ValueError,KeyError,TypeError) as exc:
        return {t:{**base,'normalization_valid':False,'valid':False,'reason':str(exc),'bids':[],'asks':[]} for t in owners}
    out={}
    for raw in payload:
        token=str(raw['asset_id']);row={**base,'bids':[],'asks':[],'normalization_valid':False,'valid':False}
        try:
            require(raw['market']==owners[token]['condition_id'],'book condition identity')
            row['bids']=body_levels(raw['bids'],True);row['asks']=body_levels(raw['asks'],False)
            if row['bids'] and row['asks']:require(number(row['bids'][0][0])<number(row['asks'][0][0]),'crossed book')
            venue=int(raw['timestamp']) if raw.get('timestamp') is not None else None
            require(venue is None or venue<=received+2000,'future venue book timestamp')
            minimum,tick=number(raw['min_order_size']),number(raw['tick_size'])
            require(minimum>0 and 0<tick<=1,'invalid CLOB minimum/tick')
            row.update(normalization_valid=True,valid=bool(row['bids'] and row['asks']),venue_ms=venue,
                minimum_shares=str(minimum),tick_size=str(tick))
            if not row['valid']:row['reason']='both_empty' if not row['bids'] and not row['asks'] else ('no_bid' if not row['bids'] else 'no_ask')
        except (ValueError,KeyError,TypeError,ArithmeticError) as exc:row.update(reason=str(exc),bids=[],asks=[])
        out[token]=row
    return out

def metadata(response,market):
    r=response['receipt'];out={'valid':False,'observed_ms':ms(r['received_at']),'source_sha256':r['body_sha256'],
        'fee_rate':None,'minimum_usdc':None}
    try:
        successful(response,'https://gamma-api.polymarket.com/markets/slug/'+market['slug']);raw=decode(response['body'])
        require(isinstance(raw,dict) and raw.get('conditionId')==market['condition_id'],'metadata condition identity')
        require(all(raw.get(k) is v for k,v in [('active',True),('closed',False),('acceptingOrders',True),('enableOrderBook',True)]),'market not active')
        require(raw.get('version')==market['version'] and raw['version'] in ('v1','v2'),'metadata protocol differs')
        tokens=raw.get('positionIds' if raw['version']=='v2' else 'clobTokenIds');tokens=decode(tokens) if isinstance(tokens,str) else tokens
        require(tokens==[market['tokens']['YES'],market['tokens']['NO']],'metadata token order differs')
        labels=raw.get('outcomes');labels=decode(labels) if isinstance(labels,str) else labels
        expected=market.get('outcome_labels',{'YES':'Yes','NO':'No'})
        require(labels==[expected['YES'],expected['NO']],'metadata outcome meaning differs')
        if market.get('rules_sha256'):require(sha(raw.get('description','').encode())==market['rules_sha256'],'metadata rules differ')
        out.update(valid=True,minimum_usdc=raw.get('orderMinSize'),raw_fee_model=raw.get('feeSchedule'))
        if raw.get('feesEnabled') is False:out['fee_rate']='0'
        elif raw.get('feesEnabled') is True:
            fee=raw.get('feeSchedule') or {}
            try:
                rate=number(fee['rate']);exponent=number(fee['exponent'])
                if 0<=rate<=1 and exponent==1 and fee.get('takerOnly') is True:out['fee_rate']=str(rate)
            except (ValueError,KeyError,TypeError,ArithmeticError):pass
    except (ValueError,KeyError,TypeError,ArithmeticError) as exc:out['reason']=str(exc)
    return out

class BooksWitness:
    def __init__(self,selection):
        self.markets={str(m['id']):m for m in selection['markets']}
        self.owners={str(t):{'market_id':str(m['id']),'condition_id':m['condition_id'],'outcome':o} for m in selection['markets'] for o,t in m['tokens'].items()}
        require(len(self.owners)==2*len(self.markets)<=6,'token roster bound/duplicates')
        self.pending=None;self.states={};self.settings={};self.eligibility={};self.resolved=set();self.checkpoints=0

    def receive(self,response):self.pending=book_batch(response,self.owners)

    def checkpoint(self,value,at):
        token=str(value['token_id']);require(token in self.owners and self.pending is not None,'checkpoint before raw response')
        raw=deepcopy(self.pending[token]);require(value['market_id']==self.owners[token]['market_id'],'checkpoint market identity')
        for key,wanted in [('source_sha256',raw['source_sha256']),('network_received_ms',raw['received_ms']),
            ('received_ms',raw['received_ms']),('request_started_ms',raw['request_started_ms']),('valid',raw['normalization_valid'])]:
            require(value.get(key)==wanted,'checkpoint raw binding differs: '+key)
        require(value.get('min_order_size_unit')=='shares' and value.get('kind')=='rest_snapshot' and value.get('independent') is True,'checkpoint semantics differ')
        require(raw['received_ms']<at,'checkpoint precedes response availability')
        for side in ('bids','asks'):
            require([[float(number(p)),float(number(q))] for p,q in raw[side]]==value.get(side),'checkpoint depth differs')
        if raw['normalization_valid']:
            require(value.get('exchange_ms')==raw['venue_ms'] and number(value['min_order_size'])==number(raw['minimum_shares'])
                and number(value['tick_size'])==number(raw['tick_size']),'checkpoint minimum/tick/venue differs')
        prior=self.states.get(token);accepted=(prior or {}).get('accepted')
        if raw['valid']:
            same=accepted is not None and raw['bids']==accepted['bids'] and raw['asks']==accepted['asks']
            watermark=(prior or {}).get('venue_watermark')
            if not same and watermark is not None and raw['venue_ms'] is not None and raw['venue_ms']<watermark:
                raw.update(valid=False,reason='older_conflicting_REST_depth')
            if not same and accepted is not None and raw['request_started_ms']<accepted['received_ms']:
                raw.update(valid=False,reason='overlapping_conflicting_REST_requests')
        state={'last':raw,'checkpoint_available_ms':at,'checkpoint_id':value.get('id'),'accepted':accepted,
            'venue_watermark':(prior or {}).get('venue_watermark')}
        if raw['valid']:
            state['accepted']=raw
            if raw['venue_ms'] is not None:state['venue_watermark']=max(raw['venue_ms'],state['venue_watermark'] or raw['venue_ms'])
        self.states[token]=state;self.checkpoints+=1

    def setting(self,response,value,at):
        market=str(value['market_id']);require(market in self.markets,'unknown metadata market')
        parsed=metadata(response,self.markets[market]);require(parsed['observed_ms']<at,'metadata before receipt')
        for key in ('valid','observed_ms','source_sha256'):require(value.get(key)==parsed[key],'metadata raw binding differs: '+key)
        if parsed['valid']:
            require(value.get('min_order_size')==parsed['minimum_usdc'] and value.get('fee_model')==parsed['raw_fee_model'],'normalized metadata payload differs')
        prior=self.settings.get(market);known=self.eligibility.get(market,False)
        require(prior is None or parsed['observed_ms']>=prior['observed_ms'],'metadata receipt regressed')
        if prior and parsed['observed_ms']==prior['observed_ms'] and parsed['source_sha256']!=prior['source_sha256']:known=False
        elif not parsed['valid']:known=False
        elif prior is None or parsed['observed_ms']>prior['observed_ms']:known=True
        self.settings[market]={**parsed,'available_ms':at};self.eligibility[market]=known

    def resolve(self,message,network):
        if message.get('event_type')!='market_resolved':return
        markets=[m for m in self.markets.values() if m['condition_id']==str(message.get('market'))]
        if not markets:return
        m=markets[0];tokens=set(m['tokens'].values());ids=message.get('assets_ids')
        if ids is None:ok=str(message.get('asset_id')) in tokens
        else:ok=isinstance(ids,list) and set(map(str,ids))==tokens
        if ok and int(message['timestamp'])<=network+2000 and (message.get('winning_asset_id') is None or str(message['winning_asset_id']) in tokens):self.resolved.add(str(m['id']))

    def sample(self,cutoff):
        rows=[]
        for token,owner in sorted(self.owners.items()):
            state=self.states.get(token);meta=self.settings.get(owner['market_id']);reasons=[]
            row={**owner,'token_id':token,'cutoff_ms':cutoff,'valid':False,'fee_rate':None,'minimum_usdc':None}
            if state is None:reasons.append('no_prior_checkpoint')
            else:
                last=state['last'];accepted=state['accepted'];require(state['checkpoint_available_ms']<=cutoff,'future checkpoint')
                row.update(checkpoint_available_ms=state['checkpoint_available_ms'],checkpoint_id=state['checkpoint_id'],
                    source_sha256=last['source_sha256'],network_received_ms=last['received_ms'],last_response_valid=last['valid'])
                row.update(latest_raw_bids=last['bids'],latest_raw_asks=last['asks'],
                    latest_bid_available=bool(last['bids']) if last['normalization_valid'] else None,
                    latest_ask_available=bool(last['asks']) if last['normalization_valid'] else None,
                    primary_requires_both_sides=True)
                if not last['valid']:reasons.append(last['reason'])
                if accepted:
                    row.update(bids=accepted['bids'],asks=accepted['asks'],minimum_shares=accepted['minimum_shares'],tick_size=accepted['tick_size'],
                        accepted_source_sha256=accepted['source_sha256'],quote_received_ms=accepted['received_ms'],depth_received_ms=accepted['received_ms'])
                    age=cutoff-accepted['received_ms']-1;row['quote_depth_age_ms']=age
                    physical_ns=cutoff*1000000-accepted['network_received_ns']
                    row.update(original_network_received_ns=accepted['network_received_ns'],literal_floor_receipt_age_ms=cutoff-accepted['received_ms'],
                        exact_network_age_ns=physical_ns,frozen_5s_availability_fresh=0<=age<=5000,
                        literal_floor_5s_fresh=0<=cutoff-accepted['received_ms']<=5000,
                        exact_network_5s_fresh=0<=physical_ns<=5000000000,
                        five_second_boundary_policy_differs=(0<=age<=5000)!=(0<=physical_ns<=5000000000))
                    if not 0<=age<=5000:reasons.append('quote_depth_not_fresh')
                else:reasons.append('no_accepted_two_sided_depth')
            if meta:
                require(meta['available_ms']<=cutoff,'future metadata');row.update(metadata_source_sha256=meta['source_sha256'],metadata_observed_ms=meta['observed_ms'],metadata_available_ms=meta['available_ms'],minimum_usdc=meta['minimum_usdc'])
                if meta['valid'] and 0<=cutoff-meta['observed_ms']<=60000:row['fee_rate']=meta['fee_rate']
                if not self.eligibility[owner['market_id']]:reasons.append('market_eligibility_unknown')
                if not 0<=cutoff-meta['observed_ms']-1<=60000:reasons.append('metadata_not_fresh')
            else:reasons.append('metadata_missing')
            if owner['market_id'] in self.resolved:reasons.append('market_resolved_terminal')
            row.update(valid=not reasons,reasons=reasons,actual_fills=0);rows.append(row)
        return rows

def cutoffs(event):
    if event is None:return {}
    anchor=event['announcement_ms'];out={anchor-1:['pre_update']}
    for delay in (5,10,30,60):
        for label,extra in [('decision',0),('arrival',1000),('exit',61000)]:out.setdefault(anchor+delay*1000+extra,[]).append(str(delay)+'s_'+label)
    return out

def audit(path):
    path=Path(path);inspection=window_tape.inspect_tape(path,verify=False)
    require(inspection['status'] in ('completed','no_event'),'sealed completed/no-event tape required')
    require(inspection['physical_bytes']<=768000000 and inspection['decoded_bytes']<=4000000000,'tape exceeds audit bounds')
    selection=inspection['header']['metadata']['selection'];summary=inspection['manifest']['summary'];event=summary['selected_event']
    design=inspection['header']['metadata']['spec']
    require(all(design.get(k)==v for k,v in {'mode':'first_verified_new_bracket_exclusion','lead_seconds':900,'post_seconds':1800,
        'discovery_seconds':5400,'absolute_seconds':7200,'real_orders':0,'paid_services':False}.items()),'capture design differs')
    require(summary['absolute_end_ms']==summary['started_ms']+7200000,'absolute capture deadline differs')
    require(set(selection['sources'][0]['market_ids'])=={str(m['id']) for m in selection['markets']},'source market roster differs')
    if event:
        a=event['announcement_ms'];require(inspection['status']=='completed' and event['selected_window_start_ms']==a-900000 and event['selected_window_end_ms']==a+1800000 and summary['started_ms']<=a-900000 and summary['ended_ms']>=a+1800000,'complete45-minute window absent')
    else:require(summary['ended_ms']>=summary['started_ms']+5400000,'no-event discovery ended early')
    labels=cutoffs(event);low=event['selected_window_start_ms'] if event else summary['started_ms'];high=event['selected_window_end_ms'] if event else summary['ended_ms']
    grid=set(range(low,high+1,1000));points=sorted(set(labels)|grid);require(len(points)<=8000,'coverage grid bound')
    index=0;books=BooksWitness(selection);source=SourceWitness(selection['sources'][0],summary['started_ms'],summary['absolute_end_ms'])
    urls={f['id']:f['url'] for f in selection['sources'][0]['comparison_feeds']};metadata_urls={'https://gamma-api.polymarket.com/markets/slug/'+m['slug']:str(m['id']) for m in selection['markets']}
    retained=set(urls.values())|set(metadata_urls)|{BOOKS};responses={};samples=[];counts=Counter();errors=[];gaps=[];last_seq=0;last_at=None;frames={}
    coverage={t:{'samples':0,'valid':0} for t in books.owners}
    def sample(at):
        rows=books.sample(at)
        if at in grid:
            for r in rows:coverage[r['token_id']]['samples']+=1;coverage[r['token_id']]['valid']+=int(r['valid'])
        if at in labels:samples.extend(rows)
    for row in window_tape.iter_rows(path):
        seq=row['sequence'];at=ms(row['recorded_at'])+1;require(seq>last_seq and (last_at is None or at>=last_at),'canonical sequence rollback');last_seq=seq;last_at=at
        require(seq<=3500000,'audit row budget')
        while index<len(points) and points[index]<at:sample(points[index]);index+=1
        stream,value=row['stream'],row['value'];counts[stream]+=1
        if stream=='http_receipts':
            if value.get('error') or value.get('status')!=200:errors.append({'sequence':seq,'url':value['url'],'status':value.get('status'),'error':value.get('error'),'available_ms':at})
            if value['url'] in retained:
                response=read_response(path,inspection,row);responses[value['url']]=response
                if value['url']==BOOKS:books.receive(response)
        elif stream=='checkpoints':books.checkpoint(value,at)
        elif stream=='settings':
            url=next(u for u,m in metadata_urls.items() if m==str(value['market_id']));require(url in responses,'metadata before raw response');books.setting(responses[url],value,at)
        elif stream=='source_observations':
            provider=value['provider_id'];response=responses[urls[provider]];require(response['receipt']['body_sha256']==value['response_sha256'],'source observation body mismatch')
            source.observe(provider,response,row['recorded_at']);source.check_observation(value)
        elif stream=='source_candidates':source.candidate(value,at)
        elif stream=='selected_event':source.select(value)
        elif stream=='gaps':gaps.append({**value,'recorded_available_ms':at})
        elif stream=='ws_frames':
            raw=value['raw_text'].encode();require(len(raw)==value['bytes'] and sha(raw)==value['body_sha256'],'WS raw mismatch')
            clocks(value['network_received_at'],row['recorded_at']);connection=value['connection_id'];sequence=value['frame_sequence']
            require(sequence==frames.get(connection,0)+1,'local WS sequence gap');frames[connection]=sequence
            if raw!=b'PONG':
                try:
                    payload=decode(raw);entries=payload if isinstance(payload,list) else [payload]
                    for message in entries:books.resolve(message,ms(value['network_received_at']))
                except (ValueError,KeyError,TypeError):pass #Malformed WS never becomes terminal evidence.
        require(len(errors)<=10000 and len(gaps)<=10000,'diagnostic budget')
    while index<len(points):sample(points[index]);index+=1
    for r in samples:r['labels']=labels[r['cutoff_ms']]
    for field,stream in [('book_views','checkpoints'),('source_polls','source_observations')]:require(summary[field]==counts[stream],'summary count differs: '+field)
    require(summary['ws']['frames']==counts['ws_frames'],'WS frame summary differs')
    require(summary['source_feed_polls']=={p:f['polls'] for p,f in source.feeds.items()},'provider poll denominator differs')
    result={'schema':'independent-window2-raw-cutoff-audit-v1','status':'verified','manifest_sha256':sha((path/'manifest.json').read_bytes()),
        'selected_event':event,'source_verification':source.finish(event),'full45minute_time_span':bool(event),'stream_counts':dict(counts),
        'http_errors':errors,'gaps':gaps,'local_ws_frame_sequences':frames,'cutoff_count':len(labels),'token_cutoff_rows':len(samples),
        'full_window_rest_coverage_by_token':coverage,
        'valid_token_cutoff_rows':sum(r['valid'] for r in samples),'cutoffs':samples,'checkpoint_count':books.checkpoints,
        'five_second_boundary_policy_differences':[{'token_id':r['token_id'],'cutoff_ms':r['cutoff_ms'],'exact_network_age_ns':r['exact_network_age_ns'],
            'frozen_availability_age_ms':r['quote_depth_age_ms']} for r in samples if r.get('five_second_boundary_policy_differs')],
        'book_age_policy':'Frozen cutoff_ms-floor(network_receipt_ms)-1 <=5000; exact physical-age differences are disclosed, not retuned',
        'physical_bytes':inspection['physical_bytes'],'decoded_bytes':inspection['decoded_bytes'],'actual_fills':0,'profitability_established':False,
        'code_hashes':{name:sha((Path(__file__).parent/name).read_bytes()) for name in ('actual2_common.py','actual2_sources.py','actual2_audit.py')}}
    require(len(encoded(result))<=64000000,'audit output bound');return result

def walk(levels,side,quantity,cash,rate,extra):
    left=D(str(quantity));cash=D(str(cash));rate=D(str(rate));extra=D(str(extra));gross=fees=other=D(0)
    for p,q in levels:
        p,q=D(p),D(q);take=min(left,q);unit=rate*p*(1-p)
        if side=='BUY':take=min(take,(cash/(p+unit+extra)).quantize(D('.00000001'),rounding=ROUND_FLOOR))
        elif unit+extra>p:take=min(take,(cash/(unit+extra-p)).quantize(D('.00000001'),rounding=ROUND_FLOOR))
        if take<=0:continue
        gross+=p*take;fees+=unit*take;other+=extra*take;cash+=(-p-unit-extra if side=='BUY' else p-unit-extra)*take;left-=take
        if not left:break
    require(cash>=0,'unfunded independent ledger')
    return {'quantity':D(str(quantity))-left,'cash':cash,'gross':gross,'fees':fees,'extra_cost':other}

def compare_result(witness,report):
    result=report.get('result',report);event=witness['selected_event'];rows={(r['token_id'],r['cutoff_ms']):r for r in witness['cutoffs']};mismatches=[]
    def check(ok,why):
        if not ok:mismatches.append(why)
    check(result.get('actual_fills')==0 and result.get('net_profit') is None and result.get('profitability_established') is False,'actual fill/profit claim')
    quality=result.get('quality',{})
    if quality:
        for token,own in witness['full_window_rest_coverage_by_token'].items():
            got=quality['coverage_by_token'][token];check(all(got[k]==own[k] for k in ('samples','valid')),token+':full-window REST coverage')
    if not event:
        check(result.get('cases')==[] and result.get('events')==[],'no-event invented cases');return mismatches
    check(len(result.get('cases',[]))==4*len(event['market_ids']),'case denominator')
    check(len(result.get('delay_diagnostics',[]))==4*len({r['token_id'] for r in witness['cutoffs']}),'diagnostic denominator')
    diagnostic_roster=[]
    for item in result.get('delay_diagnostics',[]):
        at=event['announcement_ms']+item['delay_seconds']*1000;token=item['token_id']
        diagnostic_roster.append((token,item['delay_seconds']))
        for label,extra in [('decision',0),('arrival',1000),('exit',61000)]:check(item[label+'_valid']==rows[token,at+extra]['valid'],f"{token}:{at}:{label}:validity")
        for prefix,cutoff in [('pre_update',event['announcement_ms']-1),('decision',at)]:
            own=rows[token,cutoff];check(item[prefix+'_valid']==own['valid'],f'{token}:{prefix}:valid')
            if own['valid']:
                check(D(item[prefix+'_bid'])==D(own['bids'][0][0]) and D(item[prefix+'_ask'])==D(own['asks'][0][0]),f'{token}:{prefix}:price')
    check(len(diagnostic_roster)==len(set(diagnostic_roster)) and set(diagnostic_roster)=={(t,d) for t in {r['token_id'] for r in witness['cutoffs']} for d in (5,10,30,60)},'diagnostic roster')
    seen=set()
    for case in result.get('cases',[]):
        market=case['market_id'];delay=case['delay_seconds'];key=(market,delay);check(key not in seen,'duplicate case');seen.add(key)
        direction=event['signals'].get(market);check(case['outcome']==direction,'case direction')
        check(case['announcement_ms']==event['announcement_ms'] and case['signal_source_sha256']==event['source_sha256'],f'{key}:source binding')
        check(case['actual_fills']==0 and case['profitability_established'] is False,f'{key}:realized case claim')
        at=event['announcement_ms']+delay*1000
        proof_token=next(r['token_id'] for r in witness['cutoffs'] if r['market_id']==market and r['outcome']==(direction or 'YES'))
        for label,extra in [('decision',0),('entry',1000),('exit',61000)]:
            own=rows[proof_token,at+extra];proof=case['point_in_time_fee_settings'][label]
            check((proof.get('rate') is None)==(own['fee_rate'] is None),f'{key}:{label}:fee knownness')
            if proof.get('rate') is not None and own['fee_rate'] is not None:check(D(proof['rate'])==D(own['fee_rate']),f'{key}:{label}:fee rate')
            if proof.get('settings'):
                check(proof['settings']['source_sha256']==own.get('metadata_source_sha256') and proof['settings']['observed_ms']==own.get('metadata_observed_ms'),f'{key}:{label}:fee provenance')
        if not direction:
            check(case['status']=='unavailable' and not case.get('ledgers'),'no-signal case');continue
        token=proof_token
        known,entry,exit_=[rows[token,at+x] for x in (0,1000,61000)]
        should=(known['valid'] and entry['valid'] and D(known.get('minimum_shares','999'))<=10)
        check((case['status']=='conditional_depth_diagnostic')==should,f'{key}:case availability')
        if not should:check(not case.get('ledgers') and bool(case.get('reason')),f'{key}:unavailable ledger/reason');continue
        check(case['decision_ms']==at and case['arrival_ms']==at+1000 and case['exit_ms']==at+61000,f'{key}:fixed action clocks')
        check(len(case.get('ledgers',[]))==8,f'{key}:fee sensitivity count')
        check({(D(l['fee_rate']),D(l['extra_cost_per_share'])) for l in case.get('ledgers',[])}=={(D(r),D(e)) for r in ('0','.01','.05','.07') for e in ('0','.005')},f'{key}:fee scenario roster')
        for ledger in case.get('ledgers',[]):
            rate,extra=ledger['fee_rate'],ledger['extra_cost_per_share'];buy=walk(entry['asks'],'BUY','10','1000',rate,extra)
            sell=walk(exit_['bids'],'SELL',buy['quantity'],buy['cash'],rate,extra) if exit_['valid'] else None
            cash=sell['cash'] if sell else buy['cash'];held=buy['quantity']-(sell['quantity'] if sell else 0)
            for label,operation in [('entry',buy),('exit',sell)]:
                got=ledger.get(label);check((got is None)==(operation is None),f'{key}:{label}:existence')
                if got is not None and operation is not None:
                    for name,value in operation.items():check(D(got[name])==value,f'{key}:{label}:{name}')
            check(D(ledger['cash'])==cash and D(ledger['unliquidated_shares'])==held,f'{key}:capital/inventory')
            check(list(map(D,ledger['terminal_pnl_bounds']))==[cash-1000,cash+held-1000],f'{key}:terminal bounds')
            check(ledger['actual_fills']==0 and ledger.get('net_profit') is None,f'{key}:implied realized result')
            matches=all(r['fee_rate'] is not None and D(r['fee_rate'])==D(rate) for r in (known,entry,exit_))
            eligible=matches and held==0 and buy['quantity']>0 and sell is not None
            for book,operation in ((entry,buy),(exit_,sell)):
                try:
                    minimum,notional=D(str(book['minimum_shares'])),D(str(book['minimum_usdc']))
                    eligible=eligible and minimum.is_finite() and notional.is_finite() and min(minimum,notional)>0 and operation is not None and operation['quantity']>=minimum and operation['gross']>=notional
                except (KeyError,ArithmeticError,ValueError,TypeError):eligible=False
            check(ledger['matches_current_fee_metadata']==matches and ledger['cost_eligible_conditional_roundtrip']==bool(eligible),f'{key}:cost eligibility')
            if held==0 and buy['quantity']>0:
                check(D(ledger['conditional_roundtrip_pnl'])==cash-1000,f'{key}:conditional PnL')
                for sensitivity in ledger['rounding_reserve_sensitivities']:
                    n=sensitivity['assumed_max_maker_fills_per_leg'];check(n in (1,10,100) and D(sensitivity['cash_pnl_after_additional_rounding_reserve'])==cash-1000-2*n*D('.00001'),f'{key}:rounding reserve')
    check(seen=={(m,d) for m in event['market_ids'] for d in (5,10,30,60)},'four-delay case roster')
    return mismatches

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('tape');parser.add_argument('--output',required=True);args=parser.parse_args()
    output=Path(args.output);require(not output.exists(),'audit output already exists')
    result=audit(args.tape);output.write_bytes(encoded(result)+b'\n')
    print(json.dumps({k:v for k,v in result.items() if k not in ('cutoffs','gaps','source_verification','selected_event','http_errors')}))
