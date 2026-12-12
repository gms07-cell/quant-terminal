"""Independent raw bulletin/interval/first-informative-candidate witness."""
from collections import Counter
from copy import deepcopy
from datetime import datetime,timedelta,timezone
import importlib.util
import re
from zoneinfo import ZoneInfo
from actual2_common import ROOT,require,sha,encoded,ms,clocks,successful

OLD=ROOT/'research/announcement-window-20261127/review/source_witness.py'
require(sha(OLD.read_bytes())=='fe9f8e22a76cf084cf7c8e723f8aabb061eb0a28a7af7274da78f0cbbe9b8166','independent legacy parser changed')
spec=importlib.util.spec_from_file_location('_independent_original_source_parser',OLD)
old=importlib.util.module_from_spec(spec);spec.loader.exec_module(old)

def canonical_line(text):return ' '.join(text.strip().rstrip('=').split()).removeprefix('METAR ')

def raw_report(source,text,received,observed=None):
    normalized=canonical_line(text);parts=normalized.split()
    require(parts and parts[0]!='SPECI','special observation')
    index=1 if parts and parts[0]=='COR' else 0
    require(len(parts)>index+2 and parts[index]==source['station'],'station/header differs')
    require(re.fullmatch(r'\d{6}Z',parts[index+1]),'raw observation header differs')
    zone=ZoneInfo(old.STATIONS[source['station']][0]);start=datetime.fromisoformat(source['city_date']).replace(tzinfo=zone)
    lo,hi=start.astimezone(timezone.utc),(start+timedelta(days=1)).astimezone(timezone.utc)
    stamp=parts[index+1];choices=[]
    for day in sorted({lo.date(),hi.date()}):
        if day.day==int(stamp[:2]):
            at=datetime(day.year,day.month,day.day,int(stamp[2:4]),int(stamp[4:6]),tzinfo=timezone.utc)
            if lo<=at<hi:choices.append(int(at.timestamp()*1000))
    require(len(choices)==1,'outside local day');at=choices[0]
    require(at<=received and (observed is None or at==observed),'future/mismatched observation')
    # The old independently authored parser supplies temperature semantics.
    fixture=[{'icaoId':source['station'],'obsTime':at//1000,'metarType':'METAR','rawOb':text,'receiptTime':None}]
    parsed,_=old.decode_reports(source,encoded(fixture),received)
    row=next(iter(parsed.values()));row['canonical_report_sha256']=sha(normalized.encode())
    row['report_key']=row['observation_id']+':'+row['canonical_report_sha256']
    row['raw_report_sha256']=sha(text.encode());return row

def parse(source,provider,response):
    urls={'awc_json':source['url'],'awc_raw':source['raw_url'],
        'noaa_tgftp':'https://tgftp.nws.noaa.gov/data/observations/metar/stations/'+source['station']+'.TXT'}
    received=successful(response,urls[provider]);require(len(response['body'])<=2000000,'source body limit')
    rows={}
    if provider=='awc_json':
        parsed,rejected=old.decode_reports(source,response['body'],received)
        require(not(set(rejected)-{'outside local day','special observation'}),'malformed JSON cannot prove absence')
        for item in parsed.values():
            row=raw_report(source,item['raw_text'],received,item['observed_ms']);row['provider_receipt_ms']=item['provider_receipt_ms'];rows[row['report_key']]=row
    else:
        lines=response['body'].decode().splitlines();require(len(lines)<=400,'raw count limit')
        if provider=='noaa_tgftp':
            require(2<=len(lines)<=20,'NOAA station file shape')
            observed=int(datetime.strptime(lines[0].strip(),'%Y/%m/%d %H:%M').replace(tzinfo=timezone.utc).timestamp()*1000)
            lines=[(' '.join(lines[1:]),observed)]
        else:lines=[(line,None) for line in lines if line.strip()]
        for text,observed in lines:
            try:row=raw_report(source,text,received,observed)
            except ValueError as exc:
                if str(exc) in ('outside local day','special observation'):continue
                raise
            rows[row['report_key']]=row
    require(rows,'no usable source reports')
    ids={}
    for key,row in rows.items():require(row['observation_id'] not in ids or ids[row['observation_id']]==key,'conflicting source versions');ids[row['observation_id']]=key
    return rows

def compare_bounds(a,b):
    if a['first_seen_lower_ms'] is None or b['first_seen_lower_ms'] is None:return 'left_censored'
    if a['first_seen_upper_ms']<b['first_seen_lower_ms']:return 'a_before_b_observed_intervals'
    if b['first_seen_upper_ms']<a['first_seen_lower_ms']:return 'b_before_a_observed_intervals'
    return 'overlapping_observed_intervals'

class SourceWitness:
    def __init__(self,source,start,absolute):
        self.source=source;self.start=start;self.absolute=absolute;self.feeds={};self.reports={};self.latest={}
        self.primary=None;self.processed=None;self.last_pair=None;self.history={};self.ever=set();self.pending=[]
        self.expected_selection=None;self.selected=None;self.candidates=[];self.errors=[];self.primary_failures=0

    def observe(self,provider,response,recorded):
        feed=self.feeds.setdefault(provider,{'polls':0,'failures':0,'successes':0,'last_success_received_ms':None,'last_success_sha256':None,'failures_since_success':0,'versions':{}})
        receipt=response['receipt'];rid=sha(encoded(receipt));received=ms(receipt['received_at'])
        if rid==feed.get('attempt'):return
        feed['polls']+=1;feed['attempt']=rid
        try:
            if feed.get('previous_clock'):clocks(feed['previous_clock'],receipt['received_at'])
            feed['previous_clock']=receipt['received_at'];rows=parse(self.source,provider,response)
            latest=max(r['observed_ms'] for r in rows.values())
            require(latest>=feed.get('latest',latest),'provider generation rollback')
            for key,r in rows.items():
                previous=feed['versions'].get(r['observation_id'])
                require(previous in (None,key) or provider not in self.reports.get(key,{}).get('providers',{}),'provider version rollback')
            require(len(set(self.reports)|set(rows))<=512,'source report witness bound')
            for key,r in rows.items():
                report=self.reports.setdefault(key,{**r,'providers':{}})
                if provider not in report['providers']:
                    report['providers'][provider]={'first_seen_lower_ms':feed['last_success_received_ms'],'first_seen_upper_ms':received,
                        'left_censored':feed['last_success_received_ms'] is None,'previous_success_sha256':feed['last_success_sha256'],
                        'response_sha256':receipt['body_sha256'],'raw_report_sha256':r['raw_report_sha256'],
                        'requested_ms':ms(receipt['requested_at']),'failed_polls_since_previous_success':feed['failures_since_success']}
                feed['versions'][r['observation_id']]=key
            feed.update(last_success_received_ms=received,last_success_sha256=receipt['body_sha256'],latest=latest,successes=feed['successes']+1,failures_since_success=0)
            self.latest[provider]=(response,rows,rid)
        except (ValueError,KeyError,TypeError,UnicodeDecodeError) as exc:
            feed['failures']+=1;feed['failures_since_success']+=1;self.errors.append({'provider':provider,'sha256':receipt['body_sha256'],'error':str(exc)})
        require(len(self.errors)<=10000,'source error bound')
        if 'awc_json' not in self.latest or 'awc_raw' not in self.latest:return
        j,jrows,jid=self.latest['awc_json'];r,rrows,rid=self.latest['awc_raw'];pair=(jid,rid)
        if jid==self.processed or pair==self.last_pair:return
        self.last_pair=pair
        try:self._derive(j,jrows,r,jid)
        except (ValueError,KeyError,TypeError):self.primary_failures+=1

    def _derive(self,j,jrows,r,jid):
        rows={v['observation_id']:v for v in jrows.values()};prior=self.primary;old_rows=prior['reports'] if prior else {}
        require(set(old_rows)<=set(rows),'old primary observation vanished')
        if prior:clocks(prior['clock'],j['receipt']['received_at'])
        changed=[v for k,v in rows.items() if k not in old_rows or old_rows[k]['report_sha256']!=v['report_sha256']]
        if prior is None or changed:
            raw_lines=set(r['body'].decode().splitlines())
            require(all(v['raw_text'] in raw_lines for v in (rows.values() if prior is None else changed)),'raw corroboration pending')
        maximum=max(v['rounded_temperature'] for v in rows.values())
        excluded=lambda value:{b['market_id'] for b in self.source['brackets'] if b['upper'] is not None and b['upper']<value}
        history=deepcopy(self.history)
        for v in changed:
            known=history.setdefault(v['observation_id'],set());require(v['report_sha256'] not in known,'old primary version reappeared');known.add(v['report_sha256'])
        if prior and changed:
            last=max(v['observed_ms'] for v in old_rows.values())
            correction=any(v['is_correction'] or v['observation_id'] in old_rows for v in changed)
            backfill=any(v['observation_id'] not in old_rows and v['observed_ms']<=last for v in changed)
            fresh=sorted(excluded(maximum)-excluded(prior['maximum'])-self.ever)
            jr,rr=j['receipt'],r['receipt'];ready=max(ms(jr['received_at']),ms(rr['received_at']))+1
            ident='awc:'+self.source['station']+':'+sha(encoded(sorted((v['observation_id'],v['report_sha256']) for v in changed)))
            self.pending.append({'report_id':ident,'source_sha256':jr['body_sha256'],'previous_source_sha256':prior['sha256'],
                'raw_source_sha256':rr['body_sha256'],'received_ms':ms(jr['received_at']),'raw_corroboration_received_ms':ms(rr['received_at']),
                'source_available_ms':ready,'known_max_before':prior['maximum'],'known_max_after':maximum,
                'first_seen_lower_ms':ms(prior['clock']),'first_seen_upper_ms':ms(jr['received_at']),
                'is_correction':correction,'is_backfill':backfill,'newly_excluded_market_ids':fresh,'signals':{m:'NO' for m in fresh},
                'capture_trigger_eligible':bool(fresh and not correction and not backfill),
                'changed_pairs':sorted((v['observation_id'],v['report_sha256']) for v in changed)})
        self.ever|=excluded(maximum);self.history=history;self.processed=jid
        self.primary={'reports':rows,'clock':j['receipt']['received_at'],'maximum':maximum,'sha256':j['receipt']['body_sha256']}

    def check_observation(self,value):
        state=value['state']
        for provider,feed in self.feeds.items():
            for key in ('polls','failures','successes','last_success_received_ms','last_success_sha256','failures_since_success'):
                require(state['feeds'][provider][key]==feed[key],'source feed count/bound mismatch: '+provider+':'+key)
        for row in value['comparison_rows']:
            own=self.reports[row['report_key']]
            for provider,proof in row['providers'].items():
                for key,expected in own['providers'][provider].items():require(proof.get(key)==expected,'source first-seen proof differs')
            for pair in row['comparisons']:
                a,b=pair['provider_a'],pair['provider_b'];order=compare_bounds(own['providers'][a],own['providers'][b])
                expected=order.replace('a_before_b_observed_intervals',a+'_observed_interval_before_'+b).replace('b_before_a_observed_intervals',b+'_observed_interval_before_'+a)
                require(pair['interval_order']==expected and pair['global_publication_order_verified'] is False,'source ordering overclaims')
                delta=None if order=='left_censored' else own['providers'][b]['first_seen_upper_ms']-own['providers'][a]['first_seen_upper_ms']
                require(pair['b_minus_a_first_receipt_ms']==delta,'source receipt difference differs')
        if self.primary:require(state['primary']['known_max']==self.primary['maximum'],'primary high differs')
        require(state['ever_excluded_market_ids']==sorted(self.ever),'warmup exclusion ledger differs')

    def candidate(self,value,at):
        require(self.pending,'unexplained recorded candidate');expected=self.pending.pop(0)
        for key,wanted in expected.items():
            if key=='changed_pairs':require(sorted((v['observation_id'],v['report_sha256']) for v in value['changed_reports'])==wanted,'changed report proof differs')
            else:require(value.get(key)==wanted,'candidate differs: '+key)
        require(value.get('original_source_verified') is True and expected['source_available_ms']<=at,'candidate original/availability proof')
        eligible=(expected['capture_trigger_eligible'] and self.start+900000<=at<=self.start+5400000 and at+1800000<=self.absolute)
        if eligible and self.expected_selection is None:self.expected_selection={**value,'announcement_ms':at,'source_available_ms':at,'available_ms':at}
        self.candidates.append({'report_id':value['report_id'],'recorded_available_ms':at,'newly_excluded_market_ids':value['newly_excluded_market_ids'],
            'is_correction':value['is_correction'],'is_backfill':value['is_backfill'],'eligible_after_lead':eligible,'known_max_before':value['known_max_before'],'known_max_after':value['known_max_after']})
        require(len(self.candidates)<=500,'candidate witness bound')

    def select(self,value):
        require(self.selected is None and self.expected_selection is not None,'unexpected selected event')
        for key in ('report_id','announcement_ms','source_available_ms','available_ms','signals','source_sha256','newly_excluded_market_ids'):
            require(value[key]==self.expected_selection[key],'first eligible selection differs: '+key)
        at=value['announcement_ms'];require(value['selected_window_start_ms']==at-900000 and value['selected_window_end_ms']==at+1800000,'selected window span differs')
        self.selected=value

    def finish(self,selected):
        require(not self.pending and self.selected==selected and (self.expected_selection is None or self.selected is not None),'source witness incomplete')
        comparisons=[]
        for key,row in sorted(self.reports.items()):
            providers=sorted(row['providers'])
            for i,a in enumerate(providers):
                for b in providers[i+1:]:
                    x,y=row['providers'][a],row['providers'][b];order=compare_bounds(x,y)
                    comparisons.append({'report_key':key,'provider_a':a,'provider_b':b,'interval_order':order,
                        'a_bounds':[x['first_seen_lower_ms'],x['first_seen_upper_ms']], 'b_bounds':[y['first_seen_lower_ms'],y['first_seen_upper_ms']],
                        'receipt_difference_ms':None if order=='left_censored' else y['first_seen_upper_ms']-x['first_seen_upper_ms'],
                        'global_publication_order_verified':False})
        return {'source_candidates':self.candidates,'provider_counts':{p:{k:v for k,v in f.items() if k in ('polls','successes','failures')} for p,f in self.feeds.items()},
            'source_errors':self.errors,'matching_report_comparisons':comparisons,'selected_original_verified':self.selected is not None,
            'first_eligible_selected_verified':True,'latest_known_high':self.primary['maximum'] if self.primary else None,
            'global_first_publication_verified':False,'scope':'local successful endpoint versions;5s AWC/60s NOAA cadence; not independent weather truth'}
