"""Independent supplemental REST cutoff audit. Never replaces WS replay gates."""
from collections import Counter
from decimal import Decimal
import argparse
import hashlib
import json
from pathlib import Path
import sys

ROOT=Path(__file__).resolve().parents[3]
if str(ROOT) not in sys.path:sys.path.insert(0,str(ROOT))
from terminal.prediction_lab import window_tape
BOOKS='https://clob.polymarket.com/books'


def sha(body):return hashlib.sha256(body).hexdigest()
def number(value):
    n=Decimal(str(value))
    if not n.is_finite():raise ValueError('nonfinite book number')
    return n


def parse_json(body):
    def pairs(items):
        result={}
        for key,value in items:
            if key in result:raise ValueError('duplicate JSON key')
            result[key]=value
        return result
    def constant(_):raise ValueError('nonfinite JSON literal')
    return json.loads(body,object_pairs_hook=pairs,parse_constant=constant)


def levels(rows,reverse):
    if not isinstance(rows,list) or len(rows)>2000:raise ValueError('depth level bound')
    by_price={}
    for row in rows:
        p,q=number(row['price']),number(row['size'])
        if not 0<p<1 or q<0:raise ValueError('invalid book level')
        if p in by_price:raise ValueError('duplicate depth price')
        by_price[p]=q
    return sorted(((p,q) for p,q in by_price.items() if q>0),reverse=reverse)


def validate_response(receipt,body,recorded,owners):
    if receipt.get('method')!='POST' or receipt.get('url')!=BOOKS or receipt.get('read_only') is not True:
        raise ValueError('REST identity/method differs')
    if receipt.get('status')!=200 or receipt.get('error'):raise ValueError('unsuccessful latest REST response')
    if sha(body)!=receipt['body_sha256']:raise ValueError('REST body hash differs')
    requested,received=receipt['requested_at'],receipt['received_at']
    start=requested['wall_ns']//1000000;end=received['wall_ns']//1000000
    mono=(received['monotonic_ns']-requested['monotonic_ns'])/1000000
    if not start<=end<=recorded or mono<0 or abs(end-start-mono)>250:raise ValueError('REST receipt clocks invalid')
    requested_tokens=[str(x['token_id']) for x in receipt['request_json']]
    if len(requested_tokens)!=len(set(requested_tokens)) or set(requested_tokens)!=set(owners):
        raise ValueError('REST requested token roster differs')
    rows=parse_json(body)
    if not isinstance(rows,list) or len(rows)>len(owners):raise ValueError('REST response count differs')
    parsed={}
    for book in rows:
        token=str(book.get('asset_id'))
        if token not in owners or token in parsed:raise ValueError('unknown or duplicate response token')
        expected=owners[token]
        if book.get('market')!=expected['market_id']:raise ValueError('token/condition identity mismatch')
        try:
            bids=levels(book['bids'],True);asks=levels(book['asks'],False)
            if not bids or not asks or bids[0][0]>=asks[0][0]:raise ValueError('empty or crossed REST book')
            venue=int(book['timestamp'])
            if venue>end:raise ValueError('future venue timestamp')
            minimum=number(book['min_order_size']);tick=number(book['tick_size'])
            if minimum<=0 or not 0<tick<1:raise ValueError('invalid REST minimum/tick')
            parsed[token]={'status':'freshness_pending','best_bid':str(bids[0][0]),'best_bid_size':str(bids[0][1]),
                'best_ask':str(asks[0][0]),'best_ask_size':str(asks[0][1]),'spread':str(asks[0][0]-bids[0][0]),
                'midpoint':str((asks[0][0]+bids[0][0])/2),'bid_levels':len(bids),'ask_levels':len(asks),
                'venue_book_timestamp_ms':venue,'minimum_shares':str(minimum),'tick_size':str(tick)}
        except (KeyError,ValueError,TypeError,ArithmeticError) as exc:parsed[token]={'status':'unavailable','reason':str(exc)}
    return parsed,end


def cutoff_sample(latest,cutoff,owners):
    out=[]
    for token,owner in sorted(owners.items()):
        row={**owner,'token_id':token,'cutoff_ms':cutoff,'scope':'supplemental_latest_raw_REST_not_WS_continuity'}
        if latest is None:row.update(status='unavailable',reason='no_prior_REST_response')
        else:
            row.update(receipt_sequence=latest['sequence'],recorder_available_ms=latest['available_ms'],
                original_network_received_ms=latest['received_ms'],body_sha256=latest['body_sha256'])
            if latest['available_ms']>cutoff:raise ValueError('future REST selection')
            candidate=latest['books'].get(token,{'status':'unavailable','reason':latest.get('error') or 'token_missing_from_latest_response'})
            row.update(candidate)
            age=cutoff-latest['received_ms'];row['original_network_age_ms']=age
            if candidate['status']=='freshness_pending':
                if 0<=age<=5000:row['status']='fresh_raw_REST_snapshot'
                else:row.update(status='unavailable',reason='original_network_receipt_stale_or_future')
        out.append(row)
    return out


def audit(path):
    path=Path(path);inspection=window_tape.inspect_tape(path,verify=False)
    if inspection['status']!='completed':raise ValueError('Complete sealed event tape required')
    summary=inspection['manifest']['summary'];event=summary['selected_event']
    if not event:raise ValueError('No selected source announcement')
    selection=inspection['header']['metadata']['selection'];anchor=event['announcement_ms']
    low,high=event['selected_window_start_ms'],event['selected_window_end_ms']
    if low!=anchor-900000 or high!=anchor+1800000 or summary['started_ms']>low or summary['ended_ms']<high:
        raise ValueError('Complete15-minute pre/30-minute post span absent')
    owners={str(t):{'market_id':m['id'],'outcome':o,'question':m['question']} for m in selection['markets'] for o,t in m['tokens'].items()}
    labels={anchor-1:['pre_update']}
    for delay in (5,10,30,60):
        for name,extra in (('decision',0),('arrival',1000),('exit',61000)):
            labels.setdefault(anchor+delay*1000+extra,[]).append(str(delay)+'s_'+name)
    points=sorted(labels);index=0;latest=None;results=[];counts=Counter();window_counts=Counter();errors=[];gaps=[]
    response_times=[];source_times=[];checkpoint_times=[];invalid_rest=Counter();max_lag=0;ws_first=ws_last=None
    frame_sequences={};message_counts=Counter();seen_prints=set();raw_prints=duplicate_prints=window_prints=0
    for row in window_tape.iter_rows(path):
        stream,value=row['stream'],row['value'];recorded=row['recorded_at']['wall_ns']//1000000;available=recorded+1
        while index<len(points) and points[index]<available:
            results.extend(cutoff_sample(latest,points[index],owners));index+=1
        counts[stream]+=1
        if low<=available<=high:window_counts[stream]+=1
        if stream=='http_receipts':
            if value.get('error') or value.get('status')!=200:
                errors.append({'sequence':row['sequence'],'available_ms':available,'url':value.get('url'),
                    'status':value.get('status'),'error':value.get('error'),'in_event_window':low<=available<=high})
            if value.get('url')==selection['sources'][0]['url']:source_times.append(value['received_at']['wall_ns']//1000000)
            if value.get('url')==BOOKS:
                ref=value['body_ref'];network=value['received_at']['wall_ns']//1000000
                if inspection['blobs'].get(ref['sha256'])!=ref or ref['bytes']>16000000:raise ValueError('REST blob reference/bound differs')
                target=path/ref['path']
                if target.is_symlink():raise ValueError('REST blob symlink')
                with target.open('rb') as handle:body=handle.read(ref['bytes']+1)
                if len(body)!=ref['bytes'] or sha(body)!=ref['sha256']:raise ValueError('REST body changed during audit')
                response_times.append(network)
                latest={'sequence':row['sequence'],'available_ms':available,'received_ms':network,'body_sha256':ref['sha256'],'books':{}}
                try:latest['books'],latest['received_ms']=validate_response(value,body,recorded,owners)
                except (KeyError,ValueError,TypeError,ArithmeticError) as exc:
                    latest['error']=str(exc);invalid_rest[str(exc)]+=1
        elif stream=='gaps':
            gaps.append({**value,'recorded_available_ms':available,'overlaps_event_window':value['start_ms']<=high and value['end_ms']>low})
        elif stream=='checkpoints':checkpoint_times.append(value['received_ms'])
        elif stream=='ws_frames':
            raw=value['raw_text'].encode()
            if len(raw)!=value['bytes'] or sha(raw)!=value['body_sha256']:raise ValueError('WS raw hash mismatch')
            network=value['network_received_at']['wall_ns']//1000000;lag=recorded-network
            if lag<0:raise ValueError('WS future network receipt')
            max_lag=max(max_lag,lag);ws_first=network if ws_first is None else min(ws_first,network);ws_last=network
            connection=value['connection_id'];frame_sequence=value['frame_sequence']
            if frame_sequence!=frame_sequences.get(connection,0)+1:raise ValueError('local WS frame sequence gap')
            frame_sequences[connection]=frame_sequence
            if value['id']!=connection+':'+str(frame_sequence)+':'+sha(raw):raise ValueError('WS frame identity differs')
            if raw==b'PONG':message_counts['PONG']+=1
            else:
                payload=parse_json(raw);entries=payload if isinstance(payload,list) else [payload]
                if len(entries)>1000:raise ValueError('WS message count bound')
                for message in entries:
                    kind=message.get('event_type');message_counts[str(kind)]+=1
                    if kind!='last_trade_price':continue
                    raw_prints+=1;token=str(message['asset_id']);market=message['market']
                    if token not in owners or market!=owners[token]['market_id']:raise ValueError('public print identity mismatch')
                    price,size=number(message['price']),number(message['size']);venue=int(message['timestamp'])
                    if not 0<price<1 or size<=0 or message['side'] not in ('BUY','SELL') or venue>network+2000:
                        raise ValueError('invalid public print')
                    identity=(market,token,venue,message.get('transaction_hash'),message['side'],price,size)
                    if identity in seen_prints:duplicate_prints+=1
                    else:
                        seen_prints.add(identity)
                        if low<=available<=high:window_prints+=1
                    if len(seen_prints)>100000:raise ValueError('public print audit bound')
    while index<len(points):results.extend(cutoff_sample(latest,points[index],owners));index+=1
    for row in results:row['cutoff_labels']=labels[row['cutoff_ms']]
    gapmax=lambda times:max((b-a for a,b in zip(times,times[1:])),default=None)
    return {'schema':'independent-window-raw-REST-cutoff-audit-v1','audit_code_sha256':sha(Path(__file__).read_bytes()),
        'tape_manifest_sha256':sha((path/'manifest.json').read_bytes()),'full45minute_time_span':True,
        'event_anchor_ms':anchor,'event_window_start_ms':low,'event_window_end_ms':high,'incremental_signal_markets':len(event['signals']),
        'session_stream_counts':dict(counts),'event_window_stream_counts':dict(window_counts),
        'http_errors':errors,'invalid_REST_responses':dict(invalid_rest),'gaps':gaps,
        'maximum_REST_network_receipt_gap_ms':gapmax(response_times),'maximum_source_network_receipt_gap_ms':gapmax(source_times),
        'maximum_WS_append_lag_ms':max_lag,'WS_first_network_receipt_ms':ws_first,'WS_last_network_receipt_ms':ws_last,
        'local_WS_frame_sequences_verified':frame_sequences,'raw_WS_message_counts':dict(message_counts),
        'raw_public_prints':raw_prints,'duplicate_economic_prints_suppressed':duplicate_prints,
        'event_window_unique_economic_prints':window_prints,
        'print_identity_limit':'Economic fingerprints can merge indistinguishable legitimate prints; not own fills or individual maker executions.',
        'cutoff_count':len(points),'token_cutoff_rows':len(results),
        'fresh_REST_token_cutoff_rows':sum(x['status']=='fresh_raw_REST_snapshot' for x in results),'cutoffs':results,
        'physical_tape_bytes':inspection['physical_bytes'],'decoded_tape_bytes':inspection['decoded_bytes'],
        'full_WS_continuity_proven':False,'changes_primary_frozen_WS_gate':False,'actual_fills':0,'profitability_established':False,
        'limitation':'This supplements the frozen WS replay with causal raw REST quotes. Fresh REST quotes alone do not establish uninterrupted feed/depth validity or a trading signal.'}


if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('tape');parser.add_argument('--output',required=True);args=parser.parse_args()
    try:result=audit(args.tape)
    except Exception as exc:result={'status':'failed','error':type(exc).__name__+': '+str(exc)}
    Path(args.output).write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps({k:v for k,v in result.items() if k not in ('cutoffs','gaps','http_errors')}))
    raise SystemExit(1 if result.get('status')=='failed' else 0)
