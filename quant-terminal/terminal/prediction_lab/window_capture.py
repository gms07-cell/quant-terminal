"""Free primary-source discovery with an immutable 45-minute event slice.

Raw messages are stored once. The session has an absolute deadline; a selected
receipt-available announcement requires fifteen preceding and thirty following
minutes. A bulletin with no incremental signal is retained as such.
"""
from __future__ import annotations
import json
import ssl
import threading
import time
from collections import Counter
import certifi
from . import event_sources as market_sources, acquisition_sources as core
from . import fill_sources, reward_sources, window_tape

CAPTURE_SPEC={'schema':'prediction-lab/announcement-window-capture-v1',
    'mode':'first_verified_original','lead_seconds':900,'post_seconds':1800,
    'discovery_seconds':5400,'absolute_seconds':7200,'book_interval_seconds':2,
    'source_interval_seconds':5,'metadata_interval_seconds':60,
    'max_markets':3,'max_ws_frames':3000000,'max_physical_bytes':768000000,
    'max_decoded_bytes':4000000000,'real_orders':0,'paid_services':False}


def validate(spec,selection):
    from . import window_sources
    if spec!=CAPTURE_SPEC:raise ValueError('Capture differs from frozen discovery/window design')
    if not 1<=len(selection.get('markets',[]))<=3 or len(selection.get('sources',[]))!=1:
        raise ValueError('Exactly one verified primary source and one to three markets required')
    ids={str(m['id']) for m in selection['markets']}
    tokens=[str(t) for m in selection['markets'] for t in m['tokens'].values()]
    if len(ids)!=len(selection['markets']) or len(set(tokens))!=len(tokens):raise ValueError('Duplicate identities')
    for source in selection['sources']:
        window_sources.validate_source(source)
        if set(map(str,source['market_ids']))!=ids:raise ValueError('Primary source/market mapping differs')
    return spec


def eligible(candidate,at,start,absolute_end,selected):
    return (selected is None and candidate.get('original_source_verified') is True
        and candidate.get('is_correction') is False and candidate.get('capture_trigger_eligible') is True
        and at>=start+900000
        and at<=start+5400000 and at+1800000<=absolute_end)


def _websocket(tape,selection,stop,control,stats):
    from websockets.sync.client import connect
    tokens=[str(t) for m in selection['markets'] for t in m['tokens'].values()]
    attempts=0;gap_start=control['started_ms']
    while not stop.is_set() and time.monotonic()<control['end_mono'] and attempts<8:
        attempts+=1;connection='connection-'+str(attempts)
        try:
            with connect(fill_sources.WS_URL,ssl=ssl.create_default_context(cafile=certifi.where()),proxy=None,
                    open_timeout=5,close_timeout=1,ping_interval=None,compression=None,max_size=4000000,max_queue=8) as ws:
                ws.send(json.dumps({'assets_ids':tokens,'type':'market'}))
                stamp=core.stamp();subscribed=stamp['wall_ns']//1000000
                tape.row('connections',{'event':'subscribed','connection_id':connection,'at':stamp,'tokens':tokens})
                tape.row('gaps',{'start_ms':gap_start,'end_ms':subscribed,'scope':'all','token_ids':tokens,
                    'connection_id':connection,'reason':'subscription_requires_fresh_full_snapshots'})
                sequence=0;next_ping=time.monotonic()+10;last_pong=time.monotonic()
                while not stop.is_set() and time.monotonic()<control['end_mono']:
                    if time.monotonic()>=next_ping:ws.send('PING');next_ping+=10
                    if time.monotonic()-last_pong>25:raise ValueError('WS application heartbeat missing')
                    try:frame=ws.recv(timeout=min(.5,max(.001,control['end_mono']-time.monotonic())))
                    except TimeoutError:continue
                    received=core.stamp();sequence+=1
                    raw=frame.encode() if isinstance(frame,str) else frame
                    sha=market_sources.digest(raw)
                    tape.row('ws_frames',{'id':f'{connection}:{sequence}:{sha}','connection_id':connection,
                        'frame_sequence':sequence,'network_received_at':received,'subscription_started_ms':subscribed,
                        'body_sha256':sha,'bytes':len(raw),'raw_text':raw.decode('utf-8'),'read_only':True})
                    stats['frames']+=1
                    if raw==b'PONG':last_pong=time.monotonic()
        except Exception as exc:
            error=type(exc).__name__+': '+str(exc)[:250];stats['errors'].append(error)
            gap_start=time.time_ns()//1000000
            try:
                tape.row('connections',{'event':'disconnected','connection_id':connection,'at':core.stamp(),'error':error})
                tape.row('gaps',{'start_ms':gap_start,'end_ms':gap_start+1,'scope':'all',
                    'token_ids':tokens,'reason':'disconnect_requires_verified_resync'})
            except Exception:stop.set()
            if isinstance(exc,window_tape.TapeError):stop.set()
            stop.wait(min(2,max(0,control['end_mono']-time.monotonic())))
    if attempts>=8 and not stop.is_set():
        stats['errors'].append('Reconnect attempt budget exhausted');stop.set()


def capture(destination,selection,spec,progress=None):
    from . import window_sources
    validate(spec,selection)
    started=core.stamp();start=started['wall_ns']//1000000;absolute_end=start+7200000
    control={'started_ms':start,'end_mono':time.monotonic()+7200}
    tape=window_tape.WindowTapeWriter(destination,metadata={'selection':selection,'spec':spec},deadline_ms=absolute_end,
        limits={'max_duration_ms':7200000,'max_ws_frames':3000000})
    summary={'status':'running','started_ms':start,'absolute_end_ms':absolute_end,'selected_event':None,
        'book_views':0,'source_polls':0,'original_updates':0,'errors':[],'ws':{'frames':0,'errors':[]},
        'real_orders':0,'paid_services':False,'coverage_verified':False}
    stop=threading.Event();worker=None;market_client=market_sources.PublicClient();news_client=window_sources.WindowPublicClient()
    source=selection['sources'][0];previous=None
    active={str(m['id']):True for m in selection['markets']};token_map={str(t):m for m in selection['markets'] for t in m['tokens'].values()}
    try:
        preflight=market_sources.preflight_event(selection,client=market_client)
        for response in preflight.pop('responses'):tape.http(response)
        tape.row('preflight',preflight)
        for settings in preflight['markets']:tape.row('settings',settings)
        if not preflight['valid']:raise ValueError('Frozen market preflight failed')
        worker=threading.Thread(target=_websocket,args=(tape,selection,stop,control,summary['ws']),daemon=True);worker.start()
        next_books=next_source=next_progress=time.monotonic();next_metadata=time.monotonic()+60
        while not stop.is_set() and time.monotonic()<control['end_mono']:
            now=time.monotonic()
            if summary['selected_event'] is None and time.time_ns()//1000000>=start+5400000:break
            if now>=next_books:
                response=market_client.request('rest-books','POST',core.BOOKS_URL,[{'token_id':t} for t in token_map]);tape.http(response)
                books=response['data'] if isinstance(response['data'],list) else []
                indexed={str(b.get('asset_id')):b for b in books if isinstance(b,dict)}
                for token,market in token_map.items():
                    book=reward_sources.normalize_poly_book(indexed.get(token,{}),response['receipt'],market,token)
                    book.update(id='rest-'+str(summary['book_views']),kind='rest_snapshot',independent=True,
                        request_started_ms=book['request_start_ms'],network_received_ms=book['received_ms'],
                        market_active=active[str(market['id'])],clock_mode='live_receipt',min_order_size_unit='USDC')
                    if not active[str(market['id'])]:book.update(valid=False,error='market_eligibility_unverified')
                    tape.row('checkpoints',book);summary['book_views']+=1
                next_books+=2
                if next_books<time.monotonic():
                    tape.row('gaps',{'start_ms':response['receipt']['requested_at']['wall_ns']//1000000,
                        'end_ms':time.time_ns()//1000000,'scope':'rest','reason':'missed_REST_cadence_no_backfill'})
                    next_books=time.monotonic()+2
            if time.monotonic()>=next_source and time.monotonic()<control['end_mono']:
                response=news_client.request(source['id'],'GET',source['url']);tape.http(response)
                try:
                    raw_response=None
                    if window_sources.needs_raw_corroboration(source,response,previous):
                        raw_response=news_client.request(source['id']+'-raw','GET',source['raw_url']);tape.http(raw_response)
                    state,candidates=window_sources.interpret_metar_response(source,response,previous,raw_response=raw_response)
                except window_tape.TapeError:
                    raise
                except (ValueError,KeyError,TypeError) as exc:
                    state,candidates={'valid':False,'error':str(exc),'source_sha256':response['receipt']['body_sha256']},[]
                tape.row('news',state);summary['source_polls']+=1
                if state.get('valid'):previous=state
                for candidate in candidates:
                    record=tape.row('source_candidates',candidate)
                    at=record['recorded_at']['wall_ns']//1000000+1
                    if candidate.get('original_source_verified') and not candidate.get('is_correction'):summary['original_updates']+=1
                    if eligible(candidate,at,start,absolute_end,summary['selected_event']):
                        event={**candidate,'id':'observed-'+candidate['report_id'],'announcement_ms':at,
                            'source_available_ms':at,'available_ms':at,'source_time_basis':'local_recorder_availability',
                            'global_first_publication_verified':False,'selected_window_start_ms':at-900000,
                            'selected_window_end_ms':at+1800000,'selection_policy':'first_verified_original_after_15min_lead'}
                        tape.row('selected_event',event);summary['selected_event']=event
                        control['end_mono']=min(control['end_mono'],time.monotonic()+max(0,(at+1800000-time.time_ns()//1000000)/1000))
                next_source+=5
                if next_source<time.monotonic():next_source=time.monotonic()+5
            if time.monotonic()>=next_metadata and time.monotonic()<control['end_mono']:
                refresh=market_sources.preflight_event(selection,client=market_client)
                for response in refresh['responses']:tape.http(response)
                for settings in refresh['markets']:
                    tape.row('settings',settings);active[str(settings['market_id'])]=settings['valid']
                next_metadata+=60
            if time.monotonic()>=next_progress:
                if progress:progress(dict(summary,observed_at_utc=core.stamp()['utc']))
                tape.flush();next_progress=time.monotonic()+30
            stop.wait(max(0,min(.1,control['end_mono']-time.monotonic(),next_books-time.monotonic(),next_source-time.monotonic())))
        if stop.is_set():summary['status']='failed'
        elif summary['selected_event'] is None:summary['status']='no_event'
        else:summary['status']='completed'
    except Exception as exc:
        summary['status']='failed';summary['errors'].append(type(exc).__name__+': '+str(exc)[:500])
    finally:
        stop.set()
        if worker:worker.join(timeout=8)
        market_client.close();news_client.close()
    if worker and worker.is_alive():raise RuntimeError('WS worker did not stop; retain unsealed tail')
    summary['ended_ms']=time.time_ns()//1000000
    event=summary['selected_event']
    summary['full_45minute_time_span']=bool(event and start<=event['selected_window_start_ms'] and summary['ended_ms']>=event['selected_window_end_ms'] and summary['status']=='completed')
    if event and not summary['full_45minute_time_span']:summary['status']='failed'
    manifest=tape.seal(summary['status'],summary=summary)
    if progress:progress(summary)
    return {'summary':summary,'manifest':manifest}
