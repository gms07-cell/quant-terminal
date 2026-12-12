"""Bounded streaming replay of immutable original-source announcement windows.

Recorder append order establishes availability. Original network receipts still
govern freshness; delayed disk admission cannot rejuvenate an old quote.
Every raw update is applied, while only the event decision neighbourhood is
materialized. The complete45-minute grid is audited without a giant state tape.
"""
from collections import Counter,defaultdict
from copy import deepcopy
from decimal import Decimal as D
import hashlib,json
from pathlib import Path
from . import window_tape,event_sources,window3_books as books,window3_wire
from . import event_experiments as experiments,fill_sources,reward_sources

MAX_OBSERVATION_BYTES=64000000
MAX_TRACES=10000
MAX_PRINTS=100000
MAX_DEPTH_LEVELS_PER_SIDE=2000
MAX_SETTINGS_VERSIONS=512
BOOK_POLICY={'primary':'independent_rest_samples','max_quote_age_ms':5000,
    'max_depth_age_ms':5000,'max_feed_age_ms':25000}
FEE_QUANTUM=D('0.00001')
FEE_DOCUMENTS=[
    {'url':'https://docs.polymarket.com/trading/fees.md','sha256':'4883108d06e9b84be70faf4e7ebce456a9bc351ccda4241c716123eeae9657d6'},
    {'url':'https://docs.polymarket.com/market-data/market-details.md','sha256':'3d0aae3acc0290b2dd8175a7f6f5298185b61f77dff5c04171011d2590cc759e'},
    {'url':'https://docs.polymarket.com/trading/place-orders.md','sha256':'6e8ebd2736dae45807050c006ce805463847b1bffae069e03663d0e4d8e1f980'},
    {'url':'https://docs.polymarket.com/migrate/polymarket-v2/api-integrations.md','sha256':'9ce9f17caf4ec112d16b5604b7ec0e334a447d2e5c6f29b955323354b60362b2'}]


class ReplayLimitError(RuntimeError):pass


def stamp_ms(row):return row['recorded_at']['wall_ns']//1000000


def validate_network_clocks(received,recorded,requested=None):
    """The recorder clock cannot conceal a source thread clock jump."""
    for stamp in (received,recorded)+((requested,) if requested is not None else ()):
        if not isinstance(stamp,dict) or any(type(stamp.get(k)) is not int or stamp[k]<0 for k in ('wall_ns','monotonic_ns')):
            raise ValueError('Missing original network wall/monotonic clock proof')
    pairs=[(received,recorded)]
    if requested is not None:pairs.append((requested,received))
    for first,last in pairs:
        wall=last['wall_ns']-first['wall_ns'];mono=last['monotonic_ns']-first['monotonic_ns']
        if min(wall,mono)<0 or abs(wall-mono)>250_000_000:
            raise ValueError('Original network clock rollback, future receipt or wall/monotonic discontinuity')


def decode(raw):
    def pairs(items):
        result={}
        for key,value in items:
            if key in result:raise ValueError('Duplicate JSON object key')
            result[key]=value
        return result
    def invalid(value):raise ValueError('Nonfinite JSON value '+value)
    return json.loads(raw,object_pairs_hook=pairs,parse_constant=invalid)


def response_from_receipt(path,receipt,inspection):
    """Validate the exact referenced immutable body, including during this read."""
    ref=receipt['body_ref'];sha=ref['sha256']
    if inspection['blobs'].get(sha)!=ref or ref['path']!='blobs/'+sha+'.bin':
        raise ValueError('HTTP body not bound to tape')
    if not 0<=ref['bytes']<=16000000:raise ValueError('HTTP body exceeds bound')
    target=Path(path)/ref['path']
    if target.is_symlink():raise ValueError('HTTP body symlink')
    with target.open('rb') as f:raw=f.read(ref['bytes']+1)
    if len(raw)!=ref['bytes'] or hashlib.sha256(raw).hexdigest()!=sha or receipt['body_sha256']!=sha:
        raise ValueError('HTTP body changed or receipt hash disagrees')
    clean={k:v for k,v in receipt.items() if k!='body_ref'}
    data=None
    if not clean.get('error') and raw.lstrip().startswith((b'{',b'[')):data=decode(raw)
    return {'body':raw,'data':data,'receipt':clean,'error':clean.get('error')}




class SourceAudit:
    """Bind interpretation and metadata to exact retained HTTP receipts."""
    def __init__(self,path,inspection):
        schema=inspection['header']['metadata']['spec'].get('schema','')
        if schema.endswith('-v4'):
            from . import window3_sources as source_module,window4_capture as controller
        elif schema.endswith('-v3'):
            from . import window3_sources as source_module,window3_capture as controller
        else:
            from . import window2_sources as source_module,window2_capture as controller
        self.sources=source_module;self.controller=controller
        self.path=path;self.inspection=inspection
        self.selection=inspection['header']['metadata']['selection'];self.source=self.selection['sources'][0]
        self.summary=inspection['manifest'].get('summary',{})
        self.feeds={r['id']:r for r in self.sources.feed_specs(self.source)}
        self.tracker=self.sources.ComparisonTracker(self.source)
        self.responses={};self.candidates=[];self.expected=None;self.selected=None
        self.markets={str(m['id']):m for m in self.selection['markets']}
        self.settings=[];self.checkpoints=0;self.polls=Counter();self.errors=Counter()
        self.comparisons=[];self.last_source_receipt={};self.max_source_gap={};self.generations=0

    def consume(self,row):
        stream,value,at=row['stream'],row['value'],stamp_ms(row)+1
        if stream=='http_receipts':
            url=value['url'];accepted={r['url'] for r in self.feeds.values()}
            accepted.add(event_sources.core.BOOKS_URL)
            accepted.update('https://gamma-api.polymarket.com/markets/slug/'+m['slug'] for m in self.markets.values())
            if url in accepted:
                validate_network_clocks(value['received_at'],row['recorded_at'],value['requested_at'])
                self.responses[url]=response_from_receipt(self.path,value,self.inspection)
        elif stream=='source_observations':
            if self.candidates:raise ValueError('Source candidates were not retained in tape order')
            provider=value['provider_id'];feed=self.feeds[provider];response=self.responses.get(feed['url'])
            if response is None or response['receipt']['body_sha256']!=value['response_sha256']:
                raise ValueError('Source observation lacks its preceding original response')
            received=response['receipt']['received_at']['wall_ns']//1000000
            if received>=at:raise ValueError('Source observation predates receipt availability')
            previous=self.last_source_receipt.get(provider)
            if previous is not None:
                if received<previous:raise ValueError('Provider receipts regressed')
                self.max_source_gap[provider]=max(self.max_source_gap.get(provider,0),received-previous)
            self.last_source_receipt[provider]=received
            result=self.tracker.observe(provider,response)
            expected={'provider_id':provider,'response_sha256':response['receipt']['body_sha256'],
                **{k:result[k] for k in ('state','comparison_rows','errors')}}
            if expected!=value:raise ValueError('Source observation differs from original response interpretation')
            self.polls[provider]+=1;self.candidates=list(result['candidates'])
            for error in result['errors']:self.errors[str(error)]+=1
            self.comparisons.extend(result['comparison_rows'])
            if len(self.comparisons)>10000:raise ReplayLimitError('Source comparison row budget exceeded')
        elif stream=='source_candidates':
            if not self.candidates or self.candidates.pop(0)!=value:
                raise ValueError('Source candidate is missing or differs from interpretation')
            if value.get('source_available_ms',at)>at:raise ValueError('Candidate not available yet')
            self.generations+=1
            if self.controller.eligible(value,at,self.summary['started_ms'],self.summary['absolute_end_ms'],self.selected or self.expected):
                self.expected=self.controller.selected_event(value,at)
        elif stream=='selected_event':
            if self.selected is not None or value!=self.expected:
                raise ValueError('Selected event is not the first eligible informative update')
            self.selected=value
        elif stream=='settings':
            market=self.markets[str(value['market_id'])]
            response=self.responses.get('https://gamma-api.polymarket.com/markets/slug/'+market['slug'])
            if response is None:raise ValueError('Settings precede original metadata')
            try:
                if response['error']:raise ValueError(response['error'])
                expected=event_sources.validate_market(response['data'],market)
            except ValueError as exc:expected={'valid':False,'market_id':market['id'],'error':str(exc)}
            expected.update(observed_ms=response['receipt']['received_at']['wall_ns']//1000000,
                source_sha256=response['receipt']['body_sha256'])
            if value!=expected:raise ValueError('Settings differ from original metadata')
            self.settings.append({**value,'available_ms':at,'recorder_available_ms':at})
            if len(self.settings)>MAX_SETTINGS_VERSIONS:raise ReplayLimitError('Metadata version budget exceeded')
        elif stream=='checkpoints':
            response=self.responses.get(event_sources.core.BOOKS_URL)
            if response is None:raise ValueError('REST sample precedes original response')
            market=self.markets[str(value['market_id'])];token=value['token_id']
            data=response['data'];tokens={str(t) for m in self.markets.values() for t in m['tokens'].values()}
            identifiers=[str(b.get('asset_id')) for b in data if isinstance(b,dict)] if isinstance(data,list) else []
            good=(isinstance(data,list) and len(identifiers)==len(data) and len(identifiers)==len(set(identifiers))
                and set(identifiers)==tokens)
            indexed={str(b['asset_id']):b for b in data} if good else {}
            expected=reward_sources.normalize_poly_book(indexed.get(token,{}),response['receipt'],market,token)
            if not good:expected.update(valid=False,quote_available=False,error='book_batch_identity_invalid')
            expected.update(id='rest-'+str(self.checkpoints),kind='rest_snapshot',independent=True,
                request_started_ms=expected['request_start_ms'],network_received_ms=expected['received_ms'],
                clock_mode='live_receipt',min_order_size_unit='shares')
            if value!=expected:raise ValueError('REST sample differs from original response')
            self.checkpoints+=1

    def finish(self):
        if self.candidates or self.selected!=self.summary.get('selected_event') or (self.expected is not None and self.selected is None):
            raise ValueError('Selected source evidence is incomplete')
        counts={'source_polls':sum(self.polls.values()),'source_feed_polls':dict(self.polls),'book_views':self.checkpoints}
        for key,value in counts.items():
            if key in self.summary and self.summary[key]!=value:
                raise ValueError('Sealed source or book count differs: '+key)
        return {'status':'verified_against_retained_primary_bodies','independent_validation':False,
            'polls':sum(self.polls.values()),'polls_by_provider':dict(self.polls),'errors':dict(self.errors),
            'source_generations':self.generations,'maximum_poll_receipt_gap_ms':self.max_source_gap,
            'settings_versions':len(self.settings),'checkpoints_recomputed':self.checkpoints,
            'source_comparisons':self.comparisons,'original_source_verified':self.selected is not None,
            'global_first_publication_verified':False}


class StreamReplay:
    def __init__(self,selection,cutoffs,low,high,anchor=None):
        self.selection=selection;self.owner={str(t):str(m['id']) for m in selection['markets'] for t in m['tokens'].values()}
        self.state={t:books._new(t) for t in sorted(self.owner)}
        self.rest_state={t:books._new(t) for t in sorted(self.owner)}
        for token,state in self.rest_state.items():state.update(market_id=self.owner[token],clock_mode='live_receipt',book_path='rest')
        for token,state in self.state.items():state.update(market_id=self.owner[token],clock_mode='live_receipt')
        self.points=sorted(set(cutoffs));self.index=0;self.low=low;self.high=high;self.anchor=anchor
        self.materialize_anchor=anchor if anchor is not None else low+60000
        if len(self.points)>8000 or len(self.owner)>6:raise ValueError('Bounded window replay exceeded')
        self.last_at=None;self.last_sequence=0;self.prior={};self.subscriptions={};self.eligibility={}
        self.observations=[];self.ws_observations=[];self.observation_bytes=0;self.traces=[];self.trace_omitted=0
        self.actions=Counter();self.rejections=Counter();self.frames=0;self.normalized=0
        self.gaps=[];self.trades=[];self.seen_prints=set();self.duplicates=0
        self.coverage={t:{'samples':0,'valid':0,'coherent':0,'reasons':Counter(),'longest_consecutive_invalid_samples':0,'invalid_streak':0} for t in self.owner}
        self.ws_coverage=deepcopy(self.coverage)
        self.lags=Counter();self.max_lag_ms=0;self.parse_errors=0;self.settings=[]
        self.ws_disabled=None;self.terminal_gap=None

    def _trace(self,row):
        at=row['available_ms']
        if self.low<=at<=self.high:
            self.actions[row['action']]+=1
            if row.get('reason'):self.rejections[row['reason']]+=1
        if self.materialize_anchor-60000<=at<=self.materialize_anchor+240000:
            if len(self.traces)<MAX_TRACES:self.traces.append(row)
            else:self.trace_omitted+=1

    def _apply(self,part,at,checkpoint=False):
        token=str(part[0]['token_id']);state=(self.rest_state if checkpoint else self.state)[token];market=self.owner[token]
        if market in self.eligibility:state.update(self.eligibility[market])
        if any(len(row.get(side,[]))>MAX_DEPTH_LEVELS_PER_SIDE for row in part for side in ('bids','asks')):
            raise ReplayLimitError('Full snapshot depth level budget exceeded')
        row=books._checkpoint(state,part[0]) if checkpoint else books._apply(state,part)
        if any(len(state[side])>MAX_DEPTH_LEVELS_PER_SIDE for side in ('bids','asks')):
            raise ReplayLimitError('Accumulated depth level budget exceeded')
        if state.get('eligibility_observed_ms') is not None:
            self.eligibility[market]={key:state.get(key) for key in books.ELIGIBILITY_FIELDS}
            for peer in list(self.state.values())+list(self.rest_state.values()):
                if peer['market_id']==market:peer.update(self.eligibility[market])
        self._trace({**row,'available_ms':at,'network_received_ms':part[-1]['received_ms'],
            'clock_policy':'append_availability_original_network_physics'})

    def _gap(self,value,at):
        if len(self.gaps)>=10000:raise ValueError('Gap diagnostic budget exceeded')
        if value.get('terminal'):
            if (self.ws_disabled is None or value.get('reason')!='websocket_reconnect_budget_exhausted'
                    or type(value.get('start_ms')) is not int or type(value.get('end_ms')) is not int
                    or not 0<=value['start_ms']<=value['end_ms']<=at
                    or set(map(str,value.get('token_ids',[])))!=set(self.owner)):
                raise ValueError('Terminal WebSocket gap lacks causal disable evidence')
            disabled_at=self.ws_disabled['at']['wall_ns']//1000000
            if not value['start_ms']<=disabled_at<=value['end_ms']:
                raise ValueError('Terminal WebSocket gap omits its disable endpoint')
            if self.terminal_gap and value['start_ms']!=self.terminal_gap['start_ms']:
                raise ValueError('Terminal WebSocket gap start changed')
            if self.terminal_gap and self.terminal_gap.get('open_ended') is False:
                raise ValueError('Terminal WebSocket gap already closed')
            self.terminal_gap=deepcopy(value)
        self.gaps.append(dict(value,recorded_available_ms=at))
        if value.get('scope')=='rest':return
        for token,state in self.state.items():
            if value.get('token_ids') and token not in map(str,value['token_ids']):continue
            if value.get('token_id') is not None and str(value['token_id'])!=token:continue
            if value.get('market_id') is not None and str(value['market_id'])!=state['market_id']:continue
            books._quarantine(state,'explicit_recording_gap_requires_resync')
            state['gap_start_ms']=value['start_ms'];state['gap_end_ms']=value['end_ms']
            self._trace({'token_id':token,'available_ms':at,'action':'quarantined','reason':state['failure']})

    def _sample(self,cutoff):
        for state_map,coverage,output in ((self.rest_state,self.coverage,self.observations),(self.state,self.ws_coverage,self.ws_observations)):
            for token,state in state_map.items():
                observation=books._observation(state,cutoff,5000,5000,25000,require_metadata=True)
                observation.update(recorder_availability_policy='global_append_order_with_original_network_freshness')
                if (cutoff-self.low)%1000==0:
                    count=coverage[token];count['samples']+=1;count['valid']+=int(observation['valid']);count['coherent']+=int(observation['state_valid'])
                    count['reasons'].update(observation['reasons']);count['invalid_streak']=0 if observation['valid'] else count['invalid_streak']+1
                    count['longest_consecutive_invalid_samples']=max(count['longest_consecutive_invalid_samples'],count['invalid_streak'])
                if self.materialize_anchor-60000<=cutoff<=self.materialize_anchor+240000:
                    self.observation_bytes+=len(books.encoded(observation))
                    if self.observation_bytes>MAX_OBSERVATION_BYTES:raise ReplayLimitError('Materialized decision evidence budget exceeded')
                    output.append(observation)

    def consume(self,row):
        sequence=row['sequence'];received=stamp_ms(row);at=received+1
        if sequence<=self.last_sequence or self.last_at is not None and at<self.last_at:
            raise ValueError('Canonical recorder sequence or availability rollback')
        while self.index<len(self.points) and self.points[self.index]<at:
            self._sample(self.points[self.index]);self.index+=1
        self.last_sequence=sequence;self.last_at=at
        stream,value=row['stream'],row['value']
        if stream=='connections' and value.get('event')=='permanently_disabled':
            disabled=value.get('at',{}).get('wall_ns',0)//1000000
            if (self.ws_disabled is not None or value.get('attempts')!=8
                    or value.get('connection_id')!='connection-8'
                    or value.get('reason')!='websocket_reconnect_budget_exhausted'
                    or not 0<disabled<=received):
                raise ValueError('Invalid terminal WebSocket disable record')
            self.ws_disabled=deepcopy(value)
            for state in self.state.values():
                books._quarantine(state,'websocket_permanently_disabled')
                state['gap_start_ms']=disabled;state['gap_end_ms']=disabled
        if self.ws_disabled and stream=='ws_frames':
            raise ValueError('WebSocket frame received after permanent disable')
        if self.ws_disabled and stream=='connections' and value.get('event')=='subscribed':
            raise ValueError('WebSocket subscription reopened after permanent disable')
        if stream=='connections' and value.get('event')=='subscribed':
            self.subscriptions[value['connection_id']]=value;self.prior[value['connection_id']]=set()
        elif stream=='gaps':self._gap(value,at)
        elif stream=='checkpoints':
            if str(value['token_id']) not in self.state:raise ValueError('Unselected checkpoint token')
            network=value['network_received_ms']
            if network>received:raise ValueError('Checkpoint arrived after append')
            # The raw recorder's unit annotation is preserved in the tape.
            # Current CLOB documentation defines this field in shares. Gamma's
            # distinct notional minimum is checked separately below.
            self._apply([{**value,'received_ms':network,'available_ms':network+1,
                'min_order_size_unit':value.get('min_order_size_unit','shares')}],at,checkpoint=True)
        elif stream=='settings':
            self.settings.append({**value,'available_ms':at})
            if len(self.settings)>MAX_SETTINGS_VERSIONS:raise ReplayLimitError('Metadata version budget exceeded')
            market=str(value['market_id'])
            if market not in set(self.owner.values()):raise ValueError('Unselected metadata market')
            for token,state in self.state.items():
                if self.owner[token]!=market:continue
                self._trace(books.apply_metadata(state,value,at))
                books.apply_metadata(self.rest_state[token],value,at)
                self.eligibility[market]={key:state.get(key) for key in books.ELIGIBILITY_FIELDS}
        elif stream=='ws_frames':
            self.frames+=1;raw=value['raw_text'].encode()
            if len(raw)!=value['bytes'] or hashlib.sha256(raw).hexdigest()!=value['body_sha256']:
                raise ValueError('Raw WS frame length/hash mismatch')
            validate_network_clocks(value['network_received_at'],row['recorded_at'])
            network=value['network_received_at']['wall_ns']//1000000;lag=received-network
            if lag<0:raise ValueError('Frame arrived after append')
            self.max_lag_ms=max(self.max_lag_ms,lag);self.lags[str(min(1000,(lag//10)*10))]+=1
            connection=value['connection_id'];subscription=self.subscriptions.get(connection)
            if subscription is None:raise ValueError('Frame has no recorded subscription')
            try:
                if raw==b'PONG':
                    for token in sorted(set(map(str,subscription['tokens']))&self.owner.keys()):
                        self._apply([{'id':value['id']+':'+token,'event_type':'heartbeat','token_id':token,
                            'market_id':self.owner[token],'received_ms':network,'available_ms':network+1,
                            'connection_id':connection,'sequence':value['frame_sequence'],'clock_mode':'live_receipt',
                            'source_sha256':value['body_sha256'],'subscription_started_ms':value['subscription_started_ms']}],at)
                    return
                payload=decode(raw)
                events,prints=window3_wire.normalize_ws_frame(payload,self.selection,value['id'],value['network_received_at'],
                    value['body_sha256'],connection,value['frame_sequence'],value['subscription_started_ms'],self.prior[connection])
                # The native lifecycle message identifies a market and an asset
                # array, unlike ordinary singular-asset book updates.
                entries=payload if isinstance(payload,list) else [payload]
                for ordinal,item in enumerate(entries):
                    if item.get('event_type')!='market_resolved':continue
                    affected=sorted(t for t,m in self.owner.items() if m==str(item.get('market')))
                    if not affected:
                        if any(str(t) in self.owner for t in (item.get('assets_ids') or [])):
                            raise ValueError('Resolved market conflicts with subscribed asset identity')
                        continue
                    ids=item.get('assets_ids');venue=int(item['timestamp'])
                    if ids is None and str(item.get('asset_id')) in affected:
                        continue  # Retain the existing singular-asset adapter.
                    if not isinstance(ids,list) or set(map(str,ids))!=set(affected) or venue>network+2000:
                        raise ValueError('Resolved market identity or clock mismatch')
                    if item.get('winning_asset_id') is not None and str(item['winning_asset_id']) not in affected:
                        raise ValueError('Resolved winning asset identity mismatch')
                    events=[e for e in events if e.get('frame_message_index')!=ordinal]
                    events.extend({'id':value['id']+':resolution:'+token,'event_type':'market_resolved',
                        'token_id':token,'market_id':self.owner[token],'received_ms':network,'available_ms':network+1,
                        'connection_id':connection,'sequence':value['frame_sequence'],'exchange_ms':venue,
                        'frame_message_index':ordinal,'source_sha256':value['body_sha256'],'clock_mode':'live_receipt'} for token in affected)
                groups=defaultdict(list)
                for event in events:groups[event['frame_message_index']].append(event)
                for print_ in prints:groups[print_['frame_message_index']].append({**print_,'id':print_.get('wire_event_id',print_['id']),'event_type':'last_trade_price'})
                for index,group in sorted(groups.items()):
                    if group[0].get('batch_id') is not None:
                        size=group[0]['batch_size']
                        if len(group)!=size or {r['batch_index'] for r in group}!=set(range(size)):
                            raise ValueError('Incomplete native absolute-update batch')
                    by_token=defaultdict(list)
                    for event in group:by_token[str(event['token_id'])].append(event)
                    for token,part in by_token.items():self._apply(part,at)
                    self.normalized+=len(group)
                for print_ in prints:
                    if print_['id'] in self.seen_prints:self.duplicates+=1;continue
                    self.seen_prints.add(print_['id'])
                    if len(self.seen_prints)>MAX_PRINTS:raise ReplayLimitError('Public print identity budget exceeded')
                    if self.low<=at<=self.high:self.trades.append({**print_,'available_ms':at,'network_received_ms':network,
                        'availability_basis':'recorder_append','network_available_ms':network+1})
            except (ValueError,KeyError,TypeError) as exc:
                self.parse_errors+=1
                self._gap({'start_ms':received,'end_ms':at,'scope':'all','token_ids':list(self.owner),
                    'reason':'raw_frame_parse_or_identity_failure: '+str(exc)[:200],'source_sha256':value['body_sha256']},at)

    def finish(self):
        if self.ws_disabled and (self.terminal_gap is None or self.terminal_gap.get('open_ended') is not False):
            raise ValueError('Permanent WebSocket gap lacks its actual closing endpoint')
        while self.index<len(self.points):self._sample(self.points[self.index]);self.index+=1
        coverage={}
        for token,value in sorted(self.coverage.items()):
            coverage[token]={k:(dict(sorted(v.items())) if isinstance(v,Counter) else v) for k,v in value.items() if k!='invalid_streak'}
            coverage[token]['valid_fraction']=value['valid']/value['samples'] if value['samples'] else None
            coverage[token]['longest_invalid_sample_span_ms']=max(0,value['longest_consecutive_invalid_samples']-1)*1000
        return {'markets':self.selection['markets'],'observations':self.observations,'trades':self.trades,
            'gaps':[g for g in self.gaps if g.get('scope')=='rest'],'ws_gaps':self.gaps,
            'ws_observations':self.ws_observations,'traces':self.traces,'settings':self.settings,'start_ms':self.low,'end_ms':self.high,
            'reconstruction_quality':{'frames':self.frames,'normalized_events':self.normalized,
                'ws_permanently_disabled':self.ws_disabled is not None,
                'ws_terminal_gap':deepcopy(self.terminal_gap),
                'sampled_states':sum(v['samples'] for v in self.coverage.values()),
                'valid_sampled_states':sum(v['valid'] for v in self.coverage.values()),'coverage_by_token':coverage,
                'actions':dict(sorted(self.actions.items())),'rejections':dict(sorted(self.rejections.items())),
                'raw_frame_parse_errors':self.parse_errors,'duplicate_prints_suppressed':self.duplicates,
                'maximum_recorder_lag_ms':self.max_lag_ms,'recorder_lag_10ms_buckets':dict(sorted(self.lags.items())),
                'materialized_decision_states':len(self.observations),'trace_rows_omitted':self.trace_omitted,
                'ws_coverage_by_token':{t:{**{k:v for k,v in q.items() if k not in ('reasons','invalid_streak')},'reasons':dict(q['reasons'])} for t,q in sorted(self.ws_coverage.items())},
                'primary_book_policy':'independent_rest_samples','transport_max_age_ms':25000,'quote_depth_max_age_ms':5000,
                'coverage_verified':False,'clock_accuracy_verified':False,'actual_fills':0}}


def _diagnostics(capture,event):
    index={(r['token_id'],r['sampled_at_ms']):r for r in capture['observations']};anchor=event['announcement_ms'];out=[]
    for market in capture['markets']:
        for outcome,token in market['tokens'].items():
            before=index.get((token,anchor-1))
            for delay in experiments.NEWS['delays_seconds']:
                at=anchor+delay*1000;row=index.get((token,at));arrival=index.get((token,at+1000));exit_=index.get((token,at+61000))
                out.append({'market_id':market['id'],'outcome':outcome,'token_id':token,'delay_seconds':delay,
                    'decision_ms':at,'decision_valid':bool(row and row['valid']),'arrival_valid':bool(arrival and arrival['valid']),
                    'exit_valid':bool(exit_ and exit_['valid']),'pre_update_valid':bool(before and before['valid']),
                    'pre_update_bid':before.get('best_bid') if before and before['valid'] else None,
                    'pre_update_ask':before.get('best_ask') if before and before['valid'] else None,
                    'decision_bid':row.get('best_bid') if row and row['valid'] else None,
                    'decision_ask':row.get('best_ask') if row and row['valid'] else None,
                    'reasons':row.get('reasons') if row else ['missing_cutoff'],
                    'incremental_signal':event['signals'].get(market['id']),
                    'classification':'book_reaction_diagnostic_no_invented_trade'})
    return out


def fee_at(settings,market,at):
    versions=[r for r in settings if str(r['market_id'])==str(market) and r['available_ms']<=at]
    if not versions:return {'status':'missing_point_in_time_metadata','rate':None}
    row=versions[-1];out={'settings':row,'status':'invalid_or_stale_metadata','rate':None}
    if row.get('valid') is not True or row.get('fee_known') is not True or not 0<=at-row['observed_ms']<=60000:return out
    if row.get('fees_enabled') is False:return {**out,'status':'verified_zero_fee_metadata','rate':'0'}
    model=row.get('fee_model') or {}
    try:
        rate,exponent=D(str(model['rate'])),D(str(model['exponent']))
        if not rate.is_finite() or not 0<=rate<=1 or exponent!=1 or model.get('takerOnly') is not True:
            raise ValueError('Unsupported fee formula')
    except (ValueError,KeyError,TypeError,ArithmeticError):return {**out,'status':'unsupported_fee_formula'}
    return {**out,'status':'verified_current_metadata_unrounded_formula','rate':str(rate),
        'formula':'shares*rate*price*(1-price)','fee_quantum_usdc':str(FEE_QUANTUM),
        'exact_per_maker_rounding_verified':False,'cash_fee_model':'current_documentation_assumption; v1_fill_accounting_not_independently_decoded'}


def _cost_checks(case,settings,anchor):
    decision=case.get('decision_ms',anchor+case['delay_seconds']*1000)
    points={'decision':decision,'entry':case.get('arrival_ms',decision+1000),'exit':case.get('exit_ms',decision+61000)}
    proof={name:fee_at(settings,case['market_id'],at) for name,at in points.items()}
    case['point_in_time_fee_settings']=proof
    compatible=all(p.get('rate') is not None for p in proof.values())
    case['fee_assessment']='causal_current_formula_with_unverified_per_fill_rounding' if compatible else 'missing_stale_or_unsupported_fee_evidence'
    case['fee_documents']=FEE_DOCUMENTS
    case['minimum_policy']='CLOB minimum shares and separate Gamma USDC minimum; conservative dual-source check'
    for ledger in case.get('ledgers',[]):
        ledger['matches_current_fee_metadata']=bool(compatible and all(D(p['rate'])==D(ledger['fee_rate']) for p in proof.values()))
        checks={}
        for leg in ('entry','exit'):
            operation=ledger.get(leg);book=case.get(leg+'_book');meta=proof[leg].get('settings')
            check={'status':'unknown_minimum_evidence','clob_minimum_unit':'shares','gamma_minimum_unit':'USDC'}
            if operation and book and meta and meta.get('valid') is True and proof[leg].get('rate') is not None:
                minimum=book.get('min_order_size');notional=meta.get('min_order_size')
                if minimum is not None and notional is not None:
                    try:
                        shares,funding=D(str(minimum)),D(str(notional))
                        if not shares.is_finite() or not funding.is_finite() or min(shares,funding)<=0:
                            raise ValueError('Invalid minimum constraint')
                        satisfied=D(operation['quantity'])>=shares and D(operation['gross'])>=funding
                        check.update(status='both_observed_minimums_satisfied' if satisfied else 'below_conservative_dual_minimum',
                            minimum_shares=str(minimum),minimum_usdc=str(notional))
                    except (ValueError,TypeError,ArithmeticError):check['status']='invalid_minimum_evidence'
            checks[leg]=check
        ledger['minimum_checks']=checks
        ledger['cost_eligible_conditional_roundtrip']=bool(ledger['matches_current_fee_metadata'] and
            ledger.get('conditional_roundtrip_pnl') is not None and all(c['status']=='both_observed_minimums_satisfied' for c in checks.values()))
        if ledger.get('conditional_roundtrip_pnl') is not None:
            ledger['rounding_reserve_sensitivities']=[{'assumed_max_maker_fills_per_leg':n,
                'cash_pnl_after_additional_rounding_reserve':str(D(ledger['conditional_roundtrip_pnl'])-2*n*FEE_QUANTUM),
                'additional_cash_reserve_usdc':str(2*n*FEE_QUANTUM),'actual_maker_count_verified':False} for n in (1,10,100)]
        ledger['exact_fee_charge_verified']=False
    case['cost_eligible_scenarios']=sum(l.get('cost_eligible_conditional_roundtrip',False) for l in case.get('ledgers',[]))
    return case


def analyze_tape(path,spec):
    if spec.get('book_policy')!=BOOK_POLICY or spec.get('news')!=experiments.NEWS:
        raise ValueError('Book policy or news design differs from frozen v4 specification')
    inspection=window_tape.inspect_tape(path,verify=False);summary=inspection['manifest'].get('summary',{})
    if inspection['status'] not in ('completed','no_event'):raise ValueError('A sealed completed/no-event tape is required')
    selection=inspection['header']['metadata']['selection'];event=summary.get('selected_event')
    if event:
        if inspection['status']!='completed':raise ValueError('Selected event requires completed tape status')
        anchor=event['announcement_ms'];low=event['selected_window_start_ms'];high=event['selected_window_end_ms']
        if low!=anchor-900000 or high!=anchor+1800000 or summary['started_ms']>low or summary['ended_ms']<high:
            raise ValueError('Full45-minute receipt-anchored span missing')
        points=set(range(low,high+1,1000))|{anchor-1,high}
        for delay in experiments.NEWS['delays_seconds']:points.update(anchor+delay*1000+x for x in (0,1000,61000))
    else:
        low=summary['started_ms'];high=summary['ended_ms'];anchor=None;points=range(low,high+1,1000)
    audit=SourceAudit(path,inspection);replay=StreamReplay(selection,points,low,high,anchor)
    for row in window_tape.iter_rows(path):audit.consume(row);replay.consume(row)
    source_proof=audit.finish();capture=replay.finish();capture['settings']=audit.settings
    if summary.get('ws',{}).get('frames')!=capture['reconstruction_quality']['frames']:
        raise ValueError('Sealed raw WebSocket frame count differs from replay')
    if bool(summary.get('ws',{}).get('permanently_disabled'))!=(replay.ws_disabled is not None):
        raise ValueError('Sealed WebSocket disable status differs from retained records')
    if replay.ws_disabled:
        ws=summary['ws'];gap=replay.terminal_gap
        if (ws.get('disabled_at_ms')!=replay.ws_disabled['at']['wall_ns']//1000000
                or ws.get('attempts')!=8 or ws.get('websocket_execution_ready') is not False
                or ws.get('permanent_gap_start_ms')!=gap['start_ms']
                or ws.get('permanent_gap_end_ms')!=gap['end_ms']
                or gap['end_ms']!=summary['ended_ms']):
            raise ValueError('Sealed permanent stream gap differs from actual retained interval')
    events=[]
    if event:
        # Bind interpretation to the exact source body. It remains provisional.
        event={**event,'signal_source_sha256':event['source_sha256'],
            'title':'Verified official weather observation; newly excluded brackets',
            'original_content_at_local_receipt_verified':True,
            'original_content_at_release_verified':False}
        events=[event]
    capture['events']=events
    cases=experiments.news_cases(capture,spec)
    for case in cases:
        if case['outcome'] is None:case['reason']='verified_bulletin_without_new_bracket_information'
        _cost_checks(case,audit.settings,event['announcement_ms'])
    diagnostics=_diagnostics(capture,event) if event else []
    ws_diagnostics=_diagnostics({**capture,'observations':capture['ws_observations']},event) if event else []
    for item in diagnostics:item['book_path']='independent_rest_samples'
    for item in ws_diagnostics:item['book_path']='conditional_ws_reconstruction'
    for case in cases:case['book_path']='independent_rest_samples'
    quality=capture['reconstruction_quality'];quality['source_verification']=source_proof
    quality.update(full_45minute_time_span=bool(event),physical_bytes=inspection['physical_bytes'],decoded_bytes=inspection['decoded_bytes'],
        timing_anchor='local_interpreted_recorder_availability',sampling='full45minute_1second_grid_plus_exact_decision_cutoffs; materialized-60to+240seconds',
        absolute_session_elapsed_seconds=(summary['ended_ms']-summary['started_ms'])/1000)
    result={'schema':'prediction-lab/window-replay-v4','events':events,'cases':cases,'delay_diagnostics':diagnostics,
        'ws_delay_diagnostics':ws_diagnostics,'book_policy':BOOK_POLICY,
        'quality':quality,'traces':capture['traces'],'source_verification':source_proof,
        'summary':{'events':len(events),'markets':len(selection['markets']),'trade_prints':len(capture['trades']),
            'book_states':quality['sampled_states'],'valid_book_states':quality['valid_sampled_states'],
            'verified_event_windows':0,'target_verified_event_windows':10,
            'verified_original_source_updates':int(bool(event)),'full45minute_recorded_windows':int(bool(event)),
            'incremental_signal_markets':len(event['signals']) if event else 0,'news_cases':len(cases),
            'case_status_counts':dict(Counter(c['status'] for c in cases)),
            'valid_delay_book_diagnostics':sum(r['decision_valid'] and r['arrival_valid'] and r['exit_valid'] for r in diagnostics),
            'cost_eligible_conditional_scenarios':sum(c.get('cost_eligible_scenarios',0) for c in cases),
            'actual_fills':0,'profitability_established':False},'actual_fills':0,'net_profit':None,'profitability_established':False,
        'limitations':['Original-source bulletin verification is separate from final settlement and from incremental signal value.',
            'Delays start from local interpreted recorder availability. Polling bounds do not prove earliest global publication.',
            'Source observation and provider receipt timestamps are not interchangeable with publication or our receipt.',
            'No exchange sequence completeness, queue priority or actual own fills is proved by anonymous books.',
            'Displayed-depth scenarios and unrounded fee sensitivities are not realized returns.',
            'Fee rounding reserves assume1/10/100 maker fills per leg; anonymous depth cannot verify that count or exactv1 fee accounting.',
            'Invalid metadata makes eligibility unknown until strictly later identity-validated active metadata; resolved markets never reopen.',
            'Lifecycle subscription and fresh metadata reduce uncertainty but do not prove complete exchange event delivery.',
            'Primary quote cases use independent REST samples; they do not establish WebSocket or passive queue continuity.',
            'All raw frames are replayed; full-window coverage is sampled everysecond and exact action cutoffs are included.',
            'This single provisional weather observation cannot establish a repeatable trading edge.']}
    return result,capture
