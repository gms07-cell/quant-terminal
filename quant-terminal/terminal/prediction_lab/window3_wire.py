"""V3 public-stream adaptation and bounded live integrity feedback.

This preserves the native bid/ask and tick fields lost by the older adapter.
Stream health requests a genuinely new subscription after integrity failures;
REST samples never initialize this state. Empty sides are retained observations.
"""
from collections import defaultdict
from copy import deepcopy
from . import event_sources
from . import window3_books as books
import hashlib
import json


def decode(raw):
    def pairs(items):
        result={}
        for key,value in items:
            if key in result:raise ValueError('Duplicate JSON object key')
            result[key]=value
        return result
    def invalid(value):raise ValueError('Nonfinite JSON value '+value)
    return json.loads(raw,object_pairs_hook=pairs,parse_constant=invalid)


def normalize_ws_frame(data,selection,frame_id,received,source_sha256,
                       connection_id,sequence,subscription_started_ms,prior_depth_tokens=None):
    events,trades=event_sources.normalize_ws_frame(data,selection,frame_id,received,source_sha256,
        connection_id,sequence,subscription_started_ms,prior_depth_tokens)
    entries=data if isinstance(data,list) else [data]
    for event in events:
        raw=entries[event['frame_message_index']]
        kind=event['event_type']
        if kind=='best_bid_ask':
            if 'best_bid' not in raw or 'best_ask' not in raw:
                raise ValueError('Native BBA omits a required side field')
            event.update(best_bid=raw['best_bid'],best_ask=raw['best_ask'],spread=raw.get('spread'))
            books._edge(event['best_bid'],'best_bid');books._edge(event['best_ask'],'best_ask')
        elif kind=='tick_size_change':
            event.update(old_tick_size=raw.get('old_tick_size'),new_tick_size=raw.get('new_tick_size'))
        elif kind=='book':
            event.update(tick_size=raw.get('tick_size'),native_book_hash=raw.get('hash'))
        if kind=='price_change':
            change=raw['price_changes'][event['batch_index']]
            event['native_book_hash']=change.get('hash')
    owners={str(t):str(m['id']) for m in selection['markets'] for t in m['tokens'].values()}
    for index,raw in enumerate(entries):
        if raw.get('event_type')!='market_resolved':continue
        affected=sorted(t for t,m in owners.items() if m==str(raw.get('market')))
        ids=raw.get('assets_ids')
        if not affected:
            if any(str(t) in owners for t in (ids or [])):raise ValueError('Resolved market conflicts with selected assets')
            continue
        if ids is None and str(raw.get('asset_id')) in affected:continue
        if not isinstance(ids,list) or set(map(str,ids))!=set(affected):raise ValueError('Resolved asset roster mismatch')
        if raw.get('winning_asset_id') is not None and str(raw['winning_asset_id']) not in affected:
            raise ValueError('Resolved winning asset mismatch')
        venue=int(raw['timestamp']);now=received['wall_ns']//1000000
        if venue>now+2000:raise ValueError('Resolved timestamp after receipt')
        events=[e for e in events if e['frame_message_index']!=index]
        events.extend({'id':frame_id+':resolution:'+t,'event_type':'market_resolved','token_id':t,
            'market_id':owners[t],'received_ms':now,'available_ms':now+1,'exchange_ms':venue,
            'connection_id':connection_id,'sequence':sequence,'frame_message_index':index,
            'source_sha256':source_sha256,'subscription_started_ms':subscription_started_ms,
            'clock_mode':'live_receipt'} for t in affected)
    return events,trades


class StreamHealth:
    """In-memory live protocol monitor; requires a new snapshot per connection.

    ``consume`` returns a bounded resync request. The caller owns rate limits,
    connection attempts, retained diagnostics and recorded gaps. Healthy but
    quiet or one-sided books do not trigger reconnection. No fill is inferred.
    """
    def __init__(self,selection):
        self.selection=selection
        self.owner={str(t):str(m['id']) for m in selection['markets'] for t in m['tokens'].values()}
        if not self.owner or len(self.owner)>24:raise ValueError('Live stream token bound')
        self.connection=None;self.sequence=0;self.prior=set();self.state={}

    def consume(self,raw,received,connection_id,frame_sequence,subscription_started_ms):
        now=received['wall_ns']//1000000
        if connection_id!=self.connection:
            previous=self.state
            self.connection=connection_id;self.sequence=0;self.prior=set()
            self.state={t:books._new(t) for t in self.owner}
            for t,s in self.state.items():
                s['market_id']=self.owner[t]
                old=previous.get(t)
                if old:
                    # A retained comparison witness, never usable live depth.
                    for key in books.DEPTH_FIELDS+books.ELIGIBILITY_FIELDS:
                        if key in old:s[key]=deepcopy(old[key])
                    s.update(connection_id=old.get('connection_id'),failure='new_subscription_requires_snapshot',
                        gap_start_ms=now,gap_end_ms=subscription_started_ms,feed_last_received_ms=None)
        reasons=[];affected=set();pending=[];terminal=[]
        try:
            if type(frame_sequence) is not int or frame_sequence!=self.sequence+1:
                raise ValueError('Local WS frame sequence gap or rollback')
            self.sequence=frame_sequence
            raw=raw.decode() if isinstance(raw,bytes) else raw
            sha=hashlib.sha256(raw.encode()).hexdigest()
            if raw=='PONG':
                for t,s in self.state.items():
                    books._apply(s,[{'id':f'health:{frame_sequence}:{t}','event_type':'heartbeat','token_id':t,
                        'market_id':self.owner[t],'received_ms':now,'available_ms':now+1,
                        'connection_id':connection_id,'sequence':frame_sequence,'source_sha256':sha,
                        'subscription_started_ms':subscription_started_ms}])
            else:
                events,_=normalize_ws_frame(decode(raw),self.selection,f'health:{frame_sequence}',received,sha,
                    connection_id,frame_sequence,subscription_started_ms,self.prior)
                groups=defaultdict(list)
                for event in events:groups[event['frame_message_index']].append(event)
                for _,group in sorted(groups.items()):
                    if group[0].get('batch_id'):
                        if len(group)!=group[0]['batch_size'] or {x['batch_index'] for x in group}!=set(range(len(group))):
                            raise ValueError('Incomplete native batch')
                    token_groups=defaultdict(list)
                    for event in group:token_groups[event['token_id']].append(event)
                    for token,part in token_groups.items():books._apply(self.state[token],part)
            for token,state in self.state.items():
                if state.get('market_resolved'):
                    terminal.append(token);continue
                transition=state.get('pending_quote')
                if transition and now-transition['received_ms']>books.MAX_BOOK_AGE_MS:
                    books._quarantine(state,'quote_depth_transition_expired_requires_resync')
                if state['failure'] and state['failure'] not in ('no_observed_full_snapshot','new_subscription_requires_snapshot','connection_or_witness_changed_requires_resync'):
                    affected.add(token);reasons.append(state['failure'])
                elif state['failure'] in ('no_observed_full_snapshot','new_subscription_requires_snapshot','connection_or_witness_changed_requires_resync') and now-subscription_started_ms>books.MAX_BOOK_AGE_MS:
                    affected.add(token);reasons.append('subscription_snapshot_missing')
                if transition:pending.append(token)
                if len(state['bids'])>2000 or len(state['asks'])>2000:raise ValueError('Live depth bound')
        except (ValueError,TypeError,KeyError) as exc:
            affected.update(self.owner);reasons.append('native_stream_invalid: '+str(exc)[:180])
        return {'resync_required':bool(affected),'reasons':sorted(set(reasons))[:32],
            'token_ids':sorted(affected),'pending_quote_token_ids':pending,'resolved_token_ids':terminal,
            'connection_id':connection_id,'frame_sequence':frame_sequence,'received_ms':now,
            'scope':'protocol_state_only; no REST seeding, queue continuity or actual fill proof'}
