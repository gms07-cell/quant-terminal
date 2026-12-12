"""Receipt-driven conditional books with transition evidence and resync gates.

Venue timestamps are not a global order sequence. Trade clocks never govern
depth. An older conflicting full book is nevertheless not permitted to roll
back already observed depth. No opening state, future checkpoint or economics
is used to repair an earlier state.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from copy import deepcopy
from datetime import datetime
from decimal import Decimal as D
import hashlib
import json
from pathlib import Path

from .reward_simulator import RewardError, dec, integer, levels

MAX_EVENTS = 500_000
MAX_CUTOFFS = 20_000
MAX_STATES = 250_000


def encoded(value):
    return json.dumps(value,sort_keys=True,separators=(",",":"),allow_nan=False).encode()


def available(event):
    received = integer(event["received_ms"],"received_ms")
    at = integer(event.get("available_ms",received+1),"available_ms")
    if at != received+1:
        raise RewardError("Receipt-floor events are available at the next millisecond")
    return at


def observation_available(row):
    """Derived states become usable at their cutoff, never retroactively.

    Freshness still uses the actual quote, depth and feed receipts. A later
    trade can establish feed health, but cannot make an earlier REST snapshot
    usable before that trade was received.
    """
    if "invalidity_available_ms" in row:
        if row.get("valid") is not False or row.get("derived_state") is not True or row.get("clock_mode") not in ("archive_receipt_derived","live_derived_state"):
            raise RewardError("Invalidity clock requires an explicitly derived invalid state")
        at=integer(row.get("invalidity_available_ms"),"derived invalidity clock")
        if at!=row.get("sampled_at_ms") or row.get("available_ms")!=at+1:
            raise RewardError("Malformed derived invalidity clock")
        for key in ("quote_received_ms","depth_received_ms"):
            if row.get(key) is not None and integer(row[key],key)+1>at:
                raise RewardError("Invalidity uses future source information")
        return at
    if row.get("derived_state") is True:
        if row.get("valid") is not True or row.get("clock_mode") not in ("archive_receipt_derived","live_derived_state"):
            raise RewardError("Derived state requires valid status and a supported clock")
        at=integer(row.get("sampled_at_ms"),"derived state cutoff")
        source=integer(row.get("available_ms"),"source availability")
        if source>at or source<=integer(row.get("received_ms"),"source receipt"):
            raise RewardError("Derived state uses future source availability")
        for key in ("quote_received_ms","depth_received_ms","feed_last_received_ms"):
            if integer(row.get(key),key)+1>at:
                raise RewardError("Derived state uses future source information")
        return at
    return available(row)


def _depth(event):
    bids = {p:q for p,q in levels(event,"bids")}
    asks = {p:q for p,q in levels(event,"asks")}
    if not bids or not asks or max(bids) >= min(asks):
        raise RewardError("Missing or crossed full depth")
    return bids,asks


def _digest(bids,asks):
    return hashlib.sha256(encoded({"bids":[[str(p),str(q)] for p,q in sorted(bids.items())],
                                   "asks":[[str(p),str(q)] for p,q in sorted(asks.items())]})).hexdigest()


def _new(token):
    return {"token_id":str(token),"market_id":None,"bids":{},"asks":{},"best_bid":None,"best_ask":None,
        "initialized":False,"failure":"no_observed_full_snapshot","quote_received_ms":None,
        "depth_received_ms":None,"depth_changed_ms":None,"feed_last_received_ms":None,
        "depth_venue_ms":None,"quote_venue_ms":None,"trade_venue_ms":None,"any_venue_ms":None,
        "connection_id":None,"source_witness":None,"hour":None,"last_sequence":None,"sequence_scope":None,
        "gap_end_ms":None,"gap_start_ms":None,"pending":None,"last_depth_event_ms":None,
        "source_sha256":None,"state_hash":_digest({},{}),"last_event_id":None,"last_action":None,
        "clock_mode":"archive_receipt_derived","reasons":set(),"conditional_resync":False,"quote_metadata":{}}


ELIGIBILITY_FIELDS=("market_resolved","market_paused","eligibility_observed_ms","eligibility_source_sha256")


def _eligibility_reason(state):
    if state.get("market_resolved"):return "market_resolved_terminal"
    if state.get("market_paused"):return "market_paused_requires_verified_reactivation"
    return None


def _observe_eligibility(state,event):
    resolved=event.get("event_type")=="market_resolved"
    paused=event.get("market_active") is False or event.get("accepting_orders") is False
    if resolved or paused:
        state.update(market_resolved=bool(state.get("market_resolved") or resolved),
            market_paused=bool(state.get("market_paused") or paused),
            eligibility_observed_ms=event["received_ms"],eligibility_source_sha256=event.get("source_sha256"))


def _quarantine(state,reason):
    state["failure"] = reason
    state["reasons"].add(reason)


def _install(state,event,bids,asks,action):
    changed = bids != state["bids"] or asks != state["asks"]
    state.update(bids=bids,asks=asks,best_bid=max(bids),best_ask=min(asks),initialized=True,
        failure=None,pending=None,quote_received_ms=event["received_ms"],depth_received_ms=event["received_ms"],
        last_depth_event_ms=event["received_ms"],state_hash=_digest(bids,asks),last_action=action)
    if changed:
        state["depth_changed_ms"] = event["received_ms"]
    observed=event.get("metadata_observed_ms")
    if observed is None and event.get("kind")=="rest_snapshot" and event.get("source_sha256"):
        observed=event["received_ms"]
    minimum,unit=event.get("min_order_size"),event.get("min_order_size_unit")
    if (type(observed) is int and observed<=event["received_ms"] and minimum is not None
            and unit in ("USDC","USD","shares","contracts") and dec(minimum)>0):
        state["quote_metadata"]={"min_order_size":str(minimum),"min_order_size_unit":unit,
            "metadata_observed_ms":observed,"metadata_source_sha256":event.get("metadata_source_sha256",event.get("source_sha256"))}
        if event.get("tick_size") is not None and dec(event["tick_size"])>0:
            state["quote_metadata"]["tick_size"]=str(event["tick_size"])
    venue = event.get("exchange_ms")
    if type(venue) is int:
        state["depth_venue_ms"] = venue if state["depth_venue_ms"] is None else max(venue,state["depth_venue_ms"])
        state["quote_venue_ms"] = venue if state["quote_venue_ms"] is None else max(venue,state["quote_venue_ms"])


def _consistent(state):
    return (bool(state["bids"]) and bool(state["asks"]) and max(state["bids"])<min(state["asks"])
            and state["best_bid"]==max(state["bids"]) and state["best_ask"]==min(state["asks"]))


def _fresh_subscription(event,state):
    sent = event.get("subscription_started_ms")
    return (event.get("fresh_subscription_snapshot") is True and type(sent) is int
        and sent <= event["received_ms"] and event.get("connection_id") is not None
        and (state["gap_end_ms"] is None or sent >= state["gap_end_ms"])
        and (state["last_depth_event_ms"] is None or state["last_depth_event_ms"] < sent))


def _apply(state,events):
    event = events[-1]
    kind = event["event_type"]
    received,at = event["received_ms"],available(event)
    venue = event.get("exchange_ms")
    if venue is not None:
        integer(venue,"exchange_ms")
    if state["market_id"] not in (None,str(event["market_id"])):
        raise RewardError("Token changed market identity")
    prior_any,prior_depth = state["any_venue_ms"],state["depth_venue_ms"]
    before = state["state_hash"]
    state["market_id"] = str(event["market_id"])
    connection = event.get("connection_id")
    witness = event.get("source_witness")
    session_changed = (connection is not None and state["connection_id"] not in (None,connection))
    witness_changed = witness is not None and state["source_witness"] not in (None,witness)
    if session_changed or witness_changed:
        _quarantine(state,"connection_or_witness_changed_requires_resync")
        state["gap_start_ms"] = received
        if state["gap_end_ms"] is None:
            sent=event.get("subscription_started_ms")
            state["gap_end_ms"] = sent if type(sent) is int and sent<=received else received
        state["last_depth_event_ms"] = None
    hour = event.get("hour")
    if hour and state["hour"] and hour != state["hour"]:
        try:
            parse_hour=lambda x:datetime.fromisoformat(x.replace("/","T")+":00:00+00:00" if len(x)==13 else x)
            distance = (parse_hour(hour)-parse_hour(state["hour"])).total_seconds()
        except ValueError as exc:
            raise RewardError("Invalid archive hour") from exc
        if distance != 3600:
            _quarantine(state,"noncontiguous_archive_hours_require_resync")
            state["gap_start_ms"] = received;state["gap_end_ms"] = received
    scope = (connection or witness,event.get("sequence_scope",hour))
    sequence = event.get("sequence")
    if sequence is not None:
        integer(sequence,"sequence")
        if sequence < 0:
            raise RewardError("Negative recorder sequence")
        if state["sequence_scope"]==scope and state["last_sequence"] is not None and sequence<state["last_sequence"]:
            _quarantine(state,"recorder_sequence_regressed_in_receipt_order")
            return {"id":event["id"],"token_id":state["token_id"],"action":"quarantined",
                    "reason":state["failure"],"available_ms":at,"source_sha256":event.get("source_sha256")}
    state.update(connection_id=connection or state["connection_id"],source_witness=witness or state["source_witness"],
        hour=hour or state["hour"],sequence_scope=scope if sequence is not None else state["sequence_scope"],
        last_sequence=sequence if sequence is not None else state["last_sequence"],
        feed_last_received_ms=received,source_sha256=event.get("source_sha256",state["source_sha256"]),
        last_event_id=event["id"],clock_mode=event.get("clock_mode","archive_receipt_derived" if hour else "live_receipt"))
    if venue is not None:
        state["any_venue_ms"] = venue if prior_any is None else max(venue,prior_any)
    action,reason = "ignored_depth",None
    try:
        if kind == "book":
            bids,asks = _depth(event)
            older = prior_depth is not None and venue is not None and venue<prior_depth
            same = bids==state["bids"] and asks==state["asks"]
            post_gap = state["gap_end_ms"] is None or received>=state["gap_end_ms"]
            if not post_gap:
                _quarantine(state,"snapshot_inside_recording_gap")
            elif _fresh_subscription(event,state):
                _install(state,event,bids,asks,"fresh_subscription_snapshot_resync")
                state["conditional_resync"] = True
            elif older and not same:
                state["pending"] = {"bids":bids,"asks":asks,"received_ms":received,"id":event["id"]}
                _quarantine(state,"older_snapshot_conflicts_with_observed_depth")
            elif older and state["failure"] is not None:
                _quarantine(state,"old_snapshot_cannot_clear_quarantine")
            else:
                _install(state,event,bids,asks,"older_snapshot_exact_depth_corroboration" if older else "full_snapshot_received")
                state["conditional_resync"] = bool(state["gap_end_ms"] is not None)
            action = state["last_action"] if state["failure"] is None else "quarantined"
        elif kind == "price_change":
            if prior_depth is not None and venue is not None and venue<prior_depth:
                _quarantine(state,"older_depth_update_rejected")
                action = "quarantined"
            else:
                bids,asks = dict(state["bids"]),dict(state["asks"])
                expected_bid,expected_ask = None,None
                for row in events:
                    p,q,side = dec(row.get("price")),dec(row.get("size",row.get("absolute_size"))),row.get("side")
                    if not 0<p<1 or q<0 or side not in ("BUY","SELL"):
                        raise RewardError("Invalid absolute depth update")
                    target=bids if side=="BUY" else asks
                    if q: target[p]=q
                    else: target.pop(p,None)
                    for key in ("best_bid","best_ask"):
                        if row.get(key) is not None:
                            value=dec(row[key])
                            if key=="best_bid": expected_bid=value
                            else: expected_ask=value
                state.update(best_bid=expected_bid,best_ask=expected_ask,quote_received_ms=received,
                             quote_venue_ms=venue,last_depth_event_ms=received)
                if state["initialized"]:
                    changed = bids!=state["bids"] or asks!=state["asks"]
                    state.update(bids=bids,asks=asks,depth_received_ms=received,state_hash=_digest(bids,asks))
                    if changed: state["depth_changed_ms"]=received
                    if venue is not None: state["depth_venue_ms"]=venue if prior_depth is None else max(venue,prior_depth)
                    if not _consistent(state): _quarantine(state,"absolute_batch_quote_depth_mismatch")
                else:
                    _quarantine(state,"delta_cannot_initialize_full_depth")
                action = "absolute_batch_applied" if state["failure"] is None else "quarantined"
        elif kind == "best_bid_ask":
            if state["quote_venue_ms"] is not None and venue is not None and venue<state["quote_venue_ms"]:
                _quarantine(state,"older_quote_update_rejected")
            else:
                state.update(best_bid=dec(event["best_bid"]),best_ask=dec(event["best_ask"]),
                             quote_received_ms=received,quote_venue_ms=venue)
                if state["initialized"] and not _consistent(state): _quarantine(state,"bba_depth_mismatch")
            action="quote_only" if state["failure"] is None else "quarantined"
        elif kind == "last_trade_price":
            state["trade_venue_ms"] = venue
            action="trade_does_not_change_depth_or_quote_clock"
        elif kind in ("market_resolved","disconnect"):
            _observe_eligibility(state,event)
            _quarantine(state,"market_closed_or_disconnected")
            action="quarantined"
        elif kind in ("heartbeat","tick_size_change","new_market"):
            action="feed_health_only"
        else:
            raise RewardError("Unsupported book event type")
    except (RewardError,KeyError) as exc:
        _quarantine(state,str(exc));action="quarantined"
    reason=_eligibility_reason(state) or state["failure"]
    return {"id":event["id"],"event_ids":[e["id"] for e in events],"event_type":kind,"token_id":state["token_id"],
        "market_id":state["market_id"],"available_ms":at,"received_ms":received,"exchange_ms":venue,
        "action":action,"reason":reason,"before_depth_hash":before,"after_depth_hash":state["state_hash"],
        "prior_depth_venue_ms":prior_depth,"prior_any_message_venue_ms":prior_any,
        "snapshot_older_than_prior_message":bool(kind=="book" and prior_any is not None and venue is not None and venue<prior_any),
        "snapshot_older_than_prior_depth":bool(kind=="book" and prior_depth is not None and venue is not None and venue<prior_depth),
        "source_sha256":event.get("source_sha256"),"batch_id":event.get("batch_id"),"conditional":True}


def _checkpoint(state,point):
    received=point["received_ms"];at=available(point);start=point.get("request_started_ms")
    reason=None;action="checkpoint_rejected"
    try:
        if state["market_id"] not in (None,str(point.get("market_id"))):
            raise RewardError("Checkpoint market identity mismatch")
        if point.get("independent") is not True or point.get("kind") not in ("rest_snapshot","full_snapshot_checkpoint"):
            raise RewardError("Checkpoint lacks independent REST request provenance")
        if type(start) is not int or start>received or not point.get("source_sha256"):
            raise RewardError("Checkpoint request interval/provenance missing")
        _observe_eligibility(state,point)
        if point.get("valid") is False:
            raise RewardError("Invalid REST checkpoint cannot replace observed depth")
        reactivates=False
        if point.get("reactivation_verified") is True:
            observed=point.get("reactivation_observed_ms");proof=point.get("reactivation_source_sha256")
            if (point.get("valid") is not True or point.get("market_active") is not True
                    or point.get("accepting_orders") is False or type(observed) is not int
                    or not (state.get("eligibility_observed_ms") is not None and state["eligibility_observed_ms"]<observed<=received)
                    or not isinstance(proof,str) or len(proof)!=64 or any(c not in "0123456789abcdef" for c in proof)):
                raise RewardError("Reactivation lacks later causal verified eligibility evidence")
            reactivates=not state.get("market_resolved") and state.get("market_paused")
        bids,asks=_depth(point)
        if state["gap_end_ms"] is not None and start<state["gap_end_ms"]:
            raise RewardError("Checkpoint request predates gap recovery")
        matching=bids==state["bids"] and asks==state["asks"]
        venue=point.get("exchange_ms")
        if (not matching and type(venue) is int and state["depth_venue_ms"] is not None
                and venue<state["depth_venue_ms"]):
            raise RewardError("Older conflicting REST snapshot cannot roll back observed depth")
        quiet=state["last_depth_event_ms"] is None or state["last_depth_event_ms"]<start
        if not matching and not quiet:
            raise RewardError("Checkpoint conflicts with depth updated during request")
        _install(state,point,bids,asks,"checkpoint_full_depth_agreement" if matching else "checkpoint_quiet_request_resync")
        if reactivates:
            state.update(market_paused=False,eligibility_observed_ms=point["reactivation_observed_ms"],
                         eligibility_source_sha256=point["reactivation_source_sha256"])
        state["market_id"]=str(point["market_id"])
        state["clock_mode"]=point.get("clock_mode","live_receipt")
        state["source_sha256"]=point.get("source_sha256")
        state["conditional_resync"]=True;action=state["last_action"]
    except (RewardError,KeyError) as exc:
        reason=str(exc);_quarantine(state,reason)
    reason=_eligibility_reason(state) or reason
    return {"id":point["id"],"token_id":state["token_id"],"available_ms":at,"action":action,
            "reason":reason,"source_sha256":point.get("source_sha256"),"conditional":True}


def _observation(state,cutoff,quote_age,depth_age,feed_age):
    quote=state["quote_received_ms"];depth=state["depth_received_ms"];feed=state["feed_last_received_ms"]
    qfresh=quote is not None and 0<=cutoff-quote-1<=quote_age
    dfresh=depth is not None and 0<=cutoff-depth-1<=depth_age
    ffresh=feed is not None and 0<=cutoff-feed-1<=feed_age
    coherent=state["initialized"] and state["failure"] is None and _consistent(state)
    eligibility_reason=_eligibility_reason(state)
    qvalid=coherent and qfresh and eligibility_reason is None
    dvalid=coherent and dfresh and qfresh and eligibility_reason is None
    reasons=[]
    if state["failure"]:reasons.append(state["failure"])
    if eligibility_reason:reasons.append(eligibility_reason)
    if not qfresh:reasons.append("quote_source_receipt_not_fresh")
    if not dfresh:reasons.append("depth_source_receipt_not_fresh")
    if not ffresh:reasons.append("feed_health_not_recently_observed")
    valid=qvalid and dvalid and ffresh
    source_times=[x+1 for x in (quote,depth) if x is not None]
    effective=max(source_times,default=cutoff+1) if valid else cutoff+1
    row={"id":f"state:{state['token_id']}:{cutoff}","market_id":state["market_id"],"token_id":state["token_id"],
        "venue":"polymarket","received_ms":quote if quote is not None else cutoff,"available_ms":effective,
        "quote_received_ms":quote,"depth_received_ms":depth,"depth_changed_ms":state["depth_changed_ms"],
        "feed_last_received_ms":feed,"sampled_at_ms":cutoff,"state_valid":coherent,"quote_valid":qvalid,
        "depth_valid":dvalid,"valid":valid,"quote_fresh":qfresh,"depth_fresh":dfresh,"feed_fresh":ffresh,
        "best_bid":None if state["best_bid"] is None else str(state["best_bid"]),
        "best_ask":None if state["best_ask"] is None else str(state["best_ask"]),
        "bids":[[str(p),str(q)] for p,q in sorted(state["bids"].items(),reverse=True)],
        "asks":[[str(p),str(q)] for p,q in sorted(state["asks"].items())],"reasons":reasons,
        "state_hash":state["state_hash"],"source_sha256":state["source_sha256"],"clock_mode":state["clock_mode"],
        "coverage_verified":False,"conditional_reconstruction":True,"executable_fill_proven":False,"derived_state":True}
    if state["clock_mode"]!="archive_receipt_derived":row["clock_mode"]="live_derived_state"
    if not valid:row["invalidity_available_ms"]=cutoff
    row.update(state["quote_metadata"])
    row.update(market_resolved=bool(state.get("market_resolved")),market_paused=bool(state.get("market_paused")),
        market_eligible=eligibility_reason is None,eligibility_observed_ms=state.get("eligibility_observed_ms"),
        eligibility_source_sha256=state.get("eligibility_source_sha256"))
    return row


def reconstruct(events,cutoffs,tokens=None,gaps=(),checkpoints=(),*,max_quote_age_ms=5000,max_depth_age_ms=5000,max_feed_age_ms=5000):
    if len(events)>MAX_EVENTS or len(cutoffs)>MAX_CUTOFFS:
        raise RewardError("Event replay budget exceeded")
    if any(type(x) is not int for x in cutoffs):raise RewardError("Integer cutoffs required")
    for age in (max_quote_age_ms,max_depth_age_ms,max_feed_age_ms):
        if type(age) is not int or not 0<age<=3600000:raise RewardError("Invalid freshness bound")
    selected=set(map(str,tokens)) if tokens is not None else {str(e["token_id"]) for e in events}
    points=sorted(set(cutoffs))
    if len(points)*len(selected)>MAX_STATES:raise RewardError("State output budget exceeded")
    state={t:_new(t) for t in sorted(selected)};units=[];groups=defaultdict(list);seen={}
    for event in events:
        if str(event.get("token_id")) not in selected and event.get("batch_id") is None:continue
        at=available(event);identity=event.get("id")
        if not isinstance(identity,str) or not identity:raise RewardError("Event identity missing")
        fingerprint=encoded(event)
        if identity in seen:
            if seen[identity]!=fingerprint:raise RewardError("Conflicting event identity")
            continue
        seen[identity]=fingerprint
        if event.get("batch_id") is not None:
            groups[str(event["batch_id"])].append(event)
        else:units.append((at,1,event.get("sequence",0),[event],None))
    for identity,rows in groups.items():
        first=min(available(r) for r in rows);size=rows[0].get("batch_size")
        complete=(type(size) is int and 0<size<=1000 and len(rows)==size
            and all(type(r.get("batch_index")) is int and r.get("batch_size")==size for r in rows)
            and {r.get("batch_index") for r in rows}==set(range(size))
            and len({available(r) for r in rows})==1 and len({r.get("frame_id") for r in rows})==1
            and len({r.get("sequence") for r in rows})==1 and len({r.get("connection_id") for r in rows})==1
            and len({r.get("source_witness") for r in rows})==1 and len({r.get("exchange_ms") for r in rows})==1
            and rows[0].get("frame_id") is not None and (size==1 or all(r["event_type"]=="price_change" for r in rows)))
        rows=sorted(rows,key=lambda r:r.get("batch_index",0))
        units.append((first,1,rows[0].get("sequence",0),rows,None if complete else "incomplete_or_ambiguous_atomic_batch"))
    ties=Counter((u[0],u[2],u[3][0].get("source_witness"),u[3][0].get("connection_id"),u[3][0].get("hour"),u[3][0]["token_id"])
                 for u in units if len(u[3])==1 and u[3][0].get("batch_id") is None)
    units=[(at,kind,sequence,rows,"ambiguous_recorder_order_at_same_millisecond" if
            len(rows)==1 and rows[0].get("batch_id") is None and
            ties[(at,sequence,rows[0].get("source_witness"),rows[0].get("connection_id"),rows[0].get("hour"),rows[0]["token_id"])]>1 else flag)
            for at,kind,sequence,rows,flag in units]
    for point in checkpoints:
        if str(point.get("token_id")) in selected:units.append((available(point),2,0,[point],"checkpoint"))
    for gap in gaps:
        start=integer(gap["start_ms"],"gap start");end=integer(gap.get("end_ms",start),"gap end")
        if end<start:raise RewardError("Invalid gap interval")
        units.append((start,0,0,[gap],"gap"))
    units.sort(key=lambda u:(u[0],u[1],u[2],str(u[3][0].get("id",""))))
    traces=[];frames=[];observations=[];index=0;market_eligibility={}
    for cutoff in points:
        while index<len(units) and units[index][0]<=cutoff:
            at,_,_,rows,flag=units[index];index+=1
            if flag=="gap":
                gap=rows[0]
                for token,s in state.items():
                    if gap.get("token_id") is not None and str(gap["token_id"])!=token:continue
                    if gap.get("market_id") is not None and s["market_id"] not in (None,str(gap["market_id"])):continue
                    _quarantine(s,"explicit_recording_gap_requires_resync")
                    s["gap_start_ms"]=gap["start_ms"];s["gap_end_ms"]=gap.get("end_ms",gap["start_ms"])
                    traces.append({"id":gap.get("id","gap"),"token_id":token,"available_ms":at,
                                   "action":"quarantined","reason":s["failure"]})
                continue
            by_token=defaultdict(list)
            for row in rows:by_token[str(row["token_id"])].append(row)
            for token,part in by_token.items():
                if token not in state:continue
                s=state[token]
                market=str(part[0].get("market_id"))
                identity_matches=s["market_id"] in (None,market)
                if identity_matches and market in market_eligibility:s.update(market_eligibility[market])
                if flag=="checkpoint":traces.append(_checkpoint(s,part[0]))
                elif flag:
                    _quarantine(s,flag)
                    traces.append({"id":part[0]["id"],"token_id":token,"available_ms":at,"action":"quarantined","reason":flag})
                else:traces.append(_apply(s,part))
                if identity_matches and s.get("eligibility_observed_ms") is not None:
                    market_eligibility[market]={key:s.get(key) for key in ELIGIBILITY_FIELDS}
                    for peer in state.values():
                        if peer["market_id"]==market:peer.update(market_eligibility[market])
        snapshot={t:_observation(s,cutoff,max_quote_age_ms,max_depth_age_ms,max_feed_age_ms) for t,s in sorted(state.items())}
        frames.append({"cutoff_ms":cutoff,"tokens":snapshot});observations.extend(snapshot.values())
    return {"schema":"prediction-lab/event-books-v1","states":frames,"observations":observations,"traces":traces,
        "quality":{"events":len(events),"unique_events":len(seen),"states":len(observations),
            "valid_states":sum(r["valid"] for r in observations),"coherent_states":sum(r["state_valid"] for r in observations),
            "actions":dict(Counter(t["action"] for t in traces)),"rejections":dict(Counter(t["reason"] for t in traces if t.get("reason"))),
            "coverage_verified":False,"clock_accuracy_verified":False,"actual_fills":0},
        "limitations":["Receipt order is observed; venue timestamps are not a global book/trade sequence.",
            "Filtered recorder sequence gaps do not identify missed exchange messages.",
            "Archive atomic frame membership is unknown unless explicitly retained.",
            "Snapshot agreement and REST checks are conditional corroboration, not proof of complete venue capture.",
            "An unchanged coherent state, a recently observed state and a healthy feed are separate facts."]}


def _engine_sha():
    return hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


def _cutoffs(event,trades,before,after):
    anchor=event["announcement_ms"];low=anchor-before;high=anchor+after
    points=set(range(low,high+1,1000))|{low,high}
    for delay in (5,10,30,60):
        points.update((anchor+delay*1000,anchor+(delay+1)*1000,anchor+(delay+61)*1000))
    for trade in trades:
        at=trade["available_ms"]
        if low<=at<=high:
            points.add(at-1)
            points.update(at+d*1000 for d in (0,1,5,10,30,60))
    return sorted(t for t in points if low<=t<=high)


def load_archive_capture(bundle,roster,*,window_before_ms=60000,window_after_ms=240000):
    """Verified archive decoder, causal full-hour warmup, bounded derived tape.

    This deliberately does not use Pendulum's publisher opening_state. Every
    state is rebuilt from receipt-available raw events. Original raw files and
    economic roster stay in their sealed parent artifact.
    """
    from . import pendulum,fill_sources
    if window_before_ms!=60000 or window_after_ms not in (130000,240000):
        raise RewardError("Unsupported fixed archive reconstruction window")
    bundle,roster=pendulum._no_symlink(bundle),pendulum._no_symlink(roster)
    roster_raw=pendulum._read_bytes(roster,2_000_000);roster_spec=json.loads(roster_raw)
    bundle_raw=pendulum._read_bytes(bundle/"bundle.json",2_000_000);bundle_hash=hashlib.sha256(bundle_raw).hexdigest()
    market_ids=[m["condition_id"] for e in roster_spec["events"] for m in e["markets"]]
    loaded=pendulum.load_bundle_events(bundle,market_ids=market_ids)
    all_events=loaded["events"]
    markets=[];events=[];observations=[];trades=[];window_events=[];traces=[];forensics=[]
    for original in roster_spec["events"]:
        anchor=original["release_epoch_ms"];low=anchor-window_before_ms;high=anchor+window_after_ms
        ids={m["condition_id"] for m in original["markets"]}
        owner={m[key]:m["condition_id"] for m in original["markets"] for key in ("token_yes","token_no")}
        selected=[{**row,"source_sha256":bundle_hash,"clock_mode":"archive_receipt_derived"}
                  for row in all_events if row["market_id"] in ids and row["available_ms"]<=high]
        event={"id":original["id"],"announcement_ms":anchor,"market_ids":sorted(ids),
            "verification_status":"dated_primary_content_declared_minute_not_first_public_second",
            "source_sha256":original["source_sha256"],"source_url":original["source_url"],
            "actual_first_public_time_verified":False,"original_content_at_release_verified":False,
            "declared_time_precision_seconds":original["declared_time_precision_seconds"],
            "reuse_classification":"previously_inspected_retrospective_development_roster"}
        event_trades=[]
        for row in selected:
            if low<=row["available_ms"]<=high:
                window_events.append(row)
                if row["event_type"]=="last_trade_price":
                    event_trades.append(fill_sources.trade_observation(row,event_id=row["id"],received_ms=row["received_ms"],
                        available_ms=row["available_ms"],source_sha256=bundle_hash,clock_mode="archive_receipt_derived",
                        identity_status="primary_witness_hour_rowordinal; aggregate_print_not_individualfill"))
        points=_cutoffs(event,event_trades,window_before_ms,window_after_ms)
        replay=reconstruct(selected,points,tokens=list(owner))
        for row in replay["observations"]:
            row["market_id"]=owner[row["token_id"]]
            row["source_sha256"]=bundle_hash
            row["clock_mode"]="archive_receipt_derived"
            if not row["valid"]:row["invalidity_available_ms"]=row["sampled_at_ms"]
            row["historical_metadata_verified"]=False
        observations.extend(replay["observations"])
        window_trace=[t for t in replay["traces"] if low<=t["available_ms"]<=high]
        traces.extend(window_trace)
        # Forensic comparison uses the ORIGINAL -60..+130 interval and identical
        # cutoffs; expanded new data are not credited as parser improvement.
        comparison_points=[t for t in points if t<=anchor+130000]
        old=pendulum.replay_cutoffs(selected,comparison_points,token_ids=list(owner),max_quote_age_ms=5000,max_depth_age_ms=5000)
        old_valid=sum(s["quote_valid"] and s["depth_valid"] for frame in old for s in frame["tokens"].values())
        new_common=[r for r in replay["observations"] if r["sampled_at_ms"]<=anchor+130000]
        regressed=[t for t in window_trace if t.get("snapshot_older_than_prior_message") and t["available_ms"]<=anchor+130000]
        forensics.append({"event_id":event["id"],"comparison_window_ms":[low,anchor+130000],
            "cutoffs":len(comparison_points),"legacy_valid_states":old_valid,"event_driven_valid_states":sum(r["valid"] for r in new_common),
            "warmup_events":sum(r["available_ms"]<low for r in selected),"warmup_and_window_quality":replay["quality"],
            "old_global_clock_snapshot_candidates":len(regressed),
            "candidates_not_older_than_depth_clock":sum(not t.get("snapshot_older_than_prior_depth") for t in regressed),
            "snapshot_examples":regressed[:8],"book_clock_policy":"Trade/BBA clocks do not establish depth ordering; differing older depth snapshots quarantine."})
        for market in original["markets"]:
            markets.append({"id":market["condition_id"],"condition_id":market["condition_id"],"gamma_market_id":market["market_id"],
                "tokens":{"YES":market["token_yes"],"NO":market["token_no"]},"question":market["question"],
                "fee_model":{"known":False,"reason":"historical fee version unavailable"},
                "historical_metadata_verified":False,"tick_size":None,"min_order_size":None,"min_order_size_unit":None})
        events.append(event);trades.extend(event_trades)
    trades,duplicates=fill_sources.deduplicate_trades(trades)
    quality={"states":len(observations),"valid_states":sum(r["valid"] for r in observations),
        "coherent_states":sum(r["state_valid"] for r in observations),"window_events":len(window_events),
        "warmup_events":sum(r["warmup_events"] for r in forensics),
        "window_actions":dict(Counter(t["action"] for t in traces)),
        "window_rejections":dict(Counter(t["reason"] for t in traces if t.get("reason"))),
        "coverage_verified":False,"clock_accuracy_verified":False,"actual_fills":0,
        "forensic_scope":"Original -60..+130-second same-cutoff comparison is in reconstruction_forensics; output extends to +240 seconds."}
    return {"schema":"prediction-lab/event-archive-capture-v1","markets":markets,"events":events,"observations":observations,
        "trades":trades,"book_events":window_events,"reconstruction_traces":traces,"reconstruction_forensics":forensics,
        "reconstruction_quality":quality,
        "reconstruction_mode":"precomputed_archive_event_replay","reconstruction_engine_sha256":_engine_sha(),
        "reconstruction_parameters":{"max_quote_age_ms":5000,"max_depth_age_ms":5000,"max_feed_age_ms":5000},
        "start_ms":min(e["announcement_ms"] for e in events)-window_before_ms,
        "end_ms":max(e["announcement_ms"] for e in events)+window_after_ms,
        "gaps":[],"coverage_verified":False,"archive_quality":loaded["quality"],"duplicate_trade_rows":duplicates,
        "bundle_path":str(bundle),"bundle_sha256":bundle_hash,"roster_sha256":hashlib.sha256(roster_raw).hexdigest(),
        "warmup_policy":"all supplied prior-hour receipt-ordered events; no publisher opening state",
        "source_reference":"https://archive.pendulumflow.com/formats/v3.1",
        "limitations":["Book event venue timestamps may precede receipt substantially; receipt provenance is retained.",
            "Primary-only archive rows support one observer's view, not complete venue capture; repeat books may have been dropped.",
            "Native archive frame membership is unavailable; no atomic batches are guessed.",
            "Historical announcement timing, fees, rules and queue priority remain unverified."]}


def reconstruct_capture(capture,raw_tape_path=None,**book_spec):
    allowed={"max_quote_age_ms","max_depth_age_ms","max_feed_age_ms"}
    if set(book_spec)-allowed:raise RewardError("Unsupported event-book parameters")
    params={k:book_spec.get(k,5000) for k in allowed}
    if capture.get("reconstruction_mode") in ("precomputed_archive_event_replay","precomputed_live_event_replay"):
        if capture.get("reconstruction_engine_sha256")!=_engine_sha() or capture.get("reconstruction_parameters")!=params:
            raise RewardError("Prepared event reconstruction is bound to different code/parameters; import a new dataset")
        return capture
    result=dict(capture)
    if raw_tape_path is not None:
        from .event_sources import normalize_legacy_tape
        normalized=normalize_legacy_tape(raw_tape_path)
        result.update(normalized)
    events=[dict(e) for e in result.get("book_events",[])]
    subscriptions={row.get("connection_id"):row for row in result.get("connections",[])
                   if row.get("event")=="subscribed" and isinstance(row.get("tokens"),list)}
    token_owner={str(t):str(m["id"]) for m in result["markets"] for t in m["tokens"].values()}
    for heartbeat in result.get("heartbeats",[]):
        subscription=subscriptions.get(heartbeat.get("connection_id"))
        if heartbeat.get("kind")!="application_pong" or not heartbeat.get("source_sha256") or subscription is None:
            continue
        sent=subscription.get("at",{}).get("wall_ns")
        if type(sent) is not int or sent//1_000_000>heartbeat["received_ms"]:
            raise RewardError("Heartbeat lacks causal subscription provenance")
        for token in set(map(str,subscription["tokens"])) & token_owner.keys():
            events.append({**heartbeat,"id":f"pong:{heartbeat['connection_id']}:{heartbeat['received_ms']}:{token}",
                "event_type":"heartbeat","market_id":token_owner[token],"token_id":token,"clock_mode":"live_receipt"})
    # Trades can establish feed activity only; they are never synthesized as
    # depth changes, and recorder IDs remain distinct from order/fill IDs.
    known_ids={e.get("id") for e in events}
    for t in result.get("trades",[]):
        if t.get("id") not in known_ids:
            events.append({**t,"event_type":"last_trade_price"})
    if raw_tape_path is None and result.get("legacy_framing_unverified") is not False:
        for e in events:
            if e.get("event_type")=="price_change" and not e.get("frame_id"):
                e.update(batch_id="unverified:"+e["id"],batch_size=2,batch_index=0)
        result["legacy_framing_unverified"]=any(e.get("batch_id","").startswith("unverified:") for e in events)
    start=result.get("start_ms",result.get("started_ms"));end=result.get("end_ms",result.get("ended_ms"))
    if type(start) is not int or type(end) is not int or end<start:raise RewardError("Capture time bounds missing")
    tokens={str(t):str(m["id"]) for m in result["markets"] for t in m["tokens"].values()}
    points=set(range(start,end+1,1000))|{start,end}
    if result.get("events"):
        points.update(available(e) for e in events if start<=available(e)<=end)
        sampling="all_event_receipts_and_exact_decision_cutoffs"
    else:
        # An operational tape without an announcement has no economic cases.
        # Apply every update, but materialize only bounded diagnostic samples,
        # checkpoints and exact public-print/mark/hedge timings.
        sampling="diagnostic_sampling_no_event_cases"
        for trade in result.get("trades",[]):
            at=available(trade)
            points.add(at-1)
            points.update(at+delay*1000 for delay in (0,1,5,10,30,60))
    points.update(available(e) for e in result.get("checkpoints",[]) if start<=available(e)<=end)
    for event in result.get("events",[]):points.update(_cutoffs(event,result.get("trades",[]),60000,240000))
    points=sorted(t for t in points if start<=t<=end)
    replay=reconstruct(events,points,tokens=list(tokens),gaps=result.get("gaps",[]),checkpoints=result.get("checkpoints",[]),**params)
    for row in replay["observations"]:
        row["market_id"]=tokens[row["token_id"]]
        row["clock_mode"]="live_derived_state"
    result.update(observations=replay["observations"],reconstruction_traces=replay["traces"],
        reconstruction_quality=replay["quality"],reconstruction_mode="precomputed_live_event_replay",
        reconstruction_engine_sha256=_engine_sha(),reconstruction_parameters=params,
        observation_sampling=sampling)
    result["reconstruction_quality"]["observation_sampling"]=sampling
    return result
