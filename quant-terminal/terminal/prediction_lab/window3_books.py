"""Isolated v3 books: sampled REST evidence and conditional WS continuity.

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
    if bids and asks and max(bids) >= min(asks):
        raise RewardError("Crossed full depth")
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
        "clock_mode":"live_receipt","reasons":set(),"conditional_resync":False,"quote_metadata":{},
        "pending_quote":None,"book_path":"ws","eligibility_unknown":False,"metadata_observed_ms":None,"metadata_source_sha256":None}


ELIGIBILITY_FIELDS=("market_resolved","market_paused","eligibility_unknown","eligibility_observed_ms","eligibility_source_sha256",
    "metadata_observed_ms","metadata_source_sha256","metadata_available_ms")


def _eligibility_reason(state):
    if state.get("market_resolved"):return "market_resolved_terminal"
    if state.get("market_paused"):return "market_paused_requires_verified_reactivation"
    if state.get("eligibility_unknown"):return "market_eligibility_unknown"
    return None


def _observe_eligibility(state,event):
    resolved=event.get("event_type")=="market_resolved"
    paused=event.get("eligibility_status")=="paused" and event.get("eligibility_verified") is True
    if resolved or paused:
        state.update(market_resolved=bool(state.get("market_resolved") or resolved),
            market_paused=bool(state.get("market_paused") or paused),
            eligibility_observed_ms=event["received_ms"],eligibility_source_sha256=event.get("source_sha256"))


def _quarantine(state,reason):
    state["failure"] = reason
    state["reasons"].add(reason)


def _install(state,event,bids,asks,action):
    changed = bids != state["bids"] or asks != state["asks"]
    state.update(bids=bids,asks=asks,best_bid=max(bids,default=None),best_ask=min(asks,default=None),initialized=True,
        failure=None,pending=None,pending_quote=None,quote_received_ms=event["received_ms"],depth_received_ms=event["received_ms"],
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
    return (not (state["bids"] and state["asks"] and max(state["bids"])>=min(state["asks"]))
            and state["best_bid"]==max(state["bids"],default=None)
            and state["best_ask"]==min(state["asks"],default=None))


def _fresh_subscription(event,state):
    sent = event.get("subscription_started_ms")
    return (event.get("fresh_subscription_snapshot") is True and type(sent) is int
        and sent <= event["received_ms"] and event.get("connection_id") is not None
        and (state["gap_end_ms"] is None or sent >= state["gap_end_ms"])
        and (state["last_depth_event_ms"] is None or state["last_depth_event_ms"] < sent))


def _apply_legacy(state,events):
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
            elif older and not same:
                state["pending"] = {"bids":bids,"asks":asks,"received_ms":received,"id":event["id"]}
                _quarantine(state,"older_snapshot_conflicts_with_observed_depth")
            elif _fresh_subscription(event,state):
                _install(state,event,bids,asks,"fresh_subscription_snapshot_resync")
                state["conditional_resync"] = True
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
                            value=_edge(row[key],key)
                            if key=="best_bid": expected_bid=value
                            else: expected_ask=value
                expected_bid,expected_ask=max(bids,default=None),min(asks,default=None)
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
                state.update(best_bid=_edge(event["best_bid"],"best_bid"),best_ask=_edge(event["best_ask"],"best_ask"),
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


def _checkpoint_legacy(state,point):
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


def _observation_legacy(state,cutoff,quote_age,depth_age,feed_age):
    quote=state["quote_received_ms"];depth=state["depth_received_ms"];feed=state["feed_last_received_ms"]
    qfresh=quote is not None and 0<=cutoff-quote-1<=quote_age
    dfresh=depth is not None and 0<=cutoff-depth-1<=depth_age
    ffresh=feed is not None and 0<=cutoff-feed-1<=feed_age
    coherent=state["initialized"] and state["failure"] is None and _consistent(state)
    eligibility_reason=_eligibility_reason(state)
    two_sided=bool(state["bids"] and state["asks"])
    qvalid=coherent and two_sided and qfresh and eligibility_reason is None
    dvalid=coherent and two_sided and dfresh and qfresh and eligibility_reason is None
    reasons=[]
    if state["failure"]:reasons.append(state["failure"])
    if eligibility_reason:reasons.append(eligibility_reason)
    if not two_sided:reasons.append("both_empty" if not state["bids"] and not state["asks"] else "no_bid" if not state["bids"] else "no_ask")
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
        "depth_valid":dvalid,"valid":valid,"structural_valid":coherent,"two_sided":two_sided,"quote_fresh":qfresh,"depth_fresh":dfresh,"feed_fresh":ffresh,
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


MAX_TRANSPORT_AGE_MS = 25000
MAX_BOOK_AGE_MS = 5000
MAX_METADATA_AGE_MS = 60000
DEPTH_FIELDS=("bids","asks","best_bid","best_ask","initialized","quote_received_ms",
    "depth_received_ms","depth_changed_ms","depth_venue_ms","quote_venue_ms",
    "last_depth_event_ms","state_hash","quote_metadata","pending_quote")


def _proof(value):
    return isinstance(value,str) and len(value)==64 and all(c in "0123456789abcdef" for c in value)


def apply_metadata(state,settings,available_ms=None):
    """Only later, identity-bound metadata can recover unknown/paused status.

    A network failure establishes unknown eligibility, not a confirmed pause.
    Terminal resolution is permanent even if a later metadata cache says active.
    The caller must bind this normalized row to its original HTTP body.
    """
    if str(settings.get("market_id"))!=str(state["market_id"]):
        raise RewardError("Metadata market identity mismatch")
    observed=integer(settings.get("observed_ms"),"metadata observed_ms")
    at=integer(available_ms if available_ms is not None else settings.get("available_ms",observed+1),"metadata availability")
    if observed<0 or at<=observed or not _proof(settings.get("source_sha256")):
        raise RewardError("Metadata proof or causal clock missing")
    prior=state.get("metadata_observed_ms")
    if prior is not None and observed<prior:
        raise RewardError("Metadata observation regressed")
    if prior==observed and state.get("metadata_source_sha256")!=settings["source_sha256"]:
        state["eligibility_unknown"]=True
        return {"action":"metadata_conflict","reason":"same_receipt_conflicting_metadata","available_ms":at}
    status=settings.get("eligibility_status")
    if status is None:status="active" if settings.get("valid") is True else "unknown"
    if status not in ("active","paused","resolved","unknown"):
        raise RewardError("Unsupported metadata eligibility status")
    verified=settings.get("eligibility_verified",settings.get("valid") is True)
    if status=="active" and (settings.get("valid") is not True or verified is not True):status="unknown"
    if status in ("paused","resolved") and verified is not True:status="unknown"
    later=prior is None or observed>prior
    if status=="resolved":state["market_resolved"]=True
    elif status=="paused":state["market_paused"]=True
    elif status=="active" and settings.get("valid") is True and verified is True and later:
        state["market_paused"]=False;state["eligibility_unknown"]=False
    elif status=="unknown":state["eligibility_unknown"]=True
    state.update(metadata_observed_ms=observed,metadata_available_ms=at,
        metadata_source_sha256=settings["source_sha256"],eligibility_observed_ms=observed,
        eligibility_source_sha256=settings["source_sha256"])
    return {"action":"metadata_"+status,"reason":_eligibility_reason(state),"available_ms":at,
        "source_sha256":settings["source_sha256"],"market_id":state["market_id"],"token_id":state["token_id"]}


def _edge(value,key):
    """Observed wire empty-side sentinels are absent prices, never liquidity."""
    if value is None:return None
    number=dec(value)
    if (key=="best_bid" and number==0) or (key=="best_ask" and number==1):return None
    if not 0<number<1:raise RewardError("Invalid top-of-book price")
    return number


def _transport_only(state,event):
    # Reuse clock/identity/connection bookkeeping without changing depth.
    trace=_apply_legacy(state,[{**event,"event_type":"heartbeat"}])
    trace["event_type"]=event["event_type"]
    return trace


def _apply(state,events):
    """Atomic native updates, including quote-before-depth message ordering.

    A BBA notification can precede its matching absolute depth message. The
    intermediate state is immediately ineligible. Only a later-received native update
    with non-regressed depth time and matching final BBA completes it; missing/conflicting
    depth otherwise requires an actual new snapshot. No earlier cutoff changes.
    """
    if not events:raise RewardError("Empty native batch")
    if any(str(e.get("token_id"))!=state["token_id"] for e in events):
        raise RewardError("Batch token identity mismatch")
    if len({e.get("event_type") for e in events})!=1 or len({e.get("received_ms") for e in events})!=1:
        raise RewardError("Mixed native batch kind or receipt")
    before={key:deepcopy(state[key]) for key in DEPTH_FIELDS}
    event=events[-1];kind=event["event_type"];prepared=deepcopy(events)
    try:
        for row in prepared:
            if row.get("exchange_ms") is not None and integer(row["exchange_ms"],"exchange_ms")>row["received_ms"]+2000:
                raise RewardError("Venue timestamp is after original network receipt")
        pending=state.get("pending_quote")
        if kind=="book" and pending is not None:
            bids,asks=_depth(event)
            final=(max(bids,default=None),min(asks,default=None))
            if type(event.get("exchange_ms")) is not int or (event["exchange_ms"]<pending["exchange_ms"] and final!=(pending["bid"],pending["ask"])):
                raise RewardError("snapshot_predates_pending_quote")
        if kind=="best_bid_ask":
            if len(events)!=1:raise RewardError("Multiple quotes in one token operation")
            bid,ask=_edge(event["best_bid"],"best_bid"),_edge(event["best_ask"],"best_ask")
            if bid is not None and ask is not None and bid>=ask:raise RewardError("Crossed top-of-book notification")
            venue=event.get("exchange_ms")
            if type(venue) is not int:raise RewardError("Quote transition requires venue timestamp")
            if state["quote_venue_ms"] is not None and venue<state["quote_venue_ms"]:
                raise RewardError("older_quote_update_rejected")
            if pending and (venue!=pending["exchange_ms"] or (bid,ask)!=(pending["bid"],pending["ask"])):
                raise RewardError("overlapping_quote_transitions_require_resync")
            trace=_transport_only(state,event)
            if state["failure"] is not None or not state["initialized"]:
                trace.update(action="quarantined",reason=state["failure"] or "quote_cannot_initialize_depth")
                return trace
            current=(max(state["bids"],default=None),min(state["asks"],default=None))
            if (bid,ask)!=current:
                if pending is None:
                    state["pending_quote"]={"bid":bid,"ask":ask,"exchange_ms":venue,"received_ms":event["received_ms"],"source_sha256":event.get("source_sha256")}
                trace.update(action="quote_depth_transition_pending",reason="quote_depth_transition_pending")
                return trace
            if pending is not None:raise RewardError("unmatched_quote_transition_requires_resync")
            return _apply_legacy(state,prepared)
        if kind=="price_change":
            if state["failure"] is not None or not state["initialized"]:
                trace=_transport_only(state,event)
                trace.update(action="quarantined",reason=state["failure"] or "delta_cannot_initialize_full_depth")
                return trace
            bids,asks=dict(state["bids"]),dict(state["asks"]);intermediate=[]
            for row in prepared:
                price,size,side=dec(row.get("price")),dec(row.get("size",row.get("absolute_size"))),row.get("side")
                if not 0<price<1 or size<0 or side not in ("BUY","SELL"):
                    raise RewardError("Invalid absolute depth update")
                target=bids if side=="BUY" else asks
                if size:target[price]=size
                else:target.pop(price,None)
                intermediate.append((max(bids,default=None),min(asks,default=None)))
            if bids and asks and max(bids)>=min(asks):raise RewardError("Absolute batch produces crossed depth")
            final=(max(bids,default=None),min(asks,default=None))
            for index,row in enumerate(prepared):
                for number,key in enumerate(("best_bid","best_ask")):
                    if row.get(key) is not None and _edge(row[key],key) not in (intermediate[index][number],final[number]):
                        raise RewardError("Absolute batch BBA conflicts with intermediate and final depth")
            if pending:
                if (type(event.get("exchange_ms")) is not int or (state["depth_venue_ms"] is not None and event["exchange_ms"]<state["depth_venue_ms"])
                        or event["received_ms"]-pending["received_ms"]>MAX_BOOK_AGE_MS
                        or event["received_ms"]<pending["received_ms"] or final!=(pending["bid"],pending["ask"])):
                    raise RewardError("pending_quote_not_completed_requires_resync")
            prepared[-1].update(best_bid=None if final[0] is None else str(final[0]),best_ask=None if final[1] is None else str(final[1]))
        result=_apply_legacy(state,prepared)
        if kind=="price_change" and state["failure"] is None:
            if pending:state["quote_venue_ms"]=max(state["quote_venue_ms"],pending["exchange_ms"])
            state["pending_quote"]=None
    except (RewardError,KeyError) as exc:
        _quarantine(state,str(exc))
        result={"id":event.get("id"),"event_type":kind,"token_id":state["token_id"],"market_id":state["market_id"],
            "available_ms":available(event),"action":"quarantined","reason":str(exc)}
    if state["failure"] is not None and kind in ("book","price_change","best_bid_ask"):
        for key,value in before.items():state[key]=value
        result["after_depth_hash"]=state["state_hash"]
    result["accepted_depth_unchanged_on_rejection"]=state["failure"] is not None
    return result


def _checkpoint(state,point):
    """Fresh independent REST sample; it never repairs websocket continuity."""
    if state.get("book_path")!="rest":
        return {"id":point.get("id"),"token_id":state["token_id"],"available_ms":available(point),
            "action":"rest_not_applied_to_ws","reason":"independent_sample_not_continuity_proof"}
    before={key:deepcopy(state[key]) for key in DEPTH_FIELDS}
    received=integer(point.get("received_ms"),"REST receipt");at=available(point)
    reason=None;action="rest_sample_rejected"
    try:
        if str(point.get("token_id"))!=state["token_id"] or str(point.get("market_id"))!=str(state["market_id"]):
            raise RewardError("REST identity mismatch")
        start=integer(point.get("request_started_ms"),"REST request start")
        if start<0 or start>received or point.get("independent") is not True or point.get("kind")!="rest_snapshot" or not _proof(point.get("source_sha256")):
            raise RewardError("Independent REST provenance or request interval missing")
        if point.get("valid") is not True:raise RewardError("Invalid REST response")
        bids,asks=_depth(point);venue=point.get("exchange_ms")
        if venue is not None and integer(venue,"REST venue time")>received+2000:
            raise RewardError("REST venue timestamp is after original receipt")
        matching=bids==state["bids"] and asks==state["asks"]
        if not matching and state["depth_venue_ms"] is not None and venue is not None and venue<state["depth_venue_ms"]:
            raise RewardError("Older conflicting REST snapshot cannot roll back sampled depth")
        if not matching and state["last_depth_event_ms"] is not None and start<state["last_depth_event_ms"]:
            raise RewardError("Overlapping REST requests disagree")
        _install(state,point,bids,asks,"independent_rest_sample")
        state.update(source_sha256=point["source_sha256"],clock_mode="live_receipt",sample_request_started_ms=start,
            sample_received_ms=received,conditional_resync=False)
        action="independent_rest_sample"
    except (RewardError,KeyError) as exc:
        reason=str(exc)
        for key,value in before.items():state[key]=value
        _quarantine(state,reason)
    return {"id":point.get("id"),"token_id":state["token_id"],"market_id":state["market_id"],
        "available_ms":at,"received_ms":received,"action":action,"reason":_eligibility_reason(state) or reason,
        "source_sha256":point.get("source_sha256"),"conditional":True}


def _observation(state,cutoff,quote_age=5000,depth_age=5000,feed_age=25000,require_metadata=False):
    rest=state.get("book_path")=="rest"
    view=deepcopy(state)
    if rest:
        # Compatibility clock for the existing immutable execution adapter;
        # explicit fields below make clear this is HTTP, not WS liveness.
        view["feed_last_received_ms"]=state.get("sample_received_ms")
    row=_observation_legacy(view,cutoff,quote_age,depth_age,feed_age if not rest else depth_age)
    pending=state.get("pending_quote")
    if pending is not None:
        row.update(valid=False,state_valid=False,structural_valid=False,quote_valid=False,depth_valid=False)
        row["reasons"].append("quote_depth_transition_expired" if cutoff-pending["received_ms"]-1>MAX_BOOK_AGE_MS else "quote_depth_transition_pending")
        row["pending_quote"]={k:(str(v) if isinstance(v,D) else v) for k,v in pending.items()}
    metadata=state.get("metadata_observed_ms")
    metadata_fresh=(metadata is not None and 0<=cutoff-metadata-1<=MAX_METADATA_AGE_MS
        and state.get("metadata_available_ms",metadata+1)<=cutoff)
    if require_metadata and not metadata_fresh:
        row["valid"]=False;row["reasons"].append("metadata_missing_or_stale")
    row.update(book_path="independent_rest_samples" if rest else "conditional_ws_reconstruction",
        sampled_execution_evidence=rest,ws_continuity_proven=False,queue_continuity_proven=False,
        transport_fresh=None if rest else row["feed_fresh"],
        transport_last_received_ms=None if rest else state["feed_last_received_ms"],
        feed_clock_kind="independent_rest_response" if rest else "ws_transport_receipt",
        rest_sample_received_ms=state.get("sample_received_ms") if rest else None,
        quote_age_ms=None if row["quote_received_ms"] is None else cutoff-row["quote_received_ms"]-1,
        depth_age_ms=None if row["depth_received_ms"] is None else cutoff-row["depth_received_ms"]-1,
        metadata_fresh=metadata_fresh,eligibility_metadata_observed_ms=metadata,
        eligibility_metadata_available_ms=state.get("metadata_available_ms"),eligibility_unknown=bool(state.get("eligibility_unknown")))
    if rest:
        row["reasons"]=["rest_sample_not_fresh" if r=="feed_health_not_recently_observed" else r for r in row["reasons"]]
        row["feed_fresh"]=None
    if not row["valid"]:
        row.update(available_ms=cutoff+1,invalidity_available_ms=cutoff)
    return row

