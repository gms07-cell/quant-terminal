"""Conditional passive execution around announcements, without order capability.

Aggregate public prints cannot identify our queue or our executions. Every fill
in this module is a counterfactual under named queue/side assumptions; actual
fills, rewards and net profits remain unverified. Price touches never fill.
"""
from __future__ import annotations

from bisect import bisect_right
from collections import Counter, defaultdict
from decimal import Decimal as D
import json
import re

from .reward_simulator import RewardError, dec, integer, book_sides, levels, hedge_fill

QUEUE_MODES = ["displayed_ahead", "zero_ahead"]
SIDE_MODES = ["verified_only", "assume_raw_side_is_aggressor", "assume_raw_side_is_maker"]
HEDGES = [0, 1, 5, 10]
MARKOUTS = [5, 10, 30, 60]
MAX_ROWS = 250_000
MAX_EPISODES = 1_024


class _BookRows(list):
    """Internal immutable-by-convention index; never exposed as evidence."""
    def __init__(self, rows):
        super().__init__(rows)
        self.times = [book_effective_time(row) for row in rows]


class _QuarantinedBook(dict):
    """An internal conflict record; source receipt fields stay untouched."""
    def __init__(self, row, at):
        super().__init__(row)
        self.update(valid=False,error="conflicting_books_at_same_availability")
        self.effective_time = at


def available(row):
    receipt = integer(row["received_ms"], "received_ms")
    at = integer(row.get("available_ms", receipt + 1), "available_ms")
    if at <= receipt:
        raise RewardError("Availability must be strictly after receipt")
    return at


def book_effective_time(row):
    """Explicit v2 archive invalidity is already known at its sample cutoff.

    The adapter's raw receipt/availability fields remain unchanged. Only a
    provenance-bound, invalid reconstructed state may have this diagnostic
    clock; it must use no source quote/depth information after that cutoff.
    Old invalid archive rows without the explicit clock are refused.
    """
    if isinstance(row,_QuarantinedBook):
        return row.effective_time
    raw = available(row)
    is_archive = row.get("clock_mode") == "archive_receipt_derived"
    invalid = row.get("valid") is False
    has_clock = "invalidity_available_ms" in row
    if not has_clock:
        if is_archive and invalid:
            raise RewardError("Legacy invalid archive state lacks explicit invalidity clock; import v2")
        return raw
    if not is_archive or not invalid:
        raise RewardError("Invalidity clock requires an invalid reconstructed archive state")
    cutoff = integer(row["invalidity_available_ms"],"invalidity_available_ms")
    sample = integer(row.get("sampled_at_ms"),"sampled_at_ms")
    proof = row.get("source_sha256")
    if cutoff < 0 or cutoff != sample or raw != cutoff+1 or not isinstance(proof,str) or re.fullmatch(r"[a-f0-9]{64}",proof) is None:
        raise RewardError("Malformed or unbound archive invalidity clock")
    for key in ("quote_received_ms","depth_received_ms","last_depth_received_ms"):
        receipt = row.get(key)
        if receipt is not None and integer(receipt,key)+1 > cutoff:
            raise RewardError("Archive invalidity cutoff precedes contributing source availability")
    return cutoff


def quote_clock(row):
    at = row.get("quote_received_ms", row["received_ms"])
    return integer(at, "quote_received_ms") + 1


def depth_clock(row):
    at = row.get("depth_received_ms", row.get("last_depth_received_ms", row["received_ms"]))
    return integer(at, "depth_received_ms") + 1


def _sorted_books(rows):
    if isinstance(rows, _BookRows):
        return rows
    by_time = {}
    for row in rows:
        at = book_effective_time(row)
        signature = tuple(json.dumps(row.get(k),sort_keys=True) for k in
                          ("bids","asks","valid","depth_valid","quote_received_ms","depth_received_ms"))
        if at in by_time and by_time[at][0] != signature:
            by_time[at] = (None, _QuarantinedBook(row,at))
        elif at not in by_time:
            by_time[at] = (signature,row)
    return _BookRows([by_time[t][1] for t in sorted(by_time)])


def _book_at(rows, at, max_age):
    rows = _sorted_books(rows)
    i = bisect_right(rows.times, at) - 1
    if i < 0:
        return None
    book = rows[i]
    if (book.get("valid") is False or book.get("depth_valid") is False
            or at - min(quote_clock(book), depth_clock(book)) > max_age
            or max(quote_clock(book), depth_clock(book)) > at):
        return None
    try:
        book_sides(book)
    except RewardError:
        return None
    return book


def _identity(row, order, allow_global=False):
    return all((allow_global and row.get(k) is None) or
               (row.get(k) is not None and str(row[k]) == str(order.get(k))) for k in ("market_id", "token_id"))


def _direction(trade, side_mode):
    if side_mode == "verified_only":
        return trade.get("aggressor_side", "UNKNOWN") if trade.get("side_semantics_verified") is True else "UNKNOWN"
    raw = trade.get("side_raw", trade.get("side", "UNKNOWN"))
    if raw not in ("BUY", "SELL"):
        return "UNKNOWN"
    return raw if side_mode == "assume_raw_side_is_aggressor" else ("SELL" if raw == "BUY" else "BUY")


def _trade_signature(row):
    return tuple(str(row.get(k)) for k in ("market_id", "token_id", "exchange_ms", "price", "size", "side_raw", "aggressor_side", "side_semantics_verified", "valid", "derived_mirror"))


def replay_order(order, books, trades, *, queue_mode="displayed_ahead", side_mode="verified_only",
                 max_book_age_ms=5000, gaps=()):
    """One buy order; only print volume consumes queue or own quantity.

    Better-price priority is retained in both modes. The optimistic zero-ahead
    case clears only the initial queue at our price. Cancellations never reduce
    queue. Newly displayed higher-price size can increase conservative priority.
    These are conditional FIFO/volume attribution assumptions, not fill bounds
    guaranteed for an anonymous, possibly fragmented matching venue.
    """
    if queue_mode not in QUEUE_MODES or side_mode not in SIDE_MODES:
        raise RewardError("Unsupported frozen queue or side assumption")
    price, quantity = dec(order["price"]), dec(order["quantity"])
    placed = integer(order["placed_ms"], "placed_ms")
    stop = integer(order["cancel_effective_ms"], "cancel_effective_ms")
    if (not 0 < price < 1 or not 0 < quantity <= 1000 or stop <= placed
            or order.get("side","BUY") != "BUY" or placed <= order.get("decision_ms",placed-1)):
        raise RewardError("Invalid passive order")
    if len(books) > MAX_ROWS or len(trades) > MAX_ROWS:
        raise RewardError("Conditional replay row budget exceeded")
    books = _sorted_books(b for b in books if _identity(b, order))
    diagnostics = Counter()
    result = {"status": "completed", "fills": [], "remaining_quantity": str(quantity),
              "queue_ahead_remaining": "0", "diagnostics": {}, "actual_fills": 0,
              "conditional_comparison_eligible":False,
              "queue_mode": queue_mode, "side_mode": side_mode, "verified_fill": False,
              "assumptions": ["FIFO and public print volume attribution are unverified.",
                 "At/through-price prints are counterfactual order flow, not account executions.",
                 "No cancellation credit; no fill from price touches or disappearing depth."]}
    late = [t for t in trades if _identity(t,order) and t.get("valid") is not False
            and type(t.get("exchange_ms")) is int and placed < t["exchange_ms"] < stop <= available(t)]
    result["late_received_pre_cancel_prints"] = len(late)
    result["cancel_fill_status"] = "unresolved_late_pre_cancel_prints" if late else "no_identified_late_print_not_proof_of_safe_cancel"
    first = _book_at(books, placed, max_book_age_ms)
    if first is None or price >= book_sides(first)[1][0][0]:
        return {**result, "status": "unavailable", "diagnostics": {"missing_stale_or_marketable_placement": 1}}
    queue = {p: q for p, q in levels(first, "bids") if p >= price}
    if queue_mode == "zero_ahead":
        queue[price] = D(0)
    initial_ahead = sum(queue.values(), D(0))
    unique = {}
    for trade in sorted((t for t in trades if _identity(t, order) and placed < available(t) < stop), key=available):
        identity = trade.get("id")
        if not isinstance(identity, str) or not identity:
            diagnostics["missing_trade_identity"] += 1
            continue
        if identity in unique:
            if _trade_signature(unique[identity]) != _trade_signature(trade):
                return {**result, "status": "unavailable", "diagnostics": {"conflicting_trade_identity": 1}}
            diagnostics["duplicate_trade_ignored"] += 1
        else:
            unique[identity] = trade
    gap_stop = stop
    for gap in gaps:
        if not _identity(gap, order, allow_global=True):
            continue
        left, right = gap.get("start_ms"), gap.get("end_ms")
        if type(left) is int and type(right) is int and left < stop and right > placed:
            gap_stop = min(gap_stop, max(placed, left))
    book_times = {book_effective_time(b) for b in books}
    trade_times = Counter(available(t) for t in unique.values())
    events = [(book_effective_time(b), 0, b) for b in books if placed < book_effective_time(b) < stop]
    events += [(available(t), 1, t) for t in unique.values() if placed < available(t) < stop]
    events.sort(key=lambda x: (x[0], x[1], str(x[2].get("id", ""))))
    last_book, remaining = first, quantity
    for at, kind, row in events:
        if at >= gap_stop:
            diagnostics["recording_gap_terminated_order"] += 1
            result["status"] = "quarantined"
            break
        if at - min(quote_clock(last_book), depth_clock(last_book)) > max_book_age_ms:
            diagnostics["stale_book_terminated_order"] += 1
            result["status"] = "quarantined"
            break
        if kind == 0:
            if row.get("valid") is False or row.get("depth_valid") is False:
                diagnostics["invalid_book_terminated_order"] += 1
                result["status"] = "quarantined"
                break
            try:
                _, current_asks = book_sides(row)
            except RewardError:
                diagnostics["invalid_book_terminated_order"] += 1
                result["status"] = "quarantined"
                break
            if current_asks[0][0] <= price:
                diagnostics["marketable_observation_makes_resting_continuation_ambiguous"] += 1
                result["status"] = "quarantined"
                break
            last_book = row
            # New better prices have priority over this resting order. Never
            # remove old ahead volume merely because a book reports less.
            for p, q in levels(row, "bids"):
                if p > price:
                    queue[p] = max(queue.get(p, D(0)), q)
            continue
        if at in book_times:
            diagnostics["book_trade_millisecond_tie"] += 1
            continue
        if trade_times[at] > 1:
            diagnostics["trade_trade_millisecond_tie"] += 1
            continue
        if row.get("valid") is False or row.get("derived_mirror") is True:
            diagnostics["invalid_or_mirrored_trade"] += 1
            continue
        exchange = row.get("exchange_ms")
        if type(exchange) is not int or exchange <= placed or exchange > row["received_ms"]:
            diagnostics["trade_not_proven_after_placement"] += 1
            continue
        direction = _direction(row, side_mode)
        if direction != "SELL":
            diagnostics["not_a_known_or_assumed_sell_aggressor"] += 1
            if direction == "UNKNOWN":
                diagnostics["unknown_trade_direction"] += 1
            continue
        tp, volume = dec(row.get("price")), dec(row.get("size"))
        if not 0 < tp < 1 or volume <= 0:
            diagnostics["invalid_trade_price_or_size"] += 1
            continue
        # A better-price trade can consume better queues but cannot directly
        # fill our lower-price order. At/through trades consume all priority.
        for p in sorted(queue, reverse=True):
            if p < max(tp, price):
                continue
            used = min(queue[p], volume)
            queue[p] -= used
            volume -= used
            if volume <= 0:
                break
        if tp > price or volume <= 0:
            continue
        take = min(remaining, volume)
        if take > 0:
            result["fills"].append({"available_ms": at, "received_ms": row["received_ms"],
                "exchange_ms": exchange, "quantity": str(take), "price": str(price),
                "trade_id": row["id"], "source_sha256": row.get("source_sha256"),
                "classification": "conditional_fifo_volume_fill_not_an_account_execution"})
            remaining -= take
        if remaining <= 0:
            break
    if gap_stop < stop and remaining > 0 and not diagnostics["recording_gap_terminated_order"]:
        diagnostics["recording_gap_terminated_order"] += 1
        result["status"] = "quarantined"
    if remaining > 0 and result["status"] == "completed" and stop-min(quote_clock(last_book),depth_clock(last_book)) > max_book_age_ms:
        diagnostics["stale_book_terminated_order"] += 1
        result["status"] = "quarantined"
    result.update(remaining_quantity=str(remaining), queue_ahead_remaining=str(sum(queue.values(), D(0))),
                  initial_queue_ahead=str(initial_ahead), diagnostics=dict(diagnostics),
                  conditional_filled_quantity=str(quantity-remaining),
                  conditional_comparison_eligible=(result["status"]=="completed" and not late
                      and not diagnostics["unknown_trade_direction"] and not diagnostics["missing_trade_identity"]))
    return result


def _validate_spec(spec):
    expected = {"capital_per_market": "1000", "quote_size": "10", "entry_offset_ms": -60000,
        "hold_end_offset_ms": 60000, "cancel_send_offset_ms": -5000, "placement_latency_ms": 1000,
        "cancel_latency_ms": 1000, "policies": ["hold", "cancel_before"], "queue_modes": QUEUE_MODES,
        "trade_side_modes": SIDE_MODES, "hedge_latencies_seconds": HEDGES,
        "markout_horizons_seconds": MARKOUTS, "max_book_age_ms": 5000, "max_book_skew_ms": 2000,
        "quote_metadata_policy": "conditional_when_unverified", "fee_rates": ["0", "0.01", "0.05", "0.07"],
        "extra_cost_per_share": ["0", "0.005"]}
    if spec != expected:
        raise RewardError("Fill simulation requires the complete unchanged frozen specification")
    return json.loads(json.dumps(spec))


def _quote_metadata(book, market, price, quantity, decision):
    minimum = book.get("min_order_size")
    unit = book.get("min_order_size_unit")
    observed = book.get("metadata_observed_ms")
    if type(observed) is int and observed+1 > decision:
        minimum, unit = None, None
    if minimum is None or unit is None:
        metadata = market.get("quote_metadata", {})
        if type(metadata.get("observed_ms")) is int and metadata["observed_ms"] + 1 <= decision:
            minimum, unit = metadata.get("min_order_size"), metadata.get("min_order_size_unit")
    if minimum is None or unit not in ("USDC", "USD", "shares", "SHARES", "contracts"):
        return {"status": "conditional_historical_minimum_unverified", "strict_quote_eligibility": False,
                "assumptions": ["Fixed10-share size is not verified against the historical minimum.",
                                "Quote price is an observed best bid; historical tick size is not inferred."]}
    value = price * quantity if unit in ("USDC", "USD") else quantity
    if value < dec(minimum):
        return {"status": "below_known_minimum", "strict_quote_eligibility": False,
                "min_order_size": str(minimum), "min_order_size_unit": unit}
    return {"status": "observed_minimum_satisfied_tick_not_inferred", "strict_quote_eligibility": False,
            "min_order_size": str(minimum), "min_order_size_unit": unit}


def _markouts(fill, rows, spec):
    rows = _sorted_books(rows)
    out = []
    q, p = dec(fill["quantity"]), dec(fill["price"])
    for seconds in MARKOUTS:
        target = fill["available_ms"] + seconds * 1000
        book = _book_at(rows, target, spec["max_book_age_ms"])
        if book is None:
            out.append({"horizon_seconds": seconds, "target_ms": target, "status": "unavailable",
                        "reason": "missing_or_stale_fixed_cutoff_book"})
            continue
        bids, asks = book_sides(book)
        left, proceeds = q, D(0)
        for bid, size in bids:
            take = min(left, size)
            proceeds += bid*take
            left -= take
            if left <= 0:
                break
        out.append({"horizon_seconds": seconds, "target_ms": target, "status": "conditional_mark",
            "markout_clock":"public_trade_available_ms",
            "book_available_ms": available(book), "midpoint_markout": str(((bids[0][0]+asks[0][0])/2-p)*q),
            "bid_markout_before_exit_fees": str(proceeds-p*(q-left)), "marked_bid_quantity": str(q-left),
            "unpriced_quantity": str(left), "midpoint_is_not_executable": True})
    return out


def _hedge_path(order, fills, hedge_rows, spec, latency, fee, extra, primary_rows=None):
    """Sequential funding and persistent hypothetical depth consumption.

    Every fill is paid when observed; the unfilled order keeps its cash reserve.
    A displayed hedge level is never reused: all hypothetical consumption is
    deducted from later observations too. This deliberately grants no assumed
    replenishment and is a conservative depth sensitivity, not a market model.
    """
    initial = dec(spec["capital_per_market"])
    hedge_rows = _sorted_books(hedge_rows)
    if primary_rows is not None:
        primary_rows = _sorted_books(primary_rows)
    price, order_q = dec(order["price"]), dec(order["quantity"])
    cash, bought, hedged, fees, extras, hedge_cost = initial, D(0), D(0), D(0), D(0), D(0)
    consumed, records = defaultdict(lambda: D(0)), []
    timeline = [(f["available_ms"], 0, i, f) for i, f in enumerate(fills)]
    timeline += [(f["available_ms"]+latency*1000, 1, i, f) for i, f in enumerate(fills)]
    for at, kind, index, fill in sorted(timeline, key=lambda x: (x[0], x[1], x[2])):
        q = dec(fill["quantity"])
        if kind == 0:
            if price*q > cash:
                raise RewardError("Conditional maker fills exceeded funded cash")
            cash -= price*q
            bought += q
            continue
        book = _book_at(hedge_rows, at, spec["max_book_age_ms"])
        if book is None:
            records.append({"fill_index": index, "arrival_ms": at, "status": "unavailable", "reason": "missing_or_stale_hedge_book"})
            continue
        if primary_rows is not None:
            primary = _book_at(primary_rows, at, spec["max_book_age_ms"])
            if (primary is None or max(abs(quote_clock(primary)-quote_clock(book)),
                                      abs(depth_clock(primary)-depth_clock(book))) > spec["max_book_skew_ms"]):
                records.append({"fill_index":index,"arrival_ms":at,"status":"unavailable",
                                "reason":"missing_primary_book_or_complement_receipt_skew"})
                continue
        adjusted = []
        for hp, volume in levels(book, "asks"):
            remaining = max(D(0), volume-consumed[hp])
            if remaining:
                adjusted.append([str(hp), str(remaining)])
        scoped = {**book, "asks": adjusted, "outcome": "NO" if order["outcome"] == "YES" else "YES",
                  "market_id": order["market_id"], "match_status": "same_venue_complement_control"}
        reserve = price*(order_q-bought)
        # hedge_fill pays the maker leg itself. Restore that already-paid lot
        # only for this helper call, so the sequential cash ledger pays it once.
        ledger = hedge_fill({"price": str(price), "outcome": order["outcome"], "market_id": order["market_id"],
                             "other_quote_reserved": str(reserve)}, scoped, str(q), str(cash+price*q), fee, extra)
        hq = dec(ledger["hedged_shares"])
        left = hq
        for hp, volume in levels(scoped, "asks"):
            take = min(left, volume)
            consumed[hp] += take
            left -= take
            if left <= 0:
                break
        cash = dec(ledger["remaining_cash"])
        hedged += hq
        fees += dec(ledger["hedge_fees"])
        extras += dec(ledger["extra_execution_cost"])
        hedge_cost += dec(ledger["hedge_cost"])
        records.append({"fill_index": index, "arrival_ms": at, "status": "conditional_hedge",
                        "book_available_ms": available(book), "hedged_shares": str(hq),
                        "unhedged_lot_shares": str(q-hq), "hedge_fees": ledger["hedge_fees"]})
    unpaired = bought-hedged
    return {"hedge_latency_seconds": latency, "fee_rate": fee, "extra_cost_per_share": extra,
        "conditional_maker_shares": str(bought), "conditional_hedged_shares": str(hedged),
        "unhedged_shares": str(unpaired), "maker_cost": str(price*bought), "hedge_cost": str(hedge_cost),
        "hedge_fees": str(fees), "extra_execution_cost": str(extras), "remaining_cash": str(cash),
        "unfilled_order_cash_reserved": str(price*(order_q-bought)), "conditional_paired_payoff": str(hedged),
        "unhedged_payoff_bounds": ["0", str(unpaired)], "terminal_pnl_bounds_before_rewards":
        [str(cash+hedged-initial),str(cash+hedged+unpaired-initial)], "hedge_records": records,
        "funding_cost_assumption": "0", "maker_fee_assumption": "0", "maker_rebates": "0", "liquidity_rewards": "0",
        "net_profit": None, "actual_fills": 0, "fee_status": "unrounded_fee_sensitivity_not_verified_historical_charges"}


def simulate_capture(capture, spec):
    spec = _validate_spec(spec)
    observations, trades = capture.get("observations", []), capture.get("trades", [])
    if len(observations) > MAX_ROWS or len(trades) > MAX_ROWS:
        raise RewardError("Capture exceeds bounded model rows")
    book_index, trade_index = defaultdict(list), defaultdict(list)
    for row in observations:
        book_index[str(row["market_id"]),str(row["token_id"])].append(row)
    for row in trades:
        trade_index[str(row["market_id"]),str(row["token_id"])].append(row)
    for key in list(book_index):
        book_index[key] = _sorted_books(book_index[key])
    markets = {str(m["id"]):m for m in capture.get("markets", [])}
    episodes, unavailable = [], []
    for event in capture.get("events", []):
        anchor = integer(event["announcement_ms"], "announcement_ms")
        unscheduled = "first_observed_locally" in str(event.get("verification_status", ""))
        for market_id in event["market_ids"]:
            market_id = str(market_id)
            market = markets[market_id]
            tokens = market["tokens"]
            if tokens["YES"] == tokens["NO"]:
                raise RewardError("Complementary token identities collide")
            decision = anchor+spec["entry_offset_ms"]
            placed = decision+spec["placement_latency_ms"]
            for outcome in ("YES", "NO"):
                token = str(tokens[outcome]); opposite = str(tokens["NO" if outcome == "YES" else "YES"])
                rows = book_index[market_id,token]
                book = _book_at(rows, decision, spec["max_book_age_ms"])
                common = {"event_id": event["id"], "market_id": market_id, "outcome": outcome,
                          "announcement_ms": anchor, "announcement_verification": event.get("verification_status", "unverified"),
                          "policy_feasibility": "retrospective_event_conditioned_not_forward_policy" if unscheduled else "historical_scheduled_time_counterfactual"}
                if book is None:
                    unavailable.append({**common, "reason": "missing_or_stale_preannouncement_quote"})
                    continue
                price = book_sides(book)[0][0][0]
                quantity = dec(spec["quote_size"])
                metadata = _quote_metadata(book,market,price,quantity,decision)
                if metadata["status"] == "below_known_minimum":
                    unavailable.append({**common, "reason": "below_known_minimum", "quote_metadata": metadata})
                    continue
                if price*quantity > dec(spec["capital_per_market"]):
                    raise RewardError("Unfunded fixed quote")
                for policy in spec["policies"]:
                    if unscheduled and policy == "cancel_before":
                        unavailable.append({**common,"policy":policy,"reason":"unavailable_no_advance_schedule"})
                        continue
                    stop = anchor+spec["hold_end_offset_ms"] if policy == "hold" else anchor+spec["cancel_send_offset_ms"]+spec["cancel_latency_ms"]
                    order = {"market_id": market_id, "token_id": token, "outcome": outcome, "price": str(price),
                             "quantity": str(quantity), "decision_ms": decision, "placed_ms": placed, "cancel_effective_ms": stop}
                    for queue_mode in QUEUE_MODES:
                        for side_mode in SIDE_MODES:
                            replay = replay_order(order, rows, trade_index[market_id,token], queue_mode=queue_mode,
                                side_mode=side_mode, max_book_age_ms=spec["max_book_age_ms"], gaps=capture.get("gaps", []))
                            episode = {**common, "policy": policy, "order": order, "quote_metadata": metadata,
                                "queue_mode": queue_mode, "side_mode": side_mode, "replay": replay,
                                "actual_fills": 0, "verified_fill": False, "net_profit": None}
                            episode["fill_markouts"] = [{"fill_index":i,"marks":_markouts(f,rows,spec)} for i,f in enumerate(replay["fills"])]
                            episode["hedge_paths"] = [_hedge_path(order,replay["fills"],book_index[market_id,opposite],spec,latency,fee,extra,primary_rows=rows)
                                for latency in HEDGES for fee in spec["fee_rates"] for extra in spec["extra_cost_per_share"]]
                            episodes.append(episode)
                            if len(episodes) > MAX_EPISODES:
                                raise RewardError("Conditional episode budget exceeded")
    summary = []
    for event in capture.get("events", []):
        for policy in spec["policies"]:
            for queue_mode in QUEUE_MODES:
                for side_mode in SIDE_MODES:
                    group = [e for e in episodes if (e["event_id"],e["policy"],e["queue_mode"],e["side_mode"]) == (event["id"],policy,queue_mode,side_mode)]
                    fills = [f for e in group for f in e["replay"]["fills"]]
                    marks_summary = []
                    for horizon in MARKOUTS:
                        marked_quantity, midpoint_total, bid_total = D(0),D(0),D(0)
                        eligible_marks, missing_marks, unpriced = 0,0,D(0)
                        for episode in group:
                            for record in episode["fill_markouts"]:
                                fill = episode["replay"]["fills"][record["fill_index"]]
                                mark = next(m for m in record["marks"] if m["horizon_seconds"] == horizon)
                                if mark["status"] == "unavailable":
                                    missing_marks += 1
                                    continue
                                eligible_marks += 1
                                marked_quantity += dec(fill["quantity"])
                                midpoint_total += dec(mark["midpoint_markout"])
                                bid_total += dec(mark["bid_markout_before_exit_fees"])
                                unpriced += dec(mark["unpriced_quantity"])
                        marks_summary.append({"horizon_seconds":horizon,"available_marks":eligible_marks,
                            "unavailable_marks":missing_marks,"marked_shares":str(marked_quantity),
                            "share_weighted_midpoint_change":str(midpoint_total/marked_quantity) if marked_quantity else None,
                            "bid_markout_before_exit_fees_sum":str(bid_total),"unpriced_bid_shares":str(unpriced),
                            "classification":"conditional_inventory_marks_not_realized_profit"})
                    summary.append({"event_id": event["id"],"policy":policy,"queue_mode":queue_mode,"side_mode":side_mode,
                        "episodes":len(group),"conditional_fill_events":len(fills),
                        "conditional_filled_shares":str(sum((dec(f["quantity"]) for f in fills),D(0))),
                        "quarantined_orders":sum(e["replay"]["status"]=="quarantined" for e in group),
                        "unavailable_orders":sum(e["replay"]["status"]=="unavailable" for e in group),
                        "orders_with_unresolved_late_print_risk":sum(e["replay"]["late_received_pre_cancel_prints"]>0 for e in group),
                        "conditional_comparison_eligible_orders":sum(e["replay"]["conditional_comparison_eligible"] for e in group),
                        "censored_orders_not_evidence_of_safe_no_fill":sum(not e["replay"]["conditional_comparison_eligible"] for e in group),
                        "conditional_fills_received_at_or_after_anchor":sum(f["available_ms"]>=event["announcement_ms"] for f in fills),
                        "markout_summary":marks_summary,
                        "actual_fills":0,"verified_profitable":False})
    return {"schema":"prediction-lab/conditional-announcement-fills-v1","spec":spec,"status":"completed",
        "summary":summary,"episodes":episodes,"unavailable":unavailable,"actual_fills":0,"real_orders":0,"net_profit":None,
        "limitations":["No account orders or executions exist; every modeled fill is conditional.",
            "Nominal announcement anchors need not be first-public timestamps or verified historical first versions.",
            "Queue priority, print attribution and raw-side direction are separately named assumptions.",
            "Unknown historical minimum/tick rules block verified quote eligibility; conditional10-share diagnostics remain.",
            "Cancellation/depth disappearance and price touches never create fills. Recording gaps terminate replay.",
            "Each event, market, outcome, policy and assumption combination is independent; do not sum their capital or P&L.",
            "Hedge paths retain partial inventory and funding; hypothetical consumed depth is never reused or assumed replenished.",
            "Markouts are conditional marks, not realized returns. Missing future observations remain unavailable.",
            "Public prints arriving after cancellation may describe earlier executions; these remain explicit unresolved late-fill risk, never a safe-cancel claim.",
            "Fee sensitivities, zero maker fees/rewards/rebates/funding are assumptions; no net profitability is established."]}
