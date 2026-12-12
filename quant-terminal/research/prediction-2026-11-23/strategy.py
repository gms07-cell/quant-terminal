"""Frozen, long-only coarse-price event study; no broker or live execution."""
from __future__ import annotations

from bisect import bisect_right
from datetime import datetime, timezone
from decimal import Decimal
import math


YEAR_START = 1767225600
YEAR_END = 1798761600


def timestamp(value):
    return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp())


def prepare_market(market):
    """Reject ambiguous token identity; preserve zero *ordinary* prices."""
    outcomes = market.get("outcomes", [])
    if len(outcomes) != 2:
        raise ValueError("Requires exactly two independently priced outcomes")
    by_name = {str(x.get("name", "")).strip().lower(): x for x in outcomes}
    if set(by_name) != {"yes", "no"}:
        raise ValueError("Requires unambiguous Yes/No labels")
    ids = [str(x.get("asset_id", "")) for x in outcomes]
    if any(not value for value in ids) or len(set(ids)) != 2:
        raise ValueError("Outcome asset identifiers must be present and distinct")
    result = {}
    for name in ("yes", "no"):
        points = {}
        for row in by_name[name].get("history", []):
            t, p, width = row.get("timestamp"), row.get("price"), row.get("resolution_seconds")
            if isinstance(t, bool) or not isinstance(t, int) or not YEAR_START <= t < YEAR_END:
                raise ValueError("Only 2026 integer timestamps are permitted")
            if isinstance(p, bool) or not isinstance(p, (int, float)) or not math.isfinite(p) or not 0 <= p <= 1:
                raise ValueError("Outcome prices must be finite probabilities")
            if isinstance(width, bool) or not isinstance(width, int) or width < 0:
                raise ValueError("Missing or invalid historical bucket resolution")
            if width == 0:
                continue  # Settlement/terminal points are never assumed tradable.
            available = t + width
            point = {"timestamp": t, "available_at": available, "price": float(p), "resolution_seconds": width}
            if available in points and points[available] != point:
                raise ValueError("Conflicting observations at the same availability time")
            points[available] = point
        ordered = sorted(points.values(), key=lambda x: x["available_at"])
        result[name] = {"asset_id": by_name[name]["asset_id"], "points": ordered,
                        "times": [x["available_at"] for x in ordered]}
    return result


def asof(series, at, max_age):
    i = bisect_right(series["times"], at) - 1
    if i < 0:
        return None
    point = series["points"][i]
    return point if 0 <= at - point["available_at"] <= max_age else None


def select_side(rule, yes, no, past_yes):
    """The decision depends exclusively on quotes available at its cutoff."""
    if rule["id"] == "favorite_24h":
        favored = [(side, row) for side, row in (("yes", yes), ("no", no))
                   if row["price"] >= rule["min_price"]]
        if len(favored) != 1:
            return None
        side, row = favored[0]
        return side if row["price"] <= rule["max_price"] else None
    if not past_yes:
        return None
    # Compare decimal market prices exactly at the frozen inclusive threshold.
    # Binary float subtraction otherwise treats .45-.40 differently from .55-.50.
    change = Decimal(str(yes["price"])) - Decimal(str(past_yes["price"]))
    threshold = Decimal(str(rule["threshold"]))
    side = "yes" if change >= threshold else "no" if change <= -threshold else None
    if side and rule["id"] == "reversal_24h":
        return "no" if side == "yes" else "yes"
    if rule["id"] != "momentum_24h" and rule["id"] != "reversal_24h":
        raise ValueError("Unsupported frozen rule")
    return side


def leg(series, decision, split_end, stake, cost, timing):
    """Fully fund entry, entry cost, and an exit-cost reserve at entry."""
    if not math.isfinite(stake) or stake <= 0 or not math.isfinite(cost) or cost < 0:
        raise ValueError("Invalid stake or scenario cost")
    wait = timing["max_fill_wait_seconds"]
    entry = None
    index = bisect_right(series["times"], decision)
    for point in series["points"][index:]:
        if point["available_at"] > decision + wait or point["available_at"] >= split_end:
            break
        if point["price"] > 0:
            entry = point
            break
    result = {"asset_id": series["asset_id"], "stake": stake, "cost_per_share": cost,
              "decision_at": decision, "status": "unfilled", "entry": None, "exit": None,
              "shares": 0.0, "cash_after_entry": stake, "pnl_lower": 0.0, "pnl_upper": 0.0,
              "return_lower": 0.0, "return_upper": 0.0, "reason": "No strictly later positive-price entry mark within the wait window"}
    if entry is None:
        return result
    shares = stake / (entry["price"] + 2 * cost)
    reserve = shares * cost
    due = entry["available_at"] + timing["holding_seconds"]
    exit_index = bisect_right(series["times"], due)
    exit_point = series["points"][exit_index] if exit_index < len(series["points"]) else None
    if exit_point and (exit_point["available_at"] > due + wait or exit_point["available_at"] >= split_end):
        exit_point = None
    result.update(status="censored", entry=entry, shares=shares, cash_after_entry=reserve,
                  entry_cost=shares * cost, exit_cost_reserved=reserve, exit_due_at=due,
                  reason="No ordinary exit mark within the wait window and evaluation period",
                  pnl_lower=-stake, pnl_upper=shares-stake,
                  return_lower=-1.0, return_upper=shares/stake-1.0)
    if exit_point is not None:
        # Reserve pays the modeled exit cost even when the observed exit price is zero.
        final_cash = reserve + shares * exit_point["price"] - shares * cost
        pnl = final_cash - stake
        result.update(status="completed", exit=exit_point, cash_after_exit=final_cash,
                      exit_cost=shares * cost, holding_seconds=exit_point["available_at"]-entry["available_at"],
                      pnl_lower=pnl, pnl_upper=pnl, return_lower=pnl/stake, return_upper=pnl/stake,
                      reason="Later historical mark proxy; execution liquidity is unobserved")
    return result


def decisions(market, spec):
    series = prepare_market(market)
    timing = spec["timing"]
    step, age = timing["decision_grid_seconds"], timing["max_quote_age_seconds"]
    for split in spec["splits"]:
        start, end = timestamp(split["start"]), timestamp(split["end"])
        cutoff = end - timing["split_boundary_reserve_seconds"]
        found = set()
        for at in range(((start + step - 1) // step) * step, cutoff + 1, step):
            yes, no = asof(series["yes"], at, age), asof(series["no"], at, age)
            if yes is None or no is None:
                continue
            past = asof(series["yes"], at-timing["lookback_seconds"], age)
            for rule in spec["rules"]:
                if rule["id"] in found:
                    continue
                side = select_side(rule, yes, no, past)
                if side is None:
                    continue
                found.add(rule["id"])
                yield {"market_id": str(market["market_id"]),
                       "event_id": str(market.get("event_id") or "market:"+str(market["market_id"])),
                       "question": market.get("question", ""), "split": split["name"],
                       "split_end": end, "strategy": rule["id"], "side": side,
                       "decision_at": at, "signal_quotes": {"yes": yes, "no": no, "past_yes": past}}, series
            if len(found) == len(spec["rules"]):
                break


def evaluate_market(market, spec):
    for decision, series in decisions(market, spec):
        for cost in spec["accounting"]["cost_per_share_per_side"]:
            selected = leg(series[decision["side"]], decision["decision_at"], decision["split_end"], 1.0, cost, spec["timing"])
            baseline = [leg(series[name], decision["decision_at"], decision["split_end"], 0.5, cost, spec["timing"])
                        for name in ("yes", "no")]
            bench_lower = sum(x["pnl_lower"] for x in baseline)
            bench_upper = sum(x["pnl_upper"] for x in baseline)
            yield {**decision, "cost_per_share": cost, "status": selected["status"], "strategy_leg": selected,
                   "benchmark_legs": baseline, "return_lower": selected["return_lower"],
                   "return_upper": selected["return_upper"], "benchmark_lower": bench_lower,
                   "benchmark_upper": bench_upper,
                   "excess_lower": selected["return_lower"]-bench_upper,
                   "excess_upper": selected["return_upper"]-bench_lower}
