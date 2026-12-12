"""Conditional liquidity-reward quoting and hedge-cost stress tests.

There are no network, wallet, order or account calls in this module. Public
aggregate books do not reveal reward-scoring account ownership, order-size
eligibility or queue position. Consequently no actual fill, reward or executable
profit is inferred. Hypothetical fills are explicitly imposed stress events.
"""
from __future__ import annotations

from bisect import bisect_right
from collections import defaultdict
from decimal import Decimal, InvalidOperation, ROUND_FLOOR, ROUND_CEILING
import json
import re

D = Decimal
DAY_MS = 86_400_000
FRACTIONS = ["0.25", "0.50", "0.75"]
LATENCIES = [0, 1, 5, 10]
MAX_OBSERVATIONS = 100_000
MAX_SCENARIOS = 12_000
MATCH_FIELDS = ("underlying", "predicate", "measurement_source", "location", "observation_window",
                "timezone", "revision_policy", "cancellation_policy", "payout_denomination")


class RewardError(ValueError):
    pass


def dec(value):
    if isinstance(value, bool):
        raise RewardError("Boolean is not a decimal")
    try:
        result = D(str(value))
    except (ValueError, InvalidOperation) as exc:
        raise RewardError("Invalid decimal") from exc
    if not result.is_finite():
        raise RewardError("Non-finite decimal")
    return result


def integer(value, label):
    if type(value) is not int:
        raise RewardError(label + " must be an integer")
    return value


def order_score(distance_cents, max_spread_cents, quantity, min_size, multiplier="1"):
    """Official quadratic distance component, not a complete account payout."""
    s, v, q, minimum, b = map(dec, (distance_cents, max_spread_cents, quantity, min_size, multiplier))
    if s < 0 or v <= 0 or q < 0 or minimum <= 0 or b <= 0:
        raise RewardError("Invalid scoring inputs")
    if s >= v or q < minimum:
        return D(0)
    return ((v - s) / v) ** 2 * q * b


def maker_score(a, b, midpoint, c="3"):
    a, b, midpoint, c = map(dec, (a, b, midpoint, c))
    if a < 0 or b < 0 or not 0 <= midpoint <= 1 or c != 3:
        raise RewardError("Invalid maker scoring inputs")
    if D("0.1") <= midpoint <= D("0.9"):
        return max(min(a, b), max(a / c, b / c))
    return min(a, b)


def competitor_score_bounds(a, b, midpoint, eligible_sizes_verified=False):
    """Bounds on sum of account Q for GIVEN scored side totals A and B.

    For central prices, lower=max(A/3,B/3,(A+B)/4), upper=
    (A+B+min(A,B))/3. At extremes the grouping range is[0,min(A,B)].
    Unknown individual order sizes force the identifiable lower bound to zero.
    These formulas do not identify actual eligible totals or payout sampling.
    """
    a, b, midpoint = map(dec, (a, b, midpoint))
    if min(a, b) < 0 or not 0 <= midpoint <= 1 or type(eligible_sizes_verified) is not bool:
        raise RewardError("Invalid competitor scoring inputs")
    if D("0.1") <= midpoint <= D("0.9"):
        group_lower = max(a / 3, b / 3, (a + b) / 4)
        upper = (a + b + min(a, b)) / 3
    else:
        group_lower, upper = D(0), min(a, b)
    return {"lower": str(group_lower if eligible_sizes_verified else D(0)),
            "upper": str(upper), "conditional_lower_if_eligible": str(group_lower),
            "eligible_sizes_verified": eligible_sizes_verified,
            "classification": "conditional_account_grouping_bounds_not_payout_bounds"}


def levels(book, side):
    if not isinstance(book, dict) or book.get("valid") is False:
        raise RewardError("Invalid observed book")
    result, seen = [], set()
    for row in book.get(side) or []:
        if isinstance(row, dict):
            p, q = row.get("price"), row.get("size")
        elif isinstance(row, (list, tuple)) and len(row) == 2:
            p, q = row
        else:
            raise RewardError("Invalid depth row")
        p, q = dec(p), dec(q)
        if not 0 < p < 1 or q < 0 or p in seen:
            raise RewardError("Invalid or duplicate depth level")
        seen.add(p)
        if q:
            result.append((p, q))
    return sorted(result, reverse=side == "bids")


def book_sides(book):
    bids, asks = levels(book, "bids"), levels(book, "asks")
    if not bids or not asks or bids[0][0] >= asks[0][0]:
        raise RewardError("Missing or crossed two-sided book")
    return bids, asks


def cutoff_midpoint(book, min_size):
    """Cumulative-depth approximation; actual venue adjusted midpoint unknown."""
    bids, asks = book_sides(book)
    minimum = dec(min_size)
    if minimum <= 0:
        raise RewardError("Minimum reward size must be positive")
    def at_size(rows):
        total = D(0)
        for p, q in rows:
            total += q
            if total >= minimum:
                return p
        raise RewardError("Insufficient displayed depth for cutoff midpoint")
    midpoint = (at_size(bids) + at_size(asks)) / 2
    if not bids[0][0] < midpoint < asks[0][0]:
        raise RewardError("Size-cutoff midpoint outside observed best spread; scoring rule uncertain")
    return midpoint


def _side_totals(book, midpoint, max_spread_cents):
    """Count one canonical YES book; never sum a mirrored NO book again."""
    bids, asks = book_sides(book)
    v = dec(max_spread_cents)
    totals = []
    for rows, bid in ((bids, True), (asks, False)):
        total = D(0)
        for p, q in rows:
            distance = (midpoint - p if bid else p - midpoint) * 100
            # All level quantity is an upper candidate for eligible order size.
            # A level can aggregate many subminimum orders, so no positive lower.
            if 0 <= distance < v:
                total += ((v - distance) / v) ** 2 * q
        totals.append(total)
    return totals


def score_quote(settings, book, fraction, capital="1000", opposite_book=None):
    fraction, capital = dec(fraction), dec(capital)
    if fraction not in [dec(x) for x in FRACTIONS] or not 0 < capital <= 1_000_000:
        raise RewardError("Unsupported quote fraction or capital")
    try:
        minimum = dec(settings["min_size"])
        spread = dec(settings["max_spread_cents"])
        rate = dec(settings["rate_per_day"])
        if minimum <= 0 or spread <= 0 or rate < 0:
            raise RewardError("Invalid reward settings")
        mid = cutoff_midpoint(book, minimum)
        tick = dec(book.get("tick_size") or settings.get("tick_size") or "0.01")
        if not D("0.0001") <= tick <= D("0.1"):
            raise RewardError("Unsupported quote tick")
        bids, asks = book_sides(book)
        nbids, nasks = book_sides(opposite_book) if opposite_book is not None else (
            [(1 - p, q) for p, q in asks], [(1 - p, q) for p, q in bids])
        no_tick = dec((opposite_book or {}).get("tick_size") or tick)
        if not D("0.0001") <= no_tick <= D("0.1"):
            raise RewardError("Unsupported complementary tick")
        prices = {"YES": ((mid - spread / 100 * fraction) / tick).to_integral_value(rounding=ROUND_FLOOR) * tick,
                  "NO": (((1 - mid) - spread / 100 * fraction) / no_tick).to_integral_value(rounding=ROUND_FLOOR) * no_tick}
        if not 0 < prices["YES"] < asks[0][0] or not 0 < prices["NO"] < nasks[0][0]:
            raise RewardError("Quotes would be invalid or marketable at observation")
        qa = order_score((mid - prices["YES"]) * 100, spread, minimum, minimum)
        qb = order_score(((1 - mid) - prices["NO"]) * 100, spread, minimum, minimum)
        own = maker_score(qa, qb, mid)
        reserve = minimum * sum(prices.values())
        if own <= 0 or reserve > capital:
            raise RewardError("No qualifying score or insufficient funded quote cash")
        a, b = _side_totals(book, mid, spread)
        competition = competitor_score_bounds(a, b, mid)
        upper = dec(competition["upper"])
        group_lower = dec(competition["conditional_lower_if_eligible"])
        return {"status": "eligible", "quotes": {o: {"price": str(p), "quantity": str(minimum), "outcome": o}
                for o, p in prices.items()}, "midpoint": str(mid), "quote_cash_reserved": str(reserve),
                "capital": str(capital), "own_score": str(own), "competitor_scores": competition,
                "conditional_share_lower": str(own / (own + upper)), "conditional_share_upper": "1",
                "share_upper_if_all_displayed_orders_eligible": str(own / (own + group_lower)),
                "scoring_model": "canonical_yes_book_proxy", "reasons": [],
                "exact_reward_eligibility_verified": False,
                "assumptions": ["Cumulative size-cutoff midpoint approximation.",
                    "Canonical YES book represents each economic order once.",
                    "Unobserved individual order ownership and minimum-size eligibility.",
                    "Hypothetical own quotes do not change competitors' quotes or reward configuration."]}
    except (RewardError, KeyError) as exc:
        return {"status": "unavailable", "reasons": [str(exc)], "quotes": {}, "capital": str(capital)}


def hedge_fill(quote, hedge_book, quantity, capital="1000", fee_rate="0", extra_cost_per_share="0", funding_cost="0"):
    """One imposed maker buy, followed by an opposite-outcome taker hedge.

    Fees use the expressly assumed C*r*p*(1-p) cash curve, not an assertion of
    a venue's actual fee. Remaining inventory is retained with payoff bounds.
    Paired payoff is locked only under the stated exact-match/control assumption.
    """
    p, q, cash, rate, extra = map(dec, (quote.get("price"), quantity, capital, fee_rate, extra_cost_per_share))
    if not 0 < p < 1 or not 0 < q <= 1_000_000 or cash <= 0 or not 0 <= rate <= 1 or not 0 <= extra <= 1:
        raise RewardError("Invalid fill stress parameters")
    outcome = quote.get("outcome")
    if outcome not in ("YES", "NO"):
        raise RewardError("Maker outcome must be explicit")
    opposite = "NO" if outcome == "YES" else "YES"
    if hedge_book.get("outcome") != opposite:
        raise RewardError("Hedge is not the opposite outcome")
    status = hedge_book.get("match_status")
    if status not in ("exact", "same_venue_complement_control", "approximate"):
        raise RewardError("Unverified external contract cannot lock a payoff")
    if hedge_book.get("match_status") == "same_venue_complement_control":
        if quote.get("market_id") is not None and hedge_book.get("market_id") != quote.get("market_id"):
            raise RewardError("Complement control market identity mismatch")
    maker_cost = p * q
    reserve = dec(quote.get("other_quote_reserved", "0"))
    maker_venue_cash = dec(quote.get("maker_venue_cash", cash))
    hedge_venue_cash = dec(quote.get("hedge_cash_available", cash))
    funding = dec(funding_cost)
    if min(reserve, hedge_venue_cash, funding) < 0 or not 0 < maker_venue_cash <= cash or hedge_venue_cash > cash:
        raise RewardError("Invalid prefunded cash or funding cost")
    if maker_cost + reserve > maker_venue_cash or maker_cost + reserve + funding > cash:
        raise RewardError("Insufficient funded cash for imposed fill")
    if hedge_book.get("valid") is False:
        asks = []
    else:
        asks = levels(hedge_book, "asks")
    remaining_cash, left, hedge_cost, fees, extra_cost = cash - maker_cost - funding, q, D(0), D(0), D(0)
    hedge_budget = min(remaining_cash - reserve, hedge_venue_cash)
    rounding = hedge_book.get("fee_rounding", "none")
    if rounding not in ("none", "ceil_cent_per_level"):
        raise RewardError("Unsupported fee rounding assumption")
    for hp, available in asks:
        unit_fee = rate * hp * (1 - hp)
        take = min(left, available)
        def level_fee(size):
            value = size * unit_fee
            return value.quantize(D("0.01"), rounding=ROUND_CEILING) if rounding == "ceil_cent_per_level" else value
        # Keep every charge within the destination's already funded wallet.
        # For a funding-limited partial level, reserve at most one rounding cent.
        if take * (hp + extra) + level_fee(take) > hedge_budget:
            reserve_cent = D("0.01") if rounding == "ceil_cent_per_level" and rate else D(0)
            take = min(take, max(D(0), hedge_budget - reserve_cent) / (hp + unit_fee + extra))
            take = take.quantize(D("0.00000001"), rounding=ROUND_FLOOR)
        if take <= 0:
            break
        cost, fee, other_cost = take * hp, level_fee(take), take * extra
        hedge_cost += cost
        fees += fee
        extra_cost += other_cost
        remaining_cash -= cost + fee + other_cost
        hedge_budget -= cost + fee + other_cost
        left -= take
        if left <= 0:
            break
    hedged = q - left
    locked = hedged if status != "approximate" else None
    paired_margin = None if locked is None else locked - p * hedged - hedge_cost - fees - extra_cost - funding
    # Decimal division can leave a tiny negative last-place residual. Do not
    # hide real overspending; only exact operational tolerance is permitted.
    if remaining_cash < 0:
        if remaining_cash < D("-1e-20"):
            raise RewardError("Hedge overspent available cash")
        remaining_cash = D(0)
    final_lower = remaining_cash + (locked or D(0))
    final_upper = remaining_cash + q + hedged if locked is None else final_lower + left
    return {"classification": "imposed_fill_conditional_hedge_stress", "filled_shares": str(q),
            "hedged_shares": str(hedged), "unhedged_shares": str(left), "maker_cost": str(maker_cost),
            "hedge_cost": str(hedge_cost), "hedge_fees": str(fees), "extra_execution_cost": str(extra_cost),
            "funding_cost": str(funding), "remaining_cash": str(remaining_cash),
            "hedge_charges_before_rewards": str(fees + extra_cost + funding),
            "unfilled_quote_cash_reserved": str(reserve), "hedge_cash_remaining": str(hedge_budget),
            "locked_payoff": str(locked) if locked is not None else None,
            "conditional_locked_margin": str(paired_margin) if paired_margin is not None else None,
            "contract_match_status": status,
            "joint_settlement_pnl": ({"both_lose": str(remaining_cash-cash),
                 "maker_wins_only": str(remaining_cash+q-cash), "hedge_wins_only": str(remaining_cash+hedged-cash),
                 "both_win": str(remaining_cash+q+hedged-cash)} if status == "approximate" else None),
            "unhedged_inventory_cost": str(p * left), "unhedged_payoff_bounds": ["0", str(left)],
            "terminal_pnl_bounds_before_rewards": [str(final_lower - cash), str(final_upper - cash)],
            "assumed_fee_rate": str(rate), "assumed_extra_cost_per_share": str(extra),
            "fee_rounding": rounding,
            "fee_model": "assumed_cash_curve_not_verified_market_fee", "actual_fills": 0,
            "net_profit": None, "actual_rewards": None, "reward_cash_credited": "0"}


def _available(row):
    received = integer(row["received_ms"], "received_ms")
    available = row.get("available_ms", received + 1)
    if integer(available, "available_ms") < received:
        raise RewardError("Availability precedes receipt")
    return available


def _settings_time(row):
    return integer(row.get("observed_ms", row.get("received_ms")), "settings observed_ms") + 1


def _index_capture(capture):
    observations = capture.get("observations", [])
    if len(observations) > MAX_OBSERVATIONS:
        raise RewardError("Capture observation limit")
    books = defaultdict(list)
    for row in observations:
        key = (str(row["venue"]), str(row["market_id"]), str(row["token_id"]))
        books[key].append(row)
    for rows in books.values():
        rows.sort(key=_available)
        if len({_available(r) for r in rows}) != len(rows):
            raise RewardError("Ambiguous duplicate receipt time for one book")
    return books


def _asof(rows, time, max_age, settings=False):
    clock = _settings_time if settings else _available
    index = bisect_right([clock(x) for x in rows], time) - 1
    if index < 0:
        return None
    row = rows[index]
    if time - clock(row) > max_age or row.get("valid") is False:
        return None
    return row


def _token_map(market):
    return market.get("tokens") or {"YES": market["token_yes"], "NO": market["token_no"]}


def _settings_rows(capture, market):
    identifier = str(market.get("id", market.get("market_id")))
    result = [dict(market["reward_settings"])]
    for row in capture.get("settings_history", []):
        if str(row.get("market_id", row.get("id"))) == identifier:
            value = row.get("reward_settings", row)
            result.append(dict(value))
    # Identical initial configuration may also be listed in history; retain a
    # unique timestamp, but reject conflicting records at the same instant.
    by_time = {}
    for row in result:
        time = _settings_time(row)
        if time in by_time and any(row.get(k) != by_time[time].get(k) for k in
                                 ("rate_per_day", "min_size", "max_spread_cents", "min_age_ms", "active", "valid", "accepting_orders", "active_from_ms", "active_to_ms")):
            raise RewardError("Conflicting reward settings at one receipt")
        by_time[time] = row
    return [by_time[t] for t in sorted(by_time)]


def _active(settings, time):
    return (settings.get("active", True) is not False
            and settings.get("valid", True) is not False
            and settings.get("accepting_orders", True) is not False
            and integer(settings.get("active_from_ms", -2**62), "reward start") <= time
            < integer(settings.get("active_to_ms", 2**62), "reward end"))


def _reward_window(quote, yrows, nrows, settings_rows, start, end, placed, spec):
    """Integrate conditional score proxies over observable left-edge states.

    Reward sampling is random once per minute. This continuous accrual proxy
    is neither a paid balance nor an exact historical sampling reconstruction.
    """
    if end <= start:
        return {"conditional_reward_lower": "0", "conditional_reward_upper": "0", "eligible_ms": 0,
                "conditional_reward_upper_if_all_displayed_orders_eligible": "0",
                "observed_window_ms": 0, "actual_rewards": None, "verified_reward_lower": "0"}
    points = sorted({start, end, *(_available(r) for r in yrows if start < _available(r) < end),
                     *(_available(r) for r in nrows if start < _available(r) < end),
                     *(_settings_time(r) for r in settings_rows if start < _settings_time(r) < end)})
    low, high, eligible_high, eligible = D(0), D(0), D(0), 0
    reasons = set()
    for left, right in zip(points, points[1:]):
        settings = _asof(settings_rows, left, spec["max_settings_age_ms"], settings=True)
        ybook = _asof(yrows, left, spec["max_book_age_ms"])
        nbook = _asof(nrows, left, spec["max_book_age_ms"])
        if settings is None or ybook is None or nbook is None:
            reasons.add("missing_or_stale_reward_inputs"); continue
        if abs(_available(ybook) - _available(nbook)) > spec["max_book_skew_ms"]:
            reasons.add("book_receipt_skew"); continue
        min_age = settings.get("min_age_ms")
        if type(min_age) is not int or min_age < 0:
            reasons.add("unknown_minimum_reward_age"); continue
        effective_left = max(left, placed + min_age, settings.get("active_from_ms", left))
        effective_right = min(right, _available(ybook) + spec["max_book_age_ms"],
                              _available(nbook) + spec["max_book_age_ms"],
                              _settings_time(settings) + spec["max_settings_age_ms"],
                              settings.get("active_to_ms", right))
        if effective_right <= effective_left or not _active(settings, effective_left):
            continue
        try:
            minimum, rate, spread = map(dec, (settings["min_size"], settings["rate_per_day"], settings["max_spread_cents"]))
            if rate < 0 or spread <= 0:
                raise RewardError("Invalid current reward settings")
            midpoint = cutoff_midpoint(ybook, minimum)
            _, yasks = book_sides(ybook)
            _, nasks = book_sides(nbook)
            qp, np = dec(quote["quotes"]["YES"]["price"]), dec(quote["quotes"]["NO"]["price"])
            if qp >= yasks[0][0] or np >= nasks[0][0]:
                # A touch is not a fill. Stop the conditional resting episode,
                # rather than resurrecting it after the market later reverses.
                reasons.add("would_be_marketable_not_resting"); break
            qa = order_score((midpoint - qp) * 100, spread, quote["quotes"]["YES"]["quantity"], minimum)
            qb = order_score(((1 - midpoint) - np) * 100, spread, quote["quotes"]["NO"]["quantity"], minimum)
            own = maker_score(qa, qb, midpoint)
            if own <= 0:
                continue
            a, b = _side_totals(ybook, midpoint, spread)
            competitors = competitor_score_bounds(a, b, midpoint)
            share_low = own / (own + dec(competitors["upper"]))
            elapsed = effective_right - effective_left
            pool_fraction = rate * D(elapsed) / DAY_MS
            low += pool_fraction * share_low
            high += pool_fraction  # all visible levels could be subminimum orders
            eligible_high += pool_fraction * own / (own + dec(competitors["conditional_lower_if_eligible"]))
            eligible += elapsed
        except (RewardError, KeyError) as exc:
            reasons.add(str(exc))
    return {"conditional_reward_lower": str(low), "conditional_reward_upper": str(high),
            "conditional_reward_upper_if_all_displayed_orders_eligible": str(eligible_high),
            "eligible_ms": eligible, "observed_window_ms": end - start, "reasons": sorted(reasons),
            "actual_rewards": None, "verified_reward_lower": "0", "payout_verified": False,
            "minimum_daily_payout": "1", "cash_credited": "0",
            "classification": "conditional_continuous_reward_proxy_not_actual_random_minute_samples"}


def _validate_spec(spec):
    expected = {"quote_fractions": FRACTIONS, "hedge_latencies_seconds": LATENCIES}
    for key, value in expected.items():
        if spec.get(key) != value:
            raise RewardError("Unexpected fixed pilot specification: " + key)
    for key, default, maximum in (("decision_interval_ms", 30_000, 300_000), ("quote_lifetime_ms", 30_000, 300_000),
            ("placement_latency_ms", 1_000, 60_000), ("fill_after_rest_ms", 10_000, 120_000),
            ("max_book_age_ms", 5_000, 60_000), ("max_settings_age_ms", 60_000, 600_000),
            ("max_book_skew_ms", 2_000, 30_000)):
        value = spec.get(key, default)
        if type(value) is not int or not 0 < value <= maximum:
            raise RewardError("Invalid timing specification: " + key)
        spec[key] = value
    if dec(spec.get("capital_per_market", "1000")) != 1000:
        raise RewardError("Pilot fixes 1000 units of funded capital per market")
    spec["capital_per_market"] = "1000"
    if spec["quote_lifetime_ms"] > spec["decision_interval_ms"]:
        raise RewardError("Overlapping quote windows would reuse reserved capital")
    fees = spec.get("fee_rates", spec.get("hedge_fee_rate_scenarios", ["0", "0.01", "0.05", "0.07"]))
    extras = spec.get("extra_cost_per_share", spec.get("extra_cost_per_share_scenarios", ["0", "0.005"]))
    if not isinstance(fees, list) or not 1 <= len(fees) <= 4 or any(not 0 <= dec(x) <= 1 for x in fees):
        raise RewardError("Invalid hedge-fee scenarios")
    if not isinstance(extras, list) or not 1 <= len(extras) <= 2 or any(not 0 <= dec(x) <= 1 for x in extras):
        raise RewardError("Invalid extra-cost scenarios")
    spec["hedge_fee_rate_scenarios"], spec["extra_cost_per_share_scenarios"] = fees, extras
    return spec


def _fee_model_asof(capture, market, route, arrival, max_age_ms):
    """Use a recorded fee model only after its metadata was observed."""
    if route["venue"] != "polymarket":
        candidates = [route.get("fee_model", {})]
    else:
        candidates = [market.get("fee_model", {})]
        identifier = str(market.get("id", market.get("market_id")))
        for row in capture.get("settings_history", []):
            if str(row.get("market_id", row.get("id"))) != identifier:
                continue
            value = row.get("reward_settings", row)
            candidates.append(row.get("fee_model", value.get("fee_model")) or
                              {"known": False, "observed_ms": value.get("observed_ms")})
    candidates = [c for c in candidates if type(c.get("observed_ms")) is int and c["observed_ms"] + 1 <= arrival]
    if not candidates:
        return None
    model = max(candidates, key=lambda x: x["observed_ms"])
    if (arrival - model["observed_ms"] > max_age_ms or not model.get("known")
            or not model.get("source_sha256") or dec(model.get("exponent", 1)) != 1):
        return None
    if not 0 <= dec(model.get("rate")) <= 1:
        return None
    return model


def _exact_route_verified(market, route):
    """Require a pinned independently reviewed payoff proof, not a label."""
    proof = route.get("rule_proof_sha256", "")
    review = route.get("independent_review") or {}
    left, right = market.get("settlement_terms", {}), route.get("settlement_terms", {})
    return (route.get("venue") not in (None, "polymarket")
            and isinstance(proof, str) and re.fullmatch(r"[a-f0-9]{64}", proof) is not None
            and review.get("status") == "verified" and review.get("proof_sha256") == proof
            and set(review.get("validated_fields", [])) >= set(MATCH_FIELDS)
            and all(left.get(k) not in (None, "") and left[k] == right.get(k) for k in MATCH_FIELDS))


def simulate_capture(capture, spec):
    spec = _validate_spec(json.loads(json.dumps(spec)))
    markets = capture.get("markets")
    if not isinstance(markets, list) or not 1 <= len(markets) <= 8:
        raise RewardError("Expected one to eight selected markets")
    books = _index_capture(capture)
    all_times = [_available(r) for r in capture.get("observations", [])]
    if not all_times:
        return {"status": "no_observations", "actual_rewards": None, "real_orders": 0, "scenarios": []}
    start = integer(capture.get("start_ms", capture.get("started_ms", min(all_times))), "capture start")
    end = integer(capture.get("end_ms", capture.get("ended_ms", max(all_times))), "capture end")
    if end <= start or end - start > 3_600_000:
        raise RewardError("Capture window must be positive and at most one hour")
    scenarios, nofill, unavailable = [], [], []
    for market in markets:
        market_id = str(market.get("id", market.get("market_id")))
        tokens = _token_map(market)
        if tokens.get("YES") == tokens.get("NO"):
            raise RewardError("Complementary token identities collide")
        yrows = books.get(("polymarket", market_id, str(tokens["YES"])), [])
        nrows = books.get(("polymarket", market_id, str(tokens["NO"])), [])
        settings_rows = _settings_rows(capture, market)
        routes = [{"kind": "same_venue_complement_control", "status": "same_venue_complement_control",
                   "market_id": market_id, "venue": "polymarket", "tokens": tokens}]
        external = market.get("hedge_match") or {}
        if external.get("status") == "exact":
            if _exact_route_verified(market, external):
                routes.append(external)
            else:
                unavailable.append({"market_id": market_id, "route": "external", "reason": "exact_route_lacks_independently_reviewed_payoff_proof"})
        elif external.get("status") == "approximate" and external.get("venue") not in (None, "polymarket"):
            routes.append({**external, "kind": external.get("kind", "external_approximate_diagnostic")})
            unavailable.append({"market_id": market_id, "route": "external", "reason": "approximate_contract_has_no_locked_payoff"})
        else:
            unavailable.append({"market_id": market_id, "route": "external", "reason": "exact_external_rule_match_unverified"})
        for decision in range(start, end, spec["decision_interval_ms"]):
            placed = decision + spec["placement_latency_ms"]
            expiry = decision + spec["quote_lifetime_ms"]
            fill = placed + spec["fill_after_rest_ms"]
            if max(expiry, fill + max(LATENCIES) * 1000) > end:
                unavailable.append({"market_id": market_id, "decision_ms": decision, "reason": "incomplete_full_quote_or_hedge_horizon"}); continue
            ybook = _asof(yrows, decision, spec["max_book_age_ms"])
            nbook = _asof(nrows, decision, spec["max_book_age_ms"])
            settings = _asof(settings_rows, decision, spec["max_settings_age_ms"], settings=True)
            if ybook is None or nbook is None or settings is None or not _active(settings, decision):
                unavailable.append({"market_id": market_id, "decision_ms": decision, "reason": "missing_or_stale_decision_inputs"}); continue
            if abs(_available(ybook) - _available(nbook)) > spec["max_book_skew_ms"]:
                unavailable.append({"market_id": market_id, "decision_ms": decision, "reason": "book_receipt_skew"}); continue
            for fraction in spec["quote_fractions"]:
                plan = score_quote(settings, ybook, fraction, spec["capital_per_market"], nbook)
                if plan["status"] != "eligible":
                    unavailable.append({"market_id": market_id, "decision_ms": decision, "fraction": fraction,
                                        "reason": "quote_ineligible", "details": plan["reasons"]}); continue
                posted_y = _asof(yrows, placed, spec["max_book_age_ms"])
                posted_n = _asof(nrows, placed, spec["max_book_age_ms"])
                try:
                    if posted_y is None or posted_n is None or abs(_available(posted_y)-_available(posted_n)) > spec["max_book_skew_ms"]:
                        raise RewardError("Missing or skewed placement books")
                    if (dec(plan["quotes"]["YES"]["price"]) >= book_sides(posted_y)[1][0][0]
                            or dec(plan["quotes"]["NO"]["price"]) >= book_sides(posted_n)[1][0][0]):
                        raise RewardError("Quote became marketable during placement latency")
                except RewardError as exc:
                    unavailable.append({"market_id": market_id, "decision_ms": decision, "fraction": fraction,
                                        "reason": "placement_rejected", "details": str(exc)}); continue
                reward = _reward_window(plan, yrows, nrows, settings_rows, placed, expiry, placed, spec)
                nofill.append({"market_id": market_id, "decision_ms": decision, "fraction": fraction,
                    "quote_cash_reserved": plan["quote_cash_reserved"], "quotes": plan["quotes"],
                    "reward": reward, "classification": "assumed_no_fill_no_cash_income",
                    "actual_rewards": None, "actual_fills": 0, "net_profit": None})
                min_age = settings.get("min_age_ms")
                if type(min_age) is not int or min_age < 0 or fill < placed + min_age or fill >= expiry:
                    unavailable.append({"market_id": market_id, "decision_ms": decision, "reason": "fill_stress_outside_eligible_rest_window"}); continue
                prior_rewards = _reward_window(plan, yrows, nrows, settings_rows, placed, fill, placed, spec)
                if "would_be_marketable_not_resting" in prior_rewards.get("reasons", []):
                    unavailable.append({"market_id": market_id, "decision_ms": decision, "fraction": fraction,
                                        "reason": "no_confirmed_eligible_rest_before_imposed_fill"}); continue
                for outcome in ("YES", "NO"):
                    quote = {**plan["quotes"][outcome], "market_id": market_id, "token_id": tokens[outcome]}
                    other_outcome = "NO" if outcome == "YES" else "YES"
                    quote["other_quote_reserved"] = str(dec(plan["quotes"][other_outcome]["price"]) * dec(quote["quantity"]))
                    for route in routes:
                        route_market = str(route["market_id"])
                        route_tokens = route.get("tokens") or {"YES": route.get("token_yes"), "NO": route.get("token_no")}
                        opposite = "NO" if outcome == "YES" else "YES"
                        hedge_rows = books.get((route["venue"], route_market, str(route_tokens[opposite])), [])
                        for latency in LATENCIES:
                            arrival = fill + latency * 1000
                            common = {"market_id": market_id, "decision_ms": decision, "fraction": fraction,
                                      "outcome": outcome, "fill_ms": fill, "hedge_arrival_ms": arrival,
                                      "hedge_latency_seconds": latency, "route": route.get("kind", "external_exact"),
                                      "contract_match_status": route["status"],
                                      "fill_assumption": "one_full_quote_clip_imposed_not_inferred_from_touch_or_trades",
                                      "reward_before_fill": prior_rewards, "quote_price": quote["price"],
                                      "quote_quantity": quote["quantity"], "net_profit": None, "actual_fills": 0}
                            hedge = _asof(hedge_rows, arrival, spec["max_book_age_ms"]) if arrival <= end else None
                            if hedge is None:
                                scenarios.append({**common, "status": "unavailable", "reason": "missing_or_stale_hedge_horizon"}); continue
                            if route["venue"] != "polymarket":
                                local_now = _asof(yrows if outcome == "YES" else nrows, arrival, spec["max_book_age_ms"])
                                recorded_skew = hedge.get("cross_venue_skew_ms")
                                if (local_now is None or abs(_available(local_now)-_available(hedge)) > spec["max_book_skew_ms"]
                                        or recorded_skew is not None and dec(recorded_skew) > spec["max_book_skew_ms"]):
                                    scenarios.append({**common, "status": "unavailable", "reason": "cross_venue_receipt_skew"}); continue
                            scoped = {**hedge, "outcome": opposite, "market_id": route_market, "match_status": route["status"]}
                            capital = dec(spec["capital_per_market"])
                            funded_quote = dict(quote)
                            if route["venue"] != "polymarket":
                                # Each venue is prefunded with half the scenario capital;
                                # no just-in-time transfer is invented after a fill.
                                if dec(plan["quote_cash_reserved"]) > capital / 2:
                                    scenarios.append({**common, "status": "unavailable", "reason": "insufficient_prefunded_quote_venue_cash"}); continue
                                funded_quote.update(maker_venue_cash=str(capital/2), hedge_cash_available=str(capital/2))
                            costs = []
                            fee_models = [{"rate": fee, "kind": "assumed_fee_sensitivity", "known": False}
                                          for fee in spec["hedge_fee_rate_scenarios"]]
                            measured_fee = _fee_model_asof(capture, market, route, arrival, spec["max_settings_age_ms"])
                            if measured_fee is not None:
                                fee_models.append({**measured_fee, "kind": "observed_fee_metadata"})
                            for fee_model in fee_models:
                                fee = fee_model["rate"]
                                for extra in spec["extra_cost_per_share_scenarios"]:
                                    cost_book = {**scoped, "fee_rounding": fee_model.get("rounding", "none")}
                                    ledger = hedge_fill(funded_quote, cost_book, quote["quantity"], str(capital), fee, extra)
                                    ledger["fee_evidence"] = fee_model
                                    if fee_model["kind"] == "observed_fee_metadata":
                                        ledger["fee_model"] = "unrounded_cash_curve_using_observed_parameters_not_a_match_receipt"
                                        ledger["fee_rounding_limitation"] = "Polymarket documents 5-decimal rounding; individual match rounding cannot be recovered from aggregate depth, so this curve remains unrounded."
                                    lower = dec(prior_rewards["conditional_reward_lower"])
                                    upper = dec(prior_rewards["conditional_reward_upper"])
                                    eligible_upper = dec(prior_rewards["conditional_reward_upper_if_all_displayed_orders_eligible"])
                                    charges = dec(ledger["hedge_charges_before_rewards"])
                                    ledger.update(conditional_reward_minus_charges_range=[str(lower-charges),str(upper-charges)],
                                        conditional_reward_minus_charges_if_all_displayed_orders_eligible_range=[str(lower-charges),str(eligible_upper-charges)],
                                        reward_covers_hedge_charges=("no_hedge_charges_in_scenario" if charges == 0 else
                                            "under_both_conditional_reward_scenarios" if lower >= charges else
                                            "under_optimistic_reward_scenario_only" if upper >= charges else
                                            "neither_conditional_reward_scenario"),
                                        hedge_charge_comparison_scope="Fees, extra execution cost and assumed funding only; excludes principal, unhedged inventory, contract mismatch and foregone rewards. Not profit or a payout claim.")
                                    if route["status"] == "approximate":
                                        ledger.update(rewards_cover_this_fill_loss="not_comparable_contract_mismatch",
                                            conditional_reward_minus_loss_range=None, payout_cash_verified=False)
                                        costs.append(ledger)
                                        continue
                                    loss = max(D(0), -dec(ledger["conditional_locked_margin"]))
                                    paired = dec(ledger["unhedged_shares"]) == 0
                                    ledger.update(conditional_reward_minus_loss_range=[str(lower-loss),str(upper-loss)],
                                        conditional_reward_minus_loss_if_all_displayed_orders_eligible_range=[str(lower-loss),str(eligible_upper-loss)],
                                        rewards_cover_this_fill_loss="not_comparable_unhedged_inventory" if not paired else
                                        ("no_hedge_loss_in_imposed_fill_scenario" if loss == 0 else
                                         "under_both_conditional_reward_scenarios" if lower >= loss else
                                         "under_optimistic_reward_scenario_only" if upper >= loss else
                                         "neither_conditional_reward_scenario"),
                                        payout_cash_verified=False)
                                    costs.append(ledger)
                            scenarios.append({**common, "status": "evaluated", "hedge_book_received_ms": hedge["received_ms"],
                                              "cost_scenarios": costs})
                            if len(scenarios) > MAX_SCENARIOS:
                                raise RewardError("Scenario budget exceeded")
    summaries = []
    for market in markets:
        mid = str(market.get("id", market.get("market_id")))
        for fraction in FRACTIONS:
            reward_rows = [r for r in nofill if r["market_id"] == mid and r["fraction"] == fraction]
            low = sum((dec(r["reward"]["conditional_reward_lower"]) for r in reward_rows), D(0))
            high = sum((dec(r["reward"]["conditional_reward_upper"]) for r in reward_rows), D(0))
            eligible_high = sum((dec(r["reward"]["conditional_reward_upper_if_all_displayed_orders_eligible"]) for r in reward_rows), D(0))
            relevant = [r for r in scenarios if r["market_id"] == mid and r["fraction"] == fraction]
            costs = [c for r in relevant if r["status"] == "evaluated" for c in r["cost_scenarios"]]
            complete = [c for c in costs if dec(c["unhedged_shares"]) == 0 and c["conditional_locked_margin"] is not None]
            losses = [max(D(0), -dec(c["conditional_locked_margin"])) for c in complete]
            worst = max(losses) if losses else None
            daily_scale = D(DAY_MS) / (end-start)
            routes_summary = []
            for route_name in sorted({r["route"] for r in relevant}):
                route_cases = [r for r in relevant if r["route"] == route_name and r["status"] == "evaluated"]
                route_costs = [c for r in route_cases for c in r["cost_scenarios"]]
                matched = [c for c in route_costs if c["conditional_locked_margin"] is not None and dec(c["unhedged_shares"]) == 0]
                route_worst = max((max(D(0), -dec(c["conditional_locked_margin"])) for c in matched), default=None)
                both_lose = [dec(c["joint_settlement_pnl"]["both_lose"]) for c in route_costs if c["joint_settlement_pnl"] is not None]
                fee_groups = []
                for fee_key in sorted({(c["fee_evidence"]["kind"], c["assumed_fee_rate"], c["assumed_extra_cost_per_share"]) for c in route_costs}):
                    grouped = [c for c in route_costs if (c["fee_evidence"]["kind"], c["assumed_fee_rate"], c["assumed_extra_cost_per_share"]) == fee_key]
                    paired = [c for c in grouped if c["conditional_locked_margin"] is not None and dec(c["unhedged_shares"]) == 0]
                    margins = [dec(c["conditional_locked_margin"]) for c in paired]
                    charges = [dec(c["hedge_charges_before_rewards"]) for c in grouped]
                    fee_groups.append({"fee_evidence_kind": fee_key[0], "fee_rate": fee_key[1], "extra_cost_per_share": fee_key[2],
                        "cost_scenarios": len(grouped), "complete_matched_hedges": len(paired),
                        "conditional_margin_range": [str(min(margins)), str(max(margins))] if margins else None,
                        "hedge_charges_range": [str(min(charges)), str(max(charges))],
                        "fee_only_reward_comparison_counts": {name: sum(c["reward_covers_hedge_charges"] == name for c in grouped)
                            for name in sorted({c["reward_covers_hedge_charges"] for c in grouped})},
                        "worst_joint_settlement_pnl": str(min(dec(c["terminal_pnl_bounds_before_rewards"][0]) for c in grouped)),
                        "reward_cover_claim_verified": False})
                routes_summary.append({"route": route_name, "evaluated_cases": len(route_cases),
                    "fee_scenarios": fee_groups,
                    "worst_complete_hedge_loss": str(route_worst) if route_worst is not None else None,
                    "worst_mismatched_both_lose_pnl": str(min(both_lose)) if both_lose else None,
                    "optimistic_daily_reward_budget_in_fill_losses_not_fill_frequency": [str(low*daily_scale/route_worst), str(high*daily_scale/route_worst)] if route_worst else None,
                    "daily_projection_assumption": "Repeat observed no-fill reward conditions all day; ignores lost rewards and new capital tied up after repeated fills, so only an optimistic fill budget, not a daily strategy return."})
            summaries.append({"market_id": mid, "fraction": fraction, "no_fill_quote_windows": len(reward_rows),
                "observed_conditional_reward_range": [str(low),str(high)], "actual_rewards": None,
                "observed_reward_range_if_all_displayed_orders_eligible": [str(low),str(eligible_high)],
                "evaluated_hedge_stress_cases": sum(r["status"] == "evaluated" for r in relevant),
                "complete_hedge_cost_scenarios": len(complete),
                "partial_hedge_cost_scenarios": sum(dec(c["unhedged_shares"]) > 0 for c in costs),
                "approximate_contract_cost_scenarios": sum(c["conditional_locked_margin"] is None for c in costs),
                "worst_complete_hedge_loss": str(worst) if worst is not None else None,
                "optimistic_reward_budget_ratio_not_fill_strategy": [str(low/worst),str(high/worst)] if worst else None,
                "conditional_daily_reward_projection_if_observed_conditions_repeat": [str(low*daily_scale), str(high*daily_scale)],
                "conditional_daily_reward_projection_if_displayed_orders_eligible": [str(low*daily_scale), str(eligible_high*daily_scale)],
                "route_summaries": routes_summary,
                "verified_net_profit": None, "verified_profitable": False})
    return {"schema": "prediction-lab/reward-simulator-v1", "status": "completed", "spec": spec,
            "start_ms": start, "end_ms": end, "markets": len(markets), "summary": summaries,
            "no_fill_windows": nofill, "scenarios": scenarios, "unavailable": unavailable,
            "actual_rewards": None, "real_orders": 0, "actual_fills": 0, "profitability_established": False,
            "limitations": ["Hypothetical full-clip fills are stress assumptions, not predicted or actual fills.",
                "Each decision, quote fraction, fill side and hedge latency is an independent counterfactual.",
                "Reward intervals assume continuous proportional scoring; actual random minute samples and account grouping are unavailable.",
                "Canonical-book competition and cutoff midpoint are proxies; individual order sizes/ownership and exact eligibility are unobserved.",
                "All rewards are estimates, not cash; minimum daily payout and full-day eligibility are unverified.",
                "Unknown external rule matches are excluded from locked-payoff analysis; approximate matches retain unrestricted joint settlement loss and same-venue controls are explicitly labelled.",
                "Fee sensitivities and separately labelled observed fee metadata are not proof of fill charges. Rebates remain zero; funding cost is an explicit zero-cost assumption, not measured financing.",
                "The other resting quote retains its cash reserve during hedging; a second fill is outside the imposed one-fill stress.",
                "Short collection windows cannot establish daily income or a profitable repeatable strategy."]}
