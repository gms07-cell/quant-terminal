"""Deterministic, long-only IOC taker scenarios on an availability-ordered tape.

Fixed-tape replay cannot validate actual fills, own market impact, hidden depth,
venue receipt latency or match fragmentation. No wallet/client exists here.
"""
from __future__ import annotations

from decimal import Decimal, ROUND_FLOOR, ROUND_HALF_UP, localcontext
from functools import wraps
import hashlib
import json
from pathlib import Path

from .ledger import Ledger, decimal as D, ns, text

POLYMARKET_MODEL = "polymarket_post_april2026_cash_taker_v1"
IDENTITY_FIELDS = ("market_id", "token_id", "condition_id", "protocol", "outcome", "rules_sha256")
STABLE_TOKEN_FIELDS = ("market_id", "token_id", "condition_id", "protocol", "outcome")


def precise(function):
    @wraps(function)
    def call(*args, **kwargs):
        with localcontext() as context:
            context.prec = 120
            return function(*args, **kwargs)
    return call


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()).hexdigest()


def _fee(row, price, quantity):
    model = row.get("model")
    parameters = row.get("parameters") or {}
    if row.get("verified") is not True:
        raise ValueError("unverified_fee")
    if model == "zero":
        if D(parameters.get("rate", "0")) != 0:
            raise ValueError("zero_fee_has_nonzero_rate")
        return Decimal(0)
    if model == "flat_cash_per_share":
        rate = D(parameters["rate"])
        if not 0 <= rate <= 1:
            raise ValueError("invalid_fee_rate")
        return quantity * rate
    if model in {POLYMARKET_MODEL, "polymarket_cash_curve"}:
        if parameters.get("currency") != "USDC" or parameters.get("application") != "cash_both_sides_no_share_withholding":
            raise ValueError("unsupported_fee_currency_or_application")
        rate = D(parameters["rate"])
        if not 0 <= rate <= 1 or D(parameters.get("exponent")) != 1:
            raise ValueError("unsupported_fee_parameters")
        if parameters.get("rounding") != "ROUND_HALF_UP" or D(parameters.get("quantum")) != D("0.00001") or parameters.get("sub_quantum_zero") is not True:
            raise ValueError("undeclared_fee_rounding_reference")
        raw = quantity * rate * price * (1 - price)
        return Decimal(0) if raw < D("0.00001") else raw.quantize(D("0.00001"), rounding=ROUND_HALF_UP)
    raise ValueError("unsupported_fee_model")


def _rules(contract):
    if not isinstance(contract.get("rules"), str) or not contract["rules"]:
        raise ValueError("missing_contract_rules")
    expected = hashlib.sha256(contract["rules"].encode()).hexdigest()
    if contract.get("rules_sha256") != expected:
        raise ValueError("contract_rules_hash_mismatch")
    return expected


def _tradable(contract, at):
    if contract.get("trading_status") not in {"open", "active"}:
        raise ValueError("contract_not_known_open")
    if contract.get("closed_ns") is not None and ns(contract["closed_ns"]) <= at:
        raise ValueError("contract_closed")


def _declared_identity(record, contract, prefix, required=()):
    """Check every declared binding; optional v1 fields are not invented."""
    labels = {"market_id": "market", "token_id": "token", "rules_sha256": "rules"}
    for key in required:
        if key in contract and key not in record:
            raise ValueError(prefix + "_" + labels.get(key, key) + "_missing")
    for key in IDENTITY_FIELDS:
        if key in record and record[key] != contract.get(key):
            raise ValueError(prefix + "_" + labels.get(key, key) + "_mismatch")


def _order(value, index):
    row = dict(value)
    for key in ("id", "token_id"):
        if not isinstance(row.get(key), str) or not row[key]:
            raise ValueError("order_missing_" + key)
    if row.get("side") not in {"buy", "sell"}:
        raise ValueError("invalid_order_side")
    row["quantity"] = text(D(row.get("quantity")))
    if D(row["quantity"]) <= 0:
        raise ValueError("invalid_order_quantity")
    ns(row.get("decision_ns")); ns(row.get("arrival_ns"))
    if row["arrival_ns"] < row["decision_ns"]:
        raise ValueError("arrival_precedes_decision")
    if row.get("limit_price") is not None and not 0 <= D(row["limit_price"]) <= 1:
        raise ValueError("invalid_limit_price")
    required = row.get("required_record_ids", [])
    if not isinstance(required, list) or len(required) > 100 or any(not isinstance(x, str) or not x for x in required):
        raise ValueError("invalid_required_record_ids")
    row["_index"] = index
    return row


class Replay:
    def __init__(self, spec):
        self.spec = spec
        self.ledger = Ledger(spec["initial_cash"])
        self.max_age = ns(spec["max_book_age_ns"])
        self.fee_age = ns(spec["fee_max_age_ns"])
        self.contracts = {}; self.books = {}; self.fees = {}; self.gaps = {}
        self.consumed = {}; self.decisions = {}; self.actions = []; self.exclusions = []
        self.latest_ns = 0
        self.record_count = 0
        self.available_records = {}
        self.token_identities = {}
        self.identity_conflicts = set()

    @precise
    def consume(self, row):
        at = ns(row["available_ns"])
        if at < self.latest_ns:
            raise ValueError("episode_not_availability_ordered")
        self.ledger.advance(at)
        self.latest_ns = at
        self.record_count += 1
        self.available_records[row["id"]] = at
        kind = row["kind"]
        if kind == "contract":
            token = row["token_id"]
            pinned = self.token_identities.setdefault(token, {})
            conflict = [key for key, value in pinned.items() if row.get(key) != value]
            if conflict:
                self.identity_conflicts.add(token)
                self.exclusions.append({"kind": "contract", "id": row["id"], "at_ns": at,
                                        "reason": "incompatible_token_identity", "fields": conflict})
            # Previously absent optional identity may be learned, but a token
            # cannot silently become a different asset after it has been held.
            for key in STABLE_TOKEN_FIELDS:
                if key in row and key not in pinned:
                    pinned[key] = row[key]
            self.contracts[token] = {**row, "trading_status": "identity_conflict"} if token in self.identity_conflicts else row
        elif kind == "book":
            self.books[row["token_id"]] = row
        elif kind == "fee":
            self.fees[(row["market_id"], row.get("token_id"))] = row
        elif kind == "gap":
            if row.get("invalidates_primary_sampled_books") is not False:
                self.gaps[row.get("token_id")] = row
        elif kind == "settlement":
            token = row["token_id"]
            contract = self.contracts.get(token)
            try:
                if row.get("verified") is not True or not row.get("evidence"):
                    raise ValueError("unverified_settlement")
                if contract is None:
                    raise ValueError("settlement_unknown_contract")
                if token in self.identity_conflicts:
                    raise ValueError("settlement_token_identity_conflict")
                _declared_identity(row, contract, "settlement")
                _rules(contract)
                self.ledger.resolve(token, row["payout_per_share"], at, row["redeemable_ns"], evidence=row["evidence"])
                self.ledger.advance(at)
            except (ValueError, KeyError, TypeError) as exc:
                # Even a disputed/unsupported settlement suspends new trading.
                if contract:
                    self.contracts[token] = {**contract, "trading_status": "settlement_unverified"}
                self.exclusions.append({"kind": "settlement", "id": row["id"], "at_ns": at, "reason": str(exc)})

    @precise
    def fee_for(self, contract, at):
        choices = [self.fees.get((contract["market_id"], contract["token_id"])),
                   self.fees.get((contract["market_id"], None))]
        choices = [row for row in choices if row is not None]
        if not choices:
            raise ValueError("missing_fee")
        fee = max(choices, key=lambda row: row["available_ns"])
        fetched = ns(fee.get("fetched_ns", fee["available_ns"]))
        if fetched > fee["available_ns"] or at - fetched > self.fee_age or fee["available_ns"] > at:
            raise ValueError("future_or_stale_fee")
        if fee.get("valid_until_ns") is None or at > ns(fee["valid_until_ns"]):
            raise ValueError("expired_or_unbounded_fee")
        if not fee.get("source_ref") and not fee.get("evidence"):
            raise ValueError("fee_provenance_missing")
        _declared_identity(fee, contract, "fee", required=("condition_id", "protocol"))
        _fee(fee, D("0.5"), D("1"))
        return fee

    @precise
    def decide(self, order):
        at = order["decision_ns"]
        self.ledger.advance(at)
        try:
            contract = self.contracts.get(order["token_id"])
            if contract is None:
                raise ValueError("unknown_contract_at_decision")
            rules = _rules(contract)
            _declared_identity(order, contract, "order")
            _tradable(contract, at)
            if order["token_id"] in self.ledger.closed:
                raise ValueError("token_already_resolved")
            required = order.get("required_record_ids", [])
            if any(key not in self.available_records or self.available_records[key] > at for key in required):
                raise ValueError("required_decision_information_unavailable")
            fee = self.fee_for(contract, at)
            self.decisions[order["id"]] = {"rules_sha256": rules, "market_id": contract["market_id"],
                                           "contract_id": contract["id"], "fee_id": fee["id"],
                                           "identity": {key: contract.get(key) for key in ("outcome", "condition_id", "protocol")},
                                           "required_records": {key: self.available_records[key] for key in required}}
        except (ValueError, KeyError, TypeError) as exc:
            self.decisions[order["id"]] = {"rejection": str(exc)}

    @precise
    def arrive(self, order):
        at = order["arrival_ns"]
        self.ledger.advance(at)
        action = {k: v for k, v in order.items() if not k.startswith("_")}
        action.update(status="rejected", filled_quantity="0", fee="0", gross="0", fills=[],
                      actual_fill=False, model_dependent=True, decision=self.decisions[order["id"]])
        try:
            decision = self.decisions[order["id"]]
            if decision.get("rejection"):
                raise ValueError("decision:" + decision["rejection"])
            contract = self.contracts[order["token_id"]]
            _tradable(contract, at)
            if order["token_id"] in self.ledger.closed:
                raise ValueError("token_already_resolved")
            if (_rules(contract) != decision["rules_sha256"] or contract["market_id"] != decision["market_id"]
                    or any(contract.get(key) != value for key, value in decision["identity"].items())):
                raise ValueError("contract_rules_or_identity_changed_in_flight")
            fee = self.fee_for(contract, at)
            book = self.books.get(order["token_id"])
            if book is None:
                raise ValueError("missing_book")
            if book.get("valid") is not True:
                raise ValueError("invalid_book")
            _declared_identity(book, contract, "book", required=("condition_id", "protocol"))
            received = ns(book.get("received_ns", book["available_ns"]))
            if received > book["available_ns"] or at - received > self.max_age:
                raise ValueError("future_or_stale_book")
            for key in (None, order["token_id"]):
                gap = self.gaps.get(key)
                if gap and gap["available_ns"] >= book["available_ns"]:
                    raise ValueError("unrecovered_observation_gap")
            # Book responses carry the constraints actually observed at arrival.
            # Earlier catalogue metadata can legitimately have a different tick.
            tick = D(book["tick_size"]); minimum = D(book["min_order_size"])
            step = D(contract.get("quantity_step", "0.000001"))
            if not 0 < tick < 1 or minimum <= 0 or not 0 < step <= minimum:
                raise ValueError("invalid_order_constraints")
            requested = D(order["quantity"])
            if requested < minimum or requested % step:
                raise ValueError("below_minimum_or_off_quantity_step")
            limit = D(order["limit_price"]) if order.get("limit_price") is not None else None
            if limit is not None and limit % tick:
                raise ValueError("limit_not_on_tick")
            side = "asks" if order["side"] == "buy" else "bids"
            validated = {}
            for book_side in ("bids", "asks"):
                validated[book_side] = []; seen = set()
                for row in book[book_side]:
                    price, size = D(row["price"]), D(row["size"])
                    if not 0 < price < 1 or size <= 0 or price % tick or price in seen:
                        raise ValueError("invalid_depth")
                    seen.add(price); validated[book_side].append((price, size))
            levels = validated[side]
            levels.sort(reverse=side == "bids")
            # Reject a crossed full book even when the requested side looks valid.
            if book.get("bids") and book.get("asks") and max(D(x["price"]) for x in book["bids"]) >= min(D(x["price"]) for x in book["asks"]):
                raise ValueError("crossed_or_locked_book")
            action.update(book_id=book["id"], book_available_ns=book["available_ns"],
                          book_received_ns=received, fee_id=fee["id"], fee_model=fee["model"],
                          fee_parameters_sha256=digest(fee.get("parameters", {})),
                          rules_sha256=contract["rules_sha256"], contract_id=contract["id"],
                          arrival_constraints={"tick_size": text(tick), "min_order_size": text(minimum),
                                               "quantity_step_scenario": text(step), "source": book["id"]})
            left = requested; gross = Decimal(0); paid = Decimal(0); reason = "insufficient_depth"
            for price, displayed in levels:
                if limit is not None and ((side == "asks" and price > limit) or (side == "bids" and price < limit)):
                    reason = "limit_price"; break
                key = (book["id"], side, text(price))
                remaining = max(Decimal(0), displayed - self.consumed.get(key, Decimal(0)))
                quantity = min(left, remaining)
                quantity = (quantity / step).to_integral_value(rounding=ROUND_FLOOR) * step
                if side == "bids":
                    quantity = min(quantity, self.ledger.positions.get(order["token_id"], Decimal(0)))
                    if quantity == 0:
                        reason = "insufficient_position"; break
                elif quantity and price * quantity + _fee(fee, price, quantity) > self.ledger.cash:
                    # Integer search handles fee rounding without overdrawing cash.
                    low, high = 0, int(quantity / step)
                    while low < high:
                        middle = (low + high + 1) // 2
                        q = middle * step
                        if q * price + _fee(fee, price, q) <= self.ledger.cash:
                            low = middle
                        else:
                            high = middle - 1
                    quantity = low * step
                    reason = "insufficient_cash"
                if quantity <= 0:
                    if reason == "insufficient_cash": break
                    continue
                charge = _fee(fee, price, quantity)
                fill = self.ledger.fill(order["token_id"], order["side"], quantity, price, charge, at,
                                        order_id=order["id"], evidence={"book_id": book["id"], "fee_id": fee["id"],
                                        "rules_sha256": contract["rules_sha256"], "source_ref": book.get("source_ref")})
                self.consumed[key] = self.consumed.get(key, Decimal(0)) + quantity
                action["fills"].append(fill)
                gross += quantity * price; paid += charge; left -= quantity
                if not left: break
            action.update(filled_quantity=text(requested - left), remaining_quantity=text(left),
                          gross=text(gross), fee=text(paid),
                          status="filled" if not left else "partial" if left < requested else "rejected")
            if left: action["reason"] = reason
        except (ValueError, KeyError, TypeError) as exc:
            action["reason"] = str(exc)
            if action["fills"]:
                filled = sum((D(r["quantity"]) for r in action["fills"]), Decimal(0))
                action.update(status="partial", filled_quantity=text(filled),
                              remaining_quantity=text(D(order["quantity"]) - filled),
                              gross=text(sum((D(r["gross"]) for r in action["fills"]), Decimal(0))),
                              fee=text(sum((D(r["fee"]) for r in action["fills"]), Decimal(0))))
        self.actions.append(action)


def replay_episode(episode_path, spec):
    """Replay explicitly supplied decisions; no automatic economic signal exists."""
    from .episodes import iter_records, load_manifest
    if not isinstance(spec, dict) or not isinstance(spec.get("orders"), list) or len(spec["orders"]) > 100_000:
        raise ValueError("invalid_or_excessive_replay_orders")
    manifest = load_manifest(episode_path, verify=False)
    orders = [_order(row, i) for i, row in enumerate(spec["orders"])]
    if len({row["id"] for row in orders}) != len(orders):
        raise ValueError("duplicate_order_id")
    end = ns(spec["end_ns"]) if "end_ns" in spec else None
    if end is not None and any(row["arrival_ns"] > end for row in orders):
        raise ValueError("order_after_replay_horizon")
    commands = sorted((row[key], priority, row["_index"], row) for row in orders
                      for key, priority in (("decision_ns", 0), ("arrival_ns", 1)))
    records = iter(iter_records(episode_path, verify=True, expected_manifest=manifest))
    current = next(records, None)
    with localcontext() as ctx:
        ctx.prec = 120
        engine = Replay(spec)
        for at, priority, _, order in commands:
            while current is not None and current["available_ns"] <= at:
                engine.consume(current); current = next(records, None)
            if priority == 0: engine.decide(order)
            else: engine.arrive(order)
        while current is not None and (end is None or current["available_ns"] <= end):
            engine.consume(current); current = next(records, None)
        # Finish validating the whole artifact even for an early horizon.
        for _ in records: pass
        finish = end if end is not None else max(engine.latest_ns, max((r["arrival_ns"] for r in orders), default=0))
        engine.ledger.advance(finish)
        balance = engine.ledger.snapshot()
    hashes = {name: hashlib.sha256(Path(__file__).with_name(name).read_bytes()).hexdigest()
              for name in ("ledger.py", "replay.py", "episodes.py")}
    return {"schema": "prediction-lab/replay-v1", "episode_id": manifest["episode_id"],
            "classification": "model_dependent_simulation", "data_kind": manifest["data_kind"],
            "independent_event_id": manifest.get("independent_event_id"),
            "empirical_performance_eligible": False,
            "input_manifest_sha256": digest(manifest), "spec_sha256": digest(spec), "code_sha256": hashes,
            "spec": spec, "end_ns": finish, "records_consumed": engine.record_count,
            "actions": engine.actions, "ledger": engine.ledger.entries, "balance": balance,
            "exclusions": engine.exclusions, "simulated_fill_count": sum(len(a["fills"]) for a in engine.actions),
            "rejected_order_count": sum(a["status"] == "rejected" for a in engine.actions),
            "actual_fills": 0, "real_orders": 0,
            "assumptions": ["Immediate-or-cancel funded long-only taker orders; no resting/maker orders or borrowing.",
                            "Availability is local monotonic time; no claim of first worldwide publication.",
                            "Depth depletion persists within one snapshot; a new observed snapshot resets displayed liquidity.",
                            "Fixed-tape execution excludes own market impact and unobserved cancellations.",
                            "Cash-curve fees use an explicit per-level rounding reference; actual match fragmentation is unknown.",
                            "Known resolution creates locked receivables; only an explicit redemption clock releases cash.",
                            "Supplied decisions are a scenario, not a calibrated news interpretation or verified strategy."],
            "limitations": list(manifest.get("limitations", [])) +
                           ["No actual own fills or profitable edge validated.", "Synthetic fixtures are not empirical episodes.",
                            "Cash P&L is not total P&L while positions or settlement receivables remain."]}


def build_closed_fixture(destination):
    """Write a hand-worked synthetic example, never counted as market evidence."""
    from .episodes import write_episode
    second = 1_000_000_000
    rules = "Synthetic binary exercise: YES pays 1 and NO pays 0; cash releases at t=30."
    rule_hash = hashlib.sha256(rules.encode()).hexdigest()
    contract = {"kind": "contract", "available_ns": 0, "market_id": "fixture-market",
                "rules": rules, "rules_sha256": rule_hash, "tick_size": "0.01",
                "min_order_size": "1", "quantity_step": "0.000001", "trading_status": "open",
                "source_ref": {"kind": "synthetic_fixture"}}
    records = [{**contract, "id": "yes-rules", "token_id": "YES", "outcome": "YES"},
               {**contract, "id": "no-rules", "token_id": "NO", "outcome": "NO"},
               {"kind": "fee", "id": "fixture-fee", "available_ns": 0, "market_id": "fixture-market",
                "model": "flat_cash_per_share", "parameters": {"rate": "0.01"}, "verified": True,
                "valid_until_ns": 100 * second, "source_ref": {"kind": "synthetic_fixture"}},
               {"kind": "book", "id": "yes-book", "available_ns": second, "received_ns": second,
                "market_id": "fixture-market", "token_id": "YES", "valid": True,
                "tick_size": "0.01", "min_order_size": "1", "bids": [{"price": "0.30", "size": "3"}],
                "asks": [{"price": "0.40", "size": "3"}, {"price": "0.50", "size": "5"}],
                "source_ref": {"kind": "synthetic_fixture"}},
               {"kind": "event", "id": "synthetic-event", "available_ns": second,
                "interpretation_status": "synthetic_only", "source_ref": {"kind": "synthetic_fixture"}},
               {"kind": "settlement", "id": "yes-resolution", "available_ns": 20 * second,
                "token_id": "YES", "market_id": "fixture-market", "payout_per_share": "1",
                "redeemable_ns": 30 * second, "verified": True, "rules_sha256": rule_hash,
                "evidence": {"kind": "synthetic_fixture"}},
               {"kind": "settlement", "id": "no-resolution", "available_ns": 20 * second,
                "token_id": "NO", "market_id": "fixture-market", "payout_per_share": "0",
                "redeemable_ns": 30 * second, "verified": True, "rules_sha256": rule_hash,
                "evidence": {"kind": "synthetic_fixture"}},
               {"kind": "source", "id": "synthetic-end", "available_ns": 40 * second,
                "source_ref": {"kind": "synthetic_fixture"}}]
    metadata = {"episode_id": "synthetic-closed-ledger-v1", "data_kind": "synthetic",
                "independent_event_id": None, "provenance": {"kind": "hand_worked_software_fixture"},
                "claims": {"new_empirical_events": 0, "actual_fills": 0, "real_orders": 0},
                "limitations": ["Invented software fixture; not an observed market, announcement or investment result."]}
    manifest = write_episode(destination, metadata, records)
    spec = {"initial_cash": "10", "max_book_age_ns": 10 * second,
            "fee_max_age_ns": 100 * second, "end_ns": 40 * second,
            "orders": [{"id": "buy-six", "token_id": "YES", "side": "buy", "quantity": "6",
                        "decision_ns": second, "arrival_ns": 2 * second},
                       {"id": "sell-two", "token_id": "YES", "side": "sell", "quantity": "2",
                        "decision_ns": 2 * second, "arrival_ns": 3 * second}]}
    expected = {"final_cash": "11.82", "fees_paid": "0.08", "final_positions": {},
                "arithmetic": "10 - (3*0.4 + 3*0.5 + 6*0.01) + (2*0.3 - 2*0.01) + 4 = 11.82"}
    return {"episode_path": str(Path(destination).resolve()), "manifest": manifest,
            "spec": spec, "expected": expected, "classification": "synthetic_software_fixture"}
