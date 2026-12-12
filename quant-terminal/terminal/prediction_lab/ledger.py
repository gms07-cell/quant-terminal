"""Funded binary-token accounting. This module cannot place any orders.

Cash, shares and settlement receivables use decimal arithmetic. A payout becoming
known does not release collateral: redemption has a separate clock.
"""
from __future__ import annotations

from decimal import Decimal, InvalidOperation, localcontext


def decimal(value):
    if isinstance(value, bool) or value is None:
        raise ValueError("invalid_decimal")
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ValueError("invalid_decimal") from exc
    if not number.is_finite() or len(number.as_tuple().digits) > 40 or abs(number.as_tuple().exponent) > 24 or number.adjusted() > 24:
        raise ValueError("invalid_or_excessive_decimal")
    return number


def ns(value):
    if isinstance(value, bool) or not isinstance(value, int) or not 0 <= value <= 2**63 - 1:
        raise ValueError("invalid_monotonic_nanoseconds")
    return value


def text(value):
    return format(value, "f")


class Ledger:
    """No short positions, leverage, implicit payouts or interest."""

    def __init__(self, initial_cash):
        self.initial_cash = decimal(initial_cash)
        if self.initial_cash <= 0:
            raise ValueError("initial_cash_must_be_positive")
        self.cash = self.initial_cash
        self.positions = {}
        self.receivables = {}
        self.closed = set()
        self.entries = []
        self.fees = Decimal(0)
        self.last_ns = 0

    def _time(self, at_ns):
        at_ns = ns(at_ns)
        if at_ns < self.last_ns:
            raise ValueError("ledger_time_reversed")
        self.last_ns = at_ns
        return at_ns

    def fill(self, token_id, side, quantity, price, fee, at_ns, *, order_id, evidence=None):
        quantity, price, fee = map(decimal, (quantity, price, fee))
        ns(at_ns)
        if not isinstance(token_id, str) or not token_id or side not in {"buy", "sell"}:
            raise ValueError("invalid_fill_identity_or_side")
        if quantity <= 0 or not 0 <= price <= 1 or fee < 0:
            raise ValueError("invalid_fill_amount")
        if token_id in self.closed:
            raise ValueError("token_already_resolved")
        self.advance(at_ns)
        before_position = self.positions.get(token_id, Decimal(0))
        with localcontext() as ctx:
            ctx.prec = 120
            gross = quantity * price
            cash_delta = -gross - fee if side == "buy" else gross - fee
            position_delta = quantity if side == "buy" else -quantity
            if self.cash + cash_delta < 0:
                raise ValueError("insufficient_cash")
            if before_position + position_delta < 0:
                raise ValueError("insufficient_position")
            if side == "sell" and fee > gross:
                raise ValueError("sale_fee_exceeds_proceeds")
            self._time(at_ns)
            before_cash = self.cash
            self.cash += cash_delta
            self.positions[token_id] = before_position + position_delta
            self.fees += fee
            entry = {"kind": "fill", "at_ns": at_ns, "order_id": order_id,
                     "token_id": token_id, "side": side, "quantity": text(quantity),
                     "price": text(price), "gross": text(gross), "fee": text(fee),
                     "cash_delta": text(cash_delta), "cash_before": text(before_cash),
                     "cash_after": text(self.cash), "position_before": text(before_position),
                     "position_after": text(self.positions[token_id]), "evidence": evidence or {}}
            self.entries.append(entry)
            return entry

    def resolve(self, token_id, payout_per_share, at_ns, redeemable_ns, *, evidence):
        payout = decimal(payout_per_share)
        ns(at_ns); ns(redeemable_ns)
        if not isinstance(token_id, str) or not token_id or not evidence:
            raise ValueError("resolution_requires_identity_and_evidence")
        if not 0 <= payout <= 1 or redeemable_ns < at_ns:
            raise ValueError("invalid_resolution_or_redemption_clock")
        if token_id in self.closed:
            raise ValueError("duplicate_resolution")
        self.advance(at_ns)
        with localcontext() as ctx:
            ctx.prec = 120
            quantity = self.positions.get(token_id, Decimal(0))
            amount = quantity * payout
            self._time(at_ns)
            self.closed.add(token_id)
            self.positions[token_id] = Decimal(0)
            self.receivables[token_id] = {"amount": amount, "redeemable_ns": redeemable_ns,
                                          "evidence": evidence}
            entry = {"kind": "resolution", "token_id": token_id, "at_ns": at_ns,
                     "quantity": text(quantity), "payout_per_share": text(payout),
                     "receivable": text(amount), "redeemable_ns": redeemable_ns,
                     "cash_delta": "0", "cash_after": text(self.cash), "evidence": evidence}
            self.entries.append(entry)
            return entry

    def advance(self, at_ns):
        """Release only explicitly verified receivables whose time has arrived."""
        ns(at_ns)
        if at_ns < self.last_ns:
            raise ValueError("ledger_time_reversed")
        due = sorted(((row["redeemable_ns"], token) for token, row in self.receivables.items()
                      if row["redeemable_ns"] <= at_ns))
        with localcontext() as ctx:
            ctx.prec = 120
            for clock, token in due:
                self._time(clock)
                row = self.receivables.pop(token)
                self.cash += row["amount"]
                self.entries.append({"kind": "redemption", "at_ns": clock, "token_id": token,
                                     "cash_delta": text(row["amount"]), "cash_after": text(self.cash),
                                     "evidence": row["evidence"]})
            self._time(at_ns)

    def snapshot(self):
        with localcontext() as ctx:
            ctx.prec = 120
            locked = sum((row["amount"] for row in self.receivables.values()), Decimal(0))
            return {"initial_cash": text(self.initial_cash), "cash": text(self.cash),
                    "positions": {k: text(v) for k, v in sorted(self.positions.items()) if v},
                    "receivables": {k: {**v, "amount": text(v["amount"])}
                                    for k, v in sorted(self.receivables.items())},
                    "locked_settlement_cash": text(locked), "fees_paid": text(self.fees),
                    "closed_tokens": sorted(self.closed),
                    "fully_liquidated": not any(self.positions.values()) and not self.receivables,
                    "cash_pnl": text(self.cash - self.initial_cash),
                    "cash_pnl_is_total_pnl": not any(self.positions.values()) and not self.receivables}
