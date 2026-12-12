from decimal import Decimal

import pytest

from terminal.prediction_lab.ledger import Ledger, decimal


def test_hand_worked_binary_cash_tokens_fee_resolution_and_delayed_redemption():
    book = Ledger("10")
    book.fill("YES", "buy", "3", ".4", ".03", 1, order_id="a")
    book.fill("YES", "buy", "3", ".5", ".03", 1, order_id="a")
    book.fill("YES", "sell", "2", ".3", ".02", 2, order_id="b")
    assert book.cash == Decimal("7.82")
    assert book.positions == {"YES": Decimal("4")}
    book.resolve("YES", "1", 3, 5, evidence={"fixture": True})
    assert book.cash == Decimal("7.82")
    assert book.snapshot()["locked_settlement_cash"] == "4"
    assert book.snapshot()["cash_pnl_is_total_pnl"] is False
    book.advance(4)
    assert book.cash == Decimal("7.82")
    book.advance(5)
    assert book.cash == Decimal("11.82")
    assert book.snapshot()["fully_liquidated"] is True
    assert sum(Decimal(row["cash_delta"]) for row in book.entries) == book.cash - book.initial_cash
    assert book.fees == Decimal(".08")


def test_void_payout_must_be_explicit_and_duplicate_cannot_credit_twice():
    book = Ledger("2")
    book.fill("YES", "buy", "2", ".4", "0", 1, order_id="a")
    book.resolve("YES", ".5", 2, 3, evidence="synthetic void")
    with pytest.raises(ValueError, match="duplicate"):
        book.resolve("YES", "1", 2, 3, evidence="replacement")
    book.advance(3); book.advance(4)
    assert book.cash == Decimal("2.2")
    with pytest.raises(ValueError, match="already_resolved"):
        book.fill("YES", "buy", "1", ".1", "0", 4, order_id="late")


@pytest.mark.parametrize("operation", [
    lambda b: b.fill("YES", "buy", "4", ".5", ".01", 1, order_id="x"),
    lambda b: b.fill("YES", "sell", "1", ".5", "0", 1, order_id="x"),
    lambda b: b.resolve("YES", "1", 2, 1, evidence="bad clock"),
    lambda b: b.resolve("YES", "1", 1, 2, evidence={}),
])
def test_invalid_operations_leave_balances_unchanged(operation):
    book = Ledger("2")
    before = book.snapshot()
    with pytest.raises(ValueError): operation(book)
    assert book.snapshot() == before
    assert book.entries == []


@pytest.mark.parametrize("bad", [True, None, "NaN", "Infinity", "1e999", "1e-999"])
def test_invalid_decimal_rejected(bad):
    with pytest.raises(ValueError): decimal(bad)


def test_clock_reversal_cannot_mutate_cash():
    book = Ledger("10")
    book.advance(10)
    with pytest.raises(ValueError, match="time_reversed"):
        book.fill("Y", "buy", "1", ".5", "0", 9, order_id="x")
    assert book.cash == Decimal("10") and book.entries == []


def test_zero_payout_removes_tokens_without_creating_cash():
    book = Ledger("10")
    book.fill("NO", "buy", "5", ".2", "0", 1, order_id="x")
    book.resolve("NO", "0", 2, 3, evidence="losing outcome")
    book.advance(3)
    assert book.cash == Decimal("9") and not book.snapshot()["positions"]
    assert book.snapshot()["cash_pnl"] == "-1.0"


def test_direct_fill_processes_overdue_redemption_without_losing_receivable():
    book = Ledger("1")
    book.fill("YES", "buy", "2", ".5", "0", 1, order_id="first")
    book.resolve("YES", "1", 2, 3, evidence="fixture")
    book.fill("OTHER", "buy", "2", ".5", "0", 4, order_id="next")
    book.advance(5)
    assert book.cash == Decimal("1") and not book.receivables
    assert [row["kind"] for row in book.entries] == ["fill", "resolution", "redemption", "fill"]
