"""Pure, finite exploratory rules and conservative displayed-depth scenarios.

No function submits orders or claims that anonymous depth would really fill.
"""
from decimal import Decimal as D, ROUND_FLOOR

TAKER_FAMILIES = ('book_imbalance', 'microprice_pressure', 'short_momentum', 'short_reversal')


def decimal(value):
    result = D(str(value))
    if not result.is_finite():
        raise ValueError('Nonfinite number')
    return result


def levels(book, side):
    rows = [(decimal(p), decimal(q)) for p, q in book.get(side, [])]
    if len(rows) > 2000 or len({p for p, _ in rows}) != len(rows):
        raise ValueError('Ambiguous or excessive depth')
    if any(not 0 < p < 1 or q <= 0 for p, q in rows):
        raise ValueError('Invalid depth level')
    return sorted(rows, reverse=side == 'bids')


def book_reason(book, at, max_age=5000):
    if book is None:
        return 'book_missing'
    if book.get('valid') is not True:
        return 'latest_book_invalid'
    if not book['available_ms'] <= at or not 0 <= at - book['received_ms'] <= max_age:
        return 'book_unavailable_or_stale'
    try:
        bids, asks = levels(book, 'bids'), levels(book, 'asks')
    except (ValueError, ArithmeticError, TypeError):
        return 'invalid_depth'
    if not bids or not asks:
        return 'missing_bid' if not bids and asks else 'missing_ask' if bids else 'both_sides_missing'
    if bids[0][0] >= asks[0][0]:
        return 'crossed_depth'
    if book.get('min_order_size_unit') != 'shares':
        return 'share_minimum_unit_unknown'
    return None


def metadata_reason(settings, at, max_age=60000):
    if settings is None:
        return 'metadata_missing'
    if settings.get('valid') is not True:
        return 'latest_metadata_invalid'
    if not settings['available_ms'] <= at or not 0 <= at - settings['observed_ms'] <= max_age:
        return 'metadata_unavailable_or_stale'
    if settings.get('min_order_size_unit') != 'USDC':
        return 'notional_minimum_unit_unknown'
    if fee_rate(settings) is None:
        return 'fee_formula_unverified'
    return None


def fee_rate(settings):
    if settings.get('fees_enabled') is False:
        return D(0)
    try:
        model = settings['fee_model']
        rate = decimal(model['rate'])
        if (settings.get('fee_known') is not True or settings.get('fees_enabled') is not True
                or model.get('exponent') != 1 or model.get('takerOnly') is not True or not 0 <= rate <= 1):
            return None
        return rate
    except (KeyError, ValueError, ArithmeticError, TypeError):
        return None


def midpoint(book):
    return (levels(book, 'bids')[0][0] + levels(book, 'asks')[0][0]) / 2


def select_signal(family, current, prior, design):
    """Inputs are already admitted causal books, keyed by exact token ID."""
    choices = []
    for token, book in current.items():
        bids, asks = levels(book, 'bids'), levels(book, 'asks')
        if not bids or not asks:
            continue
        if family == 'book_imbalance':
            n = design['imbalance_levels']
            b, a = sum((q for _, q in bids[:n]), D(0)), sum((q for _, q in asks[:n]), D(0))
            score = (b - a) / (b + a)
            threshold = decimal(design['imbalance_threshold'])
        elif family == 'microprice_pressure':
            bid, b = bids[0]; ask, a = asks[0]
            score = (ask * b + bid * a) / (b + a) - (bid + ask) / 2
            threshold = decimal(design['microprice_threshold'])
        elif family in ('short_momentum', 'short_reversal'):
            if token not in prior:
                continue
            score = midpoint(book) - midpoint(prior[token])
            if family == 'short_reversal':
                score = -score
            threshold = decimal(design['midpoint_change_threshold'])
        else:
            raise ValueError('Unsupported finite taker family')
        if score >= threshold:
            choices.append((score, token))
    if not choices:
        return None
    score, token = sorted(choices, key=lambda x: (-x[0], x[1]))[0]
    return {'token_id': token, 'score': str(score)}


def minimum_reason(book, settings, side, quantity):
    quantity = decimal(quantity)
    share_min, notional_min = decimal(book['min_order_size']), decimal(settings['min_order_size'])
    if min(quantity, share_min, notional_min) <= 0:
        return 'invalid_minimum'
    if quantity < share_min:
        return 'below_share_minimum'
    depth = levels(book, 'asks' if side == 'BUY' else 'bids')
    if not depth:
        return 'below_notional_minimum'
    price = depth[0][0]
    if side == 'SELL':
        # Conservative sell-limit convention: lowest displayed price swept by
        # the requested quantity, not the optimistic top bid. Partial displayed
        # depth still uses the requested order quantity for venue order minima.
        left = quantity
        for p, q in depth:
            price = p
            left -= min(left, q)
            if left <= 0:
                break
    if quantity * price < notional_min:
        return 'below_notional_minimum'
    return None


def walk(side, depth, quantity, cash, rate, extra, reserve):
    """Named conditional marketable order; minimums are checked before this call.

    A valid intended order can partially fill below its original minimum. Cash
    and remaining inventory survive; a missing exit is never an invented fill.
    """
    quantity, cash, rate, extra, reserve = map(decimal, (quantity, cash, rate, extra, reserve))
    if side not in ('BUY', 'SELL') or min(quantity, cash, rate, extra, reserve) < 0:
        raise ValueError('Invalid conditional order')
    if cash < reserve:
        return {'quantity': '0', 'cash': str(cash), 'gross': '0', 'fees': '0', 'extra_cost': '0'}
    initial = cash
    cash -= reserve
    remaining, gross, fees, other = quantity, D(0), D(0), D(0)
    for p, q in depth:
        p, q = decimal(p), decimal(q)
        if not 0 < p < 1 or q < 0:
            raise ValueError('Invalid execution level')
        per_share_fee = rate * p * (1 - p)
        debit = p + per_share_fee + extra if side == 'BUY' else per_share_fee + extra - p
        take = min(remaining, q)
        if debit > 0:
            take = min(take, (cash / debit).quantize(D('0.00000001'), rounding=ROUND_FLOOR))
        if take <= 0:
            continue
        cash -= debit * take
        remaining -= take
        gross += p * take; fees += per_share_fee * take; other += extra * take
        if not remaining:
            break
    filled = quantity - remaining
    if not filled:
        cash = initial
    else:
        fees += reserve
    if cash < 0 or filled < 0 or filled > quantity:
        raise ValueError('Unfunded execution ledger')
    return {'quantity': str(filled), 'cash': str(cash), 'gross': str(gross),
            'fees': str(fees), 'extra_cost': str(other)}


def taker_case(*, entry, exit_book, entry_settings, exit_settings, quantity,
               capital, extra, reserve, entry_at, exit_at):
    result = {'status': 'unavailable', 'actual_fills': 0, 'quantity_requested': str(quantity),
              'entry_ms': entry_at, 'exit_ms': exit_at, 'conditional': True}
    reason = (book_reason(entry, entry_at) or metadata_reason(entry_settings, entry_at))
    if not reason:
        reason = minimum_reason(entry, entry_settings, 'BUY', quantity)
    if reason:
        return {**result, 'reason': reason}
    buy = walk('BUY', levels(entry, 'asks'), quantity, capital, fee_rate(entry_settings), extra, reserve)
    filled = decimal(buy['quantity'])
    if not filled:
        return {**result, 'reason': 'entry_has_no_funded_displayed_fill', 'entry': buy}
    reason = book_reason(exit_book, exit_at) or metadata_reason(exit_settings, exit_at)
    if not reason:
        reason = minimum_reason(exit_book, exit_settings, 'SELL', filled)
    sell = {'quantity': '0', 'cash': buy['cash'], 'gross': '0', 'fees': '0', 'extra_cost': '0'}
    if not reason:
        sell = walk('SELL', levels(exit_book, 'bids'), filled, buy['cash'], fee_rate(exit_settings), extra, reserve)
    remaining = filled - decimal(sell['quantity'])
    low = decimal(sell['cash']) - decimal(capital)
    return {**result, 'status': 'conditional_complete' if not remaining else 'conditional_inventory_unresolved',
            'reason': reason, 'entry': buy, 'exit': sell, 'remaining_inventory': str(remaining),
            'pnl_lower': str(low), 'pnl_upper': str(low + remaining),
            'profitability_established': False, 'portfolio_return': None}
