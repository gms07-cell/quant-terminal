"""Synthetic software checks; no live-data profitability is evaluated here."""
from copy import deepcopy
from decimal import Decimal as D
import hashlib
import json
from pathlib import Path

import pytest

from terminal.prediction_lab import campaign as c, campaign_rules as r


def spec():
    return json.loads((Path(__file__).resolve().parents[1] /
        'research/strategy-campaign-20261129/screening/spec.json').read_text())


def book(*, received=1000, bids=None, asks=None, valid=True):
    return {'valid': valid, 'received_ms': received, 'available_ms': received + 1,
        'bids': bids if bids is not None else [['0.59', '1000']],
        'asks': asks if asks is not None else [['0.61', '100']],
        'min_order_size': '5', 'min_order_size_unit': 'shares', 'source_sha256': 'a' * 64}


def meta(at=1000):
    return {'valid': True, 'observed_ms': at, 'available_ms': at + 1,
            'fees_enabled': True, 'fee_known': True,
            'fee_model': {'rate': '0.01', 'exponent': 1, 'takerOnly': True},
            'min_order_size': '5', 'min_order_size_unit': 'USDC'}


def test_minimum_is_order_quantity_and_lowest_swept_sell_price():
    b = book(bids=[['.6', '1'], ['.1', '100']])
    assert r.minimum_reason(b, meta(), 'SELL', '10') == 'below_notional_minimum'
    assert r.minimum_reason(book(bids=[['.6', '100']]), meta(), 'SELL', '10') is None
    assert r.minimum_reason(book(), meta(), 'BUY', '4') == 'below_share_minimum'


def test_explicit_verified_zero_fee_and_unknown_enabled_fee():
    m = meta(); m.update(fees_enabled=False, fee_known=True, fee_model=None)
    assert r.fee_rate(m) == 0
    m['fees_enabled'] = True
    assert r.fee_rate(m) is None


def test_index_does_not_resurrect_old_good_data():
    good = book(); bad = book(received=2000, valid=False)
    idx = c.Index([good, bad])
    assert idx.at(1000) is None
    assert idx.at(2000) is good
    assert idx.at(2001) is bad
    assert r.book_reason(idx.at(2100), 2100) == 'latest_book_invalid'


def test_future_book_changes_cannot_change_past_selection():
    past = book(received=1000); after = book(received=4000)
    original = c.Index([past, after]).at(2000)
    after['bids'] = [['0.999', '999999']]
    assert c.Index([past, after]).at(2000) == original
    chosen = r.select_signal('book_imbalance', {'t': original}, {}, c.DESIGN)
    assert chosen['token_id'] == 't'


def test_depth_and_clock_rejections_are_not_no_signal():
    assert r.book_reason(book(bids=[]), 1001) == 'missing_bid'
    assert r.book_reason(book(asks=[]), 1001) == 'missing_ask'
    assert r.book_reason(book(), 1000) == 'book_unavailable_or_stale'
    assert r.book_reason(book(), 6001) == 'book_unavailable_or_stale'
    assert r.book_reason(book(bids=[['.7', '2']], asks=[['.6', '2']]), 1001) == 'crossed_depth'


def test_partial_exit_is_conserved_and_upper_bound_includes_inventory():
    entry = book(asks=[['.61', '10']]); exit_book = book(received=62000, bids=[['.59', '6']])
    case = r.taker_case(entry=entry, exit_book=exit_book, entry_settings=meta(), exit_settings=meta(62000),
        quantity='10', capital='1000', extra='0', reserve='.001', entry_at=1001, exit_at=62001)
    assert case['remaining_inventory'] == '4'
    assert D(case['pnl_upper']) - D(case['pnl_lower']) == 4
    assert case['status'] == 'conditional_inventory_unresolved'
    assert case['actual_fills'] == 0


def test_paired_quotes_require_same_batch_and_each_order_minimum():
    y, n = book(bids=[['.001', '1000']], asks=[['.01', '1000']]), book(bids=[['.98', '1000']], asks=[['.99', '1000']])
    result = c.paired_case(y, n, meta(), at=1001, quantity='10', extra='0', capital='1000', reserve='.001')
    assert result['reason'] == 'below_notional_minimum'
    n['source_sha256'] = 'b' * 64
    assert c.paired_case(y, n, meta(), at=1001, quantity='100', extra='0', capital='1000', reserve='.001')['reason'] == 'paired_snapshots_not_same_http_batch'


def test_paired_partial_fill_cannot_be_called_full_pair():
    y = book(bids=[['.49', '1000']], asks=[['.5', '20']]); n = book(bids=[['.48', '1000']], asks=[['.49', '15']])
    result = c.paired_case(y, n, meta(), at=1001, quantity='100', extra='0', capital='1000', reserve='.001')
    assert result['matched_quantity'] == '15'
    assert result['unmatched_yes'] == '5'
    assert result['full_pair_available'] is False
    assert result['arbitrage_established'] is False


def test_positive_one_case_is_not_promoted():
    cases = [{'variant_id': 'x', 'status': 'conditional_complete', 'pnl_lower': '2', 'pnl_upper': '2'}]
    assert c.taker_verdict(cases, 1) == 'inconclusive_or_cost_fragile'
    assert c.taker_verdict([], 0) == 'no_opportunity_observed'
    assert c.taker_verdict([{'variant_id': 'x', 'status': 'unavailable', 'reason': 'missing'}], 1) == 'blocked_data'


@pytest.mark.parametrize('change', [
    lambda s: s['design'].update(quantities=['10', '200']),
    lambda s: s['readiness'].update(global_robustness_can_pass_in_this_batch=True),
    lambda s: s.update(real_orders=1),
    lambda s: s['catalogue'].pop(),
    lambda s: s['data'].update(classification='untouched_holdout')])
def test_frozen_design_rejects_retuning(change):
    s = spec(); change(s)
    with pytest.raises(ValueError):
        c.validate_spec(s)


def fake_window():
    books = {}
    for token, bid, ask, bq, aq in [('y', '.59', '.61', '1000', '100'), ('n', '.39', '.41', '100', '1000')]:
        books[token] = c.Index([book(received=t, bids=[[bid, bq]], asks=[[ask, aq]]) for t in range(0, 300001, 1000)])
    return {'selection': {'markets': [{'id': 'm', 'tokens': {'YES': 'y', 'NO': 'n'}}]},
            'summary': {'started_ms': 0, 'ended_ms': 300000, 'selected_event': None},
            'books': books, 'settings': {'m': c.Index([meta(t) for t in range(0, 300001, 45000)])},
            'clusters': ['SYNTHETIC/day'], 'source_proof': {'synthetic': True}, 'record_count': 1,
            'actual_informative_events': 0}


def test_synthetic_campaign_retains_all_families_and_blocks_robustness(tmp_path, monkeypatch):
    monkeypatch.setattr(c, 'verify_inputs', lambda root, s: tmp_path)
    monkeypatch.setattr(c, 'load_window', lambda folder: fake_window())
    legacy = tmp_path / 'output/prediction-research/prediction-20261123T154855-bf1e648a/report.json'
    legacy.parent.mkdir(parents=True); legacy.write_text(json.dumps({'summaries': []}))
    result = c.compute(tmp_path, spec())
    assert len(result['trials']) == 16
    assert {x['family'] for x in result['trials']} == set(c.FAMILIES)
    assert result['summary']['robust_survivors'] == result['summary']['promotions'] == 0
    assert result['robustness_gate']['passed'] is False
    by_family = {x['family']: x for x in result['trials']}
    assert by_family['news_immediate']['status'] == 'blocked_data'
    assert by_family['book_imbalance']['status'] == 'rejected_on_this_sample'
    assert by_family['short_momentum']['status'] == 'no_opportunity_observed'
    for family in r.TAKER_FAMILIES:
        assert len(by_family[family]['variants_registered']) == 18


def test_absent_books_make_rule_blocked_not_rejected(tmp_path, monkeypatch):
    data = fake_window(); data['books'] = {}
    monkeypatch.setattr(c, 'verify_inputs', lambda root, s: tmp_path)
    monkeypatch.setattr(c, 'load_window', lambda folder: data)
    legacy = tmp_path / 'output/prediction-research/prediction-20261123T154855-bf1e648a/report.json'
    legacy.parent.mkdir(parents=True); legacy.write_text(json.dumps({'summaries': []}))
    result = c.compute(tmp_path, spec())
    assert all(x['status'] == 'blocked_data' for x in result['trials'] if x['family'] in r.TAKER_FAMILIES)


def test_immutable_run_reproduce_and_tamper_detection(tmp_path, monkeypatch):
    monkeypatch.setattr(c, 'verify_inputs', lambda root, s: tmp_path)
    result = {'summary': {'synthetic': True}, 'actual_fills': 0}
    monkeypatch.setattr(c, 'compute', lambda root, s: deepcopy(result))
    out = c.run(tmp_path, 'synthetic', spec())
    assert out['status'] == 'completed'
    assert c.reproduce(tmp_path, 'synthetic')['reproduced'] is True
    with pytest.raises(FileExistsError):
        c.run(tmp_path, 'synthetic', spec())
    report = tmp_path / c.POOL / 'synthetic/report.json'
    report.write_text('{}')
    with pytest.raises(ValueError, match='artifact changed'):
        c.inspect(tmp_path, 'synthetic')


def test_failed_attempt_is_sealed_and_not_reproduced(tmp_path, monkeypatch):
    monkeypatch.setattr(c, 'verify_inputs', lambda root, s: tmp_path)
    def fail(root, s):
        raise ValueError('synthetic failure')
    monkeypatch.setattr(c, 'compute', fail)
    out = c.run(tmp_path, 'failed', spec())
    assert out['status'] == 'failed'
    assert c.inspect(tmp_path, 'failed')['error'] == 'synthetic failure'
    with pytest.raises(ValueError, match='Completed'):
        c.reproduce(tmp_path, 'failed')


def test_read_bound_and_symlink_rejected(tmp_path):
    p = tmp_path / 'large'; p.write_bytes(b'12345')
    with pytest.raises(ValueError):
        c.read(p, 4)
    link = tmp_path / 'link'; link.symlink_to(p)
    with pytest.raises(ValueError):
        c.read(link)


def test_original_economic_spec_hash_is_unchanged():
    root = Path(__file__).resolve().parents[1] / 'research/strategy-campaign-20261129/screening'
    freeze = json.loads((root / 'SPEC_FREEZE.json').read_text())
    assert hashlib.sha256((root / 'spec.json').read_bytes()).hexdigest() == freeze['spec_sha256']


def test_source_budget_is_reserved_before_copying(monkeypatch):
    monkeypatch.setattr(c, 'RUN_CAP', c.REPORT_CAP + c.CONTROL_CAP + 1)
    with pytest.raises(ValueError, match='reservation'):
        c._source_bytes()
