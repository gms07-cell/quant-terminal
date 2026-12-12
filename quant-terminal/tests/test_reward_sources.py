import copy
import json
from pathlib import Path
import time

import pytest

from terminal.prediction_lab.reward_sources import (
    POLY, GAMMA, KALSHI, USDC, allowed_request, audit_match, normalize_settings,
    normalize_poly_book, normalize_kalshi_book, capture, load_capture, sha256,
)

CONDITION = '0x' + 'a' * 64


def receipt(body=b'{}', at=1795800000000):
    return {'requested_at': {'wall_ns': (at - 100) * 1_000_000, 'monotonic_ns': 1000000000},
            'received_at': {'wall_ns': at * 1_000_000, 'monotonic_ns': 1100000000},
            'duration_ms': 100, 'body_sha256': sha256(body), 'error': None}


def settings():
    return {'clobRewards': [{'startDate': '2026-11-01', 'endDate': '2026-12-01',
                            'rewardsDailyRate': 50, 'assetAddress': USDC}],
            'rewardsMinSize': 20, 'rewardsMaxSpread': 3.5,
            'acceptingOrders': True, 'active': True, 'closed': False,
            'feesEnabled': True, 'feeSchedule': {'rate': .01, 'exponent': 1, 'takerOnly': True}}


def selection():
    return {'markets': [{'id': '1', 'condition_id': CONDITION, 'slug': 'test-market',
                         'tokens': {'YES': '123', 'NO': '456'},
                         'reward_settings': {'min_age_ms': 0},
                         'hedge_match': {'status': 'approximate', 'market_id': 'KXFED-TEST'}}]}


@pytest.mark.parametrize('method,url,payload', [
    ('POST', POLY + '/order', {'token_id': '123'}),
    ('DELETE', POLY + '/books', None),
    ('GET', POLY + '/rewards/user/total', None),
    ('GET', KALSHI + '/portfolio/balance', None),
    ('GET', 'https://evil.example/markets/A/orderbook', None),
    ('GET', KALSHI + '/markets/A/orderbook?depth=100&api_key=secret', None),
    ('GET', KALSHI + '/markets/A/orderbook?depth=100&depth=20', None),
    ('POST', POLY + '/books', [{'token_id': '123'}, {'token_id': '123'}]),
    ('POST', POLY + '/books', [{'token_id': '123', 'price': .2}]),
    ('GET', GAMMA + '/markets/slug/../../order', None),
])
def test_allowlist_rejects_nonpublic_and_mutating_calls(method, url, payload):
    assert not allowed_request(method, url, payload)


def test_allowlist_admits_only_required_data_calls():
    assert allowed_request('POST', POLY + '/books', [{'token_id': '123'}])
    assert allowed_request('GET', GAMMA + '/markets/slug/test-market')
    assert allowed_request('GET', KALSHI + '/markets/KXFED-TEST/orderbook?depth=100')


def test_active_rewards_dates_assets_and_fee_units():
    result = normalize_settings(settings(), 1795800000000)
    assert result['rate_per_day'] == 50
    assert result['max_spread_cents'] == 3.5
    assert result['fee_model']['rate'] == .01
    assert result['min_age_ms'] is None
    assert normalize_settings(settings(), 1800000000000)['rate_per_day'] == 0
    assert normalize_settings(settings(), 1700000000000)['active'] is False
    bad = settings(); bad['clobRewards'][0]['assetAddress'] = 'other-token'
    with pytest.raises(ValueError, match='denomination'):
        normalize_settings(bad, 1795800000000)


def test_unknown_fee_does_not_become_zero():
    data = settings(); data.pop('feeSchedule'); data['takerBaseFee'] = 1000
    result = normalize_settings(data, 1795800000000)
    assert result['fee_model']['known'] is False
    assert 'rate' not in result['fee_model']


def test_pause_gate_and_open_ended_allocation_are_explicit():
    data = settings(); data['clobRewards'][0]['endDate'] = None
    out = normalize_settings(data, 1795800000000)
    assert out['open_ended_allocation'] is True
    assert isinstance(out['active_to_ms'], int)
    data['acceptingOrders'] = False
    assert normalize_settings(data, 1795800000000)['valid'] is False


def test_rule_comparison_never_promotes_titles_to_exact():
    assert audit_match({}, {})['status'] == 'unverified'
    mismatch = audit_match({'predicate': '>=25'}, {'predicate': '>25'})
    assert mismatch['status'] == 'approximate'
    assert mismatch['mismatches'][0]['field'] == 'predicate'
    assert not mismatch['eligible_exact_hedge']


def poly_book(token='123'):
    return {'asset_id': token, 'market': CONDITION, 'bids': [{'price': '.45', 'size': '100'}],
            'asks': [{'price': '.55', 'size': '60'}], 'tick_size': '.01', 'min_order_size': '5',
            'timestamp': '1795800000000'}


def test_poly_identity_crossing_and_timestamp_fail_closed():
    m = selection()['markets'][0]
    assert normalize_poly_book(poly_book(), receipt(), m, '123')['valid']
    bad = poly_book(); bad['market'] = '0x' + 'b' * 64
    assert not normalize_poly_book(bad, receipt(), m, '123')['valid']
    bad = poly_book(); bad['asks'][0]['price'] = '.4'
    assert not normalize_poly_book(bad, receipt(), m, '123')['valid']
    bad = poly_book(); bad['timestamp'] = '1995800000000'
    assert not normalize_poly_book(bad, receipt(), m, '123')['valid']


def test_kalshi_asks_come_from_opposite_bids_preserving_fractional_size():
    result = normalize_kalshi_book({'orderbook_fp': {'yes_dollars': [['.4', '1.25']],
                                                  'no_dollars': [['.55', '30.5']]}}, receipt(), 'TEST')
    assert result[0]['bids'] == [[.4, 1.25]]
    assert result[0]['asks'] == [[.45, 30.5]]
    assert result[1]['asks'] == [[.6, 1.25]]
    assert result[0]['exchange_ms'] is None
    crossed = normalize_kalshi_book({'orderbook_fp': {'yes_dollars': [['.6', '1']],
                                                   'no_dollars': [['.5', '1']]}}, receipt(), 'TEST')
    assert all(not r['valid'] for r in crossed)


class Clock:
    def __init__(self): self.now = 0
    def monotonic(self): return self.now
    def sleep(self, seconds): self.now += seconds


class FakeClient:
    calls = []
    def close(self): pass
    def request(self, name, method, url, payload=None):
        assert allowed_request(method, url, payload)
        self.calls.append((method, url))
        if url == POLY + '/books':
            data = [poly_book(x['token_id']) for x in payload]
        elif url.startswith(GAMMA):
            data = settings(); data['conditionId'] = CONDITION
        else:
            data = {'orderbook_fp': {'yes_dollars': [['.4', '50']], 'no_dollars': [['.5', '40']]}}
        body = json.dumps(data).encode()
        rec = receipt(body); rec.update(name=name, method=method, url=url)
        rec['received_at'] = {'wall_ns': time.time_ns(), 'monotonic_ns': time.monotonic_ns()}
        rec['requested_at'] = {k: v - 100_000_000 for k, v in rec['received_at'].items()}
        return {'receipt': rec, 'body': body, 'data': data, 'error': None}


def test_capture_fixed_cadence_and_hash_verified_load(tmp_path):
    path = tmp_path / 'tape'
    manifest = capture(path, selection(), {'duration_seconds': 300, 'max_bytes': 3_000_000},
                       client_factory=FakeClient, clock=Clock())
    assert manifest['status'] == 'completed'
    assert manifest['cycle_count'] == 150
    assert manifest['settings_count'] == 10
    assert manifest['observation_count'] == 600
    loaded = load_capture(path)
    assert loaded['start_ms'] == manifest['started_ms']
    assert len(loaded['settings_history']) == 10
    assert all(row['valid'] for row in loaded['observations'])
    assert manifest['ended_ms'] <= manifest['started_ms'] + 300_000
    assert manifest['actual_ended_ms'] >= manifest['ended_ms']
    raw_path = next((path / 'raw').glob('*.bin'))
    raw_path.write_bytes(raw_path.read_bytes() + b'corrupt')
    with pytest.raises(ValueError, match='hash mismatch'):
        load_capture(path)


def test_storage_limit_retains_failed_manifest_and_no_overwrite(tmp_path):
    class Large(FakeClient):
        def request(self, *args):
            result = super().request(*args)
            result['body'] = b' ' * 600000
            result['receipt']['body_sha256'] = sha256(result['body'])
            return result
    path = tmp_path / 'tape'
    result = capture(path, selection(), {'duration_seconds': 300, 'max_bytes': 1_000_000},
                     client_factory=Large, clock=Clock())
    assert result['status'] == 'failed'
    assert 'storage limit' in result['error']
    assert sum(x.stat().st_size for x in path.rglob('*') if x.is_file()) < 1_000_000
    with pytest.raises(ValueError, match='must not exist'):
        capture(path, selection(), {'duration_seconds': 300}, client_factory=FakeClient, clock=Clock())


def test_external_exact_and_oversized_runs_refused_before_writes(tmp_path):
    plan = selection(); plan['markets'][0]['hedge_match']['status'] = 'exact'
    with pytest.raises(ValueError, match='externally verified'):
        capture(tmp_path / 'nope', plan, {})
    with pytest.raises(ValueError, match='duration'):
        capture(tmp_path / 'nope', selection(), {'duration_seconds': 10000})
    assert not (tmp_path / 'nope').exists()
