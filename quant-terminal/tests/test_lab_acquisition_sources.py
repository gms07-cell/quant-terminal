from copy import deepcopy
from io import BytesIO
import json
from pathlib import Path

import pytest

from terminal.prediction_lab import acquisition_sources as A

FIXTURES = Path(__file__).resolve().parents[1] / 'research/prediction-lab-reliability-20261127/sources'


def forecast():
    return json.loads((FIXTURES / 'forecast.body').read_text())


def event():
    return json.loads((FIXTURES / 'metadata-28.body').read_text())


def roster():
    return A.select_markets(event(), '2026-11-28', '54')


def books():
    return [{'asset_id': token, 'market': meta['condition_id'], 'tick_size': meta['tick_size'],
             'min_order_size': meta['min_order_size'], 'bids': [{'price': '.40', 'size': '8'}],
             'asks': [{'price': '.60', 'size': '9'}], 'timestamp': '1795795200000', 'hash': 'fixture'}
            for token, meta in roster()['tokens'].items()]


def test_real_retained_source_complete_days_and_partial_day():
    parsed = A.parse_forecast(forecast(), '2026-11-27T16:21:52.999999Z')
    assert parsed['forecast_high_f_by_date']['2026-11-28'] == '54'
    assert '2026-11-27' not in parsed['complete_dates']
    assert len(parsed['target_vectors']['2026-11-28']) == 24
    assert parsed['generated_at'] == '2026-11-27T15:45:20+00:00'
    assert parsed['global_first_publication_verified'] is False


@pytest.mark.parametrize('mutation', ['duplicate', 'gap', 'future', 'wrong_grid', 'nonfinite', 'unknown_unit'])
def test_forecast_rejects_bad_source(mutation):
    value = forecast()
    if mutation == 'duplicate': value['properties']['periods'].append(deepcopy(value['properties']['periods'][0]))
    if mutation == 'gap': value['properties']['periods'].pop(4)
    if mutation == 'future': value['properties']['generatedAt'] = '2030-01-01T00:00:00Z'
    if mutation == 'wrong_grid': value['geometry']['coordinates'] = [[[0, 0], [0, 1], [1, 1], [1, 0], [0, 0]]]
    if mutation == 'nonfinite': value['properties']['periods'][0]['temperature'] = 'NaN'
    if mutation == 'unknown_unit': value['properties']['periods'][0]['temperatureUnit'] = 'K'
    with pytest.raises(ValueError): A.parse_forecast(value, '2026-11-27T16:30:00Z')


def test_baseline_revisions_and_rollbacks_never_become_signal():
    original = A.parse_forecast(forecast())
    assert A.classify_forecast(None, original)['classification'] == 'baseline'
    assert A.classify_forecast(original, original)['classification'] == 'unchanged'
    revised = {**original, 'forecast_sha256': 'changed'}
    assert A.classify_forecast(original, revised)['classification'] == 'same_generation_revision'
    rollback = {**original, 'generated_at': '2026-11-27T14:45:20Z'}
    assert A.classify_forecast(original, rollback)['classification'] == 'generation_rollback'
    later = deepcopy(original); later['generated_at'] = '2026-11-27T16:00:00Z'
    later['target_vectors']['2026-11-28'][0] = '50'
    result = A.classify_forecast(original, later, '2026-11-28')
    assert result['new_source_generation'] and result['target_vector_changed']
    assert result['signal_eligible'] is False
    later['issued_at'] = '2026-11-26T09:00:00Z'
    assert A.classify_forecast(original, later)['classification'] == 'issuance_rollback'
    assert not A.classify_forecast(original, later)['new_source_generation']


def test_target_switch_is_new_york_midnight():
    assert A.target_date('2026-11-28T04:59:59Z') == '2026-11-28'
    assert A.target_date('2026-11-28T05:00:00Z') == '2026-11-29'


def test_roster_deterministic_price_independent_and_correct_v2_ids():
    first = roster(); value = event()
    value['markets'].reverse()
    for row in value['markets']:
        row['outcomePrices'] = '["0.99", "0.01"]'
    second = A.select_markets(value, '2026-11-28', '54')
    assert first == second
    assert [m['bucket'] for m in first['selected_markets']] == ['52-53°F', '54-55°F', '56-57°F']
    assert len(first['tokens']) == 6
    assert all(m['min_order_size_unit'] == 'USDC' for m in first['tokens'].values())
    assert all(m['fee']['rate'] == '0.01' for m in first['tokens'].values())


@pytest.mark.parametrize('mutation', ['identity', 'rules', 'unknown_protocol', 'legacy_conflict', 'closed', 'fee', 'partition', 'date', 'question', 'risk'])
def test_roster_rejects_ambiguous_or_changed_contracts(mutation):
    value = event()
    if mutation == 'identity': value['markets'][1]['positionIds'] = value['markets'][0]['positionIds']
    if mutation == 'rules': value['description'] += '\nChanged settlement exception.'
    if mutation == 'unknown_protocol': value['version'] = 'v3'
    if mutation == 'legacy_conflict': value['markets'][0]['clobTokenIds'] = '["1", "2"]'
    if mutation == 'closed': value['closed'] = True
    if mutation == 'fee': value['markets'][0]['feeSchedule']['rate'] = None
    if mutation == 'partition': value['markets'][2]['groupItemTitle'] = '47-48°F'
    if mutation == 'date': value['eventDate'] = '2026-11-29'
    if mutation == 'question': value['markets'][0]['question'] = 'Another event?'
    if mutation == 'risk': value['negRiskAugmented'] = None
    with pytest.raises(ValueError): A.select_markets(value, '2026-11-28', '54')


def test_refresh_allows_new_fees_but_rejects_rules_and_reselection():
    original = roster(); fresh = deepcopy(original)
    for m in fresh['tokens'].values():
        m['fee']['rate'] = '.02'; m['tick_size'] = '.001'
    assert A.validate_refresh(original, fresh) == fresh
    token = next(iter(fresh['tokens']))
    fresh['tokens'][token]['rules_sha256'] = 'changed'
    with pytest.raises(ValueError): A.validate_refresh(original, fresh)
    with pytest.raises(ValueError): A.validate_refresh(original, A.select_markets(event(), '2026-11-28', '60'))


def test_book_empty_sides_remain_structurally_valid_without_liquidity():
    value = books(); value[0]['bids'] = []; value[0]['asks'] = []
    rows = A.validate_books(value, roster()['tokens'])
    empty = next(row for row in rows if row['token_id'] == value[0]['asset_id'])
    assert empty['valid'] and empty['liquidity_state'] == 'empty'
    assert empty['bids'] == empty['asks'] == []
    assert empty['continuity_known'] is False and empty['executable_fill_verified'] is False


@pytest.mark.parametrize('mutation', ['missing', 'duplicate', 'unknown'])
def test_batch_cannot_silently_omit_or_substitute_assets(mutation):
    value = books()
    if mutation == 'missing': value.pop()
    if mutation == 'duplicate': value[0] = deepcopy(value[1])
    if mutation == 'unknown': value[0]['asset_id'] = '123'
    with pytest.raises(ValueError): A.validate_books(value, roster()['tokens'])


@pytest.mark.parametrize('mutation', ['condition', 'tick', 'duplicate_price', 'nonfinite', 'crossed', 'negative_size'])
def test_book_errors_are_explicit_invalid_rows(mutation):
    value = books()
    if mutation == 'condition': value[0]['market'] = 'wrong'
    if mutation == 'tick': value[0]['tick_size'] = '.1'
    if mutation == 'duplicate_price': value[0]['bids'] *= 2
    if mutation == 'nonfinite': value[0]['bids'][0]['price'] = 'NaN'
    if mutation == 'crossed': value[0]['bids'][0]['price'] = '.80'
    if mutation == 'negative_size': value[0]['bids'][0]['size'] = '-2'
    rows = A.validate_books(value, roster()['tokens'])
    failed = next(row for row in rows if row['token_id'] == value[0]['asset_id'])
    assert failed['valid'] is False and failed['invalid_reasons']
    assert sum(row['valid'] for row in rows) == 5


class Raw(BytesIO):
    def read(self, count, decode_content=False):
        assert decode_content is False
        return super().read(count)


class Response:
    status_code = 200
    headers = {'Date': 'Fri, 27 Nov 2026 16:00:00 GMT'}
    def __init__(self, body): self.raw = Raw(body)
    def __enter__(self): return self
    def __exit__(self, *args): pass


class Session:
    def __init__(self, body): self.body = body; self.calls = []
    def request(self, *args, **kwargs): self.calls.append((args, kwargs)); return Response(self.body)
    def close(self): pass


def test_network_receipt_preserves_raw_bytes_and_separate_clocks():
    session = Session(b'{"a":1}')
    result = A.PublicClient(session=session).request('source', 'GET', A.FORECAST_URL)
    assert result['body'] == b'{"a":1}' and result['error'] is None
    r = result['receipt']
    assert r['requested_at']['monotonic_ns'] <= r['received_at']['monotonic_ns'] <= r['parsed_at']['monotonic_ns']
    assert r['headers']['Date'] != r['received_at']['utc']
    assert session.trust_env is False
    assert session.calls[0][1]['allow_redirects'] is False


@pytest.mark.parametrize('body', [b'{"a":1,"a":2}', b'{"a":NaN}', b'123456789012345678901'])
def test_network_body_bound_and_ambiguous_json_fail_closed(body):
    result = A.PublicClient(session=Session(body), max_bytes=20).request('source', 'GET', A.FORECAST_URL)
    assert result['error']


@pytest.mark.parametrize('method,url,payload', [
    ('POST', 'https://clob.polymarket.com/order', {}),
    ('GET', 'http://api.weather.gov/gridpoints/OKX/37,46/forecast/hourly', None),
    ('GET', A.FORECAST_URL + '?secret=x', None),
    ('POST', A.BOOKS_URL, [{'token_id': '1', 'side': 'BUY'}]),
])
def test_non_observation_requests_rejected_before_network(method, url, payload):
    session = Session(b'{}')
    with pytest.raises(ValueError): A.PublicClient(session=session).request('bad', method, url, payload)
    assert session.calls == []
