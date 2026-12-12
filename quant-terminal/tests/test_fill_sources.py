import copy
import json

import pytest

from terminal.prediction_lab import fill_sources as source


def roster():
    condition = '0x' + 'a' * 64
    meta = {'condition_id': condition, 'market_id': '1', 'yes_asset_id': '11', 'no_asset_id': '12'}
    return {'tokens': {'11': meta, '12': meta}}


def frame(kind='last_trade_price'):
    return {'event_type': kind, 'market': '0x' + 'a' * 64, 'asset_id': '11',
            'timestamp': '1000', 'price': '.4', 'size': '30.5', 'side': 'SELL',
            'transaction_hash': 'same-transaction'}


def normalize(data):
    return source.normalize_ws_frame(data, selection=roster(), frame_id='frame-1',
        received={'wall_ns': 1100_000_000, 'monotonic_ns': 900_000_000}, source_sha256='hash')


def test_public_print_is_not_verified_aggressor_or_own_fill():
    books, trades = normalize(frame())
    assert not books and len(trades) == 1
    trade = trades[0]
    assert trade['valid'] and trade['size'] == '30.5'
    assert trade['side_raw'] == 'SELL'
    assert trade['aggressor_side'] == 'UNKNOWN'
    assert trade['side_semantics_verified'] is False
    assert trade['individual_maker_fills_observed'] is False
    assert trade['available_ms'] == 1101


def test_same_transaction_distinct_prints_are_not_collapsed():
    second = frame(); second['price'] = '.39'
    _, trades = normalize([frame(), second])
    result, duplicate_count = source.deduplicate_trades(trades)
    assert len(result) == 2 and duplicate_count == 0
    assert result[0]['id'] != result[1]['id']


def test_trade_dedup_conflict_is_not_silently_replaced():
    _, trades = normalize(frame())
    result, duplicates = source.deduplicate_trades(trades + copy.deepcopy(trades))
    assert len(result) == 1 and duplicates == 1
    conflict = copy.deepcopy(trades[0]); conflict['size'] = '31'
    with pytest.raises(ValueError, match='conflicting'):
        source.deduplicate_trades(trades + [conflict])


def test_print_repackaging_and_reconnect_cannot_duplicate_counted_volume():
    args = {'selection': roster(), 'received': {'wall_ns': 1100_000_000, 'monotonic_ns': 900_000_000},
            'source_sha256': 'raw-one'}
    _, scalar = source.normalize_ws_frame(frame(), frame_id='frame-a', **args)
    args['source_sha256'] = 'raw-two'; args['received']['wall_ns'] += 1000000
    other = frame(); other['price'] = '.39'
    _, batch = source.normalize_ws_frame([other, frame()], frame_id='frame-b', **args)
    assert scalar[0]['id'] == batch[1]['id']
    assert scalar[0]['wire_event_id'] != batch[1]['wire_event_id']
    seen = set(); first, a = source.novel_prints(scalar, seen)
    second, b = source.novel_prints(batch, seen)
    assert len(first) == len(second) == 1 and a == 0 and b == 1
    assert first[0]['transaction_hash'] == second[0]['transaction_hash']
    assert first[0]['id'] != second[0]['id']


def test_fingerprint_numeric_canonicalization_is_exact_and_bounded():
    assert source._canonical_decimal('0.50') == source._canonical_decimal('5e-1')
    assert source._canonical_decimal('10.0') == source._canonical_decimal('10')
    assert source._canonical_decimal('1e1000000') == source._canonical_decimal('10e999999')
    assert len(str(source._canonical_decimal('1e1000000'))) < 30
    assert source._canonical_decimal('0.5000000000000000000000000000000001') != source._canonical_decimal('0.5')
    assert source._canonical_decimal('-0.00') == source._canonical_decimal('0')


@pytest.mark.parametrize('key,value', [('size', None), ('size', 'NaN'), ('size', '-2'),
                                     ('price', '1.1'), ('side', 'UNKNOWN'), ('timestamp', '9000')])
def test_missing_or_invalid_trade_evidence_does_not_supply_volume(key, value):
    data = frame(); data[key] = value
    if key == 'timestamp':
        with pytest.raises(ValueError, match='future'):
            normalize(data)
    else:
        _, trades = normalize(data)
        assert trades[0]['valid'] is False


def test_price_change_is_absolute_depth_not_trade_volume():
    raw = {'event_type': 'price_change', 'market': '0x' + 'a' * 64, 'timestamp': '1000',
           'price_changes': [{'asset_id': '11', 'side': 'BUY', 'price': '.4', 'size': '0'},
                             {'asset_id': '12', 'side': 'SELL', 'price': '.6', 'size': '0'}]}
    books, trades = normalize(raw)
    assert len(books) == 2 and trades == []
    assert all(x['update_semantics'] == 'absolute_level_size_not_trade_volume' for x in books)


def test_wrong_token_condition_and_unknown_messages_fail_closed():
    raw = frame(); raw['asset_id'] = 'not-subscribed'
    with pytest.raises(ValueError, match='unsubscribed'):
        normalize(raw)
    raw = frame(); raw['market'] = '0x' + 'b' * 64
    with pytest.raises(ValueError, match='mismatch'):
        normalize(raw)
    raw = frame('user_order')
    with pytest.raises(ValueError, match='unknown'):
        normalize(raw)


def test_trade_mirror_cannot_fabricate_another_print():
    row = {'market_id': 'm', 'token_id': '11', 'side': 'SELL', 'price': '.4',
           'size': '100', 'exchange_ms': 1000, 'derived_mirror': True}
    parsed = source.trade_observation(row, event_id='x', received_ms=1100, available_ms=1101,
                                     source_sha256='h', clock_mode='archive_receipt_derived')
    assert not parsed['valid'] and 'mirror' in parsed['error']


def test_invalid_capture_bounds_refuse_before_writing(tmp_path):
    with pytest.raises(ValueError, match='bounded'):
        source.capture(tmp_path / 'bad', {}, {'duration_seconds': 999999})
    assert not (tmp_path / 'bad').exists()


def test_archive_preserves_warmup_and_quote_depth_ages(tmp_path, monkeypatch):
    records, timeline = [], []
    for index in range(3):
        anchor = 10_000_000 + index * 10_000_000
        event = {'id': 'event-' + str(index), 'release_epoch_ms': anchor,
                 'source_sha256': 's' + str(index), 'source_url': 'https://example.invalid',
                 'declared_time_precision_seconds': 60, 'markets': []}
        for j in range(7):
            n = index * 7 + j; condition = '0x' + format(n + 1, '064x')
            yes, no = str(n * 2 + 1), str(n * 2 + 2)
            event['markets'].append({'condition_id': condition, 'market_id': str(n),
                                     'token_yes': yes, 'token_no': no, 'question': 'fixture'})
            # Full book is older than the exported window. A fresh BBA cannot
            # make its depth recent. The old snapshot is still required warmup.
            for token in (yes, no):
                for seq, (kind, age) in enumerate([('book', 120000), ('best_bid_ask', 61000)]):
                    at = anchor - age
                    timeline.append({'id': f'{n}:{token}:{seq}', 'market_id': condition,
                        'token_id': token, 'event_type': kind, 'received_ms': at,
                        'available_ms': at + 1, 'exchange_ms': at, 'sequence': seq,
                        'row_ordinal': seq, 'source_witness': 'p', 'hour': '2026-11-27/10',
                        'bids': [['.4', '100']], 'asks': [['.6', '100']],
                        'best_bid': '.4', 'best_ask': '.6', 'derived_mirror': False})
        records.append(event)
        first_market = event['markets'][0]
        timeline.append({'id': f'trade-{index}', 'market_id': first_market['condition_id'],
            'token_id': first_market['token_yes'], 'event_type': 'last_trade_price',
            'received_ms': anchor + 1234, 'available_ms': anchor + 1235,
            'exchange_ms': anchor + 1234, 'sequence': 5, 'row_ordinal': 5,
            'source_witness': 'p', 'hour': '2026-11-27/10', 'price': '.4', 'size': '20',
            'side': 'SELL', 'derived_mirror': False})
    roster_file = tmp_path / 'roster.json'; roster_file.write_text(json.dumps({'events': records}))
    bundle = tmp_path / 'bundle'; bundle.mkdir(); (bundle / 'bundle.json').write_text('{}')
    monkeypatch.setattr(source.pendulum, 'load_bundle_events', lambda *a, **k: {'events': timeline, 'quality': {}})
    seen_cutoffs = []
    replay = source.pendulum.replay_cutoffs
    def recording_replay(rows, cutoffs, **kwargs):
        seen_cutoffs.append(set(cutoffs))
        return replay(rows, cutoffs, **kwargs)
    monkeypatch.setattr(source.pendulum, 'replay_cutoffs', recording_replay)
    output = source.load_archive_capture(bundle, roster_file)
    first = min(output['observations'], key=lambda r: r['sampled_at_ms'])
    assert first['quote_received_ms'] == 10_000_000 - 61000
    assert first['depth_received_ms'] == 10_000_000 - 120000
    assert first['bids'] == [['0.4', '100']]
    assert not first['valid']
    assert first['available_ms'] == first['sampled_at_ms'] + 1
    assert first['invalidity_available_ms'] == first['sampled_at_ms']
    assert first['quote_received_ms'] < first['invalidity_available_ms']
    assert output['full_prior_hours_used_for_warmup']
    assert all(m['fee_model']['known'] is False for m in output['markets'])
    assert {10_001_234, 10_001_235, 10_002_235, 10_006_235, 10_011_235,
            10_031_235, 10_061_235} <= seen_cutoffs[0]
    assert len(output['trades']) == 3
