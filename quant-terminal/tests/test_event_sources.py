import copy
import gzip
import json

import pytest

from terminal.prediction_lab import event_sources as src
from terminal.prediction_lab import event_capture as cap


def market():
    return {'id': 'c', 'condition_id': 'c', 'gamma_market_id': '1', 'slug': 'test',
            'version': 'v2', 'tokens': {'YES': '11', 'NO': '12'},
            'outcome_labels': {'YES': 'Up', 'NO': 'Down'}}


def metadata():
    return {'conditionId': 'c', 'version': 'v2', 'active': True, 'closed': False,
            'acceptingOrders': True, 'enableOrderBook': True, 'positionIds': '["11","12"]',
            'outcomes': '["Up","Down"]', 'feesEnabled': True, 'feeSchedule': {}}


def test_empty_fees_and_relabelled_tokens_are_not_verified():
    result = src.validate_market(metadata(), market())
    assert not result['fee_known']
    changed = metadata(); changed['outcomes'] = '["Down","Up"]'
    with pytest.raises(ValueError, match='meaning'):
        src.validate_market(changed, market())
    changed = metadata(); changed['acceptingOrders'] = False
    with pytest.raises(ValueError, match='active'):
        src.validate_market(changed, market())


def test_readonly_rpc_allowlist_has_no_transaction_submission():
    payload = {'jsonrpc': '2.0', 'id': 1, 'method': 'eth_sendRawTransaction', 'params': ['0xabc']}
    assert not src.allowed('POST', src.RPC_URLS[0], payload)
    payload.update(method='eth_chainId', params=[])
    assert src.allowed('POST', src.RPC_URLS[0], payload)
    assert not src.allowed('POST', 'https://evil.invalid', payload)
    assert not src.allowed('GET', 'https://api.weather.gov/gridpoints/OKX/37,46/forecast/hourly?api_key=x')


def test_native_price_batch_and_snapshot_request_provenance():
    selection = {'markets': [market()]}; prior = set()
    common = dict(selection=selection, frame_id='connection:1:hash', received={'wall_ns': 1002_000_000,
        'monotonic_ns': 1002_000_000}, source_sha256='a'*64, connection_id='connection',
        sequence=1, subscription_started_ms=1000, prior_depth_tokens=prior)
    books, trades = src.normalize_ws_frame({'event_type': 'book', 'market': 'c', 'asset_id': '11',
        'timestamp': '1001', 'bids': [{'price': '.4', 'size': '10'}],
        'asks': [{'price': '.6', 'size': '20'}]}, **common)
    assert books[0]['fresh_subscription_snapshot'] and not trades
    books2, _ = src.normalize_ws_frame({'event_type': 'price_change', 'market': 'c', 'timestamp': '1001',
        'price_changes': [{'asset_id': '11', 'price': '.4', 'size': '9', 'side': 'BUY'},
                          {'asset_id': '12', 'price': '.6', 'size': '9', 'side': 'SELL'}]}, **common)
    assert [x['batch_index'] for x in books2] == [0, 1]
    assert all(x['batch_size'] == 2 and x['native_frame_known'] for x in books2)
    late, _ = src.normalize_ws_frame({'event_type': 'book', 'market': 'c', 'asset_id': '12',
        'timestamp': '1000', 'bids': [], 'asks': []}, **common)
    assert not late[0]['fresh_subscription_snapshot']  # Earlier delta forbids a special reset.


def test_fixed_scheduled_window_is_pending_missed_or_armed():
    event = {'id': 'jobs', 'schedule_verified': True, 'scheduled_release_ms': 1_000_000}
    assert cap.window_plan(event, {}, now_ms=0)['status'] == 'pending'
    plan = cap.window_plan(event, {}, now_ms=200_000)
    assert plan['status'] == 'armed' and plan['window_start_ms'] == 100_000
    assert plan['window_end_ms'] == 2_800_000
    assert cap.window_plan(event, {}, now_ms=2_800_000)['status'] == 'missed'
    with pytest.raises(ValueError, match='verified'):
        cap.window_plan({'id': 'x'}, {}, now_ms=0)


def test_resume_cannot_extend_original_deadline(tmp_path):
    event = {'id': 'canary', 'markets': []}
    prior = {'schema': 'event-window-capture-v1', 'mode': 'operational_canary',
             'event_id': 'canary', 'selection_sha256': src.digest(src.encode(event)),
             'started_ms': 1000, 'actual_ended_ms': 4000, 'window_start_ms': 1000, 'window_end_ms': 61000}
    p = tmp_path / 'manifest.json'; p.write_text(json.dumps(prior))
    plan = cap.window_plan(event, {'mode': 'operational_canary', 'duration_seconds': 900,
                                  'resume_manifest': str(p)}, now_ms=10000)
    assert plan['window_end_ms'] == 61000
    assert plan['resume_gap']['start_ms'] == 4000
    assert plan['remaining_ms'] == 51000


def test_storage_limit_is_enforced_before_overwrite(tmp_path):
    writer = cap.Writer(tmp_path / 'tape', limit=cap.RESERVE + 10)
    writer.put('small', b'1234567890')
    with pytest.raises(ValueError, match='storage'):
        writer.put('overflow', b'1')
    assert not (writer.root / 'overflow').exists()
    with pytest.raises(ValueError, match='immutable'):
        cap.Writer(writer.root)


def test_unique_exchange_logs_keep_chain_context_and_never_guess_abi():
    tx = '0x' + 'a'*64; block = '0x' + 'b'*64; address = next(iter(src.EXCHANGES))
    log = {'address': address, 'transactionHash': tx, 'blockHash': block,
           'blockNumber': '0x10', 'logIndex': '0x1', 'topics': [], 'data': '0x'}
    receipt = {'status': '0x1', 'transactionHash': tx, 'blockHash': block,
               'blockNumber': '0x10', 'logs': [log, {**log, 'logIndex': '0x2'}]}
    result = src.classify_receipt(receipt, tx)
    assert len({x['id'] for x in result['exchange_logs']}) == 2
    assert all(x['chain_id'] == 137 and x['id'].startswith('137:') for x in result['exchange_logs'])
    assert not result['direction_verified']
    bad = copy.deepcopy(receipt); bad['logs'][0]['blockHash'] = '0x' + 'c'*64
    with pytest.raises(ValueError, match='block'):
        src.classify_receipt(bad, tx)


def test_schedule_candidates_never_count_as_usable_tapes(tmp_path):
    row = {'id': 'jobs', 'family': 'jobs', 'scheduled_release_ms': 1000000,
           'schedule_source_url': 'https://www.bls.gov/schedule/2026/12_sched.htm',
           'schedule_source_sha256': 'a'*64}
    result = src.build_schedule_roster(tmp_path / 'roster.json', {'events': [row]})
    assert result['usable_windows_verified'] == 0
    assert result['events'][0]['usable_window_verified'] is False
    with pytest.raises(ValueError, match='duplicate'):
        src.build_schedule_roster(tmp_path / 'bad.json', {'events': [row, row]})


def test_chunked_gzip_preserves_exact_rows_and_budget(tmp_path):
    writer = cap.Writer(tmp_path / 'gzip', compress_jsonl=True)
    expected = []
    for i in range(2000):
        row = {'frame_id': str(i), 'raw_text': 'immutable-message-'*20, 'clock': i}
        expected.append(row); writer.row('ws-frames.jsonl', row)
    writer.close()
    raw = (writer.root / 'ws-frames.jsonl.gz').read_bytes()
    item = writer.logical_metadata('ws-frames.jsonl.gz')
    decoded = [json.loads(line) for line in cap._logical_rows(raw, item, cap.MAX_DECODED)]
    assert decoded == expected and writer.decoded_used == item['decoded_bytes']
    assert writer.used == len(raw) and writer.used < writer.decoded_used / 4


@pytest.mark.parametrize('change', ['truncated', 'crc', 'duplicate', 'size', 'hash', 'rows'])
def test_gzip_invalid_evidence_fails_closed(tmp_path, change):
    writer = cap.Writer(tmp_path / 'gzip', compress_jsonl=True)
    writer.row('trades.jsonl', {'id': 'one', 'price': '.5'}); writer.close()
    raw = (writer.root / 'trades.jsonl.gz').read_bytes()
    item = writer.logical_metadata('trades.jsonl.gz')
    if change == 'truncated': raw = raw[:-1]
    elif change == 'crc': raw = raw[:-8] + bytes([raw[-8] ^ 1]) + raw[-7:]
    elif change == 'duplicate': raw += raw
    elif change == 'size': item['decoded_bytes'] -= 1
    elif change == 'hash': item['decoded_sha256'] = '0'*64
    elif change == 'rows': item['rows'] += 1
    with pytest.raises(ValueError):
        list(cap._logical_rows(raw, item, cap.MAX_DECODED))


def test_decoded_limit_admission_preserves_prior_accepted_rows(tmp_path):
    raw = src.encode({'data': 'x'*1000}) + b'\n'
    writer = cap.Writer(tmp_path / 'gzip', compress_jsonl=True,
                        decoded_limit=cap.RESERVE + len(raw))
    writer.row('events.jsonl', {'data': 'x'*1000})
    with pytest.raises(ValueError, match='decoded'):
        writer.row('events.jsonl', {'data': 'x'*1000})
    writer.close()
    item = writer.logical_metadata('events.jsonl.gz')
    assert item['rows'] == 1
    assert gzip.decompress((writer.root / 'events.jsonl.gz').read_bytes()) == raw
    with pytest.raises(ValueError, match='decoded'):
        list(cap._logical_rows((writer.root / 'events.jsonl.gz').read_bytes(), item, len(raw)-1))


def test_physical_limit_reserves_unflushed_rows(tmp_path):
    writer = cap.Writer(tmp_path / 'gzip', limit=cap.RESERVE + 1000, compress_jsonl=True)
    writer.row('a.jsonl', {'id': 1})
    with pytest.raises(ValueError, match='storage'):
        writer.put('too-large', b'x'*1000)
    writer.close()
    assert gzip.decompress((writer.root / 'a.jsonl.gz').read_bytes()) == b'{"id":1}\n'


@pytest.mark.parametrize('compressed', [False, True])
def test_capture_loader_keeps_failed_status_and_supports_both_formats(tmp_path, compressed):
    writer = cap.Writer(tmp_path / 'tape', compress_jsonl=compressed)
    selection = {'id': 'failed-segment', 'markets': []}
    raw_selection = src.encode(selection); writer.put('selection.json', raw_selection)
    writer.row('book-events.jsonl', {'id': 'book', 'received_ms': 10})
    writer.row('ws-frames.jsonl', {'raw_text': 'not parsed as JSON payload by loader'})
    writer.close()
    manifest = {'schema': 'event-window-capture-v2' if compressed else 'event-window-capture-v1',
        'selection_sha256': src.digest(raw_selection), 'status': 'failed', 'started_ms': 1, 'ended_ms': 11,
        'decoded_bytes_before_manifest': writer.decoded_used,
        'files': [{'path': str(p.relative_to(writer.root)), 'bytes': p.stat().st_size,
                   'sha256': src.digest(p.read_bytes()), **writer.logical_metadata(str(p.relative_to(writer.root)))}
                  for p in writer.root.rglob('*') if p.is_file()]}
    writer.put('manifest.json', src.encode(manifest), control=True)
    loaded = cap.load_capture(writer.root)
    assert loaded['manifest']['status'] == 'failed'
    assert loaded['book_events'] == [{'id': 'book', 'received_ms': 10}]
    assert loaded['usable_announcement_windows'] == 0
    (writer.root / 'undeclared').write_bytes(b'not allowed')
    with pytest.raises(ValueError, match='roster'):
        cap.load_capture(writer.root)
