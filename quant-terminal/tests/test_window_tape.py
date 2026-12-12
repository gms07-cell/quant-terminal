"""Storage invariants for immutable full-window evidence; no network or trades."""
import hashlib
import json
import time

import pytest

from terminal.prediction_lab import window_tape as tape


def writer(tmp_path,**limits):
    return tape.WindowTapeWriter(tmp_path/'tape',metadata={'test':True},
        deadline_ms=time.time_ns()//1_000_000+60_000,limits=limits or None)


def test_rotation_preserves_global_order_and_recorded_clocks(tmp_path):
    w=writer(tmp_path,segment_decoded_bytes=3000,segment_physical_bytes=4000)
    accepted=[w.row('news',{'index':i,'text':'x'*200}) for i in range(30)]
    manifest=w.seal();assert len(manifest['segments'])>2
    actual=list(tape.iter_rows(w.root))
    assert actual==accepted and [r['sequence'] for r in actual]==list(range(1,31))
    assert all(r['recorded_at']['wall_ns']>=w.started_at['wall_ns'] for r in actual)
    inspection=tape.inspect_tape(w.root)
    assert inspection['physical_bytes']==sum(p.stat().st_size for p in w.root.rglob('*') if p.is_file())
    assert inspection['logical']['rows']==30


def test_flush_commits_only_closed_prefix_and_tail_is_explicit(tmp_path):
    w=writer(tmp_path);a=w.row('news',{'n':1});w.flush();w.row('news',{'n':2})
    with pytest.raises(tape.IncompleteTapeError):list(tape.iter_rows(w.root))
    audit=tape.inspect_tape(w.root,allow_incomplete=True)
    assert not audit['completed'] and audit['incomplete_tail_paths']
    assert list(tape.iter_rows(w.root,allow_incomplete=True))==[a]
    w.seal('failed');assert len(list(tape.iter_rows(w.root)))==2
    assert not tape.inspect_tape(w.root)['completed']


@pytest.mark.parametrize('bound',['max_physical_bytes','max_decoded_bytes'])
def test_admission_failure_preserves_accepted_rows_and_cannot_seal_completed(tmp_path,bound):
    w=writer(tmp_path,**{bound:12_000,'control_reserve_bytes':4096,'segment_decoded_bytes':3000,'segment_physical_bytes':4000})
    accepted=[]
    for i in range(100):
        try:accepted.append(w.row('news',{'text':hashlib.sha256(str(i).encode()).hexdigest()*6}))
        except tape.TapeError:break
    assert accepted and len(accepted)<100
    result=w.seal('completed')
    assert result['status']=='failed' and not result['completed']
    assert list(tape.iter_rows(w.root))==accepted
    audit=tape.inspect_tape(w.root)
    assert audit['physical_bytes']<=w.limits['max_physical_bytes']
    assert audit['decoded_bytes']<=w.limits['max_decoded_bytes']


def test_blob_is_stored_once_with_bounded_read_and_exact_receipt(tmp_path):
    w=writer(tmp_path);body=b'exact original response';receipt={'body_sha256':hashlib.sha256(body).hexdigest(),'received_ms':1}
    ref=w.http({'body':body,'receipt':receipt});assert w.put_blob(body)==ref
    w.seal('no_event')
    assert tape.read_blob(w.root,ref)==body
    assert len(list((w.root/'blobs').glob('*.bin')))==1
    rows=list(tape.iter_rows(w.root,'http_receipts'))
    assert rows[0]['value']['body_ref']==ref and receipt.get('body_ref') is None
    with pytest.raises(tape.TapeError,match='bound'):tape.read_blob(w.root,ref,max_bytes=3)


def test_http_hash_mismatch_is_a_failed_recording(tmp_path):
    w=writer(tmp_path)
    with pytest.raises(tape.TapeError,match='hash'):w.http({'body':b'abc','receipt':{'body_sha256':'0'*64}})
    assert w.seal()['status']=='failed'


def test_monotonic_deadline_cannot_be_extended_by_wall_clock(tmp_path):
    w=writer(tmp_path);w.monotonic_deadline=time.monotonic()-1
    with pytest.raises(tape.TapeError,match='deadline'):w.row('news',{})
    assert w.seal()['status']=='failed'


def test_recorded_clock_rollback_is_not_silently_admitted(tmp_path,monkeypatch):
    w=writer(tmp_path);first=w.row('news',{})
    monkeypatch.setattr(tape.time,'time_ns',lambda:first['recorded_at']['wall_ns']-1)
    with pytest.raises(tape.TapeError,match='rolled back'):w.row('news',{})
    assert w.seal()['status']=='failed'


def test_discovery_deadline_requires_explicit_duration_override(tmp_path):
    deadline=time.time_ns()//1_000_000+7_000_000
    with pytest.raises(tape.TapeError,match='deadline'):
        tape.WindowTapeWriter(tmp_path/'bad',metadata={},deadline_ms=deadline)
    w=tape.WindowTapeWriter(tmp_path/'good',metadata={'mode':'discovery'},deadline_ms=deadline,
        limits={'max_duration_ms':7_200_000,'max_ws_frames':3_000_000})
    w.seal('no_event');assert tape.inspect_tape(w.root)['status']=='no_event'


def test_expanded_bulk_market_data_is_not_canonical_evidence(tmp_path):
    w=writer(tmp_path)
    with pytest.raises(tape.TapeError,match='derived offline'):w.row('book_events',{'bids':[]})
    assert w.seal()['status']=='failed'


def test_entire_tape_is_verified_before_first_yield(tmp_path):
    w=writer(tmp_path);w.row('news',{'n':1});w.flush();w.row('news',{'n':2});manifest=w.seal()
    p=w.root/manifest['segments'][-1]['data_path'];raw=p.read_bytes();p.write_bytes(raw[:-1]+bytes([raw[-1]^1]))
    with pytest.raises(tape.TapeError):next(tape.iter_rows(w.root))


def test_atomic_manifest_publication_never_overwrites_existing_evidence(tmp_path):
    p=tmp_path/'control.json';p.write_bytes(b'original')
    with pytest.raises(FileExistsError):tape._publish(p,b'new')
    assert p.read_bytes()==b'original' and p.with_name('control.json.publishing').read_bytes()==b'new'


@pytest.mark.parametrize('value',[{'text':'\x00'*500},{'text':'😀'*500},{'text':'x'*2001}])
def test_oversized_json_is_rejected_before_full_encoder_allocation(value,monkeypatch):
    def forbidden(_):raise AssertionError('full encoder must not run for oversized data')
    monkeypatch.setattr(tape,'encode',forbidden)
    with pytest.raises(tape.TapeError):tape._bounded_encode(value,1000)


def test_json_cost_preflight_preserves_exact_unicode_and_escape_encoding():
    value={'unicode':'£😀','escaped':'\n\t\x00"\\','list':[False,None,-2,0.5]}
    raw=tape.encode(value)
    assert tape._bounded_encode(value,len(raw))==raw


def test_final_manifest_index_room_is_reserved_before_more_evidence(tmp_path):
    w=writer(tmp_path);w.row('news',{'accepted':True})
    w.final_index_bytes=tape.MAX_CONTROL-tape.FINAL_BASE_RESERVE-tape.SEGMENT_INDEX_RESERVE+1
    with pytest.raises(tape.TapeError,match='index capacity'):w.row('news',{'must_not_accept':True})
    assert w.rows==1
    # Simulated index accounting is restored; the admitted prefix still seals.
    w.final_index_bytes=0
    assert w.seal()['status']=='failed'
