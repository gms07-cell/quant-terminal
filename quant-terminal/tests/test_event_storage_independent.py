"""Independent compressed-tape behavioral contract; no live network calls."""
import gzip
import hashlib
import json
from pathlib import Path

import pytest

from terminal.prediction_lab import event_capture as capture


def wire(value):
    return json.dumps(value,sort_keys=True,separators=(',',':')).encode()


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def member(raw,**updates):
    return {'compression':'gzip','decoded_bytes':len(raw),'decoded_sha256':sha(raw),
        'rows':raw.count(b'\n'),**updates}


def tape(root,compressed=True,extra=None,status='completed'):
    root.mkdir()
    selection=wire({'markets':[{'id':'m','tokens':{'YES':'y','NO':'n'}}]})
    logical={'selection.json':selection,'book-events.jsonl':wire({'id':'event1'})+b'\n',
        'ws-frames.jsonl':b'raw JSON deliberately not decoded by the normalized loader\n'}
    logical.update(extra or {})
    files=[]
    for name,raw in logical.items():
        encoded=gzip.compress(raw,mtime=0) if compressed and name.endswith('.jsonl') else raw
        path=name+'.gz' if encoded!=raw else name
        (root/path).write_bytes(encoded)
        item={'path':path,'bytes':len(encoded),'sha256':sha(encoded)}
        if encoded!=raw:item.update(logical_path=name,**member(raw))
        files.append(item)
    manifest={'schema':'event-window-capture-v2' if compressed else 'event-window-capture-v1',
        'files':files,'selection_sha256':sha(selection),'started_ms':1000,'ended_ms':2000,
        'status':status,'decoded_bytes_before_manifest':sum(map(len,logical.values()))}
    (root/'manifest.json').write_bytes(wire(manifest))
    return manifest


def save_manifest(root,manifest):
    (root/'manifest.json').write_bytes(wire(manifest))


def test_writer_multimember_append_and_tail_flush_are_lossless(tmp_path):
    writer=capture.Writer(tmp_path/'tape',compress_jsonl=True)
    expected=[]
    for i in range(300):
        row={'index':i,'payload':str(i)+'x'*491}
        writer.row('events.jsonl',row);expected.append(wire(row)+b'\n')
    path=writer.root/'events.jsonl.gz'
    assert path.exists() and writer.buffers['events.jsonl']
    before=path.stat().st_size
    writer.close();writer.close()
    raw=b''.join(expected)
    assert gzip.decompress(path.read_bytes())==raw and path.stat().st_size>before
    info=writer.logical_metadata('events.jsonl.gz')
    assert info['decoded_sha256']==sha(raw) and info['rows']==300 and info['decoded_bytes']==len(raw)
    with pytest.raises(ValueError,match='sealed'):writer.row('events.jsonl',{})


@pytest.mark.parametrize('limit_kind',['disk','decoded'])
def test_writer_limits_reject_before_writing_or_counting_rejected_row(tmp_path,limit_kind):
    options={'limit':capture.RESERVE+1000,'decoded_limit':capture.RESERVE+1000}
    options['limit' if limit_kind=='disk' else 'decoded_limit']=capture.RESERVE+20
    writer=capture.Writer(tmp_path/'tape',compress_jsonl=True,**options)
    with pytest.raises(ValueError,match='limit'):writer.row('events.jsonl',{'payload':'x'*100})
    assert writer.used==0 and writer.decoded_used==0 and not list(writer.root.glob('*.gz'))


def test_declared_decoded_limit_checked_before_opening_compressor(monkeypatch):
    def forbidden(*args,**kwargs):raise AssertionError('must reject before decompression')
    monkeypatch.setattr(capture.gzip,'GzipFile',forbidden)
    with pytest.raises(ValueError,match='limit'):list(capture._logical_rows(b'x',member(b'abc\n'),3))


@pytest.mark.parametrize('change',['crc','truncate','trailing','size','sha','rows','unterminated'])
def test_gzip_evidence_corruption_never_returns_partial_success(change):
    raw=b'{"one":1}\n{"two":2}\n';compressed=gzip.compress(raw[:10],mtime=0)+gzip.compress(raw[10:],mtime=0)
    item=member(raw)
    if change=='crc':compressed=compressed[:-8]+bytes([compressed[-8]^1])+compressed[-7:]
    elif change=='truncate':compressed=compressed[:-3]
    elif change=='trailing':compressed+=b'bad trailing bytes'
    elif change=='size':item['decoded_bytes']-=1
    elif change=='sha':item['decoded_sha256']='0'*64
    elif change=='rows':item['rows']+=1
    elif change=='unterminated':raw=raw[:-1];compressed=gzip.compress(raw,mtime=0);item=member(raw)
    with pytest.raises(ValueError):list(capture._logical_rows(compressed,item,1000))


@pytest.mark.parametrize('compressed',[False,True])
def test_plain_and_compressed_tapes_load_same_normalized_rows_without_raw_ws_parse(tmp_path,compressed):
    tape(tmp_path/'tape',compressed=compressed,status='failed')
    result=capture.load_capture(tmp_path/'tape')
    assert result['book_events']==[{'id':'event1'}]
    assert result['manifest']['status']=='failed'
    assert 'ws-frames.jsonl' not in result and 'raw' not in result


@pytest.mark.parametrize('tamper',['body','selection','duplicate','decoded_total','unlisted'])
def test_tape_manifest_integrity_and_exact_roster(tmp_path,tamper):
    root=tmp_path/'tape';manifest=tape(root)
    if tamper=='body':(root/'selection.json').write_bytes(b'{}')
    elif tamper=='selection':manifest['selection_sha256']='0'*64
    elif tamper=='duplicate':manifest['files'].append(dict(manifest['files'][0]))
    elif tamper=='decoded_total':manifest['decoded_bytes_before_manifest']+=1
    elif tamper=='unlisted':(root/'unlisted.bin').write_bytes(b'not in manifest')
    save_manifest(root,manifest)
    with pytest.raises(ValueError):capture.load_capture(root)


def test_total_decoded_budget_includes_unparsed_streams(tmp_path,monkeypatch):
    root=tmp_path/'tape';manifest=tape(root,extra={'unparsed.jsonl':b'x'*1000+b'\n'})
    monkeypatch.setattr(capture,'MAX_DECODED',manifest['decoded_bytes_before_manifest']-1)
    with pytest.raises(ValueError,match='limit'):capture.load_capture(root)


def test_per_line_budget_blocks_unterminated_expansion(monkeypatch):
    raw=b'x'*300+b'\n';monkeypatch.setattr(capture,'MAX_LINE',200)
    with pytest.raises(ValueError,match='line'):list(capture._logical_rows(gzip.compress(raw),member(raw),1000))


def test_compressed_canary_resume_keeps_absolute_deadline(tmp_path):
    event={'id':'canary'}
    old={'schema':'event-window-capture-v2','mode':'operational_canary','event_id':'canary',
        'selection_sha256':capture.sources.digest(capture.sources.encode(event)),
        'window_start_ms':1000,'window_end_ms':601000,'started_ms':1000,
        'actual_ended_ms':101000,'ended_ms':101000,'planned_end_ms':601000}
    path=tmp_path/'prior.json';path.write_bytes(wire(old))
    plan=capture.window_plan(event,{'mode':'operational_canary','duration_seconds':600,
        'resume_manifest':str(path)},now_ms=301000)
    assert plan['window_end_ms']==601000 and plan['remaining_ms']==300000
    assert plan['resume_gap']=={'start_ms':101000,'end_ms':301000,'scope':'all',
        'reason':'between_immutable_segments_no_backfill'}
    assert capture.window_plan(event,{'mode':'operational_canary','resume_manifest':str(path)},now_ms=601000)['status']=='missed'


def test_compressed_manifest_cannot_extend_official_schedule(tmp_path):
    event={'id':'scheduled','schedule_verified':True,'scheduled_release_ms':1_000_000}
    old={'schema':'event-window-capture-v2','mode':'scheduled','event_id':'scheduled',
        'selection_sha256':capture.sources.digest(capture.sources.encode(event)),
        'window_start_ms':100_000,'window_end_ms':2_900_000,'started_ms':100_000,
        'actual_ended_ms':500_000}
    path=tmp_path/'prior.json';path.write_bytes(wire(old))
    with pytest.raises(ValueError,match='absolute official window'):
        capture.window_plan(event,{'mode':'scheduled','resume_manifest':str(path)},now_ms=600_000)
