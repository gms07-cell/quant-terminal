"""Independent storage/source/window acceptance; economic outcomes never tune tests."""
import importlib
import json
from pathlib import Path
import time
import pytest


def tape_module():
    return importlib.import_module('terminal.prediction_lab.window_tape')


def writer(path,**limits):
    return tape_module().WindowTapeWriter(path,metadata={'purpose':'explicit synthetic independent fixture'},
        deadline_ms=time.time_ns()//1_000_000+60000,limits=limits or None)


def sealed(tmp_path):
    root=tmp_path/'tape';w=writer(root)
    w.row('ws_frames',{'raw_text':'{"event_type":"book"}','received_ms':1})
    w.row('news',{'value':'original synthetic source','received_ms':2})
    w.seal('completed',summary={'fixture':True})
    return root


def segments(root):
    return sorted(root.rglob('*.gz'))


def test_canonical_stream_roundtrip_order_and_filter(tmp_path):
    root=sealed(tmp_path);rows=list(tape_module().iter_rows(root))
    assert [r['stream'] for r in rows]==['ws_frames','news']
    assert [r['value']['received_ms'] for r in rows]==[1,2]
    assert [r['sequence'] for r in rows]==sorted({r['sequence'] for r in rows})
    assert list(tape_module().iter_rows(root,stream='news'))==[rows[1]]
    assert tape_module().inspect_tape(root)['status']=='completed'


def test_raw_blob_deduplicates_and_roundtrips_exactly(tmp_path):
    root=tmp_path/'tape';w=writer(root);raw=b'raw original response\x00\xff'
    a=w.put_blob(raw);b=w.put_blob(raw);assert a==b
    w.seal('completed');assert tape_module().read_blob(root,a)==raw


def test_unsealed_capture_cannot_be_presented_as_completed(tmp_path):
    root=tmp_path/'tape';w=writer(root);w.row('news',{'source':'synthetic'});w.flush()
    with pytest.raises((ValueError,OSError)):list(tape_module().iter_rows(root))
    recovered=list(tape_module().iter_rows(root,allow_incomplete=True))
    assert len(recovered)==1
    assert tape_module().inspect_tape(root,allow_incomplete=True)['status']!='completed'


def test_closed_tape_rejects_writes_and_cannot_change_sealed_status(tmp_path):
    root=tmp_path/'tape';w=writer(root);w.seal('completed')
    before=(root/'manifest.json').read_bytes()
    with pytest.raises((ValueError,OSError)):w.row('news',{'late':True})
    # Returning the existing immutable manifest is also valid idempotent behavior.
    try:again=w.seal('failed',summary={'relabel':'not permitted'})
    except (ValueError,OSError):pass
    else:assert again['status']=='completed'
    assert (root/'manifest.json').read_bytes()==before


def test_writer_never_overwrites_existing_tape(tmp_path):
    root=sealed(tmp_path)
    with pytest.raises((ValueError,OSError)):writer(root)


def test_unlisted_file_rejected(tmp_path):
    root=sealed(tmp_path);(root/'unlisted.txt').write_text('extra')
    with pytest.raises((ValueError,OSError)):list(tape_module().iter_rows(root))


def test_truncated_gzip_segment_rejected(tmp_path):
    root=sealed(tmp_path);part=segments(root)[0];part.write_bytes(part.read_bytes()[:-7])
    with pytest.raises((ValueError,OSError,EOFError)):list(tape_module().iter_rows(root))


def test_corrupt_gzip_segment_rejected(tmp_path):
    root=sealed(tmp_path);part=segments(root)[0];raw=bytearray(part.read_bytes());raw[len(raw)//2]^=1;part.write_bytes(raw)
    with pytest.raises((ValueError,OSError,EOFError)):list(tape_module().iter_rows(root))


def test_segment_symlink_rejected_even_when_contents_match(tmp_path):
    root=sealed(tmp_path);part=segments(root)[0];outside=tmp_path/'outside.gz';outside.write_bytes(part.read_bytes())
    part.unlink();part.symlink_to(outside)
    with pytest.raises((ValueError,OSError)):list(tape_module().iter_rows(root))


def test_blob_reference_cannot_escape_tape(tmp_path):
    root=sealed(tmp_path);outside=tmp_path/'outside';outside.write_bytes(b'secret fixture')
    with pytest.raises((ValueError,OSError,KeyError)):
        tape_module().read_blob(root,{'path':'../outside','bytes':14,'sha256':'a'*64})


@pytest.mark.parametrize('value',[float('nan'),float('inf'),-float('inf')])
def test_nonfinite_json_cannot_enter_evidence(tmp_path,value):
    w=writer(tmp_path/'tape')
    with pytest.raises((ValueError,TypeError)):w.row('news',{'number':value})


@pytest.mark.parametrize('key',['max_physical_bytes','max_decoded_bytes','max_ws_frames','max_line_bytes','max_frame_bytes'])
def test_negative_limits_rejected_before_recording(tmp_path,key):
    with pytest.raises((ValueError,TypeError)):writer(tmp_path/'tape',**{key:-1})


def test_json_line_budget_prevents_accepting_oversized_evidence(tmp_path):
    w=writer(tmp_path/'tape',max_line_bytes=1024,max_frame_bytes=512)
    with pytest.raises((ValueError,TypeError)):w.row('news',{'text':'x'*2048})


def test_ws_frame_count_budget_is_enforced(tmp_path):
    w=writer(tmp_path/'tape',max_ws_frames=2)
    for i in range(2):w.row('ws_frames',{'raw_text':'{}','received_ms':i})
    with pytest.raises((ValueError,OSError)):w.row('ws_frames',{'raw_text':'{}','received_ms':3})


def test_raw_frame_budget_is_enforced_before_storage(tmp_path):
    w=writer(tmp_path/'tape',max_frame_bytes=128)
    with pytest.raises((ValueError,OSError)):w.row('ws_frames',{'raw_text':'x'*129})


@pytest.mark.parametrize('stream',['book_events','trades','observations'])
def test_expanded_market_rows_cannot_duplicate_raw_storage(tmp_path,stream):
    w=writer(tmp_path/'tape')
    with pytest.raises(ValueError):w.row(stream,{'synthetic':True})


def test_decoded_cap_keeps_room_to_seal_failure(tmp_path):
    root=tmp_path/'tape';w=writer(root,max_decoded_bytes=100_000,control_reserve_bytes=8192,
        segment_decoded_bytes=32_768,segment_physical_bytes=8192)
    accepted=0
    with pytest.raises(ValueError):
        for i in range(200):w.row('news',{'i':i,'text':'x'*1000});accepted+=1
    result=w.seal('completed')
    assert result['status']=='failed' and 0<accepted<200
    inspected=tape_module().inspect_tape(root)
    assert inspected['decoded_bytes']<=100_000 and inspected['completed'] is False
    assert len(list(tape_module().iter_rows(root)))==accepted


def test_physical_cap_keeps_room_to_seal_failure(tmp_path):
    import random
    root=tmp_path/'tape';w=writer(root,max_physical_bytes=70_000,control_reserve_bytes=8192,
        segment_physical_bytes=16_384,segment_decoded_bytes=32_768)
    random_data=random.Random(13);accepted=0
    with pytest.raises(ValueError):
        for i in range(1000):w.row('news',{'i':i,'text':random_data.randbytes(1024).hex()});accepted+=1
    result=w.seal('completed');assert result['status']=='failed'
    inspected=tape_module().inspect_tape(root)
    assert inspected['physical_bytes']<=70_000 and 0<accepted<1000


def test_monotonic_deadline_cannot_extend_after_wall_rollback(tmp_path,monkeypatch):
    mod=tape_module();w=writer(tmp_path/'tape')
    monkeypatch.setattr(mod.time,'time_ns',lambda:(w.started_ms-1000)*1_000_000)
    monkeypatch.setattr(mod.time,'monotonic',lambda:w.monotonic_deadline+1)
    with pytest.raises(ValueError):w.row('news',{'late':True})


def test_recorder_rejects_large_wall_clock_discontinuity(tmp_path,monkeypatch):
    mod=tape_module();w=writer(tmp_path/'tape');w.row('news',{'i':1})
    original=mod.time.time_ns
    monkeypatch.setattr(mod.time,'time_ns',lambda:original()+1_000_000_000)
    with pytest.raises(ValueError):w.row('news',{'i':2})


def test_mutation_between_preverification_and_iteration_is_rejected(tmp_path,monkeypatch):
    import gzip
    root=sealed(tmp_path);mod=tape_module();original=mod.inspect_tape
    def inspect_then_mutate(*args,**kwargs):
        inspected=original(*args,**kwargs)
        part=segments(root)[0];raw=gzip.decompress(part.read_bytes())
        changed=raw.replace(b'original synthetic source',b'modified synthetic source')
        assert len(changed)==len(raw) and changed!=raw
        part.write_bytes(gzip.compress(changed,mtime=0))
        return inspected
    monkeypatch.setattr(mod,'inspect_tape',inspect_then_mutate)
    with pytest.raises((ValueError,OSError)):list(mod.iter_rows(root))


def test_stream_reader_memory_does_not_scale_with_decoded_tape(tmp_path):
    import subprocess,sys
    root=tmp_path/'tape';w=writer(root);text='x'*262144
    for i in range(1024):w.row('news',{'i':i,'text':text})
    w.seal('completed')
    script='''import json,resource,sys
from terminal.prediction_lab.window_tape import iter_rows
count=chars=0
for row in iter_rows(sys.argv[1]):
    count+=1;chars+=len(row["value"]["text"])
peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
if sys.platform!="darwin":peak*=1024
print(json.dumps({"rows":count,"decoded_text_bytes":chars,"peak_process_rss_bytes":peak}))
'''
    result=json.loads(subprocess.check_output([sys.executable,'-B','-c',script,str(root)],text=True,timeout=30,
                                             cwd=Path(__file__).resolve().parents[1]))
    evidence=tmp_path/'stream-memory.json'
    evidence.write_text(json.dumps(result,indent=2)+'\n')
    assert result['rows']==1024 and result['decoded_text_bytes']==268435456
    assert result['peak_process_rss_bytes']<128_000_000


def source_module():return importlib.import_module('terminal.prediction_lab.window_sources')


def source_fixture():
    mod=source_module()
    return {'id':'synthetic-awc','kind':'awc_metar_observation','station':'RKSI','city_date':'2026-11-28',
        'url':mod.METAR_URLS['RKSI']['json'],'raw_url':mod.METAR_URLS['RKSI']['raw'],
        'market_ids':['m'],'brackets':[{'market_id':'m','lower':10,'upper':10}]}


def report_fixture(iso,temperature=10,correction=False):
    from datetime import datetime,timezone
    stamp=datetime.fromisoformat(iso.replace('Z','+00:00'))
    text=('METAR COR ' if correction else 'METAR ')+'RKSI '+stamp.strftime('%d%H%M')+'Z 10005KT CAVOK '+str(temperature).zfill(2)+'/07 Q1017'
    return {'icaoId':'RKSI','obsTime':int(stamp.timestamp()),'rawOb':text,'temp':temperature,
        'receiptTime':stamp.isoformat(),'metarType':'METAR'}


def response_fixture(url,payload,received_iso,raw=False):
    from datetime import datetime
    import hashlib
    at=int(datetime.fromisoformat(received_iso.replace('Z','+00:00')).timestamp()*1000)
    body=payload.encode() if raw else json.dumps(payload).encode()
    return {'body':body,'data':None if raw else payload,'error':None,'receipt':{
        'status':200,'error':None,'url':url,'body_sha256':hashlib.sha256(body).hexdigest(),
        'requested_at':{'wall_ns':(at-50)*1_000_000,'monotonic_ns':(at-50)*1_000_000},
        'received_at':{'wall_ns':at*1_000_000,'monotonic_ns':at*1_000_000}}}


def source_step(source,rows,at,previous=None):
    return source_module().interpret_metar_response(source,response_fixture(source['url'],rows,at),previous,
        raw_response=response_fixture(source['raw_url'],'\n'.join(x['rawOb'] for x in rows),at,raw=True))


def test_first_seen_COR_is_not_an_original_announcement():
    source=source_fixture();old=report_fixture('2026-11-27T22:00:00Z')
    baseline,_=source_step(source,[old],'2026-11-27T22:05:00Z')
    corrected=report_fixture('2026-11-27T23:00:00Z',11,True)
    state,events=source_step(source,[old,corrected],'2026-11-27T23:05:00Z',baseline)
    assert events and events[0]['is_correction'] is True


def test_late_unseen_old_observation_is_not_fresh_original_announcement():
    source=source_fixture();latest=report_fixture('2026-11-27T23:00:00Z')
    baseline,_=source_step(source,[latest],'2026-11-27T23:05:00Z')
    older=report_fixture('2026-11-27T22:00:00Z',11)
    state,events=source_step(source,[older,latest],'2026-11-27T23:06:00Z',baseline)
    # Authentic original source is distinct from a newly released observation.
    assert events and events[0]['is_backfill'] is True
    assert events[0]['capture_trigger_eligible'] is False


def test_new_bulletin_without_new_bracket_information_has_no_signal():
    source=source_fixture();old=report_fixture('2026-11-27T22:00:00Z')
    baseline,_=source_step(source,[old],'2026-11-27T22:05:00Z')
    new=report_fixture('2026-11-27T23:00:00Z',10)
    state,events=source_step(source,[old,new],'2026-11-27T23:05:00Z',baseline)
    assert events and events[0]['signals']=={} and events[0]['incremental_signal']=='no_new_bracket_information'


@pytest.mark.parametrize('changed,at,selected,expected',[
    ({},900000,None,True),
    ({},899999,None,False),
    ({},5400000,None,True),
    ({},5400001,None,False),
    ({},900000,{'already':'selected'},False),
    ({'is_correction':True},900000,None,False),
    ({'original_source_verified':False},900000,None,False),
    ({'capture_trigger_eligible':False},900000,None,False),
    ({'capture_trigger_eligible':None},900000,None,False),
])
def test_capture_selection_requires_fresh_original_and_full_fixed_window(changed,at,selected,expected):
    mod=importlib.import_module('terminal.prediction_lab.window_capture')
    candidate={'original_source_verified':True,'is_correction':False,'capture_trigger_eligible':True,**changed}
    assert mod.eligible(candidate,at,0,7200000,selected) is expected


def test_capture_never_extends_absolute_deadline_to_fit_selected_event():
    mod=importlib.import_module('terminal.prediction_lab.window_capture')
    candidate={'original_source_verified':True,'is_correction':False,'capture_trigger_eligible':True}
    assert mod.eligible(candidate,900000,0,2699999,None) is False
