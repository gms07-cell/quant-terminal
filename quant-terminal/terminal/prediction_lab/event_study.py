"""Bounded immutable event datasets and auditable offline research runs."""
from contextlib import contextmanager
from datetime import datetime, timezone
import fcntl
import gzip
import io
import json
from pathlib import Path
import shutil
import uuid

from .reward_study import (encoded, sha, safe_path, read_bytes, read_json,
                           write_bytes, write_json, identifier, relative_name, file_roster)

POOL = 'output/prediction-events'
POOL_CAP = 384_000_000
DATASET_CAP = 128_000_000
LIVE_CAP = 96_000_000
RUN_CAP = 64_000_000
DECODED_CAP = 600_000_000
MANIFEST_CAP = 2_000_000
SOURCE_NAMES = ('event_books.py','event_sources.py','event_capture.py','event_study.py','event_execution.py',
                'event_experiments.py','event_report.py','pendulum.py','fill_sources.py',
                'fill_simulator.py','fill_study.py','reward_sources.py','reward_simulator.py',
                'reward_study.py','acquisition_sources.py')


@contextmanager
def writing(root, reserve):
    base = safe_path(Path(root)/POOL)
    base.mkdir(parents=True, exist_ok=True)
    with (base/'.writer.lock').open('a+b') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise ValueError('Another event-study writer holds this pool') from exc
        if reserve not in (DATASET_CAP,LIVE_CAP,RUN_CAP) or sum(file_roster(base).values())+reserve > POOL_CAP:
            raise ValueError('Event pool cannot reserve this operation; evidence is never pruned')
        if shutil.disk_usage(base).free-reserve < 5_000_000_000:
            raise ValueError('Event operation would cross the5GBfree-space floor')
        yield base
        if sum(file_roster(base).values()) > POOL_CAP:
            raise ValueError('Event pool capacity exceeded; evidence retained')


def validate_spec(spec):
    from .event_experiments import validate
    if spec.get('schema') != 'prediction-lab/event-study-v1' or spec.get('real_orders') != 0 or spec.get('paid_services') is not False:
        raise ValueError('Unexpected event specification')
    validate(spec)
    archive = spec['archive']
    relative_name(archive['bundle_path']); relative_name(archive['roster_path'])
    import re
    for key in ('bundle_manifest_sha256','roster_sha256'):
        if not re.fullmatch('[0-9a-f]{64}',archive[key]):
            raise ValueError('Archive identity must be pinned')
    if archive['window_before_ms'] != 60000 or archive['window_after_ms'] != 240000:
        raise ValueError('Event windows differ from frozen design')
    if spec['book'] != {'max_quote_age_ms':5000,'max_depth_age_ms':5000,'max_feed_age_ms':5000}:
        raise ValueError('Book quality gates differ from frozen design')
    return json.loads(encoded(spec))


def freeze_sources(folder):
    for name in SOURCE_NAMES:
        write_bytes(folder/'source'/name,read_bytes(Path(__file__).parent/name,2_000_000),2_000_000)


def source_unchanged(folder, names=SOURCE_NAMES):
    for name in names:
        if read_bytes(folder/'source'/name,2_000_000) != read_bytes(Path(__file__).parent/name,2_000_000):
            raise ValueError('Source changed during operation; retain this attempt and use a new ID')


def pack(value):
    raw = encoded(value)
    if not 0 < len(raw) <= DECODED_CAP:
        raise ValueError('Decoded event artifact exceeds budget')
    return gzip.compress(raw,compresslevel=6,mtime=0),{'uncompressed_bytes':len(raw),'uncompressed_sha256':sha(raw)}


def unpack(folder,name,index,cap):
    size = index.get('uncompressed_bytes')
    if type(size) is not int or not 0 < size <= DECODED_CAP:
        raise ValueError('Invalid event decoded-byte bound')
    raw = read_bytes(folder/relative_name(name),cap)
    with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
        decoded = stream.read(size+1)
    if len(decoded) != size or sha(decoded) != index.get('uncompressed_sha256'):
        raise ValueError('Decoded event artifact size/hash mismatch')
    return json.loads(decoded)


def seal(folder,kind,identity,status,cap):
    roster = file_roster(folder)
    if sum(roster.values())+MANIFEST_CAP > cap:
        raise ValueError('Event artifact exceeded its reservation; retained unsealed')
    manifest = {'schema':'prediction-lab/event-manifest-v1','kind':kind,'id':identity,
        'status':status,'cap_bytes':cap,'real_orders':0,'paid_services':False,
        'artifacts':{name:{'bytes':size,'sha256':sha(read_bytes(folder/name,cap))} for name,size in sorted(roster.items())}}
    write_json(folder/'manifest.json',manifest,MANIFEST_CAP)
    return manifest


def verify(folder,kind,identity):
    manifest,raw = read_json(folder/'manifest.json',MANIFEST_CAP)
    if any(manifest.get(k) != v for k,v in {'schema':'prediction-lab/event-manifest-v1','kind':kind,'id':identity}.items()):
        raise ValueError('Event manifest identity mismatch')
    cap = manifest.get('cap_bytes')
    if cap not in (DATASET_CAP,LIVE_CAP,RUN_CAP):
        raise ValueError('Invalid event artifact budget')
    roster = file_roster(folder); artifacts = manifest.get('artifacts',{})
    required = {'spec.json','report.json',*('source/'+n for n in SOURCE_NAMES)}
    required |= {'dataset.json'} if kind == 'dataset' else {'dataset-manifest.json','report.json.gz','replay.html'}
    if not required.issubset(artifacts) or set(roster) != set(artifacts)|{'manifest.json'} or sum(roster.values()) > cap:
        raise ValueError('Event artifact roster/cap mismatch')
    for name,item in artifacts.items():
        body = read_bytes(folder/relative_name(name),cap)
        if len(body) != item.get('bytes') or sha(body) != item.get('sha256'):
            raise ValueError('Event artifact changed: '+name)
    return manifest,raw


def _new(base,identity,spec,kind):
    folder = base/'datasets'/identifier(identity)
    if folder.exists():
        raise ValueError('Dataset exists; previous evidence cannot be overwritten')
    folder.mkdir(parents=True)
    write_json(folder/'spec.json',spec,500_000)
    write_json(folder/'dataset.json',{'dataset_id':identity,'source_kind':kind,'real_orders':0})
    freeze_sources(folder)
    return folder


def _finish_dataset(folder,identity,capture,cap,source_kind,error=None):
    status = 'failed' if error else 'completed'
    result = {'error':error} if error else {
        'events':len(capture.get('events',[])),'markets':len(capture.get('markets',[])),
        'trades':len(capture.get('trades',[])),'book_states':len(capture.get('observations',[])),
        'valid_book_states':sum(b.get('valid') is True for b in capture.get('observations',[])),
        'quality':capture.get('reconstruction_quality',capture.get('quality',{})),'coverage_verified':False}
    if not error:
        compressed,index = pack(capture)
        if sum(file_roster(folder).values())+len(compressed)+MANIFEST_CAP+500_000 > cap:
            raise ValueError('Normalized event dataset exceeds reservation')
        write_bytes(folder/'capture.json.gz',compressed,cap)
        write_json(folder/'capture-index.json',index,100_000)
    report = {'dataset_id':identity,'source_kind':source_kind,'status':status,'result':result,'real_orders':0,'paid_services':False}
    write_json(folder/'report.json',report,1_000_000)
    seal(folder,'dataset',identity,status,cap)
    return {**report,'output':str(folder)}


def import_archive(root,identity,spec):
    from . import event_books
    spec = validate_spec(spec); archive=spec['archive']; root=Path(root)
    roster,roster_raw=read_json(root/relative_name(archive['roster_path']),500_000)
    bundle=root/relative_name(archive['bundle_path'])
    _,descriptor=read_json(bundle/'bundle.json',MANIFEST_CAP)
    if sha(roster_raw)!=archive['roster_sha256'] or sha(descriptor)!=archive['bundle_manifest_sha256']:
        raise ValueError('Historical event inputs differ from their pins')
    with writing(root,DATASET_CAP) as base:
        folder=_new(base,identity,spec,'historical_archive')
        write_bytes(folder/'roster.json',roster_raw,500_000)
        write_bytes(folder/'bundle.json',descriptor,MANIFEST_CAP)
        try:
            total=0
            for digest,ref in {x['sha256']:x for e in roster['events'] for x in e['source_evidence']}.items():
                body=read_bytes(root/relative_name(ref['path']),3_000_000); total+=len(body)
                if total>3_000_000 or sha(body)!=digest:raise ValueError('Announcement evidence identity/budget failed')
                write_bytes(folder/'evidence'/(digest+'.bin'),body,3_000_000)
            capture=event_books.load_archive_capture(bundle,folder/'roster.json',window_before_ms=60000,window_after_ms=240000)
            # These facts were interpreted from primary releases, not market settlement prices.
            original={e['id']:e for e in roster['events']}
            for event in capture.get('events',[]):
                source=original[event['id']]
                event['signals']={m['condition_id']:m['outcome_implied_by_release'] for m in source['markets']}
                event['signal_source_sha256']=source['source_sha256']
                event['source_time_basis']='historical_declared_time_only'
                event['original_content_at_release_verified']=False
                event['actual_first_public_time_verified']=False
                event['title']=source['title']; event['source_url']=source['source_url']
            source_unchanged(folder,('event_books.py','event_study.py','pendulum.py','fill_sources.py'))
            if read_bytes(bundle/'bundle.json',MANIFEST_CAP)!=descriptor:raise ValueError('Input descriptor changed')
            return _finish_dataset(folder,identity,capture,DATASET_CAP,'historical_archive')
        except Exception as exc:
            return _finish_dataset(folder,identity,{},DATASET_CAP,'historical_archive',str(exc))


def import_live(root,identity,spec,source_id):
    from . import fill_study,event_books
    spec=validate_spec(spec)
    capture,_,source_manifest=fill_study.load_dataset(root,source_id)
    with writing(root,DATASET_CAP) as base:
        folder=_new(base,identity,spec,'retained_live_stream')
        write_bytes(folder/'input-manifest.json',source_manifest,MANIFEST_CAP)
        write_json(folder/'input-ref.json',{'source_id':source_id})
        try:
            raw_tape=Path(root)/fill_study.POOL/'datasets'/identifier(source_id)/'tape'
            rebuilt=event_books.reconstruct_capture(capture,raw_tape_path=raw_tape,**spec['book'])
            source_unchanged(folder,('event_books.py','event_study.py','fill_study.py','fill_sources.py'))
            return _finish_dataset(folder,identity,rebuilt,DATASET_CAP,'retained_live_stream')
        except Exception as exc:
            return _finish_dataset(folder,identity,{},DATASET_CAP,'retained_live_stream',str(exc))


def collect(root,identity,spec,event_path,capture_spec_path):
    from . import event_capture
    spec=validate_spec(spec); event,event_raw=read_json(event_path,3_000_000)
    capture_spec,capture_raw=read_json(capture_spec_path,500_000)
    with writing(root,LIVE_CAP) as base:
        folder=_new(base,identity,spec,'live_event_window')
        write_bytes(folder/'event.json',event_raw,3_000_000)
        write_bytes(folder/'capture-spec.json',capture_raw,500_000)
        try:
            result=event_capture.capture_event_window(folder/'tape',event,capture_spec)
            source_unchanged(folder,('event_sources.py','event_capture.py','event_study.py','fill_sources.py','reward_sources.py','acquisition_sources.py'))
            if result.get('capture_started') is False:
                status=result.get('status')
                if status not in ('pending','missed'):raise ValueError('Unexpected unstarted collection status')
                report={'dataset_id':identity,'source_kind':'live_event_window','status':status,'result':result,'real_orders':0,'paid_services':False}
                write_json(folder/'report.json',report,1_000_000)
                seal(folder,'dataset',identity,status,LIVE_CAP)
                return {**report,'output':str(folder)}
            if result.get('status') != 'completed':
                raise ValueError('Event capture did not complete: '+str(result.get('status'))+'; '+str(result.get('errors',[])))
            raw=event_capture.load_capture(folder/'tape')
            raw['requires_event_reconstruction']=True
            return _finish_dataset(folder,identity,raw,LIVE_CAP,'live_event_window')
        except Exception as exc:
            return _finish_dataset(folder,identity,{},LIVE_CAP,'live_event_window',str(exc))


def load_dataset(root,identity):
    folder=Path(root)/POOL/'datasets'/identifier(identity)
    manifest,raw=verify(folder,'dataset',identity)
    if manifest['status']!='completed':raise ValueError('Event dataset is not complete')
    spec,_=read_json(folder/'spec.json',500_000)
    index,_=read_json(folder/'capture-index.json',100_000)
    return unpack(folder,'capture.json.gz',index,manifest['cap_bytes']),spec,raw


def analyze(root,identity):
    from . import event_experiments,event_report,event_books
    capture,spec,descriptor=load_dataset(root,identity)
    validate_spec(spec)
    with writing(root,RUN_CAP) as base:
        run_id='event-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')+'-'+uuid.uuid4().hex[:8]
        folder=base/'runs'/run_id;folder.mkdir(parents=True)
        write_json(folder/'spec.json',spec,500_000)
        write_bytes(folder/'dataset-manifest.json',descriptor,MANIFEST_CAP)
        freeze_sources(folder)
        try:
            capture=event_books.reconstruct_capture(capture,**spec['book'])
            result=event_experiments.analyze(capture,spec)
            source_unchanged(folder)
            if load_dataset(root,identity)[2]!=descriptor:raise ValueError('Event dataset changed during analysis')
            status='completed'
        except Exception as exc:
            result={'error':str(exc),'profitability_established':False};status='failed'
        report={'schema':'prediction-lab/event-run-v1','run_id':run_id,'dataset_id':identity,'status':status,
                'result':result,'real_orders':0,'paid_services':False,'actual_fills':0}
        try:
            compressed,index=pack(report)
            page=event_report.render(report,capture)
            if sum(file_roster(folder).values())+len(compressed)+len(page)+MANIFEST_CAP+500_000>RUN_CAP:
                raise ValueError('Event report exceeds its reservation')
        except Exception as exc:
            # A renderer failure must not erase computed research evidence.
            report.update(status='failed',viewer_error=str(exc))
            compressed,index=pack(report)
            fallback={**report,'result':{'error':'Evidence viewer unavailable: '+str(exc)}}
            page=event_report.render(fallback,{})
            if sum(file_roster(folder).values())+len(compressed)+len(page)+MANIFEST_CAP+500_000>RUN_CAP:
                raise ValueError('Full computed report exceeds reservation; retained unsealed source and inputs')
        brief={k:report[k] for k in ('schema','run_id','dataset_id','status','real_orders','paid_services','actual_fills')}
        brief.update(index,full_report='report.json.gz',summary=report['result'].get('summary'),error=report.get('viewer_error',report['result'].get('error')))
        write_bytes(folder/'report.json.gz',compressed,RUN_CAP)
        write_bytes(folder/'replay.html',page,RUN_CAP)
        write_json(folder/'report.json',brief,500_000)
        seal(folder,'run',run_id,report['status'],RUN_CAP)
        return {**brief,'output':str(folder),'replay':str(folder/'replay.html')}


def inspect(root,identity):
    base=Path(root)/POOL;identifier(identity)
    kind='dataset' if (base/'datasets'/identity).exists() else 'run'
    folder=base/('datasets' if kind=='dataset' else 'runs')/identity
    verify(folder,kind,identity)
    report,_=read_json(folder/'report.json',1_000_000)
    if kind=='run':report=unpack(folder,'report.json.gz',report,RUN_CAP)
    if report.get('dataset_id' if kind=='dataset' else 'run_id')!=identity:raise ValueError('Event report identity mismatch')
    return {**report,'artifact_integrity':'verified'}


def reproduce(root,identity):
    from . import event_experiments,event_books
    report=inspect(root,identity)
    if report.get('run_id')!=identity or report['status']!='completed':raise ValueError('Only completed event runs reproduce')
    folder=Path(root)/POOL/'runs'/identity;source_unchanged(folder)
    capture,spec,descriptor=load_dataset(root,report['dataset_id'])
    if descriptor!=read_bytes(folder/'dataset-manifest.json',MANIFEST_CAP) or encoded(spec)!=encoded(read_json(folder/'spec.json',500_000)[0]):
        raise ValueError('Event reproduction input differs from its pins')
    capture=event_books.reconstruct_capture(capture,**spec['book'])
    result=event_experiments.analyze(capture,spec);source_unchanged(folder)
    return {'run_id':identity,'reproduced':encoded(result)==encoded(report['result']),
            'result_sha256':sha(encoded(result)),'expected_sha256':sha(encoded(report['result'])),
            'independent_validation':False,'real_orders':0}
