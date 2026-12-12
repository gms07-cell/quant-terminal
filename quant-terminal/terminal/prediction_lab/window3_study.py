"""Immutable, separately budgeted full announcement windows and their runs."""
from contextlib import contextmanager
from datetime import datetime,timezone
from pathlib import Path
import fcntl,gzip,hashlib,json,os,shutil,uuid
from .reward_study import safe_path,identifier,read_json,read_bytes,write_json,write_bytes,file_roster,encoded,sha

POOL='output/prediction-windows'
POOL_CAP=2000000000
SESSION_CAP=900000000
RUN_CAP=128000000
CONTROL_CAP=4000000
CRITICAL=('window_tape.py','window_sources.py','window_capture.py','window_study.py','window2_sources.py','window2_capture.py','window2_study.py','window3_sources.py','window3_capture.py','window3_study.py','window3_selection.py','window3_wire.py','event_sources.py',
    'fill_sources.py','reward_sources.py','acquisition_sources.py','pendulum.py','reward_simulator.py','reward_study.py')
ANALYSIS=CRITICAL+('window_replay.py','window2_replay.py','window3_replay.py','event_books.py','window2_books.py','window3_books.py','event_execution.py','event_experiments.py','event_report.py')


def validate_spec(spec):
    from .window3_capture import CAPTURE_SPEC, CANARY_SPEC
    from .event_experiments import NEWS
    from .window3_replay import BOOK_POLICY
    if (spec.get('schema')!='prediction-lab/announcement-window-study-v3' or spec.get('capture') not in (CAPTURE_SPEC, CANARY_SPEC)
            or spec.get('news')!=NEWS or spec.get('book_policy')!=BOOK_POLICY or spec.get('real_orders')!=0 or spec.get('paid_services') is not False):
        raise ValueError('Window study differs from frozen capture/news design')
    return json.loads(encoded(spec))


@contextmanager
def writing(root,reserve):
    base=safe_path(Path(root)/POOL);base.mkdir(parents=True,exist_ok=True)
    with (base/'.writer.lock').open('a+b') as lock:
        try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError as exc:raise ValueError('Another window writer is active') from exc
        if reserve not in (SESSION_CAP,RUN_CAP) or sum(file_roster(base).values())+reserve>POOL_CAP:
            raise ValueError('Cannot reserve bounded window operation; earlier evidence stays retained')
        if shutil.disk_usage(base).free-reserve<5000000000:raise ValueError('Five GB free-space floor')
        yield base


def freeze(folder,names):
    for name in names:write_bytes(folder/'source'/name,read_bytes(Path(__file__).parent/name,2000000),2000000)


def source_unchanged(folder,names):
    for name in names:
        if read_bytes(folder/'source'/name,2000000)!=read_bytes(Path(__file__).parent/name,2000000):
            raise ValueError('Source changed; retain attempt and use a new version')


def hash_file(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for chunk in iter(lambda:f.read(1000000),b''):h.update(chunk)
    return h.hexdigest()


def seal(folder,kind,identity,status,cap):
    roster=file_roster(folder)
    if sum(roster.values())+CONTROL_CAP>cap:raise ValueError('Window artifact reservation exceeded; retained unsealed')
    manifest={'schema':'prediction-lab/window-artifact-v3','id':identity,'kind':kind,'status':status,'cap_bytes':cap,
        'real_orders':0,'paid_services':False,'files':{name:{'bytes':size,'sha256':hash_file(folder/name)} for name,size in sorted(roster.items())}}
    write_json(folder/'manifest.json',manifest,CONTROL_CAP)
    return manifest


def verify(folder,kind,identity):
    manifest,body=read_json(folder/'manifest.json',CONTROL_CAP)
    if any(manifest.get(k)!=v for k,v in {'schema':'prediction-lab/window-artifact-v3','id':identity,'kind':kind}.items()):
        raise ValueError('Window manifest identity mismatch')
    roster=file_roster(folder);files=manifest['files'];cap=SESSION_CAP if kind=='session' else RUN_CAP
    if manifest.get('cap_bytes')!=cap or sum(roster.values())>cap or set(roster)!=set(files)|{'manifest.json'}:
        raise ValueError('Window artifact roster or size mismatch')
    required={'spec.json','report.json',*('source/'+n for n in ANALYSIS)}
    required|={'selection.json'} if kind=='session' else {'session-manifest.json','report.json.gz','replay.html'}
    if not required<=files.keys():raise ValueError('Window artifact required evidence missing')
    for name,ref in files.items():
        if roster[name]!=ref['bytes'] or hash_file(folder/name)!=ref['sha256']:raise ValueError('Window artifact changed: '+name)
    return manifest,body


def _progress(folder,value):
    # Only unsealed current-session status is mutable; raw evidence is append-only.
    target=folder/'progress.json';temporary=folder/'progress.pending'
    with temporary.open('wb') as f:f.write(encoded(value));f.flush();os.fsync(f.fileno())
    os.replace(temporary,target)


def collect(root,identity,spec,selection):
    from . import window3_capture
    spec=validate_spec(spec);window3_capture.validate(spec['capture'],selection);identifier(identity)
    if spec.get('selection_canonical_sha256')!=sha(encoded(selection)):
        raise ValueError('Selection differs from frozen canonical hash')
    with writing(root,SESSION_CAP) as base:
        folder=base/'sessions'/identity;folder.mkdir(parents=True,exist_ok=False)
        write_json(folder/'spec.json',spec,CONTROL_CAP);write_json(folder/'selection.json',selection,CONTROL_CAP);freeze(folder,ANALYSIS)
        try:
            result=window3_capture.capture(folder/'tape',selection,spec['capture'],lambda state:_progress(folder,state))
            source_unchanged(folder,ANALYSIS)
            report={'id':identity,'status':result['summary']['status'],'summary':result['summary'],
                'tape_manifest_sha256':hash_file(folder/'tape'/'manifest.json'),'real_orders':0,'paid_services':False}
        except Exception as exc:
            report={'id':identity,'status':'failed','error':str(exc),'real_orders':0,'paid_services':False}
        write_json(folder/'report.json',report,CONTROL_CAP);seal(folder,'session',identity,report['status'],SESSION_CAP)
        return {**report,'output':str(folder)}


def _session(root,identity):
    folder=Path(root)/POOL/'sessions'/identifier(identity);manifest,body=verify(folder,'session',identity)
    spec,_=read_json(folder/'spec.json',CONTROL_CAP);report,_=read_json(folder/'report.json',CONTROL_CAP)
    return folder,spec,report,body


def analyze(root,identity):
    from . import window3_replay,event_report
    session,spec,prior,descriptor=_session(root,identity);validate_spec(spec);source_unchanged(session,ANALYSIS)
    if prior['status'] not in ('completed','no_event'):raise ValueError('Only sealed completed/no-event sessions can be analyzed')
    with writing(root,RUN_CAP) as base:
        run_id='window3-'+datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S')+'-'+uuid.uuid4().hex[:8]
        folder=base/'runs'/run_id;folder.mkdir(parents=True)
        write_json(folder/'spec.json',spec,CONTROL_CAP);write_bytes(folder/'session-manifest.json',descriptor,CONTROL_CAP);freeze(folder,ANALYSIS)
        capture={}
        try:
            result,capture=window3_replay.analyze_tape(session/'tape',spec)
            source_unchanged(folder,ANALYSIS)
            if _session(root,identity)[3]!=descriptor:raise ValueError('Session changed during analysis')
            status='completed'
        except Exception as exc:result={'error':str(exc),'profitability_established':False};status='failed'
        report={'schema':'prediction-lab/window-run-v3','run_id':run_id,'session_id':identity,'dataset_id':identity,
            'status':status,'result':result,'real_orders':0,'paid_services':False,'actual_fills':0}
        try:page=event_report.render(report,capture)
        except Exception as exc:
            report.update(status='failed',viewer_error=str(exc));page=event_report.render({**report,'result':{'error':str(exc)}},{})
        raw=encoded(report)
        if len(raw)>256000000:raise ValueError('Window report decoded cap; retained source/input')
        packed=gzip.compress(raw,mtime=0)
        if sum(file_roster(folder).values())+len(packed)+len(page)+CONTROL_CAP>RUN_CAP:raise ValueError('Window report reservation exceeded')
        index={k:report[k] for k in ('schema','run_id','session_id','status','real_orders','paid_services','actual_fills')}
        index.update(decoded_bytes=len(raw),decoded_sha256=sha(raw),summary=result.get('summary'),error=report.get('viewer_error',result.get('error')))
        write_bytes(folder/'report.json.gz',packed,RUN_CAP);write_bytes(folder/'replay.html',page,RUN_CAP);write_json(folder/'report.json',index,CONTROL_CAP)
        seal(folder,'run',run_id,report['status'],RUN_CAP)
        return {**index,'output':str(folder),'replay':str(folder/'replay.html')}


def inspect(root,identity):
    base=Path(root)/POOL;identifier(identity)
    if (base/'sessions'/identity).exists():
        folder,_,report,_=_session(root,identity)
        return {**report,'artifact_integrity':'verified'}
    folder=base/'runs'/identity;verify(folder,'run',identity)
    index,_=read_json(folder/'report.json',CONTROL_CAP);size=index['decoded_bytes']
    if type(size) is not int or not 0<size<=256000000:raise ValueError('Invalid decoded report bound')
    with gzip.open(folder/'report.json.gz','rb') as f:raw=f.read(size+1)
    if len(raw)!=size or sha(raw)!=index['decoded_sha256']:raise ValueError('Decoded window report mismatch')
    return {**json.loads(raw),'artifact_integrity':'verified'}


def reproduce(root,identity):
    from . import window3_replay
    report=inspect(root,identity)
    if report.get('run_id')!=identity or report['status']!='completed':raise ValueError('Completed run required')
    folder=Path(root)/POOL/'runs'/identity;source_unchanged(folder,ANALYSIS)
    session,spec,_,body=_session(root,report['session_id'])
    if body!=read_bytes(folder/'session-manifest.json',CONTROL_CAP):raise ValueError('Input session changed')
    if encoded(spec)!=read_bytes(folder/'spec.json',CONTROL_CAP):raise ValueError('Run specification differs from frozen input')
    result,_=window3_replay.analyze_tape(session/'tape',spec);source_unchanged(folder,ANALYSIS)
    actual,expected=sha(encoded(result)),sha(encoded(report['result']))
    return {'run_id':identity,'reproduced':actual==expected,'result_sha256':actual,'expected_sha256':expected,'independent_validation':False,'real_orders':0}


def status(root,identity):
    folder=Path(root)/POOL/'sessions'/identifier(identity)
    if (folder/'manifest.json').exists():return inspect(root,identity)
    return read_json(folder/'progress.json',CONTROL_CAP)[0]
