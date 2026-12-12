"""Public lab subcommands, kept separate from ETF workers and paper accounts."""
from pathlib import Path
import sys

from . import catalogue, studies


def configure(commands):
    lab = commands.add_parser('lab', help='Free local prediction-market evidence and offline simulation')
    actions = lab.add_subparsers(dest='lab_action', required=True)
    actions.add_parser('catalogue', help='Capabilities, retained observations and concrete blockers')
    imp = actions.add_parser('import-retained', help='Verify and normalize the stopped repair1 capture')
    imp.add_argument('--id', default='announcement-clean-20261126-repair1')
    for action in ('verify','episode','readiness'):
        p=actions.add_parser(action)
        p.add_argument('--id',required=True)
        if action=='episode':
            p.add_argument('--token')
            p.add_argument('--limit',type=int,default=240)
    run=actions.add_parser('replay', help='Freeze fixed-action spec, replay offline, retain success or failure')
    run.add_argument('--episode',required=True)
    run.add_argument('--spec',required=True)
    runs=actions.add_parser('runs')
    runs.add_argument('--id')
    reproduce=actions.add_parser('reproduce')
    reproduce.add_argument('--id',required=True)
    actions.add_parser('storage',help='Inspect retained lab bytes; never prunes evidence')
    actions.add_parser('demo',help='Create and replay the explicitly synthetic closed ledger example')
    for action in ('archive','restore'):
        p=actions.add_parser(action,help='Lossless normalized episode export/restore; preserves raw originals')
        p.add_argument('--id',required=True)
    fixture=actions.add_parser('import-fixture',help='Import an explicitly synthetic local software fixture')
    fixture.add_argument('--file',required=True)
    fixture.add_argument('--id',required=True)
    collection=actions.add_parser('collection',help='Bounded free read-only collection and fixed-window reliability')
    collection.add_argument('collection_action',choices=['prepare','start','status','verify','stop','worker'])
    collection.add_argument('--id')
    collection.add_argument('--preflight')
    collection.add_argument('--review')
    collection.add_argument('--seconds',type=int,default=259200)
    pendulum=actions.add_parser('pendulum',help='Free bounded historical archive import and conditional news-delay diagnostics')
    pendulum.add_argument('pendulum_action',choices=['fetch','analyze','inspect','reproduce'])
    pendulum.add_argument('--id',required=True,help='Bundle identifier, or run identifier for inspect')
    pendulum.add_argument('--spec',help='Frozen JSON fetch or delay specification')
    rewards=actions.add_parser('rewards',help='Free reward settings/books and offline quote/hedge scenarios')
    rewards.add_argument('reward_action',choices=['collect','scan','analyze','inspect','reproduce'])
    rewards.add_argument('--id',required=True,help='Capture identifier, or run identifier for inspect/reproduce')
    rewards.add_argument('--spec',help='Pre-capture JSON specification with pinned selection and source evidence')
    fills=actions.add_parser('fills',help='Public trades/books and conditional announcement queue/hedge research')
    fills.add_argument('fill_action',choices=['import-archive','collect','analyze','inspect','reproduce'])
    fills.add_argument('--id',required=True,help='Dataset identifier, or run identifier for inspect/reproduce')
    fills.add_argument('--spec',help='Frozen announcement fill specification')
    fills.add_argument('--selection',help='Frozen live market/source roster for collect')
    events=actions.add_parser('events',help='Auditable stream reconstruction and targeted event research')
    events.add_argument('event_action',choices=['import-archive','import-live','collect','analyze','inspect','reproduce'])
    events.add_argument('--id',required=True)
    events.add_argument('--spec',help='Frozen event research specification')
    events.add_argument('--source-id',help='Existing fill dataset for import-live')
    events.add_argument('--event',help='Frozen event/market selection for collection')
    events.add_argument('--capture-spec',help='Frozen bounded collection specification')
    windows=actions.add_parser('windows',help='Full 45-minute primary announcement windows with segmented raw storage')
    windows.add_argument('window_action',choices=['collect','status','analyze','inspect','reproduce'])
    windows.add_argument('--id',required=True)
    windows.add_argument('--spec')
    windows.add_argument('--selection')
    windows2=actions.add_parser('windows2',help='Concurrent free-source comparisons and informative announcement windows')
    windows2.add_argument('window_action',choices=['collect','status','analyze','inspect','reproduce'])
    windows2.add_argument('--id',required=True)
    windows2.add_argument('--spec')
    windows2.add_argument('--selection')
    windows3=actions.add_parser('windows3',help='Validated primary-source timing, liquid selection and repaired stream evidence')
    windows3.add_argument('window_action',choices=['prepare','collect','status','analyze','inspect','reproduce'])
    windows3.add_argument('--id',required=True)
    windows3.add_argument('--spec')
    windows3.add_argument('--selection')
    windows3.add_argument('--station',choices=['RKSI','KLGA'])
    windows3.add_argument('--date')
    windows4=actions.add_parser('windows4',help='Bounded independent REST/news capture with explicit failed-stream isolation')
    windows4.add_argument('window_action',choices=['collect','status','analyze','inspect','reproduce'])
    windows4.add_argument('--id',required=True)
    windows4.add_argument('--spec')
    windows4.add_argument('--selection')
    campaign=actions.add_parser('campaign',help='Finite data-gated strategy screening and retained falsification evidence')
    campaign.add_argument('campaign_action',choices=['run','inspect','reproduce'])
    campaign.add_argument('--id',required=True)
    campaign.add_argument('--spec')
    campaign2=actions.add_parser('campaign2',help='Prospectively bound v3/v4 strategy screen with unchanged economic rules')
    campaign2.add_argument('campaign_action',choices=['run','inspect','reproduce'])
    campaign2.add_argument('--id',required=True)
    campaign2.add_argument('--spec')
    campaign2.add_argument('--news-run-id',help='Optional sealed news analysis of this exact v3/v4 recording')
    relationships=actions.add_parser('relationships',help='Offline conditional payout floors and partial-fill stress tests')
    relationships.add_argument('relationship_action',choices=['run','inspect','reproduce'])
    relationships.add_argument('--id',required=True)
    relationships.add_argument('--spec')
    relationships.add_argument('--registry')


def destination(root, identifier):
    import re
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,120}', identifier):
        raise ValueError('Invalid episode identifier')
    base=Path(root)/catalogue.LAB/'episodes'
    base.mkdir(parents=True,exist_ok=True)
    if base.is_symlink() or not base.resolve().is_relative_to((Path(root)/catalogue.LAB).resolve()):
        raise ValueError('Episode store escapes lab root')
    result=base/identifier
    if result.exists() or result.is_symlink():
        raise ValueError('Episode destination already exists; old evidence will not be overwritten')
    return result


def _archive_interpreter(root):
    """Allow one fallback to the optional analysis environment."""
    interpreter = Path(root) / '.runtime/qlib/bin/python'
    if not interpreter.is_file() or Path(sys.executable).absolute() == interpreter.absolute():
        raise ValueError("PyArrow is required. Run python -m pip install -e '.[archive]' from the repository root.")
    return interpreter


def dispatch(root,args):
    action=args.lab_action
    if action=='relationships':
        from . import relationship_study
        if args.relationship_action=='run':
            if not args.spec or not args.registry:
                raise ValueError('Relationship run requires its frozen --spec and --registry')
            return relationship_study.run(root,args.id,args.spec,args.registry)
        if args.spec or args.registry:
            raise ValueError('Relationship review uses its original frozen inputs')
        return getattr(relationship_study,args.relationship_action)(root,args.id)
    if action=='windows4':
        from . import window4_study
        operation=args.window_action
        if operation=='collect':
            if not args.spec or not args.selection:raise ValueError('Window4 capture requires --spec and --selection')
            spec,_=window4_study.read_json(args.spec,window4_study.CONTROL_CAP)
            selection,body=window4_study.read_json(args.selection,window4_study.CONTROL_CAP)
            if window4_study.sha(body)!=spec.get('selection_sha256'):
                raise ValueError('Window4 selection differs from preregistered hash')
            return window4_study.collect(root,args.id,spec,selection)
        if args.spec or args.selection:raise ValueError('Window4 analysis uses frozen inputs')
        return getattr(window4_study,operation)(root,args.id)
    if action=='campaign2':
        from . import campaign2
        if args.campaign_action=='run':
            if not args.spec:raise ValueError('Campaign2 run requires its prospectively frozen --spec')
            from .reward_study import read_json
            spec,_=read_json(args.spec,500000)
            return campaign2.run(root,args.id,spec,news_run_id=args.news_run_id)
        if args.spec or args.news_run_id:raise ValueError('Campaign2 review uses its original frozen inputs')
        return getattr(campaign2,args.campaign_action)(root,args.id)
    if action=='campaign':
        from . import campaign
        if args.campaign_action=='run':
            if not args.spec:raise ValueError('Campaign run requires a frozen --spec')
            from .reward_study import read_json
            spec,_=read_json(args.spec,4000000)
            return campaign.run(root,args.id,spec)
        if args.spec:raise ValueError('Campaign review uses its original frozen inputs')
        return getattr(campaign,args.campaign_action)(root,args.id)
    if action=='windows3':
        from . import window3_study
        operation=args.window_action
        if operation=='prepare':
            if not args.station or not args.date or args.spec or args.selection:
                raise ValueError('Prepare requires --station and --date only')
            from . import window3_selection
            return window3_selection.prepare(root,args.id,args.station,args.date)
        if args.station or args.date:raise ValueError('Only preparation accepts station/date')
        if operation=='collect':
            if not args.spec or not args.selection:raise ValueError('Window capture requires --spec and --selection')
            spec,_=window3_study.read_json(args.spec,window3_study.CONTROL_CAP)
            selection,body=window3_study.read_json(args.selection,window3_study.CONTROL_CAP)
            if window3_study.sha(body)!=spec.get('selection_sha256'):
                raise ValueError('Window selection differs from preregistered hash')
            return window3_study.collect(root,args.id,spec,selection)
        if args.spec or args.selection:raise ValueError('Window analysis uses frozen inputs')
        return getattr(window3_study,operation)(root,args.id)
    if action=='windows2':
        from . import window2_study
        operation=args.window_action
        if operation=='collect':
            if not args.spec or not args.selection:raise ValueError('Window capture requires --spec and --selection')
            spec,_=window2_study.read_json(args.spec,window2_study.CONTROL_CAP)
            selection,selection_body=window2_study.read_json(args.selection,window2_study.CONTROL_CAP)
            if window2_study.sha(selection_body)!=spec.get('selection_sha256'):
                raise ValueError('Window selection differs from preregistered input hash')
            return window2_study.collect(root,args.id,spec,selection)
        if args.spec or args.selection:raise ValueError('Window analysis uses frozen inputs')
        return getattr(window2_study,operation)(root,args.id)
    if action=='windows':
        from . import window_study
        operation=args.window_action
        if operation=='collect':
            if not args.spec or not args.selection:raise ValueError('Window capture requires --spec and --selection')
            spec,_=window_study.read_json(args.spec,window_study.CONTROL_CAP)
            selection,selection_body=window_study.read_json(args.selection,window_study.CONTROL_CAP)
            if spec.get('selection_sha256') and window_study.sha(selection_body)!=spec['selection_sha256']:
                raise ValueError('Window selection differs from preregistered input hash')
            return window_study.collect(root,args.id,spec,selection)
        if args.spec or args.selection:raise ValueError('Window analysis uses frozen inputs')
        return getattr(window_study,operation)(root,args.id)
    if action=='events':
        from . import event_study
        operation=args.event_action
        if operation in {'collect','import-archive','import-live'}:
            if not args.spec:raise ValueError('Event acquisition requires --spec')
            if operation=='import-live' and not args.source_id:raise ValueError('import-live requires --source-id')
            if operation=='collect' and (not args.event or not args.capture_spec):raise ValueError('collect requires --event and --capture-spec')
            if operation=='import-archive':
                import importlib.util,json,subprocess
                if importlib.util.find_spec('pyarrow') is None:
                    interpreter=_archive_interpreter(root)
                    command=[str(interpreter),'-B',str(Path(root)/'terminal.py'),'lab','events',operation,'--id',args.id,'--spec',str(Path(args.spec).resolve())]
                    try:child=subprocess.run(command,cwd=root,capture_output=True,text=True,timeout=900)
                    except subprocess.TimeoutExpired as exc:raise ValueError('Event import exceeded 15 minutes. partial evidence retained') from exc
                    try:result=json.loads(child.stdout)
                    except (ValueError,TypeError) as exc:raise ValueError('Event import failed: '+child.stderr[-1500:]) from exc
                    if child.returncode and result.get('status')!='failed':raise ValueError('Event import failed: '+str(result))
                    return result
            spec,_=event_study.read_json(args.spec,500_000)
            if operation=='import-archive':return event_study.import_archive(root,args.id,spec)
            if operation=='import-live':return event_study.import_live(root,args.id,spec,args.source_id)
            return event_study.collect(root,args.id,spec,args.event,args.capture_spec)
        if args.spec or args.source_id or args.event or args.capture_spec:raise ValueError('Event analysis uses its frozen input specification')
        if operation=='analyze':return event_study.analyze(root,args.id)
        if operation=='inspect':return event_study.inspect(root,args.id)
        return event_study.reproduce(root,args.id)
    if action=='fills':
        from . import fill_study
        operation=args.fill_action
        if operation in {'collect','import-archive'}:
            if not args.spec:raise ValueError('Fill data acquisition requires --spec')
            if operation=='collect' and not args.selection:raise ValueError('Fill collect requires --selection')
            if operation=='import-archive':
                import importlib.util, json, subprocess
                if importlib.util.find_spec('pyarrow') is None:
                    interpreter=_archive_interpreter(root)
                    command=[str(interpreter),'-B',str(Path(root)/'terminal.py'),'lab','fills',operation,
                             '--id',args.id,'--spec',str(Path(args.spec).resolve())]
                    try:child=subprocess.run(command,cwd=root,capture_output=True,text=True,timeout=900)
                    except subprocess.TimeoutExpired as exc:
                        raise ValueError('Bounded archive import exceeded 15 minutes. partial artifacts retained') from exc
                    try:result=json.loads(child.stdout)
                    except (ValueError,TypeError) as exc:raise ValueError('Archive import failed: '+child.stderr[-1000:]) from exc
                    if child.returncode and result.get('status')!='failed':raise ValueError('Archive import failed: '+str(result))
                    return result
            spec,_=fill_study.read_json(args.spec,500_000)
            if operation=='collect':return fill_study.collect(root,args.id,spec,args.selection)
            return fill_study.import_archive(root,args.id,spec)
        if args.spec or args.selection:raise ValueError('Fill analysis uses the specification frozen with its dataset')
        if operation=='analyze':return fill_study.analyze(root,args.id)
        if operation=='inspect':return fill_study.inspect(root,args.id)
        if operation=='reproduce':return fill_study.reproduce(root,args.id)
    if action=='rewards':
        from . import reward_study
        operation=args.reward_action
        if operation=='collect':
            if not args.spec:raise ValueError('rewards collect requires --spec')
            spec,_=reward_study.read_json(args.spec,500_000)
            return reward_study.collect(root,args.id,spec)
        if args.spec:raise ValueError('Reward analysis uses the specification frozen before capture')
        if operation=='scan':return reward_study.scan(root,args.id)
        if operation=='analyze':return reward_study.analyze(root,args.id)
        if operation=='inspect':return reward_study.inspect(root,args.id)
        if operation=='reproduce':return reward_study.reproduce(root,args.id)
    if action=='pendulum':
        from . import pendulum_study
        operation=args.pendulum_action
        if operation=='inspect':return pendulum_study.inspect(root,args.id)
        if operation in {'fetch','analyze'} and not args.spec:raise ValueError('pendulum fetch/analyze requires --spec')
        if operation in {'analyze','reproduce'}:
            # Reuse the installed isolated analytical runtime. Do not add Arrow
            # to the live service interpreter or change collector dependencies.
            import importlib.util, json, subprocess
            if importlib.util.find_spec('pyarrow') is None:
                interpreter=_archive_interpreter(root)
                command=[str(interpreter),'-B',str(Path(root)/'terminal.py'),'lab','pendulum',operation,'--id',args.id]
                if args.spec:command+=['--spec',str(Path(args.spec).resolve())]
                try:child=subprocess.run(command,cwd=root,capture_output=True,text=True,timeout=900)
                except subprocess.TimeoutExpired as exc:
                    raise ValueError('Bounded archive analysis exceeded 15 minutes. partial artifacts remain retained') from exc
                try:result=json.loads(child.stdout)
                except (ValueError,TypeError) as exc:
                    raise ValueError('Analytical subprocess failed: '+child.stderr[-1000:]) from exc
                if child.returncode and result.get('status')!='failed':
                    raise ValueError('Analytical subprocess failed: '+str(result))
                return result
        if operation=='reproduce':return pendulum_study.reproduce(root,args.id)
        spec,_=pendulum_study.read_json(args.spec)
        if operation=='fetch':return pendulum_study.fetch(root,args.id,spec)
        if operation=='analyze':return pendulum_study.analyze(root,args.id,spec)
    if action=='collection':
        from . import acquisition
        operation=args.collection_action
        if operation=='status':return acquisition.status(root,args.id)
        if not args.id:raise ValueError('collection action requires --id')
        if operation=='prepare':
            if not args.preflight or not args.review:raise ValueError('prepare requires --preflight and --review')
            return acquisition.prepare(root,args.id,args.preflight,args.review,args.seconds)
        if operation=='start':return acquisition.start(root,args.id)
        if operation=='verify':return acquisition.status(root,args.id,verify=True)
        if operation=='stop':return acquisition.request_stop(root,args.id)
        if operation=='worker':return acquisition.worker_entry(root,args.id)
    if action=='catalogue':return catalogue.overview(root)
    if action=='import-retained':
        from .retained import import_retained_capture
        with studies.writing(root,32_000_000):
            path=destination(root,args.id)
            return import_retained_capture(root,Path(root)/catalogue.CAPTURE/'capture',path,max_output_bytes=32_000_000)
    if action=='import-fixture':
        from .episodes import write_episode
        payload=catalogue.read_json(args.file)
        meta=payload.get('metadata',{})
        if meta.get('data_kind')!='synthetic':
            raise ValueError('This command accepts only explicitly synthetic fixtures')
        meta={**meta,'episode_id':args.id,'independent_event_id':None}
        with studies.writing(root,4_000_000):
            return write_episode(destination(root,args.id),meta,payload['records'],max_output_bytes=4_000_000)
    if action=='demo':
        from tempfile import TemporaryDirectory
        from .episodes import load_manifest
        from .replay import build_closed_fixture
        identifier='synthetic-closed-ledger-v1'
        with studies.writing(root,4_000_000) as base:
            episode = base / 'episodes' / identifier
            if episode.exists():
                # Never replay arbitrary data under the demo's name or overwrite old evidence.
                with TemporaryDirectory(dir=base) as temporary:
                    fixture = build_closed_fixture(Path(temporary) / identifier)
                    if load_manifest(episode, verify=True) != fixture['manifest']:
                        raise ValueError('Saved demo differs from the built-in example')
            else:
                fixture = build_closed_fixture(destination(root, identifier))
            inputs=base/'inputs';inputs.mkdir(exist_ok=True)
            specpath=inputs/(identifier+'.json')
            if specpath.exists():
                if catalogue.read_json(specpath) != fixture['spec']:
                    raise ValueError('Saved demo specification differs from the built-in example')
            else:
                studies.save_json(specpath,fixture['spec'])
        result=studies.run_replay(root,identifier,fixture['spec'])
        return {**result,'hand_worked_expected':fixture['expected'],'spec_path':str(specpath)}
    if action=='verify':
        from .episodes import load_manifest, iter_records
        path=catalogue.contained(Path(root)/catalogue.LAB/'episodes',args.id)
        manifest=load_manifest(path,verify=False)
        count=sum(1 for _ in iter_records(path,verify=True,expected_manifest=manifest))
        return {'id':args.id,'integrity':'verified','records_checked':count,'manifest':manifest,
                'raw_source_verified_this_command':False,'real_orders':0}
    if action=='episode':return catalogue.episode_detail(root,args.id,args.token,args.limit)
    if action=='readiness':return studies.source_readiness(root,args.id)
    if action=='replay':return studies.run_replay(root,args.episode,catalogue.read_json(args.spec))
    if action=='runs':return studies.run_detail(root,args.id) if args.id else studies.run_list(root)
    if action=='reproduce':return studies.reproduce(root,args.id)
    if action=='storage':
        from .storage import storage_ledger, capacity_projection
        capture=catalogue.capture_evidence(root)
        ledger=storage_ledger([Path(root)/catalogue.LAB],catalogue.MAX_LAB_BYTES)
        projection=capacity_projection(capture['journal_committed_bytes'],capture['duration_seconds'],3,
                                       cap_bytes=catalogue.MAX_LAB_BYTES) if capture.get('duration_seconds') else None
        return {**ledger,'legacy_pool_unchanged':True,'deletion_enabled':False,
                'three_day_unfiltered_journal_projection':projection,
                'note':'New store contains derived artifacts; the old six-root recorder pool keeps its separate2GB cap.'}
    if action in {'archive','restore'}:
        import re
        from .storage import archive_episode,restore_episode
        from .episodes import _path
        if not re.fullmatch(r'[A-Za-z0-9_-]{1,120}',args.id):
            raise ValueError('Invalid episode identifier')
        with studies.writing(root,32_000_000) as base:
            archives=_path(base/'archives');archives.mkdir(exist_ok=True)
            archive=archives/(args.id+'.tar')
            if action=='archive':
                source=catalogue.contained(base/'episodes',args.id)
                return archive_episode(source,archive,cap_bytes=32_000_000)
            restored=_path(base/'restored');restored.mkdir(exist_ok=True)
            return restore_episode(archive,restored/args.id,cap_bytes=32_000_000)
    raise ValueError('Unknown lab action')
