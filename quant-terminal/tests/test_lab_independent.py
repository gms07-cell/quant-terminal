"""Independent reference arithmetic and adversarial evidence checks.

These fixtures are invented software cases and never constitute market data.
The reference arithmetic deliberately avoids calling implementation fee helpers.
"""
from copy import deepcopy
from argparse import Namespace
from decimal import Decimal
import gzip
import hashlib
import json
import io
import tarfile
from pathlib import Path

import pytest

from terminal.prediction_lab import episodes
from terminal.prediction_lab.ledger import Ledger
from terminal.prediction_lab.replay import replay_episode


N = 1_000_000_000
RULES = 'Synthetic independent test: payout is specified by a verified resolution record.'
RULE_HASH = hashlib.sha256(RULES.encode()).hexdigest()


def records():
    return [
        {'kind':'contract','id':'c','available_ns':0,'market_id':'m','token_id':'Y','outcome':'YES',
         'rules':RULES,'rules_sha256':RULE_HASH,'tick_size':'0.01','min_order_size':'1',
         'quantity_step':'0.01','trading_status':'open'},
        {'kind':'fee','id':'f','available_ns':0,'market_id':'m','model':'flat_cash_per_share',
         'parameters':{'rate':'0.02'},'verified':True,'valid_until_ns':100*N,
         'source_ref':{'kind':'independent_synthetic_fixture'}},
        {'kind':'book','id':'b','available_ns':N,'received_ns':N,'market_id':'m','token_id':'Y',
         'valid':True,'tick_size':'0.01','min_order_size':'1',
         'bids':[{'price':'0.20','size':'3'}],
         'asks':[{'price':'0.25','size':'5'},{'price':'0.40','size':'3'}],
         'source_ref':{'kind':'independent_synthetic_fixture'}},
        {'kind':'settlement','id':'s','available_ns':30*N,'market_id':'m','token_id':'Y',
         'payout_per_share':'0.5','redeemable_ns':50*N,'verified':True,
         'rules_sha256':RULE_HASH,'evidence':{'kind':'independent_synthetic_fixture'}},
    ]


def spec(end=60*N):
    return {'initial_cash':'20','max_book_age_ns':10*N,'fee_max_age_ns':100*N,'end_ns':end,
            'orders':[{'id':'first','token_id':'Y','side':'buy','quantity':'4','decision_ns':N,'arrival_ns':2*N},
                      {'id':'second','token_id':'Y','side':'buy','quantity':'6','decision_ns':2*N,'arrival_ns':3*N},
                      {'id':'sale','token_id':'Y','side':'sell','quantity':'3','decision_ns':3*N,'arrival_ns':4*N}]}


def make_episode(tmp_path, rows=None, name='episode'):
    folder=tmp_path/name
    episodes.write_episode(folder, {'episode_id':name,'data_kind':'synthetic','independent_event_id':None,
                                   'claims':{'observed_events':0,'real_orders':0},
                                   'limitations':['Independent software fixture.'],'provenance':{}}, rows or records())
    return folder


def test_independent_cash_depth_fee_and_locked_redemption_reference(tmp_path):
    folder=make_episode(tmp_path)
    early=replay_episode(folder,spec(40*N))
    final=replay_episode(folder,spec())
    # Initial20 minus4*.25+.08 minus1*.25+3*.4+.08 plus3*.2-.06.
    expected_cash=Decimal('20')-Decimal('1.08')-Decimal('1.53')+Decimal('0.54')
    expected_locked=Decimal('5')*Decimal('0.5')
    assert expected_cash==Decimal('17.93')
    assert Decimal(early['balance']['cash'])==expected_cash
    assert Decimal(early['balance']['locked_settlement_cash'])==expected_locked
    assert early['balance']['cash_pnl_is_total_pnl'] is False
    assert Decimal(final['balance']['cash'])==expected_cash+expected_locked
    assert Decimal(final['balance']['fees_paid'])==Decimal('0.22')
    assert final['balance']['positions']=={} and final['balance']['receivables']=={}
    assert final['balance']['cash_pnl_is_total_pnl'] is True
    assert final['actions'][1]['status']=='partial'
    assert Decimal(final['actions'][1]['filled_quantity'])==4
    assert Decimal(final['actions'][1]['remaining_quantity'])==2
    assert sum(Decimal(f['quantity']) for a in final['actions'][:2] for f in a['fills'])==8
    assert final['actual_fills']==final['real_orders']==0
    assert final['empirical_performance_eligible'] is False


def test_future_changed_resolution_and_future_book_cannot_change_past_actions(tmp_path):
    original=records()
    changed=deepcopy(original)
    changed[-1]['payout_per_share']='0'
    future={**deepcopy(original[2]),'id':'future','available_ns':20*N,'received_ns':20*N,
            'asks':[{'price':'0.99','size':'9999'}]}
    changed.insert(3,future)
    one=replay_episode(make_episode(tmp_path,original,'before'),spec())
    two=replay_episode(make_episode(tmp_path,changed,'after'),spec())
    assert one['actions']==two['actions']
    assert [r for r in one['ledger'] if r['at_ns']<20*N]==[r for r in two['ledger'] if r['at_ns']<20*N]
    assert one['balance']['cash']!=two['balance']['cash']


def test_later_fee_cannot_retroactively_authorize_an_earlier_decision(tmp_path):
    rows=records()
    rows[1]['available_ns']=2*N
    rows.sort(key=lambda r:r['available_ns'])
    scenario=spec()
    scenario['orders']=scenario['orders'][:1]
    report=replay_episode(make_episode(tmp_path,rows),scenario)
    assert report['actions'][0]['status']=='rejected'
    assert 'missing_fee' in report['actions'][0]['reason']
    assert report['simulated_fill_count']==0


def test_rule_change_in_flight_abstains(tmp_path):
    rows=records()
    update=deepcopy(rows[0])
    update.update(id='new-rules',available_ns=1500000000,rules='Different synthetic resolution clause')
    update['rules_sha256']=hashlib.sha256(update['rules'].encode()).hexdigest()
    rows.insert(3,update)
    report=replay_episode(make_episode(tmp_path,rows),spec())
    assert report['actions'][0]['status']=='rejected'
    assert 'changed_in_flight' in report['actions'][0]['reason']


def test_fractional_cash_capacity_never_overdraws(tmp_path):
    rows=records()
    rows[1]['parameters']['rate']='0.01'
    rows[2]['asks']=[{'price':'0.33','size':'8'}]
    scenario=spec(10*N)
    scenario['initial_cash']='1'
    scenario['orders']=scenario['orders'][:1]
    scenario['orders'][0]['quantity']='5'
    report=replay_episode(make_episode(tmp_path,rows),scenario)
    assert Decimal(report['actions'][0]['filled_quantity'])==Decimal('2.94')
    assert Decimal(report['balance']['cash'])==Decimal('0.0004')
    assert all(Decimal(entry['cash_after'])>=0 for entry in report['ledger'])


def test_ws_diagnostic_gap_does_not_poison_independent_rest_snapshot(tmp_path):
    rows=records()
    rows.insert(3,{'kind':'gap','id':'diagnostic','available_ns':1500000000,
                   'scope':'ws_diagnostic_only','invalidates_primary_sampled_books':False})
    scenario=spec(10*N);scenario['orders']=scenario['orders'][:1]
    report=replay_episode(make_episode(tmp_path,rows),scenario)
    assert report['actions'][0]['status']=='filled'


def test_true_gap_requires_later_snapshot(tmp_path):
    rows=records()
    rows.insert(3,{'kind':'gap','id':'gap','available_ns':1500000000,
                   'scope':'primary','invalidates_primary_sampled_books':True})
    scenario=spec(10*N);scenario['orders']=scenario['orders'][:1]
    report=replay_episode(make_episode(tmp_path,rows),scenario)
    assert report['actions'][0]['status']=='rejected'
    assert 'gap' in report['actions'][0]['reason']


def test_unknown_settlement_keeps_cash_locked_and_blocks_trading(tmp_path):
    rows=records()
    rows[-1]['verified']=False
    scenario=spec()
    report=replay_episode(make_episode(tmp_path,rows),scenario)
    assert report['exclusions'][0]['reason']=='unverified_settlement'
    assert report['balance']['positions']=={'Y':'5'}
    assert report['balance']['cash_pnl_is_total_pnl'] is False


def test_no_event_cannot_claim_independent_announcement(tmp_path):
    folder=make_episode(tmp_path)
    path=folder/'manifest.json'
    manifest=json.loads(path.read_bytes());manifest['independent_event_id']='invented-news-event'
    path.write_text(json.dumps(manifest))
    with pytest.raises(ValueError,match='no.event'):
        episodes.load_manifest(folder,verify=True)


def test_corrupt_artifact_and_inner_symlink_rejected(tmp_path):
    folder=make_episode(tmp_path)
    path=folder/'records.jsonl.gz'
    raw=path.read_bytes()
    path.write_bytes(raw[:-1]+bytes([raw[-1]^1]))
    with pytest.raises(ValueError,match='checksum'):
        episodes.load_manifest(folder,verify=True)
    path.unlink();(folder/'alias.gz').write_bytes(raw);path.symlink_to(folder/'alias.gz')
    with pytest.raises(ValueError,match='(?i)symlink'):
        episodes.load_manifest(folder,verify=True)


def test_decompression_line_budget_enforced_even_with_matching_checksum(tmp_path,monkeypatch):
    folder=make_episode(tmp_path)
    monkeypatch.setattr(episodes,'MAX_RECORD',64)
    with pytest.raises(ValueError,match='expansion'):
        episodes.load_manifest(folder,verify=True)


def test_checked_compressed_snapshot_cannot_be_changed_in_place_before_parse(tmp_path,monkeypatch):
    folder=make_episode(tmp_path)
    path=folder/'records.jsonl.gz'
    original=gzip.GzipFile
    fired=False
    def replace_on_decompression(*args,**kwargs):
        nonlocal fired
        if not fired and kwargs.get('mode')=='rb':
            fired=True
            body=gzip.decompress(path.read_bytes()).replace(b'"size":"5"',b'"size":"9"')
            path.write_bytes(gzip.compress(body,mtime=0))
        return original(*args,**kwargs)
    monkeypatch.setattr(episodes.gzip,'GzipFile',replace_on_decompression)
    try:
        observed=list(episodes.iter_records(folder,verify=True))
    except ValueError:
        return  # Explicit integrity failure is also safe.
    assert observed[2]['asks'][0]['size']=='5', 'Parsed unchecked in-place replacement bytes'


def test_direct_ledger_overdue_redemption_cannot_destroy_receivable():
    ledger=Ledger('10')
    ledger.fill('Y','buy','1','0.5','0',1,order_id='one')
    ledger.resolve('Y','1',10,20,evidence={'synthetic':True})
    try:
        ledger.fill('OTHER','buy','1','0.2','0',30,order_id='two')
        ledger.advance(40)
    except ValueError:
        # A deliberate rejection may leave cash locked, but may never erase it.
        assert 'Y' in ledger.receivables
    else:
        assert Decimal(ledger.snapshot()['cash'])==Decimal('10.3')


def test_lab_writes_cannot_follow_an_ancestor_directory_symlink(tmp_path):
    from terminal.prediction_lab.studies import writing
    root=tmp_path/'project';root.mkdir()
    external=tmp_path/'external';external.mkdir()
    (root/'output').symlink_to(external,target_is_directory=True)
    with pytest.raises(ValueError,match='(?i)symlink'):
        with writing(root,100):
            pass


def test_catalogue_containment_cannot_hide_symlinked_base(tmp_path):
    from terminal.prediction_lab.catalogue import contained
    actual=tmp_path/'actual';(actual/'episode').mkdir(parents=True)
    alias=tmp_path/'alias';alias.symlink_to(actual,target_is_directory=True)
    with pytest.raises(ValueError):
        contained(alias,'episode')


def test_storage_inventory_must_not_omit_symlinked_directories(tmp_path):
    from terminal.prediction_lab.catalogue import inventory_bytes
    outside=tmp_path/'outside';outside.mkdir();(outside/'large').write_bytes(b'raw')
    root=tmp_path/'lab';root.mkdir();(root/'hidden').symlink_to(outside,target_is_directory=True)
    with pytest.raises(ValueError,match='(?i)symlink'):
        inventory_bytes(root)


def test_run_reader_requires_full_manifest_contract(tmp_path):
    from terminal.prediction_lab.catalogue import LAB
    from terminal.prediction_lab.studies import run_replay,run_detail
    folder=tmp_path/LAB/'episodes'/'episode'
    folder.parent.mkdir(parents=True)
    make_episode(folder.parent)
    result=run_replay(tmp_path,'episode',spec())
    run_path=tmp_path/LAB/'runs'/result['run_id']/'manifest.json'
    manifest=json.loads(run_path.read_bytes())
    manifest['schema']='other/run-v9'
    run_path.write_text(json.dumps(manifest))
    with pytest.raises(ValueError):
        run_detail(tmp_path,result['run_id'])


def test_run_reader_rejects_manifest_symlink(tmp_path):
    from terminal.prediction_lab.catalogue import LAB
    from terminal.prediction_lab.studies import run_replay,run_detail
    folder=tmp_path/LAB/'episodes'/'episode';folder.parent.mkdir(parents=True)
    make_episode(folder.parent)
    result=run_replay(tmp_path,'episode',spec())
    path=tmp_path/LAB/'runs'/result['run_id']/'manifest.json'
    snapshot=path.read_bytes();path.unlink()
    (path.parent/'replacement.json').write_bytes(snapshot)
    path.symlink_to(path.parent/'replacement.json')
    with pytest.raises(ValueError):
        run_detail(tmp_path,result['run_id'])


def test_content_dedup_preserves_each_distinct_receipt(tmp_path):
    from terminal.prediction_lab.storage import put_object,append_receipt,read_object,storage_ledger
    root=tmp_path/'objects'
    a=put_object(root,b'unchanged official body')
    b=put_object(root,b'unchanged official body')
    assert a['sha256']==b['sha256'] and b['deduplicated'] is True
    for index in range(3):
        append_receipt(root,{'id':f'receipt-{index}','body_sha256':a['sha256'],'received_ns':index})
    assert len(list((root/'objects').glob('*.gz')))==1
    assert len(list((root/'receipts').glob('*.json')))==3
    assert read_object(root,a['sha256'])==b'unchanged official body'
    used=sum(p.stat().st_size for p in root.rglob('*') if p.is_file())
    assert storage_ledger([root,root/'objects'])['used_bytes']==used


def test_normalized_archive_restore_has_identical_bytes_and_ledger(tmp_path):
    from terminal.prediction_lab.storage import archive_episode,restore_episode
    original=make_episode(tmp_path)
    archive=tmp_path/'archive'/'episode.tar'
    saved=archive_episode(original,archive)
    restored=tmp_path/'restored'/'episode'
    result=restore_episode(archive,restored)
    for name in ('manifest.json','records.jsonl.gz'):
        assert (original/name).read_bytes()==(restored/name).read_bytes()
    assert replay_episode(original,spec())==replay_episode(restored,spec())
    assert saved['external_raw_evidence_included'] is False
    assert result['raw_source_authenticity_rechecked'] is False


def test_failed_restore_cannot_exceed_reserved_storage_cap(tmp_path):
    from terminal.prediction_lab.storage import restore_episode,storage_ledger
    archive=tmp_path/'bad.tar'
    payloads={'manifest.json':b'{}','records.jsonl.gz':b'broken gzip'}
    with tarfile.open(archive,'w:') as target:
        for name,raw in payloads.items():
            info=tarfile.TarInfo(name);info.size=len(raw)
            target.addfile(info,io.BytesIO(raw))
    parent=tmp_path/'restore';parent.mkdir()
    cap=sum(map(len,payloads.values()))
    with pytest.raises(ValueError):
        restore_episode(archive,parent/'episode',cap_bytes=cap)
    assert storage_ledger([parent],cap)['used_bytes']<=cap


def test_book_condition_and_protocol_must_match_contract_identity(tmp_path):
    rows=records()
    rows[0].update(condition_id='condition-A',protocol='v2')
    rows[1].update(condition_id='condition-A',protocol='v2')
    rows[2].update(condition_id='condition-B',protocol='v1')
    scenario=spec(10*N);scenario['orders']=scenario['orders'][:1]
    report=replay_episode(make_episode(tmp_path,rows),scenario)
    assert report['actions'][0]['status']=='rejected'
    assert report['simulated_fill_count']==0


def test_condition_identity_change_in_flight_must_abstain(tmp_path):
    rows=records()
    rows[0].update(condition_id='condition-A',protocol='v2')
    rows[1].update(condition_id='condition-A',protocol='v2')
    rows[2].update(condition_id='condition-A',protocol='v2')
    later_contract={**deepcopy(rows[0]),'id':'new-condition','available_ns':1500000000,
                    'condition_id':'condition-B'}
    later_fee={**deepcopy(rows[1]),'id':'new-fee','available_ns':1500000000,
               'condition_id':'condition-B'}
    later_book={**deepcopy(rows[2]),'id':'new-book','available_ns':1500000000,
                'received_ns':1500000000,'condition_id':'condition-B'}
    rows[3:3]=[later_contract,later_fee,later_book]
    scenario=spec(10*N);scenario['orders']=scenario['orders'][:1]
    report=replay_episode(make_episode(tmp_path,rows),scenario)
    assert report['actions'][0]['status']=='rejected'
    assert report['simulated_fill_count']==0


@pytest.mark.parametrize('consumer',['detail','readiness'])
def test_displayed_manifest_cannot_race_with_different_record_tape(tmp_path,monkeypatch,consumer):
    from terminal.prediction_lab.catalogue import LAB,episode_detail
    from terminal.prediction_lab.studies import source_readiness
    parent=tmp_path/LAB/'episodes';parent.mkdir(parents=True)
    folder=make_episode(parent)
    changed=records();changed[2]['asks'][0]['size']='99'
    replacement=make_episode(tmp_path,changed,'replacement')
    load=episodes.load_manifest
    replaced=False
    def swap_after_manifest(path,*args,**kwargs):
        nonlocal replaced
        manifest=load(path,*args,**kwargs)
        if not replaced:
            replaced=True
            for name in ('records.jsonl.gz','manifest.json'):
                (folder/name).write_bytes((replacement/name).read_bytes())
        return manifest
    monkeypatch.setattr(episodes,'load_manifest',swap_after_manifest)
    with pytest.raises(ValueError):
        (episode_detail if consumer=='detail' else source_readiness)(tmp_path,'episode')


def test_corrupted_frozen_execution_source_withholds_completed_run(tmp_path):
    from terminal.prediction_lab.catalogue import LAB
    from terminal.prediction_lab.studies import run_replay,run_detail,reproduce
    parent=tmp_path/LAB/'episodes';parent.mkdir(parents=True)
    make_episode(parent)
    run=run_replay(tmp_path,'episode',spec())
    source=tmp_path/LAB/'runs'/run['run_id']/'source/ledger.py'
    source.write_bytes(source.read_bytes()+b'\n# altered after completion\n')
    with pytest.raises(ValueError,match='checksum'):
        run_detail(tmp_path,run['run_id'],verify_all=True)
    with pytest.raises(ValueError,match='checksum'):
        reproduce(tmp_path,run['run_id'])


@pytest.mark.parametrize('field,wrong',[('condition_id','condition-B'),('protocol','v1'),('outcome','NO')])
def test_mismatched_declared_settlement_identity_cannot_release_cash(tmp_path,field,wrong):
    rows=records()
    rows[0].update(condition_id='condition-A',protocol='v2')
    rows[1].update(condition_id='condition-A',protocol='v2')
    rows[2].update(condition_id='condition-A',protocol='v2')
    rows[-1].update(condition_id='condition-A',protocol='v2',outcome='YES')
    rows[-1][field]=wrong
    report=replay_episode(make_episode(tmp_path,rows),spec())
    assert Decimal(report['balance']['cash'])==Decimal('17.93')
    assert report['balance']['positions']=={'Y':'5'}
    assert not report['balance']['cash_pnl_is_total_pnl']
    assert report['exclusions']


def test_cli_restore_recovers_when_original_episode_is_absent(tmp_path):
    from terminal.prediction_lab.catalogue import LAB
    from terminal.prediction_lab.cli import dispatch
    parent=tmp_path/LAB/'episodes';parent.mkdir(parents=True)
    original=make_episode(parent)
    dispatch(tmp_path,Namespace(lab_action='archive',id='episode'))
    # Only an invented fixture is moved; no retained project evidence is changed.
    original.rename(tmp_path/'missing-original-fixture')
    result=dispatch(tmp_path,Namespace(lab_action='restore',id='episode'))
    assert result['integrity']=='verified'
    restored=tmp_path/LAB/'restored'/'episode'
    assert (restored/'records.jsonl.gz').read_bytes()==(tmp_path/'missing-original-fixture'/'records.jsonl.gz').read_bytes()
