"""Bounded data/artifact integrity and frozen fill experiment integration."""
import argparse
import json
from types import SimpleNamespace

import pytest

from terminal.prediction_lab import fill_study as study
from terminal.prediction_lab import cli


def spec():
    return {'schema':'prediction-lab/announcement-fill-spec-v1','capture':dict(study.CAPTURE),
        'simulation':{'quote_size':'10'},'archive':{'bundle_path':'archive','roster_path':'roster.json',
        'bundle_manifest_sha256':'a'*64,'roster_sha256':'b'*64,'window_before_ms':60000,'window_after_ms':130000}}


def closed_run(tmp_path):
    folder=tmp_path/study.POOL/'runs'/'fixture';folder.mkdir(parents=True)
    study.write_json(folder/'spec.json',spec())
    study.write_json(folder/'dataset-manifest.json',{})
    for name in study.SOURCE_NAMES:study.write_bytes(folder/'source'/name,b'# trusted frozen fixture\n')
    report={'run_id':'fixture','dataset_id':'dataset','status':'completed','result':{'rows':[]}}
    compressed,metadata=study.compressed_bytes(report)
    study.write_bytes(folder/'report.json.gz',compressed)
    study.write_json(folder/'report.json',{**report,**metadata,'full_report':'report.json.gz'})
    study.seal(folder,'run','fixture','completed',study.RUN_RESERVE)
    return folder


@pytest.mark.parametrize('name',['spec.json','dataset-manifest.json','source/fill_simulator.py','report.json','report.json.gz'])
def test_frozen_data_code_spec_report_tamper_rejected(tmp_path,name):
    folder=closed_run(tmp_path)
    assert study.inspect(tmp_path,'fixture')['artifact_integrity']=='verified'
    (folder/name).write_bytes(b'changed')
    with pytest.raises(ValueError,match='hash mismatch'):study.inspect(tmp_path,'fixture')


def test_decode_bounds_and_exact_uncompressed_checksum(tmp_path,monkeypatch):
    folder=closed_run(tmp_path)
    index=json.loads((folder/'report.json').read_text());index['uncompressed_sha256']='0'*64
    with pytest.raises(ValueError,match='size/hash'):
        study.load_compressed(folder,'report.json.gz',index,study.RUN_RESERVE)
    monkeypatch.setattr(study,'MAX_DECODED',10)
    with pytest.raises(ValueError,match='bound'):
        study.load_compressed(folder,'report.json.gz',index,study.RUN_RESERVE)


def test_compression_is_deterministic():
    assert study.compressed_bytes({'rows':[1,2,3]})==study.compressed_bytes({'rows':[1,2,3]})


def test_unsafe_input_paths_and_wrong_capture_window_rejected():
    value=spec();study.validate_spec(value)
    value['archive']['bundle_path']='../escape'
    with pytest.raises(ValueError):study.validate_spec(value)
    value=spec();value['capture']['duration_seconds']=3600
    with pytest.raises(ValueError,match='specification'):study.validate_spec(value)


def test_unlisted_files_and_symlinks_rejected(tmp_path):
    folder=closed_run(tmp_path);(folder/'extra').write_bytes(b'extra')
    with pytest.raises(ValueError,match='roster'):study.inspect(tmp_path,'fixture')
    (folder/'extra').unlink();(folder/'extra').symlink_to(folder/'spec.json')
    with pytest.raises(ValueError,match='symlink'):study.inspect(tmp_path,'fixture')


def test_pool_reservation_retains_evidence_and_excludes_concurrent_writer(tmp_path,monkeypatch):
    base=tmp_path/study.POOL;base.mkdir(parents=True)
    original=base/'preserve';original.write_bytes(b'keep')
    monkeypatch.setattr(study,'POOL_CAP',10)
    with pytest.raises(ValueError,match='reserve'):
        with study.writing(tmp_path,8):pytest.fail('over budget')
    assert original.read_bytes()==b'keep'
    monkeypatch.setattr(study,'POOL_CAP',192000000)
    monkeypatch.setattr(study.shutil,'disk_usage',lambda _:SimpleNamespace(free=10000000000))
    with study.writing(tmp_path,1000):
        with pytest.raises(ValueError,match='Another'):
            with study.writing(tmp_path,1000):pytest.fail('second writer')


def test_disk_floor_is_preserved(tmp_path,monkeypatch):
    monkeypatch.setattr(study.shutil,'disk_usage',lambda _:SimpleNamespace(free=5000000100))
    with pytest.raises(ValueError,match='free-space'):
        with study.writing(tmp_path,1000):pytest.fail('disk floor')


def test_existing_artifact_cannot_be_overwritten(tmp_path):
    file=tmp_path/'original';study.write_json(file,{'before':True})
    with pytest.raises(FileExistsError):study.write_json(file,{'after':True})
    assert study.read_json(file)[0]=={'before':True}


def test_analysis_cannot_replace_frozen_parameters(tmp_path):
    parser=argparse.ArgumentParser();cli.configure(parser.add_subparsers(dest='command'))
    args=parser.parse_args(['lab','fills','analyze','--id','fixture','--spec','different.json'])
    with pytest.raises(ValueError,match='frozen'):cli.dispatch(tmp_path,args)
