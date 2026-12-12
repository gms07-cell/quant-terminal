from copy import deepcopy
from datetime import datetime, timezone, timedelta
import json
from pathlib import Path
import time

import pytest

from terminal import basket_data as b


def event(eid='1', **changes):
    end=(datetime.now(timezone.utc)+timedelta(days=3)).isoformat()
    gid='0x'+str(eid).zfill(64)
    obj={'id':eid,'title':'A complete test event','description':'Exactly one wins; test fixture only.',
         'active':True,'closed':False,'archived':False,'negRisk':True,'negRiskAugmented':False,
         'negRiskMarketID':gid,'endDate':end,'markets':[]}
    for i in range(3):
        mid=str(int(eid)*100+i)
        obj['markets'].append({'id':mid,'question':'Will '+mid+' win?','description':'Fixture rules '+mid,
            'active':True,'closed':False,'archived':False,'acceptingOrders':True,'enableOrderBook':True,
            'negRisk':True,'negRiskMarketID':gid,'negRiskOther':False,'version':'v1',
            'conditionId':'0x'+mid.zfill(64),'outcomes':'["Yes","No"]',
            'clobTokenIds':json.dumps([str(int(mid)*2),str(int(mid)*2+1)]),
            'orderMinSize':5,'orderPriceMinTickSize':.01,'feesEnabled':True,
            'feeSchedule':{'rate':.05,'exponent':1,'takerOnly':True},'endDate':end})
    obj.update(changes)
    return obj


def normalize(e):
    now=datetime.now(timezone.utc)
    return b.normalize_event(e,'raw/000000.response',now,now+timedelta(days=30))


def book(token):
    return {'asset_id':token,'timestamp':str(int(time.time()*1000)),
        'bids':[{'price':'.20','size':'20'},{'price':'.10','size':'10'}],
        'asks':[{'price':'.40','size':'100'},{'price':'.30','size':'10'}],
        'min_order_size':'5','tick_size':'.01','hash':'abc','market':'0x'+str(int(token)//2).zfill(64)}


class Response:
    status_code=200
    encoding='utf-8'
    headers={'Content-Type':'application/json'}
    def __init__(self,value,status=200):
        self.raw=b._bytes(value);self.status_code=status
    def __enter__(self): return self
    def __exit__(self,*args): return False
    def iter_content(self,size): yield self.raw


class Session:
    def __init__(self,events):
        self.events=events;self.headers={};self.calls=[];self.bad_batch=False;self.change_metadata=False
    def request(self,method,url,**kwargs):
        self.calls.append((method,url,kwargs))
        if '/books' in url:
            tokens=[r['token_id'] for r in kwargs['json']]
            return Response([book(t) for t in tokens[:-1] if self.bad_batch] if self.bad_batch else [book(t) for t in tokens])
        if '/events?' in url: return Response(self.events)
        eid=url.rsplit('/',1)[-1]
        result=deepcopy(next(e for e in self.events if e['id']==eid))
        if self.change_metadata: result['markets'][0]['description']='Changed settlement rules'
        return Response(result)
    def close(self): pass


@pytest.fixture
def network(monkeypatch):
    session=Session([event('1'),event('2')])
    monkeypatch.setattr(b.requests,'Session',lambda:session)
    return session


def test_protocol_id_mapping_is_explicit():
    e=event();m=e['markets'][0]
    m['version']='v2';m['positionIds']=['100000','100001'];m['outcomes']='["No","Yes"]'
    g=normalize(e)
    assert g['markets'][0]['yes_asset_id']=='100001'
    assert g['markets'][0]['no_asset_id']=='100000'
    assert g['rules_verified'] is False and g['fees_verified'] is False
    assert g['markets'][0]['fees_enabled'] is True
    assert g['markets'][0]['fees_verified'] is False


@pytest.mark.parametrize('mutation',[
    lambda e:e['markets'][1].update(closed=True),
    lambda e:e['markets'][1].update(acceptingOrders=False),
    lambda e:e['markets'][1].update(negRiskOther=True),
    lambda e:e.update(negRiskAugmented=True),
    lambda e:e['markets'][1].update(negRiskMarketID='0x'+'f'*64),
    lambda e:e['markets'][1].update(version='v3'),
    lambda e:e['markets'][1].update(description=''),
    lambda e:e['markets'][1].update(clobTokenIds=e['markets'][0]['clobTokenIds']),
])
def test_whole_group_rejected_instead_of_dropping_child(mutation):
    e=event();mutation(e)
    with pytest.raises(ValueError): normalize(e)


def test_metadata_hash_ignores_prices_but_tracks_rules_and_fee_changes():
    e=event();initial=normalize(e)['metadata_sha256']
    e['markets'][0].update(outcomePrices='[".9",".1"]',volume='999',updatedAt='tomorrow')
    assert normalize(e)['metadata_sha256']==initial
    e['markets'][0]['feeSchedule']['rate']=.06
    assert normalize(e)['metadata_sha256']!=initial


def test_discovery_retains_exclusions_and_full_source_registry(tmp_path,network):
    network.events[0]['markets'][1]['closed']=True
    result=b.discover(tmp_path,max_groups=2,max_events=10)
    assert result['status']=='completed'
    directory=Path(result['path'])
    universe=json.loads((directory/'universe.json').read_text())
    assert len(universe['groups'])==1
    assert len(universe['groups'][0]['markets'])==3
    exclusions=json.loads((directory/'excluded-events.json').read_text())
    assert exclusions[0]['registry_market_ids']==['100','101','102']
    assert json.loads((directory/exclusions[0]['raw_ref']).read_text())[0]['markets'][1]['closed'] is True
    assert all(call[2]['allow_redirects'] is False for call in network.calls)


def test_collection_roundtrip_provenance_and_all_assets(tmp_path,network):
    d=b.discover(tmp_path,max_groups=1,max_events=10)
    r=b.collect(tmp_path,d['path'],duration_seconds=1)
    loaded=b.load_collection(tmp_path,r['path'])
    assert r['status']=='completed'
    assert loaded['summary']['samples']==1
    sample=loaded['snapshots'][0]
    assert len(sample['books'])==6 and sample['errors']==[]
    assert sample['metadata_changed'] is False
    assert len(sample['requested_asset_ids'])==6
    folder=Path(r['path'])
    for name,item in loaded['manifest']['artifacts'].items():
        assert b._sha((folder/name).read_bytes())==item['sha256']
    assert len(list(folder.glob('raw/*')))>2
    assert all(method=='GET' or url=='https://clob.polymarket.com/books' for method,url,_ in network.calls)


def test_missing_book_keeps_incomplete_sample(tmp_path,network):
    d=b.discover(tmp_path,max_groups=1,max_events=10);network.bad_batch=True
    r=b.collect(tmp_path,d['path'],duration_seconds=1)
    sample=b.load_collection(tmp_path,r['path'])['snapshots'][0]
    assert r['status']=='partial'
    assert len(sample['books'])==5 and len(sample['missing_asset_ids'])==1
    assert 'missing_outcome_books' in sample['errors']


def test_metadata_change_invalidates_and_preserves_observation(tmp_path,network):
    d=b.discover(tmp_path,max_groups=1,max_events=10);network.change_metadata=True
    r=b.collect(tmp_path,d['path'],duration_seconds=1)
    sample=b.load_collection(tmp_path,r['path'])['snapshots'][0]
    assert r['status']=='partial' and sample['metadata_changed'] is True
    assert sample['observed_metadata_sha256']!=sample['metadata_sha256']
    assert len(sample['books'])==6


def test_loader_detects_changed_artifact_and_missing_provenance(tmp_path,network):
    d=b.discover(tmp_path,max_groups=1,max_events=10)
    folder=Path(d['path'])
    (folder/'universe.json').write_text('{}')
    with pytest.raises(ValueError,match='metadata/size|checksum'):
        b.collect(tmp_path,folder,duration_seconds=1)


def test_loader_rejects_symlink(tmp_path,network):
    d=b.discover(tmp_path,max_groups=1,max_events=10)
    path=Path(d['path']);(path/'summary.json').unlink();(path/'summary.json').symlink_to(path/'errors.json')
    with pytest.raises(ValueError,match='Symlink'):
        b.collect(tmp_path,path,duration_seconds=1)


def test_loader_containment(tmp_path):
    outside=tmp_path/'outside';outside.mkdir()
    with pytest.raises(ValueError,match='immediate'):
        b.load_collection(tmp_path,outside)


@pytest.mark.parametrize('timestamp',['123',True,'NaN','1795528180'])
def test_ambiguous_timestamp_rejected(timestamp):
    value=book('1');value['timestamp']=timestamp
    with pytest.raises(ValueError,match='timestamp'):
        b.normalize_book(value,'1',{'received_at':time.time(),'requested_at':time.time(),'elapsed_seconds':0,'raw_ref':'raw/x'})


def test_book_preserves_null_timestamp_and_sorts_depth():
    value=book('1');value['timestamp']=None
    result=b.normalize_book(value,'1',{'received_at':time.time(),'requested_at':time.time(),'elapsed_seconds':0,'raw_ref':'raw/x'})
    assert result['timestamp'] is None
    assert result['asks']==[['0.30','10'],['0.40','100']]
    assert result['bids'][0][0]=='0.20'


@pytest.mark.parametrize('mutate',[
    lambda b:b.update(asset_id='2'),
    lambda b:b['asks'][0].update(price='NaN'),
    lambda b:b['asks'][0].update(size='-1'),
    lambda b:b['asks'].append(dict(b['asks'][0])),
    lambda b:b['asks'][0].update(price='1.01'),
    lambda b:b.update(min_order_size=None),
    lambda b:b['bids'][0].update(price='.50'),
])
def test_invalid_book_never_becomes_valid_empty_book(mutate):
    value=book('1');mutate(value)
    with pytest.raises(ValueError):
        b.normalize_book(value,'1',{'received_at':time.time(),'requested_at':time.time(),'elapsed_seconds':0,'raw_ref':'raw/x'})


def test_only_read_endpoints_permitted(tmp_path,network):
    a=b.Acquisition(tmp_path,'test',1_000_000)
    for url in ['https://clob.polymarket.com/order','http://clob.polymarket.com/books','https://evil.example/books','https://clob.polymarket.com@evil.example/books']:
        with pytest.raises(ValueError,match='Only public'):
            a.fetch(url,body=[])
    assert network.calls==[]


def test_http_failure_is_retained_and_manifested(tmp_path,network,monkeypatch):
    monkeypatch.setattr(network,'request',lambda *a,**k:Response({'error':'unavailable'},503))
    result=b.discover(tmp_path,max_groups=1,max_events=10)
    assert result['status']=='failed'
    folder=Path(result['path'])
    manifest=json.loads((folder/'manifest.json').read_text())
    assert 'raw/000000.response' in manifest['artifacts']
    assert result['errors'][0]['http_status']==503


@pytest.mark.parametrize('kwargs',[{'max_groups':True},{'max_groups':11},{'max_events':1001}])
def test_discovery_bounds(tmp_path,kwargs):
    with pytest.raises(ValueError): b.discover(tmp_path,**kwargs)


def test_keyboard_interrupt_retains_capture_manifest(tmp_path,network,monkeypatch):
    d=b.discover(tmp_path,max_groups=1,max_events=10)
    def interrupt(*args,**kwargs):
        raise KeyboardInterrupt()
    monkeypatch.setattr(network,'request',interrupt)
    r=b.collect(tmp_path,d['path'],duration_seconds=1)
    assert r['status']=='failed' and r['interrupted'] is True
    assert (Path(r['path'])/'manifest.json').exists()
    loaded=b.load_collection(tmp_path,r['path'])
    assert loaded['snapshots']==[]
    assert loaded['summary']['interrupted'] is True


def test_keyboard_interrupt_retains_discovery_manifest(tmp_path,network,monkeypatch):
    def interrupt(*args,**kwargs):
        raise KeyboardInterrupt()
    monkeypatch.setattr(network,'request',interrupt)
    r=b.discover(tmp_path,max_groups=1,max_events=10)
    assert r['status']=='failed' and r['interrupted'] is True
    assert (Path(r['path'])/'manifest.json').exists()


def test_discovery_reaches_target_universe_within_cap_amid_short_crypto_events(tmp_path,network,monkeypatch):
    from urllib.parse import urlparse, parse_qs
    # The earlier endDate-only query exhausted its cap on ineligible crypto
    # events. Emulate documented server multi-field ordering and pagination.
    crypto=[event(str(200+i),negRisk=False) for i in range(110)]
    for e in crypto:
        e['endDate']=(datetime.now(timezone.utc)+timedelta(minutes=5)).isoformat()
    network.events=crypto+[event('1'),event('2'),event('3')]
    original=network.request
    catalogue_calls=[]
    def request(method,url,**kwargs):
        if '/events?' not in url:
            return original(method,url,**kwargs)
        query=parse_qs(urlparse(url).query)
        catalogue_calls.append(query)
        fields=query['order'][0].split(',')
        rows=sorted(network.events,key=lambda e:tuple(e.get(k) for k in fields),reverse=query['ascending']==['false'])
        offset=int(query['offset'][0]);limit=int(query['limit'][0])
        return Response(rows[offset:offset+limit])
    monkeypatch.setattr(network,'request',request)
    result=b.discover(tmp_path,max_groups=2,max_events=100)
    assert result['summary']['events_inspected']==100
    assert result['summary']['groups']==2
    assert len(catalogue_calls)==1
    assert catalogue_calls[0]['order']==['negRisk,endDate,id']
    assert catalogue_calls[0]['ascending']==['false']
    assert 'neg_risk' not in catalogue_calls[0] and 'negRisk' not in catalogue_calls[0]
    universe=json.loads((Path(result['path'])/'universe.json').read_text())
    assert universe['selection']['acquisition_revision']==2
    assert universe['selection']['provider_query']['order']=='negRisk,endDate,id'
    assert all(g['neg_risk'] is True for g in universe['groups'])
    assert result['summary']['excluded_events']==97


def test_provider_ordering_is_not_trusted_as_an_eligibility_filter(tmp_path,network):
    network.events[0]['negRisk']=False
    result=b.discover(tmp_path,max_groups=2,max_events=10)
    universe=json.loads((Path(result['path'])/'universe.json').read_text())
    assert [g['event_id'] for g in universe['groups']]==['2']
    assert result['summary']['exclusion_reasons']['not_explicit_non_augmented_negative_risk']==1
