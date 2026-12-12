"""Independent adversarial checks; synthetic books/rules only, no historical results."""
from copy import deepcopy
from decimal import Decimal as D, ROUND_CEILING
from hashlib import sha256
from itertools import product
import json
import pytest
from terminal.prediction_lab import relationships as core
from terminal.prediction_lab import relationship_replay as replay
from terminal.prediction_lab import relationship_study as study


def group(n=3):
    markets=[]
    for i in range(n):
        rule='Independent fixture: scalar value chooses exactly one declared bracket '+str(i)+'.'
        market={'market_id':str(i+1),'condition_id':'0x'+format(i+1,'064x'),
            'token_yes':str(10*i+1),'token_no':str(10*i+2),'rules':rule,'rule_sha256':sha256(rule.encode()).hexdigest()}
        market['evidence']={**{k:market[k] for k in ('market_id','condition_id','token_yes','token_no','rule_sha256')},
            'path':'evidence.json','sha256':'a'*64,'basis':'synthetic_fixture'}
        markets.append(market)
    return {'id':'independent','event_id':'synthetic','markets':markets,
        'universe_market_ids':[m['market_id'] for m in markets],
        'ordinary_states':[{'id':'winner'+str(i),'yes':{m['market_id']:str(int(i==j)) for j,m in enumerate(markets)}} for i in range(n)],
        'relation':{'kind':'exclusive_partition','exhaustive':True},
        'exception_model':{'void':'independent_half','unknown_resolution':'unsupported','cancellation':'unsupported'}}


def leg(i,side='NO'):
    m=group()['markets'][i]
    return {'market_id':m['condition_id'],'registry_market_id':m['market_id'],'token_id':m['token_'+side.lower()],'outcome':side}


def book(l,at=1000,price='.4',quantity='10',**changes):
    return {'id':l['token_id']+':'+str(at),'market_id':l['market_id'],'token_id':l['token_id'],
        'received_ms':at-1,'available_ms':at,'quote_received_ms':at-1,'depth_received_ms':at-1,
        'feed_last_received_ms':at-1,'valid':True,'depth_valid':True,
        'bids':[['.01','100']],'asks':[[price,quantity]],**changes}


def run_case(rows=None,legs=None,gaps=None,**options):
    legs=legs or [leg(0),leg(1)]
    rows=rows if rows is not None else [book(l) for l in legs]
    return replay.replay_case(group(),legs,replay.index_books({'observations':rows}),gaps or [],1000,
        **{'skew_ms':0,'order':'token_ascending','fee_rate':'0','extra_per_share':'0',**options})


@pytest.mark.parametrize('quantities',list(product(('0','2.75','10'),repeat=3)))
def test_floors_match_exhaustive_independent_decimal_oracle(quantities):
    g=group(); inv={m['token_no']:q for m,q in zip(g['markets'],quantities)}
    qs=list(map(D,quantities)); ordinary=[]; voids=[]
    for winner in range(3):
        ordinary.append(sum(qs[j] for j in range(3) if j!=winner))
        for voidmask in product((False,True),repeat=3):
            voids.append(sum(qs[j]*(D('.5') if voidmask[j] else D(j!=winner)) for j in range(3)))
    result=core.evaluate_inventory(g,inv)
    assert D(result['ordinary_floor'])==min(ordinary)
    assert D(result['void_aware_floor'])==min(voids)
    assert D(result['binary_unknown_outcome_floor'])==0
    assert result['certified_floor'] is None
    assert result['unsupported_state_floors']=={'unknown_resolution':None,'cancellation':None}


def test_unknown_binary_preserves_complete_set_but_unknown_payout_is_uncertified():
    r=core.evaluate_inventory(group(),{'1':'7','2':'11'})
    assert D(r['binary_unknown_outcome_floor'])==7
    assert D(r['void_aware_floor'])==7
    assert r['certified_floor'] is None
    assert 'cancellation_payout_semantics_unsupported' in r['certification_blockers']


def test_omitted_market_cannot_erase_outside_winner_state():
    g=group(5)
    result=core.evaluate_inventory(g,{'2':'10','12':'10','22':'10'})
    assert result['ordinary_projected_states']==4
    assert D(result['ordinary_floor'])==20
    assert D(result['void_aware_floor'])==10
    g['markets'].pop();g['ordinary_states'].pop()
    for row in g['ordinary_states']:row['yes'].pop('5')
    with pytest.raises(core.RelationshipError):core.validate_group(g)


@pytest.mark.parametrize('mutation',[
    lambda g:g['ordinary_states'].pop(),
    lambda g:g['ordinary_states'][0]['yes'].update({'2':'1'}),
    lambda g:g['exception_model'].update(void='whole_event_only'),
    lambda g:g['markets'][0]['evidence'].update(token_no='foreign'),
])
def test_unjustified_states_or_identity_cannot_create_floor(mutation):
    g=group();mutation(g)
    with pytest.raises(core.RelationshipError):core.evaluate_inventory(g,{'2':'10','12':'10'})


def test_available_time_not_venue_or_arrival_can_supply_future_information():
    legs=[leg(0),leg(1)]; rows=[book(l) for l in legs]
    original=run_case(rows,legs)
    future=book(legs[0],at=1251,price='.999',venue_ms=1)
    assert run_case(rows+[future],legs)==original
    boundary=book(legs[0],at=1250,price='.999')
    actual=run_case(rows+[boundary],legs)
    assert actual['legs'][1]['filled_quantity']=='0'  # lexical IDs put 12 before 2


def test_bad_latest_book_never_falls_back_and_third_leg_still_executes():
    legs=[leg(0),leg(1),leg(2)]; rows=[book(l) for l in legs]
    ordered=sorted(legs,key=lambda l:l['token_id'])
    rows.append(book(ordered[1],at=2250,valid=False))
    result=run_case(rows,legs,skew_ms=1000)
    assert [x['status'] for x in result['legs']]==['full','unfilled','full']
    assert result['prefixes'][0]['inventory']==result['prefixes'][1]['inventory']
    assert D(result['prefixes'][1]['floor']['ordinary_net_floor'])==-4
    assert len(result['inventory'])==2


@pytest.mark.parametrize('field',('quote_received_ms','depth_received_ms','feed_last_received_ms'))
def test_fresh_other_clocks_do_not_repair_stale_component(field):
    l=leg(0); b=book(l,**{field:-5001})
    assert replay.book_at(replay.index_books({'observations':[b]}),l,1000,[]) is None


def test_unobserved_gap_blocks_old_quote_and_exact_new_snapshot_reopens():
    l=leg(0); gap={'start_ms':1100,'end_ms':1200,'token_id':l['token_id']}
    idx=replay.index_books({'observations':[book(l),book(l,at=1300)]})
    assert replay.book_at(idx,l,1250,[gap]) is None
    assert replay.book_at(idx,l,1300,[gap]) is not None


def test_duplicated_token_depth_is_consumed_once_and_partial_inventory_costs_remain():
    l=leg(0);r=run_case([book(l,quantity='12')],[l,l])
    assert [D(x['filled_quantity']) for x in r['legs']]==[10,2]
    assert r['inventory']=={l['token_id']:'12'}
    assert D(r['total_cost'])==D('4.8')
    assert D(r['floor']['ordinary_floor'])==0
    assert D(r['floor']['ordinary_net_floor'])==D('-4.8')


def test_conflicting_duplicate_quotes_quarantine_instead_of_sum_depth():
    l=leg(0); idx=replay.index_books({'observations':[book(l),book(l,quantity='999')]})
    assert replay.book_at(idx,l,1000,[]) is None


def test_fee_cash_and_prefix_floor_use_each_actual_partial_fill():
    legs=[leg(0),leg(1)]
    rows=[book(l,asks=[['.101','2'],['.203','1']]) for l in legs]
    r=run_case(rows,legs,fee_rate='0.07',extra_per_share='0.005')
    fee=(D(2)*D('.07')*D('.101')*D('.899')+D('.07')*D('.203')*D('.797')).quantize(D('.00001'),rounding=ROUND_CEILING)
    assert all(D(x['filled_quantity'])==3 for x in r['legs'])
    assert D(r['fee_cost'])==2*fee
    assert D(r['extra_cost'])==D('.03')
    assert D(r['cash_remaining'])+D(r['total_cost'])==1000
    assert D(r['floor']['void_aware_floor'])==D('1.5')
    assert D(r['floor']['void_net_floor'])==D('1.5')-D(r['total_cost'])


def test_canonical_depth_sweep_does_not_use_better_future_capacity():
    legs=[leg(0),leg(1)];rows=[book(l,quantity='2') for l in legs]
    rows.extend(book(l,at=1250,asks=[['.4','2'],['.5','100']]) for l in legs)
    r=run_case(rows,legs)
    assert all(D(x['filled_quantity'])==2 for x in r['legs'])
    assert all(D(x['limit_price'])==D('.4') for x in r['plan'])


def test_retained_gamma_roster_authentication_refuses_self_consistent_pruning(tmp_path):
    g=group();raw=[{'markets':[{'id':m['market_id'],'conditionId':m['condition_id'],
        'description':m['rules'],'outcomes':['Yes','No'],'clobTokenIds':[m['token_yes'],m['token_no']]} for m in g['markets']]}]
    payload=json.dumps(raw).encode();(tmp_path/'evidence.json').write_bytes(payload)
    for m in g['markets']:m['evidence']['sha256']=sha256(payload).hexdigest()
    registry={'schema':core.SCHEMA,'max_active_markets':3,'groups':[g]}
    study.verify_registry_evidence(tmp_path,registry)
    g['markets'].pop();g['universe_market_ids'].pop();g['ordinary_states'].pop()
    for row in g['ordinary_states']:row['yes'].pop('3')
    core.validate_registry(registry)
    with pytest.raises(ValueError,match='full retained metadata roster'):study.verify_registry_evidence(tmp_path,registry)


def test_registry_cannot_relabel_source_description_even_with_new_matching_rule_hash(tmp_path):
    g=group();raw=[{'markets':[{'id':m['market_id'],'conditionId':m['condition_id'],
        'description':m['rules'],'outcomes':['Yes','No'],'clobTokenIds':[m['token_yes'],m['token_no']]} for m in g['markets']]}]
    payload=json.dumps(raw).encode();(tmp_path/'evidence.json').write_bytes(payload)
    for m in g['markets']:m['evidence']['sha256']=sha256(payload).hexdigest()
    m=g['markets'][0];m['rules']+=' Altered payout.';m['rule_sha256']=sha256(m['rules'].encode()).hexdigest();m['evidence']['rule_sha256']=m['rule_sha256']
    registry={'schema':core.SCHEMA,'max_active_markets':3,'groups':[g]};core.validate_registry(registry)
    with pytest.raises(ValueError,match='rule bytes'):study.verify_registry_evidence(tmp_path,registry)


def independent_study_fixture(tmp_path,monkeypatch):
    g=group(); source=[{'markets':[{'id':m['market_id'],'conditionId':m['condition_id'],'description':m['rules'],
        'outcomes':['Yes','No'],'clobTokenIds':[m['token_yes'],m['token_no']]} for m in g['markets']]}]
    raw=json.dumps(source).encode();(tmp_path/'evidence.json').write_bytes(raw)
    for m in g['markets']:m['evidence']['sha256']=sha256(raw).hexdigest()
    registry={'schema':core.SCHEMA,'max_active_markets':3,'groups':[g]}
    rawreg=json.dumps(registry).encode();(tmp_path/'registry.json').write_bytes(rawreg)
    spec={'schema':'prediction-lab/relationship-study-v1','frozen_at_utc':'2026-11-29T14:00:00Z',
        'dataset':{'id':study.DATASET_ID,'manifest_sha256':study.DATASET_SHA,'decoded_sha256':study.DECODED_SHA},
        'registry':{'path':'registry.json','sha256':sha256(rawreg).hexdigest()},'design':deepcopy(replay.DESIGN),
        'evidence':deepcopy(replay.EVIDENCE),'real_orders':0,'paid_services':False}
    (tmp_path/'spec.json').write_text(json.dumps(spec))
    monkeypatch.setattr(study,'load_input',lambda *args:({'synthetic_only':True},b'independent-descriptor'))
    monkeypatch.setattr(study.event_study,'verify',lambda *args:({},b'independent-descriptor'))
    def evaluator(capture,*args):
        assert capture=={'synthetic_only':True}
        return {'synthetic_only':True,'summary':{'cases':0},'profitability_established':False}
    monkeypatch.setattr(replay,'analyze',evaluator)


def test_independent_immutable_reproduce_and_duplicate_run_refusal(tmp_path,monkeypatch):
    independent_study_fixture(tmp_path,monkeypatch)
    report=study.run(tmp_path,'independent','spec.json','registry.json')
    assert report['status']=='completed'
    folder=tmp_path/study.POOL/'runs'/'independent'
    before={str(p.relative_to(folder)):sha256(p.read_bytes()).hexdigest() for p in folder.rglob('*') if p.is_file()}
    assert study.reproduce(tmp_path,'independent')['reproduced'] is True
    with pytest.raises(FileExistsError):study.run(tmp_path,'independent','spec.json','registry.json')
    after={str(p.relative_to(folder)):sha256(p.read_bytes()).hexdigest() for p in folder.rglob('*') if p.is_file()}
    assert before==after
    (folder/'result.json.gz').write_bytes(b'altered result')
    with pytest.raises(ValueError,match='artifact changed'):study.inspect(tmp_path,'independent')


def test_failure_is_retained_and_never_reproduces_as_success(tmp_path,monkeypatch):
    independent_study_fixture(tmp_path,monkeypatch)
    def failure(*args):raise ValueError('injected independent failure')
    monkeypatch.setattr(replay,'analyze',failure)
    report=study.run(tmp_path,'bad','spec.json','registry.json')
    assert report['status']=='failed' and 'injected independent failure' in report['error']
    assert study.inspect(tmp_path,'bad')['status']=='failed'
    with pytest.raises(ValueError,match='completed'):study.reproduce(tmp_path,'bad')
