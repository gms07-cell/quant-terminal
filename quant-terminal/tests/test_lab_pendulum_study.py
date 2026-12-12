"""Independent diagnostic counterfactuals must not turn into fill/PnL claims."""
from copy import deepcopy
from decimal import Decimal

import pytest

from terminal.prediction_lab import pendulum_study as study


def spec():
    return {'schema':'prediction-lab/pendulum-delay-spec-v1','delays_seconds':[5,10,30,60],
            'clock_shifts_ms':[-1000,0,1000],'quantities':['10','100'],
            'friction_per_share':['0','0.005','0.02'],'max_quote_age_ms':60000,
            'events':[{'id':'release','release_utc':'2026-11-10T13:30:00Z',
                       'time_basis':'publisher_declared_historical','source_url':'https://example.org/release',
                       'source_evidence':[{'path':'fixture','sha256':'0'*64}],
                       'markets':[{'market_id':'1','condition_id':'0x'+'a'*64,'question':'A binary predicate?',
                                   'token_yes':'1','token_no':'2','outcome_implied_by_release':'YES',
                                   'historical_fee_status':'unknown','historical_rule_status':'unknown'}]}]}


def state(cutoff):
    return {'market_id':'0x'+'a'*64,'quote_valid':True,'depth_valid':True,
            'best_bid':'0.8','best_ask':'0.9','bids':[['0.8','200']],
            'asks':[['0.9','5'],['0.95','10']],'quote_received_ms':cutoff-2,
            'quote_age_ms':2,'source_witness':'a','reasons':[]}


def provider(events,cutoffs,token_ids,max_quote_age_ms):
    return [{'cutoff_ms':c,'tokens':{t:state(c) for t in token_ids}} for c in cutoffs]


def test_depth_arithmetic_and_partial_quantity_are_explicit():
    book=state(10)
    ten=study.walk_asks(book,'10')
    assert Decimal(ten['gross_cost'])==Decimal('9.25')
    hundred=study.walk_asks(book,'100')
    assert hundred['status']=='partial_displayed_depth'
    assert Decimal(hundred['displayed_shares'])==15
    assert Decimal(hundred['unavailable_shares'])==85
    assert hundred['actual_fill'] is False


def test_unknown_fee_and_retrospective_timing_never_become_net_profit():
    result=study.evaluate(spec(),[],provider)
    assert len(result['rows'])==36
    assert all(r['net_profit'] is None and not r['executable_edge_verified'] for r in result['rows'])
    assert result['actual_fills']==result['real_orders']==0
    assert not result['profitability_established']
    post=[r for r in result['rows'] if r['outcome']=='YES' and r['delay_seconds']==5]
    assert all(Decimal(r['conditional_gross_discount_per_share'])==Decimal('0.1') for r in post)
    assert all(r['depth_scenarios'][0]['friction_sensitivity'][1]['assumed_cost_per_share']=='0.005' for r in post)


def test_preannouncement_and_other_outcome_do_not_receive_trade_signal():
    result=study.evaluate(spec(),[],provider)
    ignored=[r for r in result['rows'] if r['delay_seconds'] not in [5,10,30,60] or r['outcome']=='NO']
    assert all(r['conditional_gross_discount_per_share'] is None and not r['depth_scenarios'] for r in ignored)


def test_quote_only_cannot_invent_a_quantity():
    def quotes(events,cutoffs,**kwargs):
        records=provider(events,cutoffs,**kwargs)
        for row in records:
            for book in row['tokens'].values():book.update(depth_valid=False,bids=[],asks=[],reasons=['no_initial_book'])
        return records
    result=study.evaluate(spec(),[],quotes)
    post=next(r for r in result['rows'] if r['outcome']=='YES' and r['delay_seconds']==5)
    assert post['conditional_gross_discount_per_share']=='0.1'
    assert all(x['status']=='unavailable' and 'gross_cost' not in x for x in post['depth_scenarios'])


def test_missing_observations_remain_in_denominator():
    result=study.evaluate(spec(),[],lambda events,cutoffs,**kw:[])
    assert len(result['summary'])==4
    assert all(s['valid_quotes']==0 and s['token_observations']==2 for s in result['summary'])


def test_duplicate_tokens_rejected():
    candidate=spec();candidate['events'][0]['markets'][0]['token_no']='1'
    with pytest.raises(ValueError,match='duplicate token'):study.validate_spec(candidate)


@pytest.mark.parametrize('received_delta',[-1,0,60002])
def test_valid_marker_cannot_hide_future_or_stale_quote(received_delta):
    def bad(events,cutoffs,**kwargs):
        rows=provider(events,cutoffs,**kwargs)
        for r in rows:
            for b in r['tokens'].values():b['quote_received_ms']=r['cutoff_ms']-received_delta
        return rows
    with pytest.raises(ValueError,match='future or stale'):study.evaluate(spec(),[],bad)


def test_mismatched_depth_quote_fails_closed():
    book=state(10);book['best_ask']='0.89'
    with pytest.raises(ValueError,match='disagree'):study.walk_asks(book,'10')


def test_closed_run_artifact_verification_detects_altered_spec(tmp_path):
    folder=tmp_path/study.POOL/'runs'/'example';(folder/'source').mkdir(parents=True)
    artifacts={}
    for name in ('spec.json','bundle.json','source/pendulum.py','source/pendulum_study.py','report.json'):
        body={'run_id':'example'} if name=='report.json' else {}
        artifacts[name]=study.write_json(folder/name,body)
    study.write_json(folder/'manifest.json',{'schema':'prediction-lab/pendulum-run-manifest-v1','run_id':'example','artifacts':artifacts})
    assert study.inspect(tmp_path,'example')['artifact_integrity']=='verified'
    (folder/'spec.json').write_text('{"changed":true}')
    with pytest.raises(ValueError,match='hash mismatch'):study.inspect(tmp_path,'example')
