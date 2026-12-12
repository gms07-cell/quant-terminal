"""Independent arithmetic and causal input witnesses; not investment evidence."""
from copy import deepcopy
from decimal import Decimal as D
import json
from pathlib import Path
import pytest
from terminal.prediction_lab import event_experiments as model


def fixture():
    market={'id':'m','question':'Synthetic event','tokens':{'YES':'y','NO':'n'}}
    books=[{'id':str(t)+token,'market_id':'m','token_id':token,'received_ms':t,'available_ms':t+1,
        'quote_received_ms':t,'depth_received_ms':t,'valid':True,'clock_mode':'live_receipt',
        'bids':[['.49','100']],'asks':[['.51','100']],'min_order_size':'1',
        'min_order_size_unit':'USDC','metadata_observed_ms':39000,'tick_size':'.01'}
        for t in range(39000,341000,1000) for token in ('y','n')]
    event={'id':'e','announcement_ms':100000,'source_available_ms':100001,'market_ids':['m'],
        'signals':{'m':'YES'},'signal_source_sha256':'a'*64,'source_time_basis':'local_first_receipt',
        'original_content_at_release_verified':True}
    return {'markets':[market],'observations':books,'events':[event],'trades':[],'settings':[], 'gaps':[]}


def test_depth_walk_includes_both_leg_fees_and_extra_cost():
    capture=fixture();cases=model.news_cases(capture,{})
    assert len(cases)==4
    ledger=next(x for x in cases[0]['ledgers'] if x['fee_rate']=='0.01' and x['extra_cost_per_share']=='0')
    assert D(ledger['conditional_roundtrip_pnl'])==D('-.24998')
    assert ledger['actual_fills']==0 and ledger['net_profit'] is None


def test_partial_depth_cannot_invent_liquidation_or_negative_cash():
    book={'valid':True,'bids':[['.001','1000']],'asks':[['.5','2']]}
    bought=model.walk(book,'BUY',10,1,'.07','.005')
    assert D(bought['quantity'])<2 and D(bought['cash'])>=0
    sold=model.walk(book,'SELL',1000,'.01','.07','.005')
    assert D(sold['quantity'])<1000 and D(sold['cash'])>=0


def test_later_announcement_not_available_and_invalid_book_supersedes_good():
    capture=fixture();capture['events'][0]['source_available_ms']=130001
    assert all(c['status']=='unavailable' for c in model.news_cases(capture,{})[:3])
    capture=fixture();bad=deepcopy(capture['observations'][0]);bad.update(received_ms=105500,available_ms=105501,valid=False)
    capture['observations'].append(bad)
    assert model.news_cases(capture,{})[0]['status']=='unavailable'


def test_unknown_reward_settings_remain_unavailable():
    rows=model.reward_cases(fixture(),{})
    assert len(rows)==2 and all(x['reason']=='point_in_time_reward_settings_unavailable' for x in rows)


def test_latest_invalid_settings_cannot_revive_earlier_good_settings():
    settings={'market_id':'m','received_ms':100,'valid':True,'min_size':10,'max_spread_cents':3,'rate_per_day':100}
    capture={'settings':[settings,{**settings,'received_ms':200,'valid':False}]}
    assert model._settings(capture,'m',201) is None
    assert model._settings(capture,'m',199)==settings


def test_source_settings_schema_normalized_with_own_receipt_and_allocation():
    row={'market_id':'m','valid':True,'observed_ms':1795812000000,'rewards_min_size':10,
        'rewards_max_spread_cents':3,'fees_enabled':False,'rewards':[{
        'startDate':'2026-11-01','endDate':'2026-12-01','rewardsDailyRate':100,
        'assetAddress':'0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174'}]}
    normalized=model._settings({'settings':[row]},'m',row['observed_ms']+1)
    assert normalized['rate_per_day']==100 and normalized['min_size']==10
    assert model._settings({'settings':[row]},'m',row['observed_ms']) is None


def test_rest_only_gap_does_not_claim_stream_gap_but_token_gap_does():
    assert not model._gap({'gaps':[{'start_ms':1,'end_ms':20,'scope':'rest'}]},5,10,'m','y')
    assert not model._gap({'gaps':[{'start_ms':1,'end_ms':20,'token_ids':['n']}]},5,10,'m','y')
    assert model._gap({'gaps':[{'start_ms':1,'end_ms':20,'token_ids':['y']}]},5,10,'m','y')


def test_future_price_mutation_cannot_change_entry_ledger():
    a=fixture();b=deepcopy(a)
    for book in b['observations']:
        if book['received_ms']>170000:book['asks']=[['.99','100']]
    assert model.news_cases(a,{})[0]==model.news_cases(b,{})[0]


def test_one_conditional_case_does_not_verify_entire_event_window(monkeypatch):
    spec=json.loads(Path(__file__).resolve().parents[1].joinpath('research/event-replay-20261127/spec.json').read_text())
    monkeypatch.setattr(model.fills,'simulate_capture',lambda *_:{'episodes':[],'unavailable':[],'summary':{}})
    assert model.analyze(fixture(),spec)['summary']['verified_event_windows']==0
