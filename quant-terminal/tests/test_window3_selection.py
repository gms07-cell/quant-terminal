"""Liquidity qualification is distinct from minimum-order feasibility."""
from copy import deepcopy
from terminal.prediction_lab.window3_selection import eligible_market


def fixture():
    market={'tokens':{'YES':'y','NO':'n'},'min_order_size':5,
            'fee_model':{'rate':.01,'exponent':1,'takerOnly':True}}
    books={'y':{'valid':True,'bids':[[.1,20]],'asks':[[.2,20]],'min_order_size':5},
           'n':{'valid':True,'bids':[[.8,20]],'asks':[[.9,20]],'min_order_size':5}}
    return market,books


def test_no_leg_minimum_does_not_claim_yes_leg_executable():
    m,b=fixture();assert not eligible_market(m,b)
    assert 10*b['y']['asks'][0][0]<m['min_order_size']


def test_no_notional_minimum_and_clob_share_minimum_separate():
    m,b=fixture();b['n']['bids'][0][0]=.4
    assert 'NO:notional_minimum_not_met' in eligible_market(m,b)
    m,b=fixture();b['n']['min_order_size']=11
    assert 'NO:share_minimum_exceeds_test_size' in eligible_market(m,b)


def test_missing_side_and_small_best_depth_fail_without_fabrication():
    m,b=fixture();b['y']['bids']=[]
    assert 'YES:missing_or_invalid_side' in eligible_market(m,b)
    m,b=fixture();b['n']['asks'][0][1]=9
    assert 'NO:insufficient_best_level_size' in eligible_market(m,b)


def test_unknown_fee_does_not_qualify():
    m,b=fixture();m['fee_model']=None
    assert 'NO:unsupported_or_missing_fees' in eligible_market(m,b)
