"""Fixed event research with causal books and explicit unknown execution."""
from collections import Counter, defaultdict
from decimal import Decimal as D, ROUND_FLOOR
import copy

from . import event_execution as fills
from . import reward_simulator as rewards

NEWS = {'delays_seconds':[5,10,30,60],'quantity':'10','capital':'1000',
        'placement_latency_ms':1000,'exit_after_entry_ms':60000,'max_book_age_ms':5000,
        'fee_rates':['0','0.01','0.05','0.07'],'extra_cost_per_share':['0','0.005'],
        'first_public_policy':'verified_local_receipt_or_explicit_historical_declared_time_sensitivity'}
REWARD = {'policies':['hold','withdraw_resume'],'entry_offset_ms':-60000,
          'cancel_send_offset_ms':-5000,'cancel_latency_ms':1000,'resume_offset_ms':30000,
          'end_offset_ms':120000,'placement_latency_ms':1000,'capital':'1000',
          'quote_fraction':'0.50','settings_max_age_ms':60000,
          'require_point_in_time_settings':True,'rewards_credit':'0'}


def validate(spec):
    if spec.get('news')!=NEWS or spec.get('reward')!=REWARD:
        raise ValueError('Event experiment parameters differ from the frozen design')
    fills._validate_spec(spec['passive_baseline'])
    return spec


def _index(capture):
    result=defaultdict(list)
    for book in capture.get('observations',[]):
        result[str(book['market_id']),str(book['token_id'])].append(book)
    return {k:fills._sorted_books(v) for k,v in result.items()}


def _book(index,market,token,at):
    return fills._book_at(index.get((str(market),str(token)),[]),at,5000)


def _gap(capture,start,end,market=None,token=None):
    return any(g.get('scope') != 'rest' and type(g.get('start_ms')) is int and type(g.get('end_ms')) is int
        and g['start_ms']<=end and g['end_ms']>start
        and (g.get('market_id') is None or str(g['market_id'])==str(market))
        and (not g.get('token_ids') or str(token) in map(str,g['token_ids']))
        and (g.get('token_id') is None or str(g['token_id'])==str(token)) for g in capture.get('gaps',[]))


def walk(book,side,quantity,cash,rate,extra,consumed=None):
    """Displayed-depth cash sensitivity; never an assertion of a live fill."""
    q,left,balance=D(str(quantity)),D(str(quantity)),D(str(cash))
    rate,extra=D(str(rate)),D(str(extra)); gross=fee=other=D(0);used=[]
    if side not in ('BUY','SELL'):raise ValueError('Unknown depth walk side')
    if not all(v.is_finite() for v in (q,balance,rate,extra)):raise ValueError('Nonfinite depth walk input')
    if min(q,balance,rate,extra)<0 or rate>1 or extra>1:raise ValueError('Invalid funded depth walk')
    for price,size in rewards.levels(book,'asks' if side=='BUY' else 'bids'):
        already=(consumed or {}).get(price,D(0));size=max(D(0),size-already)
        take=min(left,size)
        unit_fee=rate*price*(1-price)
        if side=='BUY':
            take=min(take,(balance/(price+unit_fee+extra)).quantize(D('0.00000001'),rounding=ROUND_FLOOR))
        elif unit_fee+extra>price:
            take=min(take,(balance/(unit_fee+extra-price)).quantize(D('0.00000001'),rounding=ROUND_FLOOR))
        if take<=0:continue
        cost=price*take; charge=unit_fee*take; more=extra*take
        balance += -cost-charge-more if side=='BUY' else cost-charge-more
        gross+=cost;fee+=charge;other+=more;left-=take;used.append([str(price),str(take)])
        if left<=0:break
    if balance < -D('1e-20'):raise ValueError('Depth walk overspent cash')
    return {'quantity':str(q-left),'unfilled_quantity':str(left),'gross':str(gross),
            'fees':str(fee),'extra_cost':str(other),'cash':str(max(D(0),balance)),
            'levels':used,'classification':'conditional_displayed_depth_walk'}


def news_cases(capture,spec):
    index=_index(capture);markets={str(m['id']):m for m in capture.get('markets',[])};out=[]
    for event in capture.get('events',[]):
        anchor=event['announcement_ms'];signals=event.get('signals',{})
        historical=event.get('source_time_basis')=='historical_declared_time_only'
        source_at=event.get('source_available_ms',event.get('available_ms'))
        for market_id in event['market_ids']:
            market_id=str(market_id);market=markets[market_id];direction=signals.get(market_id)
            for delay in NEWS['delays_seconds']:
                base={'case_id':f"news:{event['id']}:{market_id}:{delay}",'event_id':event['id'],
                    'market_id':market_id,'question':market.get('question',market_id),'strategy':'news',
                    'delay_seconds':delay,'announcement_ms':anchor,'outcome':direction,
                    'source_url':event.get('source_url'),'signal_source_sha256':event.get('signal_source_sha256'),
                    'source_time_basis':event.get('source_time_basis','local_first_receipt'),
                    'actual_fills':0,'profitability_established':False}
                if direction not in ('YES','NO'):
                    out.append({**base,'status':'unavailable','reason':'no_verified_market_specific_headline_interpretation'});continue
                decision=anchor+delay*1000
                if not historical and (type(source_at) is not int or source_at>decision):
                    out.append({**base,'status':'unavailable','reason':'announcement_not_available_at_decision'});continue
                if not base['signal_source_sha256']:
                    out.append({**base,'status':'unavailable','reason':'unbound_headline_interpretation'});continue
                token=market['tokens'][direction];arrival=decision+1000;exit_at=arrival+60000
                known=_book(index,market_id,token,decision)
                entry=_book(index,market_id,token,arrival);exit_book=_book(index,market_id,token,exit_at)
                base.update(decision_ms=decision,arrival_ms=arrival,exit_ms=exit_at,token_id=token,
                    timing_classification='conditional_declared_time_sensitivity' if historical else 'local_receipt_delay',
                    original_release_verified=event.get('original_content_at_release_verified',False))
                if known is None or entry is None or _gap(capture,decision,arrival,market_id,token):
                    out.append({**base,'status':'unavailable','reason':'missing_invalid_stale_or_gapped_entry_book'});continue
                minimum=fills._quote_metadata(known,market,rewards.book_sides(known)[1][0][0],D(NEWS['quantity']),decision)
                if minimum['status']=='below_known_minimum':
                    out.append({**base,'status':'unavailable','reason':'below_known_minimum','quote_metadata':minimum});continue
                ledgers=[]
                for rate in NEWS['fee_rates']:
                    for extra in NEWS['extra_cost_per_share']:
                        buy=walk(entry,'BUY',NEWS['quantity'],NEWS['capital'],rate,extra)
                        held=D(buy['quantity']);cash=D(buy['cash'])
                        sell=None
                        if exit_book is not None and not _gap(capture,exit_at-1,exit_at,market_id,token):
                            sell=walk(exit_book,'SELL',held,cash,rate,extra);cash=D(sell['cash']);held-=D(sell['quantity'])
                        ledger={'fee_rate':rate,'extra_cost_per_share':extra,'entry':buy,'exit':sell,
                            'unliquidated_shares':str(held),'cash':str(cash),
                            'terminal_pnl_bounds':[str(cash-D(NEWS['capital'])),str(cash+held-D(NEWS['capital']))],
                            'conditional_roundtrip_pnl':str(cash-D(NEWS['capital'])) if held==0 and D(buy['quantity'])>0 else None,
                            'net_profit':None,'actual_fills':0,'fee_status':'unrounded_sensitivity_not_verified_historical_charge'}
                        ledgers.append(ledger)
                out.append({**base,'status':'conditional_depth_diagnostic','quote_metadata':minimum,
                    'decision_book':known,'entry_book':entry,'exit_book':exit_book,'ledgers':ledgers,
                    'reason':'execution_and_historical_source_availability_not_verified' if historical else 'displayed_liquidity_does_not_prove_execution'})
    return out


def _settings(capture,market_id,at):
    rows=[r for r in capture.get('settings',[]) if str(r.get('market_id'))==str(market_id)
          and type(r.get('observed_ms',r.get('received_ms'))) is int
          and r.get('observed_ms',r.get('received_ms'))+1<=at]
    if not rows:return None
    row=max(rows,key=lambda r:r.get('observed_ms',r.get('received_ms')))
    observed=row.get('observed_ms',row.get('received_ms'))
    # Equal receipt clocks provide no order for conflicting settings.
    import json
    latest=[r for r in rows if r.get('observed_ms',r.get('received_ms'))==observed]
    if len({json.dumps(r,sort_keys=True) for r in latest})>1:return None
    if row.get('valid') is not True or at-observed>60000:return None
    if 'rewards' in row:
        from .reward_sources import normalize_settings
        try:
            settings=normalize_settings({'clobRewards':row['rewards'],'rewardsMinSize':row.get('rewards_min_size'),
                'rewardsMaxSpread':row.get('rewards_max_spread_cents'),'feeSchedule':row.get('fee_model'),
                'feesEnabled':row.get('fees_enabled'),'active':True,'closed':False,'acceptingOrders':True},
                observed,row.get('source_sha256'))
        except (ValueError,TypeError,KeyError):return None
        row={**row,**settings,'received_ms':observed}
    if (row.get('active') is False or row.get('accepting_orders') is False
            or at<row.get('active_from_ms',observed) or at>=row.get('active_to_ms',253402214400000)):return None
    if any(row.get(k) is None for k in ('min_size','max_spread_cents','rate_per_day')):return None
    return row


def _reward_interval(capture,index,market,quotes,left,right):
    """One-second conditional scoring approximation; never cash income."""
    low=high=D(0);samples=0
    for at in range(left,right,1000):
        settings=_settings(capture,market['id'],at)
        book=_book(index,market['id'],market['tokens']['YES'],at)
        if settings is None or book is None:return {'status':'unavailable','reason':'missing_settings_or_book_during_reward_interval','actual_rewards':None}
        try:
            minimum=D(str(settings['min_size']));spread=D(str(settings['max_spread_cents']))
            midpoint=rewards.cutoff_midpoint(book,minimum)
            own_sides=[]
            for outcome in ('YES','NO'):
                quote=quotes[outcome];mid=midpoint if outcome=='YES' else 1-midpoint
                distance=(mid-D(quote['price']))*100
                own_sides.append(rewards.order_score(distance,spread,quote['quantity'],minimum) if distance>=0 else D(0))
            own=rewards.maker_score(*own_sides,midpoint)
            competitors=rewards.competitor_score_bounds(*rewards._side_totals(book,midpoint,spread),midpoint)
            seconds=D(min(1000,right-at))/1000;pool=D(str(settings['rate_per_day']))*seconds/86400
            if own>0:
                low+=pool*own/(own+D(competitors['upper']))
                high+=pool*own/(own+D(competitors['conditional_lower_if_eligible']))
            samples+=1
        except (ValueError,KeyError,rewards.RewardError):
            return {'status':'unavailable','reason':'reward_scoring_inputs_not_identified','actual_rewards':None}
    return {'status':'conditional_all_displayed_size_eligible_approximation','samples':samples,
            'conditional_amount_range':[str(low),str(high)],'verified_reward_lower':'0',
            'actual_rewards':None,'cash_credited':'0','sampling':'one_second_approximation_not_venue_random_samples'}


def _quote_order(market,outcome,quote,decision,stop):
    return {'market_id':str(market['id']),'token_id':str(market['tokens'][outcome]),'outcome':outcome,
            'side':'BUY','price':str(quote['price']),'quantity':str(quote.get('quantity',quote.get('size'))),
            'decision_ms':decision,'placed_ms':decision+1000,'cancel_effective_ms':stop}


def reward_cases(capture,spec):
    """Shared cash/inventory across both outcomes and both quoting intervals."""
    index=_index(capture);markets={str(m['id']):m for m in capture.get('markets',[])};out=[]
    trade_index=defaultdict(list)
    for trade in capture.get('trades',[]):trade_index[str(trade['market_id']),str(trade['token_id'])].append(trade)
    for event in capture.get('events',[]):
        anchor=event['announcement_ms'];unscheduled='first_observed_locally' in str(event.get('verification_status',''))
        for market_id in event['market_ids']:
            market=markets[str(market_id)]
            for policy in REWARD['policies']:
                base={'event_id':event['id'],'market_id':str(market_id),'question':market.get('question',str(market_id)),
                      'strategy':'reward','policy':policy,'announcement_ms':anchor,'actual_fills':0,'net_profit':None}
                if unscheduled:
                    out.append({**base,'case_id':f"reward:{event['id']}:{market_id}:{policy}",'status':'unavailable',
                                'reason':'preannouncement_policy_requires_advance_schedule'});continue
                if _settings(capture,market_id,anchor-60000) is None:
                    out.append({**base,'case_id':f"reward:{event['id']}:{market_id}:{policy}",'status':'unavailable',
                                'reason':'point_in_time_reward_settings_unavailable'});continue
                for queue in fills.QUEUE_MODES:
                    for side in fills.SIDE_MODES:
                        for hedge_delay in (0,1,5,10):
                            for rate in NEWS['fee_rates']:
                                for extra in NEWS['extra_cost_per_share']:
                                    case=_reward_path(capture,index,trade_index,market,event,policy,queue,side,hedge_delay,rate,extra)
                                    identity=f"reward:{event['id']}:{market_id}:{policy}:{queue}:{side}:{hedge_delay}:{rate}:{extra}"
                                    out.append({**base,**case,'case_id':identity})
                                    if len(out)>5000:raise ValueError('Reward scenario budget exceeded; split independent event datasets')
    return out


def _reward_path(capture,index,trade_index,market,event,policy,queue,side,delay,rate,extra):
    anchor=event['announcement_ms'];cash=D(REWARD['capital']);inventory={'YES':D(0),'NO':D(0)}
    reserve=D(0);pending=[];epochs=[];ledger=[];consumed=defaultdict(lambda:defaultdict(lambda:D(0)))
    invalid=False;filled=0
    def advance(until):
        nonlocal cash,reserve,filled,invalid
        pending.sort(key=lambda x:(x[0],x[1],x[2]))
        while pending and pending[0][0]<=until:
            at,kind,key,item=pending.pop(0)
            if kind==0:
                reserve=max(D(0),reserve-item);continue
            if kind==1:
                q=D(item['quantity']);p=D(item['price']);outcome=item['outcome']
                if p*q>cash:raise ValueError('Conditional maker fills exceed funded cash')
                cash-=p*q;reserve=max(D(0),reserve-p*q);inventory[outcome]+=q;filled+=1
                ledger.append({'at_ms':at,'kind':'conditional_maker_fill','outcome':outcome,'quantity':str(q),'cash':str(cash),'trade_id':item['trade_id']})
                continue
            outcome='NO' if item['outcome']=='YES' else 'YES';token=market['tokens'][outcome]
            book=_book(index,market['id'],token,at);primary=_book(index,market['id'],market['tokens'][item['outcome']],at)
            if book is None or primary is None or _gap(capture,at-1,at,market['id'],token) or max(
                abs(fills.quote_clock(book)-fills.quote_clock(primary)),abs(fills.depth_clock(book)-fills.depth_clock(primary)))>2000:
                ledger.append({'at_ms':at,'kind':'unavailable_hedge','reason':'missing_stale_gapped_or_skewed_books','cash':str(cash)});continue
            available=max(D(0),cash-reserve)
            walked=walk(book,'BUY',item['quantity'],available,rate,extra,consumed[token])
            spent=available-D(walked['cash']);cash-=spent;inventory[outcome]+=D(walked['quantity'])
            for p,q in walked['levels']:consumed[token][D(p)]+=D(q)
            ledger.append({'at_ms':at,'kind':'conditional_hedge','outcome':outcome,'walk':walked,'cash':str(cash),'reserved':str(reserve)})
    periods=[(anchor-60000,anchor+120000)] if policy=='hold' else [(anchor-60000,anchor-4000),(anchor+30000,anchor+120000)]
    for decision,stop in periods:
        advance(decision);settings=_settings(capture,market['id'],decision)
        yes=_book(index,market['id'],market['tokens']['YES'],decision);no=_book(index,market['id'],market['tokens']['NO'],decision)
        epoch={'decision_ms':decision,'planned_stop_ms':stop}
        if settings is None or yes is None or no is None:
            epochs.append({**epoch,'status':'unavailable','reason':'missing_settings_or_entry_books'});invalid=True;continue
        if not 0<D(str(settings['min_size']))<=1000 or cash-reserve<=0:
            epochs.append({**epoch,'status':'unavailable','reason':'quote_size_or_remaining_capital_outside_frozen_budget'});invalid=True;continue
        scored=rewards.score_quote(settings,yes,REWARD['quote_fraction'],str(cash-reserve),opposite_book=no)
        if scored['status']!='conditional':
            # Older scorer exposes an explicit eligible status; accept only a quote-bearing successful result.
            if not scored.get('quotes') or scored['status']=='unavailable':
                epochs.append({**epoch,'status':'unavailable','reason':'reward_quote_not_eligible','details':scored});invalid=True;continue
        quotes=scored['quotes'];orders={};replays={};bad_min=False
        for outcome in ('YES','NO'):
            quote=quotes[outcome]
            quote.setdefault('quantity',str(settings['min_size']))
            book=yes if outcome=='YES' else no
            metadata=fills._quote_metadata(book,market,D(quote['price']),D(quote['quantity']),decision)
            if metadata['status']!='observed_minimum_satisfied_tick_not_inferred':bad_min=True
            order=_quote_order(market,outcome,quote,decision,stop);orders[outcome]=order
            replays[outcome]=fills.replay_order(order,index.get((str(market['id']),str(order['token_id'])),[]),
                trade_index[str(market['id']),str(order['token_id'])],queue_mode=queue,side_mode=side,gaps=capture.get('gaps',[]))
        if bad_min:
            epochs.append({**epoch,'status':'unavailable','reason':'trading_minimum_unverified_or_unsatisfied'});invalid=True;continue
        planned_reserve=sum(D(o['quantity'])*D(o['price']) for o in orders.values())
        if planned_reserve+reserve>cash:raise ValueError('Unfunded reward quote pair')
        reserve+=planned_reserve;paid=D(0);all_fills=[]
        for outcome,replay in replays.items():
            invalid |= not replay['conditional_comparison_eligible']
            for f in replay['fills']:
                f={**f,'outcome':outcome};all_fills.append(f);paid+=D(f['price'])*D(f['quantity'])
                pending.append((f['available_ms'],1,f['trade_id']+outcome,f))
                pending.append((f['available_ms']+delay*1000,2,f['trade_id']+outcome,f))
        pending.append((stop,0,str(decision),max(D(0),planned_reserve-paid)))
        reward_stop=min([f['available_ms'] for f in all_fills],default=stop)
        scored_reward=({'status':'unavailable','reason':'quote_path_censored','actual_rewards':None} if any(
            not r['conditional_comparison_eligible'] for r in replays.values()) else
            _reward_interval(capture,index,market,quotes,decision+1000,reward_stop))
        epochs.append({**epoch,'status':'conditional' if all(r['conditional_comparison_eligible'] for r in replays.values()) else 'censored',
                       'orders':orders,'replays':replays,'reward':scored_reward})
    advance(anchor+240000)
    lower=cash+min(inventory.values())-D(REWARD['capital']);upper=cash+max(inventory.values())-D(REWARD['capital'])
    return {'status':'censored' if invalid else 'conditional','reason':'queue_and_execution_are_assumptions',
        'queue_mode':queue,'side_mode':side,'hedge_latency_seconds':delay,'fee_rate':rate,'extra_cost_per_share':extra,
        'epochs':epochs,'ledger':ledger,'conditional_fill_events':filled,'cash':str(cash),
        'inventory':{k:str(v) for k,v in inventory.items()},'unfilled_quote_reserve':str(reserve),
        'terminal_pnl_bounds_before_rewards':[str(lower),str(upper)],'actual_rewards':None,'reward_cash_credited':'0'}


def analyze(capture,spec):
    validate(spec)
    passive=fills.simulate_capture(capture,spec['passive_baseline'])
    news=news_cases(capture,spec);reward=reward_cases(capture,spec)
    cases=news+reward
    for e in passive['episodes']:
        cases.append({'case_id':f"passive:{e['event_id']}:{e['market_id']}:{e['outcome']}:{e['policy']}:{e['queue_mode']}:{e['side_mode']}",
            'strategy':'passive_baseline','status':e['replay']['status'],'reason':', '.join(e['replay']['diagnostics']) or 'conditional_queue_assumptions',**e})
    for i,e in enumerate(passive['unavailable']):cases.append({'case_id':f'passive-unavailable:{i}','strategy':'passive_baseline','status':'unavailable',**e})
    verified=[]
    for event in capture.get('events',[]):
        event_cases=[r for r in news if r['event_id']==event['id']]
        audit=event.get('window_audit',{})
        if (event.get('original_content_at_release_verified') is True
                and event.get('source_time_basis')=='local_first_receipt'
                and event.get('signal_source_sha256') and type(event.get('source_available_ms')) is int
                and audit.get('independent_review') is True and audit.get('continuous_window_verified') is True
                and audit.get('market_rules_verified') is True and audit.get('clock_uncertainty_ms') is not None
                and all(any(r['delay_seconds']==d and r['status']=='conditional_depth_diagnostic' for r in event_cases)
                        for d in NEWS['delays_seconds'])):
            verified.append(event['id'])
    summary={'events':len(capture.get('events',[])),'markets':len(capture.get('markets',[])),
        'trade_prints':len(capture.get('trades',[])),'book_states':len(capture.get('observations',[])),
        'valid_book_states':sum(b.get('valid') is True for b in capture.get('observations',[])),
        'news_cases':len(news),'news_status':dict(Counter(c['status'] for c in news)),
        'reward_cases':len(reward),'reward_status':dict(Counter(c['status'] for c in reward)),
        'passive_scenarios':len(passive['episodes']),'passive_status':dict(Counter(e['replay']['status'] for e in passive['episodes'])),
        'conditional_passive_fill_records':sum(len(e['replay']['fills']) for e in passive['episodes']),
        'verified_event_windows':len(set(verified)),'target_verified_event_windows':10,
        'actual_fills':0,'profitability_established':False}
    return {'summary':summary,'cases':cases,'passive_summary':passive['summary'],
        'quality':capture.get('reconstruction_quality',capture.get('quality',{})),
        'traces':capture.get('reconstruction_traces',capture.get('traces',[])),
        'events':capture.get('events',[]),'actual_fills':0,'net_profit':None,
        'limitations':['Public prints do not identify our hypothetical queue or own fills.',
            'Historical declared-minute timing and original-release versions remain unverified.',
            'Reward estimates are conditional and never fund a hedge; historical absent settings are unavailable.',
            'Cases are independent sensitivity scenarios; their capital and P&L must not be summed as one portfolio.',
            'Displayed depth walks and fixed-horizon marks are not measured executions or sustainable profit.']}
