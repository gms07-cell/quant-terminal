// Browser state-machine regressions with controlled response ordering.
// These fixtures contain no market-performance evidence and never contact a service.
import test from 'node:test';
import assert from 'node:assert/strict';
import vm from 'node:vm';
import fs from 'node:fs';

const source = fs.readFileSync(new URL('../web/app.js', import.meta.url), 'utf8').split('clockTick();setInterval')[0];
const deferred = () => {let resolve, reject; const promise = new Promise((a,b)=>{resolve=a;reject=b;}); return {promise,resolve,reject};};
function app() {
  const nodes = new Map();
  const node = id => {if(!nodes.has(id))nodes.set(id,{id,hidden:true,addEventListener(){},classList:{toggle(){}},matches(){return false;}});return nodes.get(id);};
  const listeners = {};
  const context = vm.createContext({console, URL, AbortController, Intl, setTimeout, clearTimeout, setInterval, clearInterval,
    location:{hash:'#testing'},window:{innerWidth:1440,addEventListener(){}},localStorage:{getItem(){return null},setItem(){}},
    document:{querySelector:node,querySelectorAll(){return []},activeElement:{matches(){return false}},
      addEventListener(name,fn){listeners[name]=fn;},getElementById:node}});
  vm.runInContext(source,context);
  vm.runInContext('render=()=>{};updateChrome=()=>{};toast=()=>{};',context);
  return {context,run:code=>vm.runInContext(code,context),listeners};
}
const snapshot = marker => ({marker,versions:[],runs:[{id:'A',status:'running'},{id:'B',status:'completed'}],jobs:[],accounts:[],markets:{instruments:[]}});

test('a rendering failure preserves HTTP connectivity and offers a local retry',async()=>{
  const a=app();
  a.context.reply=()=>Promise.resolve(snapshot(1));
  a.run("api=()=>reply();state.view='research';render=()=>{throw new Error('Malformed report row')};");
  await a.run('loadState(true)');
  assert.equal(a.run('state.connected'),true);
  assert.equal(a.run("document.querySelector('#connection-banner').hidden"),true);
  assert.match(a.run("document.querySelector('#workspace').innerHTML"),/Research view could not render/);
  assert.match(a.run("document.querySelector('#workspace').innerHTML"),/Retry/);
});

test('stale settlement-only collectors cannot appear actively healthy',()=>{
  const a=app();
  a.context.weather={integrity:'verified',status:'settlement_only',runtime:{status:'settlement_only',fresh:false},cities:[],counts:{}};
  a.run('state.data={weather_engine:weather}');
  assert.match(a.run('weatherEngineView()'),/Collector heartbeat is stale/);
  a.run('state.data.weather_engine.runtime.fresh=true');
  assert.match(a.run('weatherEngineView()'),/Checking final outcomes/);
});

test('weather report discloses withheld summary rows instead of implying completeness',()=>{
  const a=app();
  a.context.weather={integrity:'verified',status:'running',runtime:{status:'running',fresh:true},cities:[],counts:{},display_rows_omitted:37};
  a.run('state.data={weather_engine:weather}');
  assert.match(a.run('weatherEngineView()'),/37 additional diagnostic rows/);
  assert.match(a.run('weatherEngineView()'),/complete observations remain in the study evidence/i);
});

test('basket screening keeps diagnostic gaps distinct from audited candidates and filters scenarios',()=>{
  const a=app();
  a.context.basket={studies:[{run_id:'basket-fixture',status:'completed',group_count:2,sample_count:6,real_orders:0,summaries:[
    {side:'yes',size:'1',adverse_cost_per_share:'0.01',quote_eligible_count:6,diagnostic_positive_count:4,audited_candidate_count:0,rejected_count:0},
    {side:'no',size:'100',adverse_cost_per_share:'0.02',quote_eligible_count:99}
  ]}]};
  a.run('state.data={basket_research:basket}');
  const html=a.run('basketResearchView()');
  assert.match(html,/YES outcomes/);
  assert.doesNotMatch(html,/NO outcomes/);
  assert.match(html,/Price-only gaps/);
  assert.match(html,/Audited candidates/);
  assert.match(html,/fills and realized profit are unverified/);
});

test('basket screening with failed integrity hides candidate counts',()=>{
  const a=app();
  a.context.basket={studies:[{run_id:'basket-bad',status:'unavailable',error:'checksum mismatch',summaries:[{side:'yes',size:'1',adverse_cost_per_share:'0.01',audited_candidate_count:999}]}]};
  a.run('state.data={basket_research:basket}');
  const html=a.run('basketResearchView()');
  assert.match(html,/Results are withheld/);
  assert.doesNotMatch(html,/999/);
});

test('research-only prose universes cannot crash the shared research workspace',()=>{
  const a=app();
  a.run(`state.data={jobs:[{id:'idea_basket',title:'Basket study',state:'blocked_data',priority:95,payload:{research_kind:'prediction_market',spec:{universe:'At most ten complete outcome groups'}}}],runs:[],versions:[],markets:{}}`);
  const html=a.run('renderResearch()');
  assert.match(html,/Basket study/);
  assert.match(html,/Research study/);
});

test('prediction research retains missing-exit bounds and selects the requested cost and period',()=>{
  const a=app();
  a.context.research={studies:[{run_id:'pred_fixture',status:'completed',summaries:[
    {strategy:'momentum_24h',split:'evaluation',cost_per_share:.01,signals:5,filled:4,censored:2,events:3,mean_return_lower:-.2,mean_return_upper:.3,benchmark_lower:-.1,benchmark_upper:.2,excess_lower:-.4,excess_upper:.4},
    {strategy:'reversal_24h',split:'development',cost_per_share:.01,signals:5},
    {strategy:'favorite_24h',split:'evaluation',cost_per_share:0,signals:5}
  ]}],sources:[]};
  a.run('state.data={prediction_research:research}');
  const html=a.run('predictionResearchView()');
  assert.match(html,/-20\.00% to 30\.00%/);
  assert.match(html,/Missing exits/);
  assert.match(html,/Momentum · 24 hours/);
  assert.doesNotMatch(html,/Favorite · 24 hours|Reversal · 24 hours/);
});

test('prediction research with failed integrity withholds performance rows',()=>{
  const a=app();
  a.context.research={studies:[{run_id:'pred_bad',status:'unavailable',error:'checksum mismatch',summaries:[{strategy:'momentum_24h',split:'evaluation',cost_per_share:.01,mean_return_lower:99,mean_return_upper:99}]}]};
  a.run('state.data={prediction_research:research}');
  const html=a.run('predictionResearchView()');
  assert.match(html,/Results are withheld/);
  assert.doesNotMatch(html,/9,900/);
});

test('late polling detail cannot overwrite a newly selected run',async()=>{
  const a=app(), old=deferred();
  a.context.reply=path=>path==='/api/state'?Promise.resolve(snapshot(1)):path.includes('id=A')?old.promise:Promise.resolve({id:'B',version_id:'VB'});
  a.run("api=path=>reply(path);state.data={runs:[{id:'A',status:'running'}]};state.runId='A';state.run={id:'A'};");
  const polling=a.run('loadState(false)');
  await new Promise(resolve=>setImmediate(resolve));
  await a.run("selectRun('B')");
  old.resolve({id:'A',version_id:'VA'});
  await polling;
  assert.equal(a.run('state.runId'),'B');
  assert.equal(a.run('state.run.id'),'B');
});

test('an older state response cannot roll back a newer snapshot',async()=>{
  const a=app(), old=deferred();let n=0;
  a.context.reply=()=>++n===1?old.promise:Promise.resolve(snapshot(2));
  a.run("api=()=>reply();state.view='operations';");
  const first=a.run('loadState(false)');
  await a.run('loadState(false)');
  old.resolve(snapshot(1));await first;
  assert.equal(a.run('state.data.marker'),2);
});

test('failed new account selection does not display the previous account controls',async()=>{
  const a=app();
  a.run("api=async()=>{throw new Error('fixture unavailable')};state.accountId='A';state.account={id:'A'};");
  await a.run("selectAccount('B')");
  assert.equal(a.run('state.accountId'),'B');
  assert.equal(a.run('state.account'),null);
});

test('a detail failure does not misreport the HTTP service as disconnected',async()=>{
  const a=app();
  a.context.reply=path=>path==='/api/state'?Promise.resolve(snapshot(1)):Promise.reject(new Error('run artifact unavailable'));
  a.run("api=path=>reply(path);state.view='testing';state.runId='A';state.run=null;");
  await a.run('loadState(false)');
  assert.equal(a.run('state.connected'),true);
});

test('late account-control response cannot replace a newly selected account',async()=>{
  const a=app(), response=deferred();
  a.context.reply=path=>path==='/api/state'?Promise.resolve(snapshot(1)):response.promise;
  a.run("api=path=>reply(path);state.view='operations';state.accountId='A';state.account={id:'A'};");
  const control=a.run("action('account-control','pause',{})");
  a.run("state.accountId='B';state.account={id:'B'};");
  response.resolve({id:'A',state:'paused'});await control;
  assert.equal(a.run('state.account.id'),'B');
});

test('sensitivity rows use their own matched benchmark and do not invent historical comparisons',()=>{
  const a=app();
  const html=a.run(`validationView({result:{benchmark:{metrics:{net_return:0.99}},sensitivities:[
    {kind:'cost_bps',value:5,metrics:{net_return:0.12},benchmark:{metrics:{net_return:0.08}},comparison:{sharpe_difference:-0.125}},
    {kind:'cost_bps',value:10,metrics:{net_return:0.10}}
  ]}})`);
  const rows=html.split('<h2>Predeclared sensitivities</h2>')[1].split('<tbody>')[1].split('</tbody>')[0].split('</tr>');
  assert.match(rows[0],/8\.00%/);
  assert.match(rows[0],/-0\.125/);
  assert.doesNotMatch(rows[0],/99\.00%/);
  assert.match(rows[1],/<td class="number">—<\/td><td class="number ">—<\/td>$/);
});

test('invalid and overdue agent heartbeats do not count as current reporters',()=>{
  const a=app();
  const html=a.run(`state.data={jobs:[],runs:[],accounts:[],markets:{},operations:{agents:[
    {id:'fresh',role:'builder',status:'running',health:'last_report_received'},
    {id:'invalid',role:'builder',status:'running',health:'heartbeat_invalid'},
    {id:'late',role:'builder',status:'running',health:'heartbeat_late'},
    {id:'old',role:'builder',status:'running',health:'heartbeat_stale'}
  ]}}; renderOperations()`);
  assert.match(html,/<span>Reporting agents<\/span><strong>1<\/strong>/);
});

test('unresolved research stays visible even without an attributed native schedule',()=>{
  const a=app();
  const html=a.run(`state.data={jobs:[],runs:[],accounts:[],markets:{},operations:{agents:[],schedules:[],
    outstanding_work:[{title:'Research fixture',state:'blocked_data',reason:'Verified history unavailable'}]}};
    renderOperations()`);
  assert.match(html,/Research needing attention/);
  assert.match(html,/Research fixture: Verified history unavailable/);
});

test('changing the strategy selects its own run and rejects a late earlier result',async()=>{
  const a=app(), old=deferred();
  a.context.reply=path=>path.includes('id=A')?old.promise:Promise.resolve({id:'B',version_id:'VB'});
  a.run("api=path=>reply(path);state.data={runs:[{id:'B',version_id:'VB'},{id:'A',version_id:'VA'}]};");
  const first=a.run("selectRun('A')");
  await a.run("selectStrategy('VB')");
  old.resolve({id:'A',version_id:'VA'});await first;
  assert.equal(a.run('state.versionId'),'VB');
  assert.equal(a.run('state.run.id'),'B');
});

test('a strategy with no run cannot display another strategy result after polling',async()=>{
  const a=app();
  a.context.reply=()=>Promise.resolve({versions:[{id:'VB'},{id:'VA'}],runs:[{id:'A',version_id:'VA',status:'completed'}],markets:{},jobs:[]});
  a.run("api=()=>reply();state.view='testing';state.data={runs:[{id:'A',version_id:'VA'}]};state.runId='A';state.run={id:'A'};");
  await a.run("selectStrategy('VB')");
  await a.run('loadState(false)');
  assert.equal(a.run('state.versionId'),'VB');
  assert.equal(a.run('state.run'),null);
  assert.equal(a.run('state.runId == null'),true);
});


test('weather research does not show candidates when report integrity fails',()=>{
  const a=app();
  a.context.weather={status:'unavailable',integrity:'failed',error:'checksum mismatch',opportunities:[{probability:0.99}],runtime:{status:'running',fresh:false}};
  a.run('state.data={weather_engine:weather}');
  const html=a.run('weatherEngineView()');
  assert.match(html,/Results are withheld/);
  assert.match(html,/heartbeat is stale/);
  assert.doesNotMatch(html,/99.00%/);
});

test('weather research distinguishes waiting collection and missing calibration',()=>{
  const a=app();
  a.context.weather={status:'awaiting_capacity',integrity:'verified',report_id:'fixture',cities:[{city:'New York',station:'KLGA',model_status:'uncalibrated',calibration_days:0,forecast_high_f:null,market_count:11,reasons:['Insufficient prior outcomes']}],counts:{eligible_trials:0},opportunities:[],runtime:{status:'awaiting_capacity',fresh:true}};
  a.run('state.data={weather_engine:weather}');
  const html=a.run('weatherEngineView()');
  assert.match(html,/Waiting for storage capacity/);
  assert.match(html,/Needs forecast errors/);
  assert.match(html,/0 prior city-days/);
  assert.match(html,/No eligible forecast opportunity has been established/);
  assert.doesNotMatch(html,/0.0 °F/);
});


test('weather candidate renders the actual pricing schema including uncertainty and rejected reason',()=>{
  const a=app();
  a.context.weather={status:'collecting_evidence',integrity:'verified',report_id:'fixture',cities:[],opportunities:[{
    market_id:'synthetic-only',asset_id:'yes-token',outcome:'YES',quantity:'5',probability:'0.70',probability_lower:'0.40',probability_upper:'0.90',
    conservative_net_edge_per_share:'0.149',status:'diagnostic_only',eligible:false,reason:'quote_inadmissible',legs:[{debit_reference_usdc:'1.255'}]
  }],related_contracts:[{relation:'binary_pair:synthetic-only',quantity:'5',cost_plus_fee_reference_usdc:'4.95',normal_resolution_gap_usdc:'0.05',status:'price_discrepancy_candidate',limitations:['non_atomic_leg_execution']}],runtime:{status:'stopped',fresh:true}};
  a.run('state.data={weather_engine:weather}');
  const html=a.run('weatherEngineView()');
  assert.match(html,/>YES</);
  assert.match(html,/40.00%–90.00%/);
  assert.match(html,/0.2510/);
  assert.match(html,/quote_inadmissible/);
  assert.match(html,/4.9500/);
  assert.match(html,/not certified arbitrage/);
  assert.match(html,/id="weather-candidate-/);
  assert.match(html,/data-weather-section="candidate-/);
});

test('weather reading state survives replacement of refreshed panel nodes',()=>{
  const a=app();
  const oldDetails=[{open:true,dataset:{weatherSection:'evidence'}},{open:true,dataset:{weatherSection:'candidate-yes-token'}},{open:false,dataset:{weatherSection:'other'}}];
  const oldScroll=[{id:'weather-cities-scroll',scrollLeft:230},{id:'weather-candidates-scroll',scrollLeft:80}];
  a.context.oldPanel={querySelectorAll:q=>q.startsWith('details')?oldDetails:oldScroll};
  a.run('savedWeatherReading=weatherReadingState(oldPanel)');
  const newDetails=oldDetails.map(x=>({open:false,dataset:x.dataset}));
  const newScroll=oldScroll.map(x=>({id:x.id,scrollLeft:0}));
  a.context.newPanel={querySelectorAll:q=>q.startsWith('details')?newDetails:newScroll};
  a.run('restoreWeatherReading(newPanel,savedWeatherReading)');
  assert.deepEqual(newDetails.map(x=>x.open),[true,true,false]);
  assert.deepEqual(newScroll.map(x=>x.scrollLeft),[230,80]);
});


test('repeated weather outcomes keep unique stable observation identities through reordering',()=>{
  const a=app();
  const first={asset_id:'yes-token',quantity:'5',probability:'0.7',legs:[{debit_reference_usdc:'1.2',received_at:{utc:'2026-11-26T00:00:00Z',monotonic_ns:10}}]};
  const second={...first,legs:[{debit_reference_usdc:'1.4',received_at:{utc:'2026-11-26T00:00:01Z',monotonic_ns:1000000010}}]};
  a.context.observations=[first,second,first];
  const keys=a.run('weatherUniqueObservations(observations).map(weatherObservationKey)');
  assert.equal(keys.length,2);
  assert.notEqual(keys[0],keys[1]);
  a.context.observations=[second,first];
  const reordered=a.run('weatherUniqueObservations(observations).map(weatherObservationKey)');
  assert.equal(reordered[0],keys[1]);assert.equal(reordered[1],keys[0]);
});
