import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

function harness(){
  const nodes=new Map();
  const node=s=>{if(!nodes.has(s))nodes.set(s,{innerHTML:'',textContent:'',value:0,disabled:false,clientWidth:900,addEventListener(){},classList:{toggle(){}}});return nodes.get(s);};
  const context=vm.createContext({document:{querySelector:node,addEventListener(){}},window:{innerWidth:1280,addEventListener(){}},console,AbortSignal,URL,Date,Number});
  const source=fs.readFileSync(new URL('../web/lab.js',import.meta.url),'utf8').replace(/\nload\(\);\s*$/,'');
  vm.runInContext(source,context);
  return {context,node};
}

test('timeline withholds future news, fees and rule versions',()=>{
  const {context,node}=harness();
  vm.runInContext(`episode={books:[{id:'b1',token_id:'T',market_id:'M',valid:true,available_ns:1000000000,bids:[],asks:[]}],sources:[{id:'PAST',available_ns:0},{id:'FUTURE_NEWS',available_ns:2000000000}],contracts:[{id:'PAST_RULE',token_id:'T',available_ns:0},{id:'FUTURE_RULE',token_id:'T',available_ns:2000000000}],fees:[{id:'FUTURE_FEE',market_id:'M',available_ns:2000000000}],events:[{available_ns:2000000000}]};index=0;renderFrame();`,context);
  assert.match(node('#frame').innerHTML,/PAST/);
  assert.doesNotMatch(node('#frame').innerHTML,/FUTURE_/);
  assert.match(node('#frame').innerHTML,/0 event records available/);
});

test('invalid books do not draw usable depth',()=>{
  const {context,node}=harness();
  vm.runInContext(`episode={books:[{id:'bad',token_id:'T',market_id:'M',valid:false,available_ns:1,bids:[{price:'0.987654',size:'999'}],asks:[]}],sources:[],contracts:[],fees:[],events:[]};index=0;renderFrame();`,context);
  const html=node('#frame').innerHTML.split('Exact book provenance')[0];
  assert.doesNotMatch(html,/<td class="n">0.987654/);
  assert.match(html,/Structural validity: false/);
});

test('a one nanosecond lead cannot reveal the next headline or fee',()=>{
  const {context,node}=harness();
  vm.runInContext(`
    const bookTime = '1795908031002580000';
    const after = {id:'TOO_SOON',market_id:'M',available_ns_exact:'1795908031002580001',available_ns:Number(bookTime)};
    episode={books:[{id:'b1',token_id:'T',market_id:'M',valid:true,available_ns:Number(bookTime),available_ns_exact:bookTime,bids:[],asks:[]}],
      sources:[after],contracts:[],fees:[after],events:[after]};
    renderFrame();
  `,context);
  assert.doesNotMatch(node('#frame').innerHTML,/TOO_SOON/);
  assert.match(node('#frame').innerHTML,/0 event records available/);
});

test('source text is escaped, never executed as markup',()=>{
  const {context,node}=harness();
  vm.runInContext(`episode={books:[{id:'b1',token_id:'T',market_id:'M',valid:true,available_ns:10,bids:[],asks:[]}],sources:[{id:'<img src=x onerror=bad()>',available_ns:0}],contracts:[],fees:[],events:[]};index=0;renderFrame();`,context);
  assert.doesNotMatch(node('#frame').innerHTML,/<img/);
  assert.match(node('#frame').innerHTML,/&lt;img/);
});

test('chart segments break at missing or widely spaced observations',()=>{
  const {context}=harness();
  const html=vm.runInContext(`chart([{available_ns:0,valid:true,bids:[{price:'0.4'}],asks:[]},{available_ns:4000000000,valid:true,bids:[{price:'0.5'}],asks:[]}])`,context);
  const path=html.match(/class="bid" d="([^"]*)"/)[1];
  assert.equal((path.match(/M/g)||[]).length,2);
  assert.doesNotMatch(path,/L/);
});

test('collection view shows missed elapsed slots without claiming a completed gate',()=>{
  const {context,node}=harness();
  vm.runInContext(`renderCollection({state:'running',coverage:{seventy_two_hour_test:true,window_complete:false,streams:{books:{on_time_valid_slots:9,expected_completed_slots:10,coverage_fraction:.9,missed_or_invalid_slots:1}}},heartbeat_age_seconds:2,selected_tokens:6,pool:{used_bytes:1000},pool_cap_bytes:768000000});`,context);
  assert.match(node('#collection').innerHTML,/9 \/ 10/);
  assert.match(node('#collection').innerHTML,/90\.00%/);
  assert.match(node('#collection').innerHTML,/gate has not passed/);
});

test('failed collection detail is escaped and has no trading control',()=>{
  const {context,node}=harness();
  vm.runInContext(`renderCollection({state:'failed',error:'<script>bad()</script>'});`,context);
  assert.doesNotMatch(node('#collection').innerHTML,/<script>|<button/);
  assert.match(node('#collection').innerHTML,/&lt;script/);
});
