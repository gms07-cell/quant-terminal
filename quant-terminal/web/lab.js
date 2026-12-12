'use strict';
const q = s => document.querySelector(s);
const esc = v => String(v ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const fmt = v => v === null || v === undefined ? 'Unknown' : Number(v).toLocaleString('en-GB',{maximumFractionDigits:4});
let catalogue, selected, episode, index=0, request=0, runRequest=0;
async function get(url){const response=await fetch(url,{cache:'no-store',signal:AbortSignal.timeout(30000)});const data=await response.json();if(!response.ok)throw Error(data.error||'Local service could not read this evidence.');return data;}
function status(text,failed=false){q('#lab-status').textContent=text;q('#lab-status').classList.toggle('failed',failed);}
function disclosure(title,data){return `<details class="lab-proof"><summary>${esc(title)}</summary><pre>${esc(JSON.stringify(data,null,2))}</pre></details>`;}
function table(headers,rows){return `<div class="lab-table-wrap"><table class="lab-table"><thead><tr>${headers.map(x=>`<th scope="col">${esc(x)}</th>`).join('')}</tr></thead><tbody>${rows.join('')}</tbody></table></div>`;}
function renderCollection(c){
  if(!c||c.state==='not_started'){q('#collection').innerHTML='<div class="lab-pad"><h2>Collection</h2><p class="lab-source">No collection trial has started.</p></div>';return;}
  const coverage=c.coverage||{},streams=coverage.streams||{};
  const title=coverage.seventy_two_hour_test?'72-hour collection reliability':'Collection canary';
  const rows=Object.entries(streams).map(([name,s])=>`<tr><td>${esc(name)}</td><td class="n">${fmt(s.on_time_valid_slots)} / ${fmt(s.expected_completed_slots)}</td><td class="n">${s.coverage_fraction==null?'Pending':(100*s.coverage_fraction).toFixed(2)+'%'}</td><td class="n">${fmt(s.missed_or_invalid_slots)}</td></tr>`);
  q('#collection').innerHTML=`<div class="panel-header"><h2>${title}</h2><span class="lab-tag">${esc(c.state)}</span></div><div class="lab-pad"><p>${esc(c.start_utc||'Start pending')} → ${esc(c.end_utc||'Stop pending')}</p><p class="lab-source">Heartbeat ${fmt(c.heartbeat_age_seconds)} seconds ago · ${fmt(c.selected_tokens)} selected tokens · ${fmt((c.pool?.used_bytes||0)/1000000)} / ${fmt((c.pool_cap_bytes||0)/1000000)} MB in the collection pool.</p>${table(['Stream','Recorded valid / elapsed slots','Checkpoint coverage','Missing or awaiting checkpoint'],rows)}<p class="lab-source">All elapsed slots count, including downtime; recent samples may await the next checkpoint. ${coverage.window_complete?'Window ended; use the verified final report to assess the gate.':'Trial in progress; the 72-hour gate has not passed.'} Source changes are candidates, not verified news edges. Status refreshes every 15 seconds.</p>${c.stop_reason?`<p class="lab-source">${esc(c.stop_reason)}</p>`:''}${c.error?`<p class="lab-source">${esc(c.error)}</p>`:''}</div>`;
}
async function refreshCollection(){try{renderCollection(await get('/api/prediction-lab/collection'));}catch(e){q('#collection').innerHTML=`<div class="lab-pad"><h2>Collection status unavailable</h2><p>${esc(e.message)}</p></div>`;}}
async function load(){
  q('#reload').disabled=true;status('Reading local evidence…');
  try{
    catalogue=await get('/api/prediction-lab');const c=catalogue.capture;renderCollection(catalogue.collection);
    const f=catalogue.funnel;
    const summary = [
      [f.imported_recorded_episodes, 'recorded episodes'],
      [f.software_fixture_episodes, 'synthetic examples'],
      [catalogue.runs.filter(r=>r.status==='completed').length, 'completed replays'],
      [catalogue.runs.filter(r=>r.status==='failed').length, 'failed replays'],
      [catalogue.real_orders, 'real orders']
    ];
    q('#summary').innerHTML='<div class="lab-summary">'+summary.map(([value,label])=>`<span><strong>${fmt(value)}</strong>${value===1?label.slice(0,-1):label}</span>`).join('')+'</div>';
    q('#episodes').innerHTML=catalogue.episodes.length?catalogue.episodes.map(e=>`<button data-episode="${esc(e.id)}" aria-pressed="${e.id===selected}">${esc(e.title||e.id)}<span>${e.data_kind==='synthetic'?'SOFTWARE FIXTURE':e.data_kind==='recorded'?'RECORDED OBSERVATIONS':'UNAVAILABLE'} · ${esc(e.integrity?.replaceAll('_',' '))}<br>${fmt(e.counts?.book)} book${e.counts?.book===1?'':'s'} · ${fmt(e.counts?.event||0)} event record${e.counts?.event===1?'':'s'}</span></button>`).join(''):'<p class="lab-pad">From the repository root run <code>python quant-terminal/terminal.py lab demo</code>, then reload to inspect the synthetic example.</p>';
    q('#capability-content').innerHTML=table(['Capability','Status','Scope'],catalogue.capabilities.map(c=>`<tr><td>${esc(c.id.replaceAll('_',' '))}</td><td>${esc(c.status)}</td><td class="description">${esc(c.description)}</td></tr>`));
    q('#blockers').innerHTML=catalogue.blockers.map(b=>`<div class="lab-blocker"><h3>${esc(b.id.replaceAll('_',' '))}</h3><p>${esc(b.test)}</p><small>${esc(b.evidence)} Owner: ${esc(b.owner)}.</small></div>`).join('')+disclosure('Storage accounting and historical study scope',{storage:catalogue.storage,legacy:c.recorded_storage,history:catalogue.historical_studies.map(r=>({id:r.run_id,status:r.status,integrity:r.integrity}))});
    q('#runs').innerHTML=catalogue.runs.length?table(['Run','Evidence class','Status'],catalogue.runs.map(r=>`<tr><td><button data-run="${esc(r.run_id)}">${esc(r.run_id)}</button></td><td>${esc(r.classification||'Unavailable')}</td><td>${esc(r.status)} · ${esc(r.integrity)}</td></tr>`)):'<p>No replay runs saved. Imported data is not automatically traded or simulated.</p>';
    status(`Evidence read ${new Date(catalogue.generated_at).toLocaleTimeString('en-GB',{timeZone:'Europe/London'})} London. Runtime states are recorded facts, not a live-process probe.`);
    ++runRequest;
    q('#run-detail').innerHTML='';
    const active=catalogue.episodes.find(e=>e.id===selected) || catalogue.episodes[0];
    if(active) await selectEpisode(active.id, active.id===selected ? episode?.selected_token_id : undefined);
    else {
      ++request; selected=episode=undefined;
      q('#episode').innerHTML='<div class="lab-pad"><h2>No episodes yet</h2><p>Load an example to step through the book and check its ledger.</p></div>';
      q('#episode').removeAttribute('aria-busy');
    }
  }catch(e){status(e.message,true);}finally{q('#reload').disabled=false;}
}
async function selectEpisode(id,token){
  const ticket=++request;selected=id;q('#episode').setAttribute('aria-busy','true');status('Verifying the selected episode…');
  try{
    let data=await get('/api/prediction-lab?id='+encodeURIComponent(id)+(token?'&token='+encodeURIComponent(token):''));
    if(ticket!==request)return;
    if(!token)token=data.selected_token_id||data.contracts[0]?.token_id;
    if(ticket!==request)return;episode=data;index=0;
    document.querySelectorAll('[data-episode]').forEach(b=>b.setAttribute('aria-pressed',String(b.dataset.episode===id)));
    const unique=[...new Map(data.contracts.map(c=>[c.token_id,c])).values()];
    q('#episode').innerHTML=`<div class="panel-header"><div><h2>${esc(data.manifest.title||id)}</h2><p class="lab-source">${data.manifest.data_kind==='synthetic'?'Synthetic example for checking the ledger.':'Recorded market observations. Sampling does not establish hypothetical fills.'}</p></div><span class="lab-tag">${esc(data.integrity)}</span></div><div class="lab-controls"><label>Contract<select id="contract">${unique.map(c=>`<option value="${esc(c.token_id)}" ${c.token_id===token?'selected':''}>${esc(c.question||c.market_id)} · ${esc(c.outcome)}</option>`).join('')}</select></label><div class="lab-stepping"><button id="previous" aria-label="Previous book observation">Previous</button><button id="next" aria-label="Next book observation">Next</button></div></div><div class="lab-scrub"><label for="cursor">Observation in the displayed excerpt</label><input id="cursor" type="range" min="0" max="${Math.max(0,data.books.length-1)}" value="0"><div id="cutoff" class="lab-cutoff"></div></div><div id="frame"></div><p class="lab-note">${data.book_preview_truncated?`Showing the first ${data.books.length} of ${data.book_rows_matched} matching snapshots. The complete episode is retained and replayed by the CLI.`:'All matching snapshots are shown.'} Source context is limited to information available at the selected observation.</p>${disclosure('Episode manifest and evidence limitations',data.manifest)}`;
    q('#contract').addEventListener('change',e=>selectEpisode(id,e.target.value));q('#cursor').addEventListener('input',e=>{index=Number(e.target.value);renderFrame();});
    q('#previous').addEventListener('click',()=>step(-1));q('#next').addEventListener('click',()=>step(1));renderFrame();status('Episode verified. No real orders; simulated execution remains assumption dependent.');
  }catch(e){if(ticket===request){episode=undefined;q('#episode').innerHTML=`<div class="lab-pad"><h2>Evidence unavailable</h2><p>${esc(e.message)}</p></div>`;status(e.message,true);}}
  finally{if(ticket===request)q('#episode').removeAttribute('aria-busy');}
}
function step(amount){index=Math.max(0,Math.min(episode.books.length-1,index+amount));q('#cursor').value=index;renderFrame();}
function availableNs(row) {
  return BigInt(row.available_ns_exact ?? row.available_ns);
}
function chart(rows){
  if(rows.length<2)return '<p class="lab-source">One snapshot available at this cutoff.</p>';
  const origin=availableNs(rows[0]),start=0,end=Number(availableNs(rows.at(-1))-origin);
  const width=Math.max(240,Math.floor(q('#frame').clientWidth/(window.innerWidth<=680?1:2)-32));
  const points=side=>rows.map(r=>({t:Number(availableNs(r)-origin),p:r.valid&&r[side]?.length?(side==='bids'?Math.max(...r[side].map(l=>Number(l.price))):Math.min(...r[side].map(l=>Number(l.price)))):null}));
  const b=points('bids'),a=points('asks'),values=[...b,...a].filter(p=>p.p!==null).map(p=>p.p);if(!values.length)return '<p class="lab-source">No prices observed in this excerpt.</p>';
  const low=Math.max(0,Math.min(...values)-.01),high=Math.min(1,Math.max(...values)+.01),span=high-low||1;
  function path(values){let prior=null;return values.map(v=>{if(v.p===null){prior=null;return '';}const move=prior===null||v.t-prior>3e9?'M':'L';prior=v.t;return `${move}${55+(v.t-start)/(end-start||1)*(width-80)},${140-(v.p-low)/span*115}`;}).join(' ');}
  return `<svg class="lab-chart" viewBox="0 0 ${width} 180" role="img" aria-label="Observed bid and ask prices up to the selected cutoff"><title>Sampled bid and ask, USD per share</title><text x="4" y="28">${high.toFixed(3)}</text><text x="4" y="143">${low.toFixed(3)}</text><text x="55" y="167">0 seconds</text><text x="${width-25}" y="167" text-anchor="end">+${((end-start)/1e9).toFixed(1)} seconds</text><path class="bid" d="${path(b)}"/><path class="ask" d="${path(a)}"/></svg><div class="lab-legend"><span>Bid · USD/share</span><span>Ask · USD/share</span></div>`;
}
function renderFrame(){
  const row=episode.books[index];q('#previous').disabled=index<=0;q('#next').disabled=index>=episode.books.length-1;q('#cursor').disabled=!row;
  if(!row){q('#cutoff').textContent='No book observations in this episode.';q('#frame').innerHTML='';return;}
  q('#cutoff').textContent=`Available ${row.utc||'at '+(row.available_ns/1e9).toFixed(6)+' local seconds'} · observation ${index+1}/${episode.books.length}`;
  const cutoff=availableNs(row);
  const available=x=>availableNs(x)<=cutoff;
  const latest=list=>list.filter(available).at(-1);
  const source=latest(episode.sources),rules=latest(episode.contracts.filter(c=>c.token_id===row.token_id)),fee=latest(episode.fees.filter(f=>f.market_id===row.market_id));
  const bids=[...(row.valid?row.bids:[])].sort((a,b)=>Number(b.price)-Number(a.price)).slice(0,8),asks=[...(row.valid?row.asks:[])].sort((a,b)=>Number(a.price)-Number(b.price)).slice(0,8);
  const depth=Array.from({length:Math.max(bids.length,asks.length)},(_,i)=>`<tr><td class="n">${esc(bids[i]?.size??'—')}</td><td class="n">${esc(bids[i]?.price??'—')}</td><td class="n">${esc(asks[i]?.price??'—')}</td><td class="n">${esc(asks[i]?.size??'—')}</td></tr>`);
  q('#frame').innerHTML=`<div class="lab-columns"><div><h3>Book available at cutoff</h3>${chart(episode.books.slice(0,index+1))}${table(['Bid size','Bid','Ask','Ask size'],depth)}<p class="lab-source">Structural validity: ${esc(row.valid)}. Top eight observed levels. Empty sides remain empty.</p></div><div><h3>Information available at cutoff</h3><p class="lab-source">${source?`Source record ${esc(source.id)} · ${esc(source.classification||'observation')}`:'No source response was available yet.'}</p><p class="lab-source">${episode.events.filter(available).length} event records available. No forecasting policy is inferred from the book.</p>${disclosure('Source receipt and version',source||{status:'not_yet_available'})}${disclosure('Contract rules available then',rules||{status:'not_yet_available'})}${disclosure('Fee version available then',fee||{status:'not_yet_available'})}${disclosure('Exact book provenance',row)}</div></div>`;
}
async function selectRun(id){
  const ticket=++runRequest;q('#run-detail').innerHTML='<p class="lab-pad">Verifying frozen run artifacts…</p>';
  try{const run=await get('/api/prediction-lab/run?id='+encodeURIComponent(id));if(ticket!==runRequest)return;const result=run.result;
    q('#run-detail').innerHTML=`<div class="lab-note">${esc(run.classification)} · ${esc(run.integrity)}. ${run.data_kind==='synthetic'?'All prices and outcomes in this example are invented for accounting tests.':'Actions are a retrospective scenario, not a demonstrated forecasting strategy.'}</div>${disclosure('Ending cash, tokens and locked receivables',result.balance||{error:result.error})}${disclosure('Simulated actions and rejections',result.actions||[])}${disclosure('Cash and token ledger',result.ledger||[])}${disclosure('Assumptions, frozen spec and provenance',run)}`;
  }catch(e){if(ticket===runRequest)q('#run-detail').innerHTML=`<p class="lab-pad">${esc(e.message)}</p>`;}
}
document.addEventListener('click',e=>{const ep=e.target.closest('[data-episode]'),run=e.target.closest('[data-run]');if(ep)selectEpisode(ep.dataset.episode);if(run)selectRun(run.dataset.run);});
q('#reload').addEventListener('click',load);
window.addEventListener('resize',()=>{if(episode&&q('#frame'))renderFrame();});
window.setInterval?.(refreshCollection,15000);
load();
