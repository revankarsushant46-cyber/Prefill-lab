import {robustPlans} from "/assets/decision.mjs";
import {MAX_BYTES, demoTrace, parseAndAnonymize, traceStats} from "/assets/trace.mjs";

const $ = id => document.getElementById(id);
const browserLocal=document.documentElement.dataset.runtime==="wasm";
const state = {view:"scenario",trace:demoTrace(), scale:500000, report:null, fit:null, active:null, revision:0};
const fleetDefaults = [
  {name:"Nominal fleet",tag:"Colocated baseline",replicas:8,split:0,kv:32768,batch:24,cache:4096,price:2,prefillPrice:2,prefillKV:0,decodeKV:0},
  {name:"Capacity loss",tag:"Sustained unavailable replicas",replicas:6,split:0,kv:16384,batch:24,cache:4096,price:2,prefillPrice:2,prefillKV:0,decodeKV:0},
  {name:"Split serving",tag:"Prefill + decode pools",replicas:8,split:4,kv:32768,batch:24,cache:4096,price:2,prefillPrice:2,prefillKV:0,decodeKV:0}
];
const numericFields = [
  ["replicas","Replicas",1,16,1],["split","Prefill-only",0,15,1],
  ["kv","Active KV tokens",0,1099511627776,1],["batch","Batch",1,128,1],
  ["cache","Reusable blocks",0,8192,1],["price","USD / replica-hour",0.000001,100,0.000001],["prefillPrice","Prefill USD / replica-hour",0.000001,100,0.000001],["prefillKV","Prefill KV cap (0 inherits)",0,1099511627776,1],["decodeKV","Decode KV cap (0 inherits)",0,1099511627776,1]
];
const fmt = n => Number(n).toLocaleString("en-US",{maximumFractionDigits:2});
const ms = n => Number(n/1000).toLocaleString("en-US",{maximumFractionDigits:3})+" ms";
const usd = n => n == null ? "N/A" : "$"+Number(n/1000000).toLocaleString("en-US",{minimumFractionDigits:2,maximumFractionDigits:6});
function element(tag,text,className) {const el=document.createElement(tag);if(text!=null)el.textContent=text;if(className)el.className=className;return el}
function showView(view){
  if(!["scenario","configure","compare"].includes(view))return;
  state.view=view;
  for(const name of ["scenario","configure","compare"])$("view-"+name).hidden=name!==view;
  document.querySelectorAll(".workflow [data-view]").forEach(el=>el.setAttribute("aria-pressed",String(el.dataset.view===view)));
}
function status(text,kind="") {$("status").textContent=text;$("status").className="status-message"+(kind?" "+kind:"")}
function dirty() {
  state.revision++;
  if (state.report && !state.active) status("Inputs changed. The decision, chart and export belong to the previous completed experiment.");
}
function setBusy(kind) {
  $("run").disabled=!!kind;$("run-configure").disabled=!!kind;
  $("fit").disabled=!!kind;
  $("cancel").disabled=!kind;
  $("run").lastChild.textContent=kind==="twin"?" Computing…":"Run experiment";
}
function renderDiagram(card,index) {
  const con=card.querySelector(".fleet-diagram");
  con.replaceChildren();
  const prefillField=$("fleet-"+index+"-prefillPrice");
  if(prefillField){const active=Number($("fleet-"+index+"-split").value)>0;prefillField.parentElement.hidden=!active;prefillField.disabled=!active;$("fleet-"+index+"-price").labels[0].textContent=active?"Decode USD / replica-hour":"USD / replica-hour";}
  const splitActive=Number($("fleet-"+index+"-split").value)>0;
  for(const key of ["prefillKV","decodeKV"]){
    const field=$("fleet-"+index+"-"+key);
    if(field){field.parentElement.hidden=!splitActive;field.disabled=!splitActive}
  }
  if($("fleet-"+index+"-kv"))$("fleet-"+index+"-kv").labels[0].textContent=splitActive?"Shared KV fallback":"Active KV tokens";
  const count=Number($("fleet-"+index+"-replicas").value);
  const split=Number($("fleet-"+index+"-split").value);
  if(!Number.isInteger(count)||count<1||count>16||!Number.isInteger(split)||split<0||split>=count){
    con.append(element("span","Check replica counts"));return;
  }
  con.setAttribute("aria-label",count+" configured replicas"+(split?", "+split+" prefill-only":" colocated"));
  for(let i=0;i<count;i++) con.append(element("span",null,"node"+(i<split?" prefill":"")));
  if(index===1 && count<Number($("fleet-0-replicas").value)){
    const lost=Math.min(16-count,Number($("fleet-0-replicas").value)-count);
    for(let i=0;i<lost;i++) con.append(element("span",null,"node down"));
  }
}
function buildFleets() {
  fleetDefaults.forEach((f,i)=>{
    const card=element("div",null,"fleet");
    const title=element("div",null,"fleet-heading");
    const heading=element("h3",f.name);title.append(heading,element("span",i===0?"A":i===1?"B":"C"));card.append(title);
    card.append(element("p",f.tag));
    const diagram=element("div",null,"fleet-diagram");diagram.setAttribute("role","img");card.append(diagram);
    const fields=element("div",null,"fleet-fields");
    numericFields.forEach(([key,label,min,max,step])=>{
      const field=element("div",null,"field"), id="fleet-"+i+"-"+key;
      const l=element("label",label);l.htmlFor=id;
      const input=element("input");Object.assign(input,{id,type:"number",min:String(min),max:String(max),step:String(step),value:String(f[key])});
      input.addEventListener("input",()=>{renderDiagram(card,i);if(i===0){const other=$("fleet-list").children[1];if(other)renderDiagram(other,1)}dirty()});
      field.append(l,input);fields.append(field);
    });
    card.append(fields);$("fleet-list").append(card);renderDiagram(card,i);
  });
}
function showTrace(message) {
  const s=traceStats(state.trace);
  $("record-count").textContent=fmt(s.requests);
  $("trace-span").textContent=ms(s.spanUS);
  $("token-count").textContent=fmt(s.prompt)+" / "+fmt(s.output);
  $("trace-status").textContent=message;
  renderTraceChart();
  dirty();
}
function readNumber(id,minimum,maximum,integer=true) {
  const input=$(id), value=Number(input.value);
  if(input.value.trim()===""||!Number.isFinite(value)||(integer&&!Number.isSafeInteger(value))||value<minimum||value>maximum){
    const view=input.closest(".workflow-view");if(view?.hidden)showView(view.id.slice(5));
    if(input.closest("details"))input.closest("details").open=true;
    input.focus();
    throw new Error("Check "+(input.labels?.[0]?.textContent||id)+".");
  }
  return value;
}
function payload() {
  const policies=[...$("policies").querySelectorAll("input:checked")].map(p=>p.value);
  if(!policies.length)throw new Error("Choose at least one routing policy.");
  const conditions=[{name:"Normal arrivals",arrival_scale_ppm:1000000}];
  if(state.scale!==1000000)conditions.push({name:fmt(1000000/state.scale)+"× arrival pressure",arrival_scale_ppm:state.scale});
  if($("timing-stress").checked){
    const prefill=readNumber("stress-prefill",10,100),decode=readNumber("stress-decode",100,500),fabric=readNumber("stress-fabric",10,100);
    if(prefill===100&&decode===100&&fabric===100)throw new Error("Choose at least one slower timing factor or turn off timing stress.");
    conditions.push({name:state.scale===1000000?"Timing stress":fmt(1000000/state.scale)+"× + timing stress",
      arrival_scale_ppm:state.scale,prefill_rate_scale_ppm:prefill*10000,decode_step_scale_ppm:decode*10000,fabric_rate_scale_ppm:fabric*10000});
  }
  const fleets=fleetDefaults.map((f,i)=>{
    const val=(key,min,max,int=true)=>readNumber("fleet-"+i+"-"+key,min,max,int);
    const replicas=val("replicas",1,16),split=val("split",0,15);
    if(split>=replicas)throw new Error(f.name+" must leave at least one decode replica.");
    const price=Math.round(val("price",0.000001,100,false)*1000000);
    const pricing=split?{prefill_hourly_cost_microusd:Math.round(val("prefillPrice",0.000001,100,false)*1000000),decode_hourly_cost_microusd:price}:{replica_hourly_cost_microusd:price};
    const stageKV={};
    if(split){const p=val("prefillKV",0,1099511627776),d=val("decodeKV",0,1099511627776);if(p)stageKV.prefill_active_kv_tokens_per_replica=p;if(d)stageKV.decode_active_kv_tokens_per_replica=d;}
    return {name:f.name,...pricing,
      overrides:{replicas,prefill_replicas:split,active_kv_tokens_per_replica:val("kv",0,1099511627776),...stageKV,
        batch_size:val("batch",1,128),cache_blocks_per_replica:val("cache",0,8192)}};
  });
  const stats=traceStats(state.trace),count=policies.length*conditions.length*fleets.length;
  if(count>32||(stats.prompt+stats.output)*count>1000000)
    throw new Error("This workload and scenario count exceed the local service budget. Use fewer policies or a smaller trace.");
  for(const f of fleets){
    const o=f.overrides,shared=o.active_kv_tokens_per_replica;
    if(o.prefill_replicas){
      const p=o.prefill_active_kv_tokens_per_replica||shared,d=o.decode_active_kv_tokens_per_replica||shared;
      if(p&&state.trace.some(r=>r.prompt_tokens>p))throw new Error(f.name+" prefill KV capacity cannot fit a prompt.");
      if(d&&state.trace.some(r=>r.prompt_tokens+r.output_tokens>d))throw new Error(f.name+" decode KV capacity cannot fit a whole request.");
    }else if(shared&&state.trace.some(r=>r.prompt_tokens+r.output_tokens>shared)){
      throw new Error(f.name+" cannot fit at least one whole request in its active KV reservation.");
    }
  }
  const config={prefill_tokens_per_second:readNumber("prefill-rate",1,1000000000),mixed_prefill_tokens_per_step:readNumber("mixed-prefill-budget",0,768),
    step_overhead_us:readNumber("overhead",0,1000000000),decode_step_us:readNumber("decode-step",1,1000000000),
    ttft_target_us:readNumber("ttft-slo",1,1000000)*1000,e2e_target_us:readNumber("e2e-slo",1,1000000)*1000,
    tpot_target_us:readNumber("tpot-slo",0,1000000000),worst_gap_target_us:readNumber("worst-gap-slo",0,1000000000),kv_fit_routing:$("kv-fit-routing").checked?1:0};
  const experiment={trace:state.trace,config,conditions,fleets,policies};
  if($("localized").checked){
    const start=Math.round(readNumber("window-start",0,1000000000000,false)*1000),end=Math.round(readNumber("window-end",0.01,1000000000000,false)*1000);
    const first=state.trace[0].arrival_us;
    if(end<=start||end-start<10||end>stats.spanUS||!state.trace.some(r=>r.arrival_us-first>=start&&r.arrival_us-first<end))
      throw new Error("Choose a burst window at least 10 µs long within the trace span, containing an arrival.");
    experiment.burst_window={start_us:start,end_us:end};
  }
  return experiment;
}
function runWorker(path,body,signal){
  return new Promise((resolve,reject)=>{
    const worker=new Worker("/assets/browser-worker.js"), timeout=setTimeout(()=>finish(new Error("Browser simulation deadline reached.")),30000);
    let done=false;
    const abort=()=>finish(new DOMException("Cancelled","AbortError"));
    function finish(error,value){if(done)return;done=true;clearTimeout(timeout);signal.removeEventListener("abort",abort);worker.terminate();if(error)reject(error);else resolve(value)}
    signal.addEventListener("abort",abort,{once:true});
    worker.onmessage=({data})=>{if(data.error)finish(new Error(data.error));else if(data.status!==200)finish(new Error(data.body?.detail||"Simulation rejected the request."));else finish(null,data.body)};
    worker.onerror=()=>finish(new Error("Unable to start browser simulation runtime."));
    if(signal.aborted){abort();return}
    worker.postMessage({path,body:JSON.stringify(body)});
  });
}
async function api(path,body,kind) {
  if(state.active)throw new Error("An experiment is already running.");
  const token=$("token").value.trim();
  if(!browserLocal&&token.length<32){$("credentials").open=true;$("token").focus();throw new Error("Enter your local API bearer token (32+ characters).")}
  const controller=new AbortController();
  state.active=controller;setBusy(kind);
  try{
    if(browserLocal)return await runWorker(path,body,controller.signal);
    const response=await fetch(path,{method:"POST",headers:{"Authorization":"Bearer "+token,"Content-Type":"application/json"},
      body:JSON.stringify(body),signal:controller.signal,cache:"no-store",credentials:"omit"});
    let result;
    try{result=await response.json()}catch{throw new Error("The local API returned an invalid response.")}
    if(!response.ok){
      if(response.status===401){$("credentials").open=true;$("connection-badge").textContent="Token rejected";$("connection-badge").className="badge"}
      throw new Error(result.detail||"Local API request failed ("+response.status+").");
    }
    $("connection-badge").textContent="Authenticated";$("connection-badge").className="badge connected";$("credentials").open=false;
    return result;
  }finally{if(state.active===controller){state.active=null;setBusy(null)}}
}
const svgNS="http://www.w3.org/2000/svg";
function svg(tag,attrs,text){
  const el=document.createElementNS(svgNS,tag);
  Object.entries(attrs).forEach(([k,v])=>el.setAttribute(k,String(v)));
  if(text!=null)el.textContent=text;
  return el;
}
function renderTraceChart(){
  const rows=state.trace,first=rows[0].arrival_us,last=rows.at(-1).arrival_us,span=last-first;
  const bins=Array.from({length:16},()=>0);
  for(const row of rows)bins[Math.min(15,Math.floor((row.arrival_us-first)*16/Math.max(1,span)))]++;
  const peak=Math.max(...bins,1),plot=svg("svg",{viewBox:"0 0 560 184",role:"img","aria-label":"16 equal time bins, busiest bin "+peak+" requests, trace span "+ms(span)});
  for(const y of [22,64,106,148])plot.append(svg("path",{d:"M38 "+y+"H550",class:"trace-grid"}));
  for(let i=0;i<bins.length;i++){
    const barHeight=bins[i]*126/peak;
    const rect=svg("rect",{x:40+i*31.75,y:148-barHeight,width:23,height:barHeight,rx:3,class:"trace-bar"});
    rect.append(svg("title",{},bins[i]+" arrivals"));plot.append(rect);
  }
  plot.append(svg("text",{x:32,y:25,"text-anchor":"end",class:"trace-axis"},String(peak)));
  plot.append(svg("text",{x:32,y:151,"text-anchor":"end",class:"trace-axis"},"0"));
  plot.append(svg("text",{x:38,y:169,class:"trace-axis"},"0 ms"));
  plot.append(svg("text",{x:550,y:169,"text-anchor":"end",class:"trace-axis"},ms(span)));
  $("trace-chart").replaceChildren(plot);
}
function renderDecision(){
  if(!state.report)return;
  const body=$("decision-summary");
  body.replaceChildren();
  try{
    const raw=$("coverage-floor").value.trim(),floor=Number(raw);
    if(!raw)throw new Error("Choose a minimum SLO coverage.");
    const {rows,winners}=robustPlans(state.report.conditions,floor);
    const banner=element("div",null,"decision-banner "+(winners.length?"qualified":"unqualified"));
    banner.append(element("span",winners.length?"Qualifying decision":"No qualifying plan","decision-label"));
    if(winners.length){
      const names=winners.map(w=>w.fleet+" · "+w.policy);
      banner.append(element("h3",names.length===1?names[0]:names.length+" equal-cost plans"));
      if(names.length>1)banner.append(element("p",names.join(" / ")));
      const first=winners[0];
      banner.append(element("p",fmt(rows.filter(r=>r.qualified).length)+" of "+rows.length+" plans meet "+floor+"% in every condition. Lowest worst-condition cost: "+usd(first.worstCostCeil)+" per SLO-compliant request, rounded upward. Exact cost ties are retained."));
    }else{
      banner.append(element("h3","No tested fleet meets "+floor+"% in every condition"));
      banner.append(element("p","Increase capacity or reconsider the modeled service objectives. No plan is recommended merely because it is cheapest."));
    }
    body.append(banner);
    const table=element("table",null,"decision-table");table.setAttribute("aria-label","Cross-condition robust plan comparison");
    const head=element("thead"),hr=element("tr");
    ["Fixed plan","Lowest SLO coverage","Worst p95 TTFT","Worst modeled $/SLO","Coverage decision"].forEach(v=>{const th=element("th",v);th.scope="col";hr.append(th)});head.append(hr);table.append(head);
    const tbody=element("tbody");
    for(const r of rows){
      const isWinner=winners.includes(r),tr=element("tr",null,isWinner?"frontier-row":"");
      const values=[r.fleet+" · "+r.policy,fmt(r.coverage)+"% ("+r.coverageCondition+")",ms(r.worstTTFT)+" ("+r.ttftCondition+")",r.worstCostCeil===null?"N/A":usd(r.worstCostCeil)+" ("+r.costCondition+")",isWinner?"Minimax cost":r.qualified?"Qualifies":"Below floor"];
      values.forEach((v,i)=>tr.append(element("td",v,i===4?(isWinner?"good":r.qualified?"":"bad"):"")));tbody.append(tr);
    }
    table.append(tbody);const wrap=element("div",null,"table-wrap");wrap.append(table);body.append(wrap);
  }catch(error){body.append(element("p",error.message,"decision-error"))}
}
function chart(condition){
  const chart=svg("svg",{viewBox:"0 0 760 268",role:"img","aria-label":"Modeled cost per SLO-compliant request against p95 time to first token"});
  chart.classList.add("chart");
  const points=condition.scenarios.filter(s=>s.eligible&&s.modeled_cost_per_slo_request_microusd_ceil!=null);
  if(!points.length){
    chart.append(svg("text",{x:380,y:130,"text-anchor":"middle",class:"axis-label"},"No SLO-compliant plans in this condition"));
    return chart;
  }
  const xMax=Math.max(1,...points.map(s=>s.modeled_cost_per_slo_request_microusd_ceil))*1.15;
  const yMax=Math.max(1,...points.map(s=>s.result.ttft.p95_us))*1.16;
  const x0=86,x1=734,y0=214,y1=24;
  const mapX=n=>x0+(x1-x0)*n/xMax;
  const mapY=n=>y0-(y0-y1)*n/yMax;
  for(let i=0;i<=4;i++){
    const x=x0+(x1-x0)*i/4,y=y0-(y0-y1)*i/4;
    chart.append(svg("path",{d:"M"+x0+" "+y+"H"+x1,class:"gridline",fill:"none"}));
    chart.append(svg("text",{x:x0-7,y:y+3,"text-anchor":"end",class:"tick"},Number((yMax*i/4000)).toFixed(1)));
    chart.append(svg("text",{x,y:y0+19,"text-anchor":"middle",class:"tick"},usd(xMax*i/4)));
  }
  chart.append(svg("path",{d:"M"+x0+" "+y1+"V"+y0+"H"+x1,fill:"none",class:"axis"}));
  chart.append(svg("text",{x:(x0+x1)/2,y:252,"text-anchor":"middle",class:"axis-label"},"Modeled USD per SLO-compliant request (rounded upward)"));
  chart.append(svg("text",{x:16,y:118,transform:"rotate(-90 16 118)","text-anchor":"middle",class:"axis-label"},"p95 TTFT (ms)"));
  const grouped=new Map();
  for(const s of points){
    const key=s.modeled_cost_per_slo_request_microusd_ceil+"/"+s.result.ttft.p95_us;
    if(!grouped.has(key))grouped.set(key,[]);
    grouped.get(key).push(s);
  }
  const labels=[];
  for(const group of grouped.values()){
    const s=group[0],x=mapX(s.modeled_cost_per_slo_request_microusd_ceil),y=mapY(s.result.ttft.p95_us);
    const p=svg("circle",{cx:x,cy:y,r:5,class:group.some(p=>p.pareto)?"frontier":"dot"});
    p.append(svg("title",{},group.map(p=>"#"+p.id+" "+p.fleet+" "+p.result.policy).join(", ")));chart.append(p);
    // Preserve exact plotted positions. Near-coincident display-space
    // labels join one annotation instead of overprinting each other.
    const ids=group.map(p=>"#"+p.id),near=labels.find(l=>Math.abs(x-l.x)<18&&Math.abs(y-l.y)<12);
    if(near)near.ids.push(...ids);else labels.push({x,y,ids});
  }
  for(const {x,y,ids} of labels){
    chart.append(svg("text",{x:x>660?x-8:x+8,y:y-9,"text-anchor":x>660?"end":"start",class:"point-label"},ids.join(", ")));
  }
  return chart;
}
function renderCondition(i){
  const condition=state.report.conditions[i];
  [...$("conditions").children].forEach((b,j)=>b.setAttribute("aria-pressed",String(i===j)));
  const body=$("result-body");body.replaceChildren();
  const c=condition.condition;
  const prefill=c.prefill_rate_scale_ppm??1000000,decode=c.decode_step_scale_ppm??1000000,fabric=c.fabric_rate_scale_ppm??1000000;
  if(prefill!==1000000||decode!==1000000||fabric!==1000000){
    body.append(element("p","Modeled timing stress: prefill "+fmt(prefill/10000)+"% throughput · decode "+fmt(decode/10000)+"% step duration · split fabric "+fmt(fabric/10000)+"% throughput. Sustained for the replay; fixed overhead, allocation, prices and SLOs unchanged. Not measured hardware uncertainty.","chart-note"));
  }
  body.append(chart(condition));
  const summary=element("p","Blue: full-objective Pareto frontier, evaluated on exact costs, TTFT, completion, SLO goodput and TPOT when available. This chart is a two-axis projection with rounded-up cost; gray shows other eligible plans. Near-overlapping labels are grouped. The table includes every plan, even those meeting no SLO.", "chart-note");
  body.append(summary);
  const table=element("table");table.setAttribute("aria-label",condition.condition.name+" simulated results");
  const head=element("thead"),hr=element("tr");
  ["Fleet · policy","p95 TTFT","p95 completion","SLO met","Modeled $/SLO","Decision"].forEach(l=>{const th=element("th",l);th.scope="col";hr.append(th)});head.append(hr);table.append(head);
  const tbody=element("tbody");
  for(const s of condition.scenarios){
    const row=element("tr",null,s.pareto?"frontier-row":"");
    const values=["#"+s.id+" "+s.fleet+" · "+s.result.policy,ms(s.result.ttft.p95_us),ms(s.result.end_to_end.p95_us),fmt(s.result.slo_met_pct)+"%",usd(s.modeled_cost_per_slo_request_microusd_ceil),
      s.pareto?"Frontier":!s.eligible?"No SLO met":"Dominated by #"+s.dominated_by];
    values.forEach((v,j)=>row.append(element("td",v,j===5?(s.pareto?"good":!s.eligible?"bad":""):"")));
    tbody.append(row);
  }
  table.append(tbody);const wrap=element("div",null,"table-wrap");wrap.append(table);body.append(wrap);
  renderSLOEvidence(body,condition);
  renderPacingEvidence(body,condition);
  renderMemoryEvidence(body,condition);
  if(condition.transformed_burst_window)renderPhaseEvidence(body,condition);
  $("fingerprint").textContent="Source replay SHA-256: "+state.report.source_replay_sha256+" · Condition: "+condition.replay_input_sha256;
}
function renderSLOEvidence(body,condition){
  const section=element("section",null,"memory-evidence");
  section.append(element("h3","SLO failure attribution"));
  section.append(element("p","Counts are per request. A request can violate more than one objective, so the criterion columns may overlap. Distinct failures equal requests minus SLO passes; disabled pacing objectives contribute zero failures.","chart-note"));
  const table=element("table",null,"slo-table");
  table.setAttribute("aria-label","Per-request SLO failure attribution");
  const head=element("thead"),hr=element("tr");
  ["Fleet · policy","Failed requests","TTFT misses","Completion misses","TPOT misses","Worst gap misses","Multiple criteria"].forEach(label=>{const th=element("th",label);th.scope="col";hr.append(th)});
  head.append(hr);table.append(head);
  const rows=element("tbody");
  for(const s of condition.scenarios){
    const r=s.result,b=r.slo_failures;
    if(!b)continue;
    const tr=element("tr",null,s.pareto?"frontier-row":"");
    ["#"+s.id+" "+s.fleet+" · "+r.policy,fmt(b.any)+" / "+fmt(r.requests),fmt(b.ttft),fmt(b.end_to_end),fmt(b.tpot),fmt(b.worst_gap??0),fmt(b.multiple)].forEach(v=>tr.append(element("td",v)));
    rows.append(tr);
  }
  table.append(rows);
  const wrap=element("div",null,"table-wrap");wrap.append(table);section.append(wrap);body.append(section);
}
function renderPacingEvidence(body,condition){
  const section=element("section",null,"memory-evidence");
  section.append(element("h3","Mixed-batch streaming diagnostics"));
  section.append(element("p","For colocated serving, the optional mixed prefill cap prioritizes token cadence when a replica has active decoding and new prefill work. This can trade prompt delay for shorter streaming gaps; separate prefill and decode pools are unaffected.","chart-note"));
  const table=element("table",null,"pacing-table");
  table.setAttribute("aria-label","Streaming pacing and mixed batch diagnostics");
  const head=element("thead"),hr=element("tr");
  ["Fleet · policy","p95 TPOT","p95 worst gap","Mixed iterations","Capped mixed iterations","Mixed cap"].forEach(label=>{const th=element("th",label);th.scope="col";hr.append(th)});
  head.append(hr);table.append(head);
  const rows=element("tbody");
  for(const s of condition.scenarios){
    const r=s.result,t=r.token_spacing,split=r.split;
    const tr=element("tr",null,s.pareto?"frontier-row":"");
    ["#"+s.id+" "+s.fleet+" · "+r.policy,t?ms(t.tpot.p95_us):"N/A",t?ms(t.worst_inter_token_gap.p95_us):"N/A",
     split?"N/A":fmt(r.mixed_batch_steps??0),split?"N/A":fmt(r.mixed_prefill_limited_steps??0),
     split?"N/A":s.config.mixed_prefill_tokens_per_step?fmt(s.config.mixed_prefill_tokens_per_step)+(s.config.mixed_prefill_tokens_per_step===1?" token":" tokens"):"Off"].forEach(v=>tr.append(element("td",v)));
    rows.append(tr);
  }
  table.append(rows);
  const wrap=element("div",null,"table-wrap");wrap.append(table);section.append(wrap);body.append(section);
}
function renderMemoryEvidence(body,condition){
  const section=element("section",null,"memory-evidence");
  section.append(element("h3","Memory and queue diagnostics"));
  section.append(element("p","Peak active reserved tokens / effective per-replica limit, not physical VRAM. Prefill reserves prompt tokens; decode and colocated workers reserve prompt plus known output. Blocked steps count model iterations where admission could not fit. KV-fit redirects count routing decisions changed by the opt-in committed-memory preference, not actual rerouted network requests.","chart-note"));
  const table=element("table",null,"memory-table");
  table.setAttribute("aria-label","Stage active KV capacity and queue diagnostics");
  const head=element("thead"),hr=element("tr");
  ["Fleet · policy","Prefill peak / cap","Decode or shared peak / cap","Memory-blocked steps","KV-fit redirects","p95 queued time","p95 KV transfer"].forEach(label=>{const th=element("th",label);th.scope="col";hr.append(th)});
  head.append(hr);table.append(head);
  const rows=element("tbody");
  const peak=(used,cap)=>fmt(used??0)+" / "+(cap?fmt(cap):"unbounded");
  for(const s of condition.scenarios){
    const r=s.result,m=r.active_kv,split=r.split;
    const tr=element("tr",null,s.pareto?"frontier-row":"");
    const blocked=split?fmt(m.memory_blocked_admission_steps)+" total · P "+fmt(m.memory_blocked_prefill_admission_steps??0)+" / D "+fmt(m.memory_blocked_decode_admission_steps??0):fmt(m.memory_blocked_admission_steps);
    const values=["#"+s.id+" "+s.fleet+" · "+r.policy,split?peak(m.peak_prefill_reserved_tokens_per_replica,m.prefill_capacity_tokens_per_replica):"N/A",
      split?peak(m.peak_decode_reserved_tokens_per_replica,m.decode_capacity_tokens_per_replica):peak(m.peak_reserved_tokens_per_replica,m.capacity_tokens_per_replica),
      blocked,s.config.kv_fit_routing?fmt(m.kv_fit_rerouted_ingress??0)+" ingress · "+fmt(m.kv_fit_rerouted_decode??0)+" decode":"Off",ms(r.queue.p95_us),split?ms(split.kv_transfer.p95_us):"N/A"];
    values.forEach(v=>tr.append(element("td",v)));rows.append(tr);
  }
  table.append(rows);
  const wrap=element("div",null,"table-wrap");wrap.append(table);section.append(wrap);body.append(section);
}
function renderPhaseEvidence(body,condition){
  const section=element("section",null,"phase-evidence");
  section.append(element("h3","Burst carryover"));
  const window=condition.transformed_burst_window;
  section.append(element("p","Transformed window "+ms(window.start_us)+" – "+ms(window.end_us)+" relative to first arrival. Cohorts retain source membership; tail is completion of pre/during requests, not a guarantee that the fleet recovered.","chart-note"));
  const table=element("table",null,"phase-table");
  table.setAttribute("aria-label","Arrival cohort latency and burst carryover");
  const head=element("thead"),hr=element("tr");
  ["Fleet · policy","Before p95 E2E","During p95 E2E","After p95 E2E","After p95 queue","After SLO","Outstanding at end","Prior completion tail"].forEach(s=>{const th=element("th",s);th.scope="col";hr.append(th)});
  head.append(hr);table.append(head);
  const rows=element("tbody");
  const latency=(p,field)=>p?.[field]?.p95_us==null?"N/A":ms(p[field].p95_us);
  for(const s of condition.scenarios){
    const m=s.arrival_phases;
    if(!m)continue;
    const [before,during,after]=m.cohorts;
    const row=element("tr");
    ["#"+s.id+" "+s.fleet+" · "+s.result.policy,latency(before,"end_to_end"),latency(during,"end_to_end"),latency(after,"end_to_end"),latency(after,"queue"),
      after.slo_met_pct==null?"N/A":fmt(after.slo_met_pct)+"%",fmt(m.before_or_during_outstanding_at_window_end),
      ms(m.before_or_during_completion_tail_us)].forEach(v=>row.append(element("td",v)));
    rows.append(row);
  }
  table.append(rows);
  const wrap=element("div",null,"table-wrap");wrap.append(table);section.append(wrap);body.append(section);
}
function showReport(report) {
  if(report.kind!=="infrastructure_twin"||!Array.isArray(report.conditions)||!report.conditions.length)
    throw new Error("Unexpected twin report schema.");
  state.report=report;
  $("conditions").replaceChildren();
  report.conditions.forEach((c,i)=>{
    const b=element("button",c.condition.name);b.type="button";b.addEventListener("click",()=>renderCondition(i));$("conditions").append(b);
  });
  renderCondition(0);renderDecision();$("download").disabled=false;showView("compare");
}
buildFleets();
for(const btn of document.querySelectorAll("[data-view]"))btn.addEventListener("click",()=>{showView(btn.dataset.view);window.scrollTo({top:0,behavior:"instant"})});
$("run-configure").addEventListener("click",()=>$("run").click());
$("coverage-floor").addEventListener("input",renderDecision);
$("case-reset").addEventListener("click",()=>{
  state.trace=demoTrace();
  for(const [i,f] of fleetDefaults.entries()){for(const [key] of numericFields)$("fleet-"+i+"-"+key).value=f[key];renderDiagram($("fleet-list").children[i],i);}
  const defaults={"prefill-rate":24000,"mixed-prefill-budget":0,"overhead":250,"decode-step":1000,"ttft-slo":250,"e2e-slo":3000,"tpot-slo":0,"worst-gap-slo":0,"window-start":100,"window-end":300,"coverage-floor":95,"stress-prefill":70,"stress-decode":150,"stress-fabric":50};
  for(const [id,val] of Object.entries(defaults))$(id).value=val;
  $("kv-fit-routing").checked=false;$("localized").checked=false;$("window-options").hidden=true;
  $("timing-stress").checked=false;$("timing-stress-options").hidden=true;
  $("policies").querySelectorAll("input").forEach((p,i)=>p.checked=i<2);
  document.querySelector("[data-scale=\"500000\"]").click();
  showTrace("Sizing example restored: synthetic records only.");
  renderDecision();
});
if(browserLocal){
  $("credentials").hidden=true;$("token").hidden=true;$("token").disabled=true;$("token-label").hidden=true;$("connection-hint").hidden=true;$("wasm-note").hidden=false;
  $("connection-badge").textContent="Browser runtime";$("connection-badge").className="badge connected";
  $("runtime-label").textContent="Browser-local";
  status("Run the actual simulator here in your browser. No API token required.");
  $("source-version").hidden=false;
}
showTrace("Synthetic demo: no customer data.");
$("demo").addEventListener("click",()=>{state.trace=demoTrace();showTrace("Synthetic demo restored. No customer data.")});
$("trace-file").addEventListener("change",async e=>{
  const file=e.target.files[0];if(!file)return;
  try{
    if(file.size>MAX_BYTES)throw new Error("Choose a JSONL file no larger than 2 MiB.");
    const text=new TextDecoder("utf-8",{fatal:true}).decode(await file.arrayBuffer());
    const trace=parseAndAnonymize(text);
    state.trace=trace;showTrace("Imported and anonymized locally. "+fmt(trace.length)+" records ready.");
  }catch(err){status(err.message,"error")}
  finally{e.target.value=""}
});
document.querySelectorAll("[data-scale]").forEach(b=>b.addEventListener("click",()=>{
  state.scale=Number(b.dataset.scale);
  document.querySelectorAll("[data-scale]").forEach(other=>other.setAttribute("aria-pressed",String(other===b)));
  $("pressure-hint").textContent=state.scale===1000000?"Only unmodified arrivals.":"Arrival spacing compressed; request mix unchanged.";
  dirty();
}));
$("localized").addEventListener("change",()=>{$("window-options").hidden=!$("localized").checked;dirty()});
$("window-start").addEventListener("input",dirty);
$("window-end").addEventListener("input",dirty);
$("timing-stress").addEventListener("change",()=>{$("timing-stress-options").hidden=!$("timing-stress").checked;dirty()});
for(const id of ["stress-prefill","stress-decode","stress-fabric"])$(id).addEventListener("input",dirty);
$("policies").addEventListener("change",dirty);
$("kv-fit-routing").addEventListener("change",dirty);
document.querySelectorAll(".model-strip input").forEach(el=>el.addEventListener("input",dirty));
$("token").addEventListener("input",()=>{$("connection-badge").textContent=$("token").value?"Token supplied":"Token needed";$("connection-badge").className="badge"});
$("run").addEventListener("click",async()=>{
  try{
    const req=payload(), revision=state.revision;
    status("Computing deterministic replays. No partial report will replace the last result.");
    const out=await api("/v1/twin",req,"twin");showReport(out);window.scrollTo({top:0,behavior:"instant"});
    const n=out.conditions.reduce((s,c)=>s+c.scenarios.length,0);
    status(n+" scenarios completed. These results are virtual-clock estimates."+(revision!==state.revision?" Inputs changed during the run; the decision and chart show the earlier experiment.":""),"done");
  }catch(err){status(err.name==="AbortError"?"Run cancelled. Previous report remains available.":err.message,err.name==="AbortError"?"":"error")}
});
$("cancel").addEventListener("click",()=>state.active?.abort());
$("download").addEventListener("click",()=>{
  if(!state.report)return;
  const url=URL.createObjectURL(new Blob([JSON.stringify(state.report,null,2)+"\n"],{type:"application/json"}));
  const a=element("a");a.href=url;a.download="prefill-twin-"+state.report.source_replay_sha256.slice(0,12)+".json";a.click();
  setTimeout(()=>URL.revokeObjectURL(url),1000);
});
$("fit").addEventListener("click",async()=>{
  try{
    state.fit=null;$("apply-fit").disabled=true;
    const prefill=$("prefill-samples").value.trim().split(/\r?\n/).filter(Boolean).map(line=>{
      const parts=line.split(",").map(s=>s.trim());if(parts.length!==2||parts.some(p=>!p||!Number.isSafeInteger(Number(p))||Number(p)<1))throw new Error("Enter one positive tokens,elapsed pair per line.");
      return {tokens:Number(parts[0]),elapsed_us:Number(parts[1])};
    });
    const decode=$("decode-samples").value.split(",").map(s=>s.trim());
    if(prefill.length<2||decode.some(p=>!p||!Number.isSafeInteger(Number(p))||Number(p)<1))throw new Error("Supply at least two prefill observations and one decode duration.");
    const out=await api("/v1/calibrate",{prefill,decode_elapsed_us:decode.map(Number)},"calibration");
    state.fit=out;$("apply-fit").disabled=false;
    $("calibration-result").textContent=fmt(out.prefill_tokens_per_second)+" tokens/s · "+out.step_overhead_us+" µs overhead · "+out.decode_step_us+" µs decode. Max residual: "+out.prefill_residual.max_absolute_us+" µs prefill / "+out.decode_residual.max_absolute_us+" µs decode. Fits supplied data only.";
  }catch(err){$("calibration-result").textContent=err.name==="AbortError"?"Calibration cancelled.":err.message}
});
$("apply-fit").addEventListener("click",()=>{
  if(!state.fit)return;
  $("prefill-rate").value=state.fit.prefill_tokens_per_second;
  $("overhead").value=state.fit.step_overhead_us;
  $("decode-step").value=state.fit.decode_step_us;
  $("calibration-result").textContent+=" Timing parameters applied to the base model.";
  dirty();
});
