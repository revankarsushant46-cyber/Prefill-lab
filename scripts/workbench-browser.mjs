// Browser integration test: built Go binary + actual headless Chrome.
// Uses only synthetic records and a nonsecret fixture credential.
import assert from "node:assert/strict";
import {spawn} from "node:child_process";
import {mkdtemp,rm,writeFile,readFile} from "node:fs/promises";
import {tmpdir} from "node:os";
import {join} from "node:path";
import {createServer} from "node:http";

const binary=process.argv[2],screenshot=process.argv[3],browserDir=process.argv[4];
assert.ok(binary&&screenshot,"usage: node workbench-browser.mjs <built-api> <screenshot>");
const token="test-only-prefill-workbench-local-token-123";
const directory=await mkdtemp(join(tmpdir(),"prefill-browser-"));
let server,chrome,ws,staticServer;
const pending=new Map(),errors=[],requests=[];
let sequence=0;
const pause=ms=>new Promise(r=>setTimeout(r,ms));
async function until(fn,label,ms=15000){
  const deadline=Date.now()+ms;
  while(Date.now()<deadline){const result=await fn();if(result)return result;await pause(100)}
  throw new Error("Timed out: "+label);
}
function outputMatch(proc,regex,label){
  let data="",found;
  proc.stderr.setEncoding("utf8");
  proc.stderr.on("data",chunk=>{data+=chunk;found=found||regex.exec(data)});
  let failure;
  proc.on("error",err=>{failure=err});
  return until(()=>{
    if(failure)throw failure;
    if(proc.exitCode!==null)throw new Error(label+" exited: "+data.slice(-300));
    return found;
  },label);
}
function command(method,params={}){
  return new Promise((resolve,reject)=>{
    const id=++sequence;
    const timer=setTimeout(()=>{pending.delete(id);reject(new Error("CDP timeout: "+method))},15000);
    pending.set(id,{resolve,reject,timer});
    ws.send(JSON.stringify({id,method,params}));
  });
}
async function evalPage(expression){
  const r=await command("Runtime.evaluate",{expression,returnByValue:true,awaitPromise:true});
  if(r.exceptionDetails)throw new Error("Page evaluation failed: "+r.exceptionDetails.text);
  return r.result.value;
}
async function waitPage(expression,label,ms=20000){
  return until(async()=>{try{return await evalPage(expression)}catch(err){if(/context.*(destroyed|not found)|Cannot find context/i.test(err.message))return false;throw err}},label,ms);
}
function click(id){return evalPage("document.getElementById("+JSON.stringify(id)+").click();true")}
function value(id,val){return evalPage("(()=>{const el=document.getElementById("+JSON.stringify(id)+");el.value="+JSON.stringify(val)+";el.dispatchEvent(new Event('input',{bubbles:true}));return true})()")}
try{
  server=spawn(binary,["-listen","127.0.0.1:0","-deadline","15s"],{
    env:{...process.env,PREFILL_LAB_API_TOKEN:token},stdio:["ignore","ignore","pipe"]
  });
  const [,port]=await outputMatch(server,/listening on http:\/\/127\.0\.0\.1:(\d+)/,"local API");
  let pagePort=port;
  if(browserDir){
    const files=new Map([["/","index.html"],["/assets/workbench.css","assets/workbench.css"],["/assets/workbench.mjs","assets/workbench.mjs"],["/assets/trace.mjs","assets/trace.mjs"],["/assets/decision.mjs","assets/decision.mjs"],["/assets/browser-worker.js","assets/browser-worker.js"],["/assets/wasm_exec.js","assets/wasm_exec.js"],["/assets/prefill.wasm","assets/prefill.wasm"]]);
    staticServer=createServer(async(req,res)=>{
      const file=files.get(req.url);
      if(req.method!=="GET"||!file){res.writeHead(404);res.end();return}
      const type=file.endsWith(".wasm")?"application/wasm":file.endsWith(".css")?"text/css":file.endsWith(".html")?"text/html":"text/javascript";
      try{res.writeHead(200,{"Content-Type":type});res.end(await readFile(join(browserDir,file)))}catch{res.end()}
    });
    await new Promise(resolve=>staticServer.listen(0,"127.0.0.1",resolve));pagePort=staticServer.address().port;
  }
  chrome=spawn(process.env.CHROME_BIN||"google-chrome",[
    "--headless=new","--no-sandbox","--disable-dev-shm-usage","--disable-gpu","--disable-background-networking",
    "--no-first-run","--remote-debugging-port=0","--user-data-dir="+join(directory,"chrome"),"about:blank"
  ],{stdio:["ignore","ignore","pipe"]});
  const [,debugPort]=await outputMatch(chrome,/DevTools listening on ws:\/\/127\.0\.0\.1:(\d+)\//,"Chrome DevTools");
  const debugBase="http://127.0.0.1:"+debugPort;
  const pages=await (await fetch(debugBase+"/json/list")).json();
  const page=pages.find(p=>p.type==="page");
  assert.ok(page?.webSocketDebuggerUrl);
  ws=new WebSocket(page.webSocketDebuggerUrl);
  ws.addEventListener("message",event=>{
    const m=JSON.parse(event.data);
    if(m.id){
      const p=pending.get(m.id);if(!p)return;pending.delete(m.id);clearTimeout(p.timer);
      if(m.error)p.reject(new Error(m.error.message));else p.resolve(m.result);return;
    }
    if(m.method==="Runtime.exceptionThrown")errors.push(m.params.exceptionDetails.text);
    if(m.method==="Network.requestWillBeSent"&&m.params.request.url.endsWith("/v1/twin")&&m.params.request.postData)
      requests.push(JSON.parse(m.params.request.postData));
  });
  await new Promise((resolve,reject)=>{ws.addEventListener("open",resolve,{once:true});ws.addEventListener("error",reject,{once:true})});
  await command("Page.enable");await command("Runtime.enable");await command("Network.enable",{maxPostDataSize:2097152});
  await command("Emulation.setDeviceMetricsOverride",{width:1440,height:900,deviceScaleFactor:1,mobile:false});
  await command("Page.navigate",{url:"http://127.0.0.1:"+pagePort+"/"});
  await waitPage("document.readyState==='complete'&&document.querySelectorAll('.fleet').length===3","workbench startup");
  assert.equal(await evalPage("document.getElementById('record-count').textContent"),"96");
  assert.equal(await evalPage("document.querySelector('#trace-chart svg').getAttribute('aria-label').includes('16 equal time bins')"),true);
  assert.equal(await evalPage("!document.getElementById('view-scenario').hidden&&document.getElementById('view-configure').hidden"),true);
  await click("case-reset");
  const scenarioShot=await command("Page.captureScreenshot",{format:"png",fromSurface:true});await writeFile(screenshot.replace(/\.png$/,"-scenario.png"),Buffer.from(scenarioShot.data,"base64"));
  await evalPage("document.querySelector('.workflow [data-view=configure]').click()");
  assert.equal(await evalPage("!document.getElementById('view-configure').hidden&&document.getElementById('view-scenario').hidden"),true);
  const configureShot=await command("Page.captureScreenshot",{format:"png",fromSurface:true});await writeFile(screenshot.replace(/\.png$/,"-configure.png"),Buffer.from(configureShot.data,"base64"));
  if(browserDir){
    assert.equal(await evalPage("document.getElementById('token').hidden"),true);
    // Exact semantic parity with the native handler on an authenticated
    // synthetic experiment, including split-stage prices.
    const fixture=JSON.parse(await readFile("examples/twin-api.json","utf8"));
    fixture.conditions.push({name:"Timing stress parity",arrival_scale_ppm:1000000,prefill_rate_scale_ppm:500000,decode_step_scale_ppm:2000000,fabric_rate_scale_ppm:500000});
    fixture.fleets.push({name:"Asymmetric split parity",replica_hourly_cost_microusd:1000000,overrides:{replicas:2,prefill_replicas:1,active_kv_tokens_per_replica:5,prefill_active_kv_tokens_per_replica:4,decode_active_kv_tokens_per_replica:8}});
    const nativeResult=await fetch("http://127.0.0.1:"+port+"/v1/twin",{method:"POST",headers:{"Authorization":"Bearer "+token,"Content-Type":"application/json"},body:JSON.stringify(fixture)});
    assert.equal(nativeResult.status,200);
    const actual=await evalPage("new Promise((resolve,reject)=>{const w=new Worker('/assets/browser-worker.js');w.onmessage=({data})=>{w.terminate();resolve(data)};w.onerror=()=>{w.terminate();reject(new Error('Worker error'))};w.postMessage("+JSON.stringify({path:"/v1/twin",body:JSON.stringify(fixture)})+")})");
    assert.equal(actual.status,200);assert.deepEqual(actual.body,await nativeResult.json());
    console.log("Browser Go WASM exact native Twin response parity passed.");
  }else await value("token",token);
  // Explicitly select two policies for a bounded 12-scenario browser test.
  await evalPage("document.querySelectorAll('#policies input').forEach((el,i)=>el.checked=i<2);true");
  await click("run");
  await waitPage("document.getElementById('status').textContent.includes('12 scenarios completed')","demo twin replay");
  assert.equal(await evalPage("document.querySelectorAll('#result-body > .table-wrap tbody tr').length"),6);
  assert.equal(await evalPage("document.querySelectorAll('.slo-table tbody tr').length"),6);
  // Wide monitors should use the available width, not centered max-width
  // content. Header and workflow follow the same bounded edge gutter.
  for(const width of [1920,2560]){
    await command("Emulation.setDeviceMetricsOverride",{width,height:1080,deviceScaleFactor:1,mobile:false});
    for(const view of ["scenario","configure","compare"]){
      await evalPage("document.querySelector('.workflow [data-view="+view+"]').click()");
      const geometry=await evalPage("(()=>{const rect=s=>document.querySelector(s).getBoundingClientRect();const width=document.documentElement.clientWidth;return {width,left:rect('.workflow').left,right:width-rect('.workflow').right,brandLeft:rect('.brand').left,actionRight:width-rect('#run').right,overflow:document.documentElement.scrollWidth>innerWidth}})()");
      assert.ok(geometry.left>=16&&geometry.left<=26&&geometry.right>=16&&geometry.right<=26,`wide edge gutters: ${view} ${JSON.stringify(geometry)}`);
      assert.ok(Math.abs(geometry.brandLeft-geometry.left)<=1&&Math.abs(geometry.actionRight-geometry.right)<=1,`header/workspace alignment: ${JSON.stringify(geometry)}`);
      assert.equal(geometry.overflow,false);
      if(width===1920&&view!=="configure"){
        const shot=await command("Page.captureScreenshot",{format:"png",fromSurface:true});
        await writeFile(screenshot.replace(/\.png$/,"-wide-"+view+".png"),Buffer.from(shot.data,"base64"));
      }
      console.log("Wide geometry "+width+" "+view+": left "+geometry.left+"px, right "+geometry.right+"px.");
    }
  }
  await command("Emulation.setDeviceMetricsOverride",{width:1440,height:900,deviceScaleFactor:1,mobile:false});

  assert.equal(await evalPage("!document.getElementById('view-compare').hidden&&document.querySelectorAll('.decision-table tbody tr').length===6"),true);
  const decision=await evalPage("document.querySelector('.decision-banner').textContent");
  console.log("Actual synthetic fleet sizing (95% floor): "+decision);
  const beforeRequests=requests.length;
  await value("coverage-floor","100");
  assert.ok(await evalPage("document.querySelector('.decision-banner').textContent.includes('100%')"));
  assert.equal(requests.length,beforeRequests,"re-evaluate coverage without replay");
  await value("coverage-floor","95");
  assert.ok(await evalPage("document.querySelector('svg.chart')!==null&&document.getElementById('fingerprint').textContent.includes('SHA-256')"));
  await evalPage("document.getElementById('conditions').children[1].click()");
  assert.equal(await evalPage("document.querySelector('#result-body table').getAttribute('aria-label')"),"2× arrival pressure simulated results");
  assert.equal(await evalPage("document.documentElement.scrollWidth<=innerWidth"),true);
  await evalPage("document.querySelector('.workflow [data-view=scenario]').click()");
  await click("localized");
  await click("run");
  await waitPage("document.getElementById('status').textContent.includes('12 scenarios completed')&&document.querySelector('.phase-table')!==null","localized burst workbench");
  assert.equal(await evalPage("document.querySelectorAll('.phase-table tbody tr').length"),6);
  await evalPage("document.getElementById('conditions').children[1].click()");
  assert.ok(await evalPage("document.querySelector('.phase-evidence').textContent.includes('200 ms')"));
  assert.equal(await evalPage("[...document.querySelectorAll('.point-label')].some(el=>el.textContent.includes(', '))"),true,"near-coincident chart labels group");
  assert.equal(await evalPage("document.documentElement.scrollWidth<=innerWidth"),true);
  const shot=await command("Page.captureScreenshot",{format:"png",fromSurface:true});
  await writeFile(screenshot,Buffer.from(shot.data,"base64"));
  await evalPage("document.querySelector('.results').scrollIntoView({block:'start',behavior:'instant'})");
  const chartShot=await command("Page.captureScreenshot",{format:"png",fromSurface:true});await writeFile(screenshot.replace(/\.png$/,"-chart.png"),Buffer.from(chartShot.data,"base64"));

  await evalPage("document.querySelector('.workflow [data-view=scenario]').click()");
  await click("timing-stress");
  assert.equal(await evalPage("!document.getElementById('timing-stress-options').hidden"),true);
  await evalPage("document.getElementById('timing-stress-options').scrollIntoView({block:'center',behavior:'instant'})");
  const stressUI=await command("Page.captureScreenshot",{format:"png",fromSurface:true});await writeFile(screenshot.replace(/\.png$/,"-stress-controls.png"),Buffer.from(stressUI.data,"base64"));
  await value("stress-prefill","100");await value("stress-decode","100");await value("stress-fabric","100");
  const beforeStress=requests.length;
  await click("run");
  await waitPage("document.getElementById('status').textContent.includes('at least one slower timing factor')","neutral timing factors rejected");
  assert.equal(requests.length,beforeStress);
  await value("stress-prefill","70");await value("stress-decode","150");await value("stress-fabric","50");
  await click("run");
  await waitPage("document.getElementById('status').textContent.includes('18 scenarios completed')","arrival plus timing stress replay");
  assert.equal(await evalPage("document.querySelectorAll('.decision-table tbody tr').length"),6,"fixed fleet comparison survives timing stress");
  assert.equal(await evalPage("document.getElementById('conditions').children.length"),3);
  await evalPage("document.getElementById('conditions').children[2].click()");
  assert.equal(await evalPage("document.getElementById('result-body').textContent.includes('prefill 70% throughput')&&document.getElementById('result-body').textContent.includes('decode 150% step duration')&&document.getElementById('result-body').textContent.includes('split fabric 50% throughput')"),true);
  assert.equal(await evalPage("document.querySelectorAll('.phase-table tbody tr').length"),6);
  console.log("Actual timing-stress fleet decision: "+await evalPage("document.querySelector('.decision-banner').textContent"));
  if(!browserDir){const stress=requests.at(-1).conditions.at(-1);assert.equal(stress.prefill_rate_scale_ppm,700000);assert.equal(stress.decode_step_scale_ppm,1500000);assert.equal(stress.fabric_rate_scale_ppm,500000)}
  await evalPage("document.querySelector('.results').scrollIntoView({block:'start',behavior:'instant'})");
  const stressResult=await command("Page.captureScreenshot",{format:"png",fromSurface:true});await writeFile(screenshot.replace(/\.png$/,"-stress-result.png"),Buffer.from(stressResult.data,"base64"));
  await evalPage("document.querySelector('.workflow [data-view=scenario]').click()");
  await click("timing-stress"); // preserve original 12-scenario import checks
  await click("localized"); // restore whole-trace mode for the tiny imported fixture
  const syntheticFile=join(directory,"fixture.jsonl");
  await writeFile(syntheticFile,
    JSON.stringify({arrival_us:0,tenant:"synthetic-private-name",prefix_blocks:[777,888],prompt_tokens:32,output_tokens:2})+"\n"+
    JSON.stringify({arrival_us:1000,tenant:"synthetic-private-name",prefix_blocks:[777,999],prompt_tokens:32,output_tokens:2})+"\n");
  const {root}=await command("DOM.getDocument");
  const {nodeId}=await command("DOM.querySelector",{nodeId:root.nodeId,selector:"#trace-file"});
  await command("DOM.setFileInputFiles",{nodeId,files:[syntheticFile]});
  await waitPage("document.getElementById('trace-status').textContent.includes('2 records ready')","local anonymized file import");
  await click("run");
  await waitPage("document.getElementById('status').textContent.includes('12 scenarios completed')","imported-trace replay");
  if(browserDir){
    assert.equal(requests.length,0,"browser mode must not submit a remote Twin request");
  }else{
    const submitted=requests.at(-1)?.trace;
    assert.ok(submitted,"captured actual submitted workload");
    assert.deepEqual(submitted.map(r=>r.tenant),["tenant-1","tenant-1"]);
    assert.deepEqual(submitted.map(r=>r.prefix_blocks),[[1,2],[1,3]]);
    assert.equal(JSON.stringify(submitted).includes("synthetic-private-name"),false);
  }

  await evalPage("document.querySelector('.workflow [data-view=configure]').click()");
  assert.equal(await evalPage("document.getElementById('fleet-0-prefillKV').disabled&&!document.getElementById('fleet-2-prefillKV').disabled"),true);
  await value("fleet-2-replicas","2");await value("fleet-2-split","1");await value("fleet-2-kv","32");
  await value("fleet-2-prefillKV","31");await value("fleet-2-decodeKV","68");
  const beforeStage=requests.length;
  await click("run");
  await waitPage("document.getElementById('status').textContent.includes('prefill KV capacity cannot fit')","prefill prompt rejection");
  assert.equal(requests.length,beforeStage);
  await value("fleet-2-prefillKV","32");await value("fleet-2-decodeKV","33");
  await click("run");
  await waitPage("document.getElementById('status').textContent.includes('decode KV capacity cannot fit')","decode full request rejection");
  assert.equal(requests.length,beforeStage);
  await value("fleet-2-decodeKV","68");
  await evalPage("document.getElementById('fleet-2-decodeKV').scrollIntoView({block:'center',behavior:'instant'})");
  const kvUI=await command("Page.captureScreenshot",{format:"png",fromSurface:true});await writeFile(screenshot.replace(/\.png$/,"-stage-kv-controls.png"),Buffer.from(kvUI.data,"base64"));
  await click("run");
  await waitPage("document.getElementById('status').textContent.includes('12 scenarios completed')","asymmetric active KV browser replay");
  assert.equal(await evalPage("document.querySelectorAll('.memory-table tbody tr').length"),6);
  assert.equal(await evalPage("document.querySelector('.memory-table').textContent.includes('32 / 32')&&document.querySelector('.memory-table').textContent.includes('/ 68')"),true);
  if(!browserDir){const o=requests.at(-1).fleets[2].overrides;assert.equal(o.active_kv_tokens_per_replica,32);assert.equal(o.prefill_active_kv_tokens_per_replica,32);assert.equal(o.decode_active_kv_tokens_per_replica,68)}
  console.log("Actual asymmetric stage KV result: "+await evalPage("[...document.querySelectorAll('.memory-table tbody tr')].filter(r=>r.textContent.includes('Split serving')).map(r=>r.textContent).join(' | ')"));
  await evalPage("document.querySelector('.memory-evidence').scrollIntoView({block:'start',behavior:'instant'})");
  const kvResult=await command("Page.captureScreenshot",{format:"png",fromSurface:true});await writeFile(screenshot.replace(/\.png$/,"-stage-kv-result.png"),Buffer.from(kvResult.data,"base64"));

  await evalPage("document.querySelector('.workflow [data-view=configure]').click();document.querySelector('.advanced-config summary').click();document.querySelector('.calibration summary').click()");
  await click("kv-fit-routing");
  await value("mixed-prefill-budget","1");
  await value("worst-gap-slo","1");
  await click("run");
  await waitPage("document.getElementById('status').textContent.includes('12 scenarios completed')","worst-gap SLO replay");
  assert.equal(await evalPage("[...document.querySelectorAll('.slo-table tbody tr')].every(r=>r.children[5].textContent==='2')"),true,"both imported two-token requests miss 1us gap target on every fleet");
  if(!browserDir){assert.equal(requests.at(-1).config.worst_gap_target_us,1);assert.equal(requests.at(-1).config.kv_fit_routing,1);assert.equal(requests.at(-1).config.mixed_prefill_tokens_per_step,1)}
  assert.equal(await evalPage("[...document.querySelectorAll('.memory-table tbody tr')].every(r=>r.textContent.includes('ingress'))"),true);
  assert.equal(await evalPage("[...document.querySelectorAll('.pacing-table tbody tr')].filter(r=>!r.textContent.includes('Split serving')).every(r=>r.textContent.includes('1 token'))"),true);
  await click("kv-fit-routing");
  await evalPage("document.querySelector('.workflow [data-view=configure]').click()");
  await value("worst-gap-slo","0");
  await value("mixed-prefill-budget","0");
  await value("prefill-samples","10,20\n20,30\n30,40");
  await value("decode-samples","15,15,15");
  await click("fit");
  await waitPage("!document.getElementById('apply-fit').disabled","actual API calibration");
  await click("apply-fit");
  assert.equal(await evalPage("document.getElementById('prefill-rate').value"),"1000000");
  assert.equal(await evalPage("document.getElementById('overhead').value"),"10");
  assert.equal(await evalPage("document.getElementById('decode-step').value"),"5");
  await command("Emulation.setDeviceMetricsOverride",{width:390,height:844,deviceScaleFactor:1,mobile:true});
  for(const view of ["scenario","configure","compare"]){
    await evalPage("document.querySelector('.workflow [data-view="+view+"]').click()");
    assert.equal(await evalPage("document.documentElement.scrollWidth<=innerWidth"),true,view+" width");
    if(view==="scenario"){await click("timing-stress");assert.equal(await evalPage("document.documentElement.scrollWidth<=innerWidth"),true,"expanded timing controls on mobile");await click("timing-stress")}
  }
  const mobileShot=await command("Page.captureScreenshot",{format:"png",fromSurface:true});await writeFile(screenshot.replace(/\.png$/,"-mobile.png"),Buffer.from(mobileShot.data,"base64"));
  await evalPage("document.querySelector('.decision-banner').scrollIntoView({block:'center',behavior:'instant'})");
  const mobileResult=await command("Page.captureScreenshot",{format:"png",fromSurface:true});await writeFile(screenshot.replace(/\.png$/,"-mobile-result.png"),Buffer.from(mobileResult.data,"base64"));
  assert.equal(errors.length,0,errors.join("\n"));
  if(browserDir){
    await evalPage("document.querySelector('.workflow [data-view=configure]').click()");
    await value("fleet-2-prefillPrice","4");await value("fleet-2-price","1");await click("run");
    await waitPage("document.getElementById('status').textContent.includes('12 scenarios completed')","stage-scoped pricing run");
    // Cancellation occurs synchronously before the worker can report.
    await evalPage("document.getElementById('run').click();document.getElementById('cancel').click();true");
    await waitPage("document.getElementById('status').textContent.includes('Run cancelled')","worker cancellation");
    assert.equal(await evalPage("document.getElementById('download').disabled"),false);
    assert.equal(requests.length,0);
  }
  console.log("Real browser "+(browserDir?"WASM":"native")+": twin, chart/table, localized burst carryover, anonymized import, calibration, 1440px/390px overflow checks passed.");
}finally{
  if(ws)ws.close();
  for(const p of pending.values())clearTimeout(p.timer);
  pending.clear();
  chrome?.kill();
  server?.kill();
  staticServer?.close();
  await pause(200);
  await rm(directory,{recursive:true,force:true,maxRetries:3,retryDelay:200});
}
