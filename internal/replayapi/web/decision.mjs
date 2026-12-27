// Cross-condition decision: one fixed configuration and routing policy,
// all conditions must pass an integer compliance floor. Cost is compared
// exactly, without rounding the API's displayed micro-USD cost.
const hourUS=3600000000n;
function nonnegative(n){if(!Number.isSafeInteger(n)||n<0)throw new Error("Decision requires exact supported integer metrics.");return BigInt(n)}
function positive(n){const x=nonnegative(n);if(x===0n)throw new Error("Decision requires positive metric denominators.");return x}
function cmp(a,b){const d=a.n*b.d-b.n*a.d;return d<0n?-1:d>0n?1:0}
function roundUp(x){return (x.n+x.d-1n)/x.d}
function cost(row){
  const total=positive(row.config.replicas),prefill=nonnegative(row.config.prefill_replicas??0);
  if(prefill>=total)throw new Error("Invalid split serving count.");
  const price=row.replica_hourly_cost_microusd?
    total*positive(row.replica_hourly_cost_microusd):
    prefill*positive(row.prefill_hourly_cost_microusd)+(total-prefill)*positive(row.decode_hourly_cost_microusd);
  return {n:positive(row.result.simulated_us)*price,d:hourUS*positive(row.result.slo_met)}
}
// A timing-stress row includes the nominal fixed fleet and its effective
// scenario configuration. Recompute the same integer scaling before
// allowing a cross-condition decision; no topology, price or SLO drift.
const ppm=1000000n;
function factor(value,min,max){
  const n=value??1000000;
  if(!Number.isSafeInteger(n)||n<min||n>max)throw new Error("Invalid condition timing factor.");
  return BigInt(n);
}
function configKey(config){
  if(!config||typeof config!=="object"||Array.isArray(config))throw new Error("Missing fleet configuration.");
  return JSON.stringify(Object.keys(config).sort().map(k=>[k,config[k]]));
}
function nominalConfig(condition,row){
  const prefill=factor(condition.prefill_rate_scale_ppm,100000,1000000);
  const decode=factor(condition.decode_step_scale_ppm,1000000,5000000);
  const fabric=factor(condition.fabric_rate_scale_ppm,100000,1000000);
  const stressed=prefill!==ppm||decode!==ppm||fabric!==ppm;
  if(!stressed){
    if(row.fleet_config!=null)throw new Error("Unexpected nominal fleet override in unstressed condition.");
    return configKey(row.config);
  }
  const base=row.fleet_config;
  if(!base)throw new Error("Missing nominal fleet for timing stress.");
  const expected={...base,
    prefill_tokens_per_second:Number(positive(base.prefill_tokens_per_second)*prefill/ppm),
    decode_step_us:Number((positive(base.decode_step_us)*decode+ppm-1n)/ppm)};
  if((base.prefill_replicas??0)>0)expected.fabric_mib_per_second=Number(positive(base.fabric_mib_per_second)*fabric/ppm);
  if(expected.prefill_tokens_per_second<1||expected.prefill_tokens_per_second>1e9||
    expected.decode_step_us<1||expected.decode_step_us>1e9||
    ((base.prefill_replicas??0)>0&&(expected.fabric_mib_per_second<1||expected.fabric_mib_per_second>1e6))||
    configKey(expected)!==configKey(row.config)){
    throw new Error("Effective timing configuration differs from declared stress.");
  }
  return configKey(base);
}
export function robustPlans(conditions,target){
  if(!Array.isArray(conditions)||!conditions.length||!Number.isInteger(target)||target<1||target>100)throw new Error("Choose an integer coverage threshold from 1 to 100%.");
  const seen=new Map(),rows=[];
  conditions.forEach((c,conditionIndex)=>{
    if(!Array.isArray(c.scenarios)||!c.scenarios.length)throw new Error("Missing condition scenarios.");
    const unique=new Set();
    for(const row of c.scenarios){
      const key=JSON.stringify([row.fleet,row.result.policy]);
      const signature=JSON.stringify([nominalConfig(c.condition,row),row.replica_hourly_cost_microusd,row.prefill_hourly_cost_microusd,row.decode_hourly_cost_microusd]);
      if(unique.has(key))throw new Error("Duplicate fleet/policy in one condition.");unique.add(key);
      const met=nonnegative(row.result.slo_met),total=positive(row.result.requests);
      if(met>total)throw new Error("SLO compliance exceeds request count.");
      const coverage={n:met,d:total};
      const hourlyCost=met===0n?null:cost(row);
      if(conditionIndex===0){seen.set(key,{key,fleet:row.fleet,policy:row.result.policy,signature,conditions:[]})}
      const plan=seen.get(key);
      if(!plan||plan.signature!==signature)throw new Error("Fleet configuration differs between conditions.");
      plan.conditions.push({name:c.condition.name,coverage,cost:hourlyCost,ttft:nonnegative(row.result.ttft.p95_us),requestCount:total});
    }
    if(unique.size!==seen.size)throw new Error("Incomplete condition comparison.");
  });
  for(const plan of seen.values()){
    if(plan.conditions.length!==conditions.length)throw new Error("Incomplete plan comparison.");
    const minCoverage=plan.conditions.reduce((a,b)=>cmp(b.coverage,a.coverage)<0?b:a);
    const worstCost=plan.conditions.reduce((a,b)=>a.cost===null?a:b.cost===null||cmp(b.cost,a.cost)>0?b:a);
    const worstTTFT=plan.conditions.reduce((a,b)=>b.ttft>a.ttft?b:a);
    const qualified=plan.conditions.every(c=>c.cost!==null&&c.coverage.n*100n>=c.coverage.d*BigInt(target));
    rows.push({fleet:plan.fleet,policy:plan.policy,qualified,coverage:Number(minCoverage.coverage.n)*100/Number(minCoverage.coverage.d),coverageCondition:minCoverage.name,
      worstCost:worstCost.cost,worstCostCeil:worstCost.cost===null?null:roundUp(worstCost.cost).toString(),costCondition:worstCost.name,
      worstTTFT:Number(worstTTFT.ttft),ttftCondition:worstTTFT.name});
  }
  const candidates=rows.filter(r=>r.qualified).sort((a,b)=>cmp(a.worstCost,b.worstCost));
  const winners=candidates.length?candidates.filter(r=>cmp(r.worstCost,candidates[0].worstCost)===0):[];
  return {rows,winners};
}
