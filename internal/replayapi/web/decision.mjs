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
export function robustPlans(conditions,target){
  if(!Array.isArray(conditions)||!conditions.length||!Number.isInteger(target)||target<1||target>100)throw new Error("Choose an integer coverage threshold from 1 to 100%.");
  const seen=new Map(),rows=[];
  conditions.forEach((c,conditionIndex)=>{
    if(!Array.isArray(c.scenarios)||!c.scenarios.length)throw new Error("Missing condition scenarios.");
    const unique=new Set();
    for(const row of c.scenarios){
      const key=JSON.stringify([row.fleet,row.result.policy]);
      const signature=JSON.stringify([row.config,row.replica_hourly_cost_microusd,row.prefill_hourly_cost_microusd,row.decode_hourly_cost_microusd]);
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
