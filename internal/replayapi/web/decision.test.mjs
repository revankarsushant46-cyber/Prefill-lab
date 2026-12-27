import assert from "node:assert/strict";
import {test} from "node:test";
import {robustPlans} from "./decision.mjs";
const row=(fleet,met,time,price=1000)=>({fleet,config:{replicas:1},replica_hourly_cost_microusd:price,result:{policy:"balanced",requests:100,slo_met:met,simulated_us:time,ttft:{p95_us:time}}});
const condition=(name,...scenarios)=>({condition:{name},scenarios});
test("reject cheap plans missing coverage under peak; exact minimax cost selects stable plan",()=>{
  const conditions=[condition("normal",row("cheap",100,100),row("steady",99,200),row("other",100,300)),condition("peak",row("cheap",94,100),row("steady",95,200),row("other",100,300))];
  const want=robustPlans(conditions,95);
  assert.deepEqual(want.winners.map(w=>w.fleet),["steady"]);
  assert.equal(want.rows[0].qualified,false);
  assert.equal(want.rows[1].coverage,95);
  assert.equal(want.rows[1].coverageCondition,"peak");
  assert.deepEqual(robustPlans(conditions,100).winners.map(w=>w.fleet),["other"]);
});
test("exact ratios distinguish rounded ties and retain true ties; zero SLO never eligible",()=>{
  const a=row("A",100,1,1),b=row("B",100,1,2),c=row("C",100,1,1),d=row("D",0,1,1);
  const {rows,winners}=robustPlans([condition("normal",a,b,c,d)],1);
  assert.equal(rows[0].worstCostCeil,rows[1].worstCostCeil);
  assert.deepEqual(winners.map(w=>w.fleet),["A","C"]);
  assert.equal(rows[3].worstCostCeil,null);
});
test("split pools use stage-weighted rates and comparison fails closed on inconsistent scenarios",()=>{
  const a=row("split",100,36000);delete a.replica_hourly_cost_microusd;
  a.config={replicas:4,prefill_replicas:1};a.prefill_hourly_cost_microusd=4000000;a.decode_hourly_cost_microusd=1000000;
  const split=robustPlans([condition("normal",a)],95);
  assert.equal(split.rows[0].worstCostCeil,"1");
  assert.throws(()=>robustPlans([condition("normal",a),condition("peak",{...a,config:{replicas:3,prefill_replicas:1}})],95),/differs/);
  assert.throws(()=>robustPlans([condition("normal",a,a)],95),/Duplicate/);
  assert.throws(()=>robustPlans([condition("normal",a),condition("peak",row("new",100,1))],95),/differs/);
});

test("timing uncertainty compares one unchanged nominal fleet and rejects forged effective config",()=>{
  const a=row("plan",100,100),base={replicas:2,prefill_replicas:1,prefill_tokens_per_second:11,decode_step_us:7,fabric_mib_per_second:7,ttft_target_us:99};
  a.config=base;
  const stress={...a,fleet_config:{...base},config:{...base,prefill_tokens_per_second:3,decode_step_us:11,fabric_mib_per_second:3},result:{...a.result,slo_met:90,simulated_us:200}};
  const c={condition:{name:"slower",prefill_rate_scale_ppm:333333,decode_step_scale_ppm:1500000,fabric_rate_scale_ppm:500000},scenarios:[stress]};
  assert.equal(robustPlans([condition("normal",a),c],95).winners.length,0);
  assert.equal(robustPlans([condition("normal",a),c],90).winners[0].coverageCondition,"slower");
  assert.throws(()=>robustPlans([condition("normal",a),{...c,scenarios:[{...stress,config:{...stress.config,replicas:1}}]}],90),/Effective timing/);
  assert.throws(()=>robustPlans([condition("normal",a),{...c,scenarios:[{...stress,fleet_config:null}]}],90),/Missing nominal/);
  assert.throws(()=>robustPlans([condition("normal",a),{...c,scenarios:[{...stress,config:{...stress.config,ttft_target_us:100}}]}],90),/Effective timing/);
  assert.throws(()=>robustPlans([condition("normal",a),{...c,scenarios:[{...stress,fleet_config:{...base,ttft_target_us:100},config:{...stress.config,ttft_target_us:100}}]}],90),/Fleet configuration differs/);
});
