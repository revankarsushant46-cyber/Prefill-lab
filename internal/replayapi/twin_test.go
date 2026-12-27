package replayapi

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"strings"
	"testing"

	"prefill-lab/internal/sim"
)

func twinRequest(body string)*http.Request {
	r:=request(body);r.URL.Path="/v1/twin";return r
}

const twinFixture = `{"trace":[`+row+`,{"arrival_us":100,"tenant":"demo-private","prompt_tokens":4,"output_tokens":1}],"config":{"replicas":1,"batch_size":1,"prefill_tokens_per_step":8,"prefill_tokens_per_second":1000000,"step_overhead_us":1,"decode_step_us":5,"cache_blocks_per_replica":0},"policies":["round-robin"],"conditions":[{"name":"Baseline","arrival_scale_ppm":1000000},{"name":"Burst","arrival_scale_ppm":500000}],"fleets":[{"name":"A","replica_hourly_cost_microusd":100000000},{"name":"B","replica_hourly_cost_microusd":50000000}]}`

func TestTwinStressCostAndSeparateFrontiers(t *testing.T){
	h:=makeHandler(t)
	w:=call(h,twinRequest(twinFixture))
	var out twinReport
	if w.Code!=200||json.Unmarshal(w.Body.Bytes(),&out)!=nil||len(out.Conditions)!=2{
		t.Fatalf("twin failed: %d %s",w.Code,w.Body)
	}
	a,b:=out.Conditions[0],out.Conditions[1]
	if out.Model!="virtual_clock_simulation"||a.Fingerprint!=out.SourceFingerprint||b.Fingerprint==a.Fingerprint||
		len(a.Scenarios)!=2||len(b.Scenarios)!=2||a.Scenarios[0].Result.SimulatedUS!=111||
		b.Scenarios[0].Result.SimulatedUS!=61||
		a.Scenarios[0].CostMicrousd!=4||a.Scenarios[1].CostMicrousd!=2||
		*a.Scenarios[0].CostPerSLO!=2||*a.Scenarios[1].CostPerSLO!=1||
		len(a.Frontier)!=1||a.Frontier[0]!=2||len(b.Frontier)!=1||b.Frontier[0]!=4||
		a.Scenarios[0].DominatedBy!=2||b.Scenarios[0].DominatedBy!=4{
		t.Fatalf("wrong analytic cost/timing/frontier: %+v",out)
	}
	// A configuration missing every SLO stays visible, but there is no
	// cost-per-compliant value or recommended frontier.
	noSLO:=strings.Replace(twinFixture,`"replicas":1`,`"replicas":1,"ttft_target_us":1,"e2e_target_us":1`,1)
	w=call(h,twinRequest(noSLO))
	if w.Code!=200||json.Unmarshal(w.Body.Bytes(),&out)!=nil||len(out.Conditions[0].Frontier)!=0||
		out.Conditions[0].Scenarios[0].Eligible||out.Conditions[0].Scenarios[0].CostPerSLO!=nil{
		t.Fatalf("zero SLO recommendation: %d %s",w.Code,w.Body)
	}
	// Full experiment must reject wrong baseline hash before any results.
	pin:=strings.TrimSuffix(twinFixture,"}")+`,"expected_replay_sha256":"`+strings.Repeat("0",64)+`"}`
	code(t,call(h,twinRequest(pin)),409,"fingerprint_mismatch")
}

func TestTwinLimitsAndCancellation(t *testing.T){
	h:=makeHandler(t)
	code(t,call(h,twinRequest(strings.Replace(twinFixture,`"arrival_scale_ppm":1000000`,`"arrival_scale_ppm":750000`,1))),422,"invalid_conditions")
	code(t,call(h,twinRequest(strings.Replace(twinFixture,`"name":"A"`,`"name":"A","overrides":{"block_tokens":4}`,1))),422,"invalid_fleets")
	code(t,call(h,twinRequest(strings.Replace(twinFixture,`"name":"A"`,`"name":"A","overrides":{"active_kv_tokens_per_replica":4}`,1))),422,"infeasible_fleet")
	code(t,call(h,twinRequest(strings.Replace(twinFixture,`"prompt_tokens":4`,`"prompt_tokens":300000`,1))),422,"work_limit")
	h.slots<-struct{}{}
	code(t,call(h,twinRequest(twinFixture)),429,"busy")
	<-h.slots
	ctx,cancel:=context.WithCancel(context.Background());cancel()
	code(t,call(h,twinRequest(twinFixture).WithContext(ctx)),504,"replay_cancelled")
	if len(h.slots)!=0{t.Fatal("admission leak")}
}

func TestStressAndCostExactIntegerBoundary(t *testing.T){
	source:=[]sim.Request{{At:5,Prompt:1,Output:1,Blocks:[]uint64{7}},{At:sim.MaxArrivalUS,Prompt:2,Output:1,Blocks:[]uint64{8}}}
	out:=compressArrivals(source,100_000)
	expected:=int64(5)+(sim.MaxArrivalUS-5)/10
	if out[0].At!=5||out[1].At!=expected||source[1].At!=sim.MaxArrivalUS||out[1].Blocks[0]!=8{t.Fatal("arrival scaling lost ordering/precision")}
	s:=twinScenario{Config:sim.DefaultConfig(),HourlyMicrousd:maxHourlyMicrousd,Result:sim.Result{SimulatedUS:math.MaxInt64,SLOMet:1},Eligible:true}
	s.Config.Replicas=16
	if !fillCosts(&s)||s.CostMicrousd==0||s.CostPerSLO==nil{t.Fatal("overflow in cost numerator")}
	// Equal rounded micro-USD costs must not hide true rational differences.
	a:=twinScenario{ID:1,Config:sim.DefaultConfig(),HourlyMicrousd:1,Result:sim.Result{SimulatedUS:1,SLOMet:1},Eligible:true}
	b:=a;b.ID=2;b.HourlyMicrousd=2
	if !fillCosts(&a)||!fillCosts(&b)||a.CostMicrousd!=b.CostMicrousd||
		!costDominates(a,b)||costDominates(b,a){t.Fatal("rounded reporting values affected exact ranking")}
}

func TestCalibrationFitAndResidual(t *testing.T){
	h:=makeHandler(t)
	r:=request(`{"prefill":[{"tokens":10,"elapsed_us":20},{"tokens":20,"elapsed_us":30},{"tokens":30,"elapsed_us":40},{"tokens":40,"elapsed_us":50},{"tokens":50,"elapsed_us":150}],"decode_elapsed_us":[15,15,15]}`)
	r.URL.Path="/v1/calibrate"
	w:=call(h,r)
	var got calibrationReport
	if w.Code!=200||json.Unmarshal(w.Body.Bytes(),&got)!=nil||got.PrefillRate!=1000000||got.Overhead!=10||got.DecodeStep!=5||
		got.PrefillResidual.MaxAbsoluteUS!=90||got.DecodeResidual.MaxAbsoluteUS!=0{
		t.Fatalf("bad robust fit: %d %s",w.Code,w.Body)
	}
	r=request(`{"prefill":[{"tokens":10,"elapsed_us":20},{"tokens":10,"elapsed_us":30}],"decode_elapsed_us":[15]}`)
	r.URL.Path="/v1/calibrate"
	code(t,call(h,r),422,"invalid_calibration")
}

func TestTwinStagePricesAndEffectiveKV(t *testing.T){
	h:=makeHandler(t)
	// Equal split fleets, only stage prices differ. Their timing must match;
	// uniform $2 equivalents remain dominated by a cheaper effective fleet.
	body:=strings.Replace(twinFixture,`"replicas":1`,`"replicas":1,"active_kv_tokens_per_replica":1`,1)
	body=strings.Replace(body,`{"name":"A","replica_hourly_cost_microusd":100000000}`,`{"name":"A","replica_hourly_cost_microusd":2000000,"overrides":{"replicas":4,"prefill_replicas":1,"active_kv_tokens_per_replica":16}}`,1)
	body=strings.Replace(body,`{"name":"B","replica_hourly_cost_microusd":50000000}`,`{"name":"B","prefill_hourly_cost_microusd":4000000,"decode_hourly_cost_microusd":1000000,"overrides":{"replicas":4,"prefill_replicas":1,"active_kv_tokens_per_replica":16}}`,1)
	w:=call(h,twinRequest(body))
	var got twinReport
	if w.Code!=200||json.Unmarshal(w.Body.Bytes(),&got)!=nil||len(got.Conditions)!=2{
		t.Fatalf("effective KV and stage pricing rejected: %d %s",w.Code,w.Body)
	}
	for _,c:=range got.Conditions{
		a,b:=c.Scenarios[0],c.Scenarios[1]
		if a.Result.SimulatedUS!=b.Result.SimulatedUS||b.HourlyMicrousd!=0||b.PrefillHourlyMicrousd!=4000000||b.DecodeHourlyMicrousd!=1000000||
			!costDominates(b,a)||!b.Pareto||a.Pareto{
			t.Fatalf("stage pool economics wrong: %+v %+v",a,b)
		}
	}
	b:=got.Conditions[0].Scenarios[1]
	// Explicit 36ms experiment, one $4 + three $1 pools = $7/h.
	b.Result.SimulatedUS=36000;b.Result.SLOMet=1
	if !fillCosts(&b)||b.CostMicrousd!=70||*b.CostPerSLO!=70{t.Fatalf("stage rate formula wrong: %+v",b)}
	for _,bad:=range []string{
		strings.Replace(body,`"prefill_hourly_cost_microusd":4000000,`,"",1),
		strings.Replace(body,`"prefill_hourly_cost_microusd":4000000`,`"prefill_hourly_cost_microusd":4000000,"replica_hourly_cost_microusd":2000000`,1),
		strings.Replace(body,`"decode_hourly_cost_microusd":1000000`,`"decode_hourly_cost_microusd":0`,1),
		strings.Replace(body,`"prefill_replicas":1,"active_kv_tokens_per_replica":16}}]}`,`"prefill_replicas":0,"active_kv_tokens_per_replica":16}}]}`,1),
	}{
		code(t,call(h,twinRequest(bad)),422,"invalid_fleets")
	}
	infeasible:=strings.Replace(body,`"active_kv_tokens_per_replica":16`,`"active_kv_tokens_per_replica":1`,1)
	code(t,call(h,twinRequest(infeasible)),422,"infeasible_fleet")
	// The base is still the effective replay configuration outside Twin.
	code(t,call(h,request(`{"trace":[`+row+`],"config":{"active_kv_tokens_per_replica":1}}`)),422,"invalid_trace")
}
