
package replayapi

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"prefill-lab/internal/sim"
)

func stressBody(condition string)string{
	return strings.Replace(twinFixture,`{"name":"Burst","arrival_scale_ppm":500000}`,condition,1)
}

func TestTwinTimingStressAnalyticAndFixedFleet(t *testing.T){
	h:=makeHandler(t)
	body:=stressBody(`{"name":"Slower compute","arrival_scale_ppm":1000000,"prefill_rate_scale_ppm":500000,"decode_step_scale_ppm":2000000}`)
	body=strings.Replace(body,`"replicas":1`,`"replicas":1,"ttft_target_us":15,"e2e_target_us":15`,1)
	w:=call(h,twinRequest(body))
	var out twinReport
	if w.Code!=200||json.Unmarshal(w.Body.Bytes(),&out)!=nil||len(out.Conditions)!=2{
		t.Fatalf("timing stress rejected: %d %s",w.Code,w.Body)
	}
	normal,stress:=out.Conditions[0],out.Conditions[1]
	// Same arrivals and request identity; only the operator model timing
	// changes. 4 prompt tokens at 1e6/s + overhead of 1us, then 5us decode
	// + overhead = 11us. Halving prefill rate and doubling decode yields 20us.
	if normal.Fingerprint!=stress.Fingerprint||normal.Fingerprint!=out.SourceFingerprint||
		normal.Scenarios[0].Result.EndToEnd.P95!=11||stress.Scenarios[0].Result.EndToEnd.P95!=20||
		normal.Scenarios[0].Result.SimulatedUS!=111||stress.Scenarios[0].Result.SimulatedUS!=120||
		normal.Scenarios[0].Result.SLOMet!=2||stress.Scenarios[0].Result.SLOMet!=0||
		stress.Scenarios[0].Eligible||stress.Scenarios[0].CostPerSLO!=nil||len(stress.Frontier)!=0{
		t.Fatalf("wrong exact adverse compute response: %+v",out)
	}
	for i,base:=range normal.Scenarios{
		row:=stress.Scenarios[i]
		if base.FleetConfig!=nil||row.FleetConfig==nil||*row.FleetConfig!=base.Config||
			row.Config.PrefillPerSecond!=500000||row.Config.DecodeStepUS!=10||
			row.Config.Replicas!=base.Config.Replicas||row.Config.TTFTTargetUS!=15||
			row.HourlyMicrousd!=base.HourlyMicrousd{
			t.Fatalf("stress changed allocation, price or target: %+v %+v",base,row)
		}
	}
	// Stress may be combined with a local burst. Source cohorts and
	// provenance continue to describe the unchanged source workload.
	combined:=strings.Replace(body,`"name":"Slower compute","arrival_scale_ppm":1000000`,`"name":"Slower peak","arrival_scale_ppm":500000`,1)
	combined=strings.TrimSuffix(combined,"}")+`,"burst_window":{"start_us":0,"end_us":100}}`
	w=call(h,twinRequest(combined))
	if w.Code!=200||json.Unmarshal(w.Body.Bytes(),&out)!=nil||out.Conditions[1].Scenarios[0].Phases==nil||
		out.Conditions[1].Fingerprint==out.SourceFingerprint||out.Conditions[1].Window.EndUS!=50{
		t.Fatalf("timing and local arrival stress did not compose: %d %s",w.Code,w.Body)
	}
}

func TestTwinFabricStressAffectsSplitOnly(t *testing.T){
	h:=makeHandler(t)
	body:=stressBody(`{"name":"Slower fabric","arrival_scale_ppm":1000000,"fabric_rate_scale_ppm":500000}`)
	body=strings.Replace(body,`"name":"A"`,`"name":"A","overrides":{"replicas":2,"prefill_replicas":1,"fabric_mib_per_second":1000}`,1)
	w:=call(h,twinRequest(body))
	var out twinReport
	if w.Code!=200||json.Unmarshal(w.Body.Bytes(),&out)!=nil{t.Fatalf("fabric case: %d %s",w.Code,w.Body)}
	a,b:=out.Conditions[0].Scenarios,out.Conditions[1].Scenarios
	// Exactly 4*128 KiB = 0.5 MiB at 1000 vs 500 MiB/s plus 10us.
	if a[0].Result.Split==nil||b[0].Result.Split==nil||
		a[0].Result.Split.Transfer.P95!=510||b[0].Result.Split.Transfer.P95!=1010||
		b[0].Config.FabricMiBPerSec!=500||b[1].Config.FabricMiBPerSec!=a[1].Config.FabricMiBPerSec||
		!reflect.DeepEqual(b[1].Result,a[1].Result){
		t.Fatalf("fabric applied to wrong stage or lost exact timing: %+v",out)
	}
}

func TestTimingFactorRoundingAndValidation(t *testing.T){
	base:=sim.DefaultConfig()
	base.PrefillReplicas=1
	base.PrefillPerSecond=11
	base.DecodeStepUS=7
	base.FabricMiBPerSec=7
	cfg,err:=conditionConfig(base,trafficCondition{PrefillRateScalePPM:333333,DecodeStepScalePPM:1500000,FabricRateScalePPM:500000})
	if err!=nil||cfg.PrefillPerSecond!=3||cfg.DecodeStepUS!=11||cfg.FabricMiBPerSec!=3||base.PrefillPerSecond!=11{
		t.Fatalf("conservative rounding or immutable nominal failed: %+v %v",cfg,err)
	}
	h:=makeHandler(t)
	for _,bad:=range []string{
		`{"name":"Bad","arrival_scale_ppm":1000000,"prefill_rate_scale_ppm":0}`,
		`{"name":"Bad","arrival_scale_ppm":1000000,"prefill_rate_scale_ppm":1000001}`,
		`{"name":"Bad","arrival_scale_ppm":1000000,"decode_step_scale_ppm":999999}`,
		`{"name":"Bad","arrival_scale_ppm":1000000,"decode_step_scale_ppm":5000001}`,
		`{"name":"Bad","arrival_scale_ppm":1000000,"fabric_rate_scale_ppm":99999}`,
		`{"name":"Duplicate neutral","arrival_scale_ppm":1000000,"prefill_rate_scale_ppm":1000000}`,
		`{"name":"Bad","arrival_scale_ppm":1000000,"prefill_rate_scale_ppm":null}`,
	}{
		code(t,call(h,twinRequest(stressBody(bad))),422,"invalid_conditions")
	}
	noBase:=strings.Replace(twinFixture,`"name":"Baseline","arrival_scale_ppm":1000000`,`"name":"Not baseline","arrival_scale_ppm":1000000,"decode_step_scale_ppm":2000000`,1)
	code(t,call(h,twinRequest(noBase)),422,"invalid_conditions")
	infeasible:=stressBody(`{"name":"Slower","arrival_scale_ppm":1000000,"prefill_rate_scale_ppm":100000}`)
	infeasible=strings.Replace(infeasible,`"prefill_tokens_per_second":1000000`,`"prefill_tokens_per_second":1`,1)
	code(t,call(h,twinRequest(infeasible)),422,"infeasible_condition")
	overflow:=stressBody(`{"name":"Slower","arrival_scale_ppm":1000000,"decode_step_scale_ppm":5000000}`)
	overflow=strings.Replace(overflow,`"decode_step_us":5`,`"decode_step_us":1000000000`,1)
	code(t,call(h,twinRequest(overflow)),422,"infeasible_condition")
}
