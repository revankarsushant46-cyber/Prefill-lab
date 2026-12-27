
package replayapi

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestStageKVPreflightAcrossEntryPoints(t *testing.T){
	h:=makeHandler(t)
	trace:=`"trace":[{"arrival_us":0,"tenant":"demo","prompt_tokens":4,"output_tokens":4},{"arrival_us":0,"tenant":"demo","prompt_tokens":4,"output_tokens":4}]`
	base:=`"config":{"replicas":2,"prefill_replicas":1,"batch_size":2,"active_kv_tokens_per_replica":5,"prefill_tokens_per_step":8,"prefill_tokens_per_second":1000000,"step_overhead_us":1,"decode_step_us":1,"kv_bytes_per_token":1,"fabric_mib_per_second":1000000,"fabric_latency_us":0,"cache_blocks_per_replica":0}`
	overrides:=`"prefill_active_kv_tokens_per_replica":4,"decode_active_kv_tokens_per_replica":10`
	policies:=`"policies":["round-robin"]`
	twin:=`{`+trace+`,`+base+`,`+policies+`,"conditions":[{"name":"Normal","arrival_scale_ppm":1000000}],"fleets":[{"name":"Asymmetric","replica_hourly_cost_microusd":1000000,"overrides":{`+overrides+`}}]}`
	w:=call(h,twinRequest(twin))
	var report twinReport
	if w.Code!=200||json.Unmarshal(w.Body.Bytes(),&report)!=nil||len(report.Conditions)!=1||len(report.Conditions[0].Scenarios)!=1{
		t.Fatalf("valid asymmetric fleet rejected: %d %s",w.Code,w.Body)
	}
	r:=report.Conditions[0].Scenarios[0].Result
	if r.SimulatedUS!=22||r.ActiveKV.PrefillCapacityTokensPerReplica!=4||r.ActiveKV.DecodeCapacityTokensPerReplica!=10||
		r.ActiveKV.BlockedPrefillAdmissionSteps!=1||r.ActiveKV.BlockedDecodeAdmissionSteps!=1{
		t.Fatalf("stage telemetry lost: %+v",r)
	}
	for _,bad:=range []string{
		strings.Replace(twin,`"prefill_active_kv_tokens_per_replica":4`,`"prefill_active_kv_tokens_per_replica":3`,1),
		strings.Replace(twin,`"decode_active_kv_tokens_per_replica":10`,`"decode_active_kv_tokens_per_replica":7`,1),
	}{
		code(t,call(h,twinRequest(bad)),422,"infeasible_fleet")
	}
	// Replay validates the effective split config, not the old common cap.
	replay:=`{`+trace+`,`+strings.TrimSuffix(base,"}")+`,`+overrides+`},`+policies+`}`
	w=call(h,request(replay))
	if w.Code!=200 {t.Fatalf("stage replay rejected: %d %s",w.Code,w.Body)}
	code(t,call(h,request(`{`+trace+`,`+base+`,`+policies+`}`)),422,"invalid_trace")
	// The base config is merely a sweep template: every effective
	// candidate must be validated before replay, not the unused template.
	sweep:=`{`+trace+`,`+base+`,`+policies+`,"configurations":[{`+overrides+`}]}`
	req:=request(sweep);req.URL.Path="/v1/sweep"
	w=call(h,req)
	if w.Code!=200{t.Fatalf("valid stage sweep rejected on base-only cap: %d %s",w.Code,w.Body)}
	bad:=strings.TrimSuffix(sweep,"]}")+`,{"prefill_active_kv_tokens_per_replica":4,"decode_active_kv_tokens_per_replica":7}]}`
	req=request(bad);req.URL.Path="/v1/sweep"
	code(t,call(h,req),422,"invalid_trace")
}
