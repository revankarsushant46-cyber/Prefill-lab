package replayapi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"strings"
	"unicode"

	"prefill-lab/internal/experiment"
	"prefill-lab/internal/sim"
	"prefill-lab/internal/workload"
)

const (
	partsPerMillion = 1_000_000
	maxTwinConditions = 4
	maxTwinFleets = 4
	maxTwinScenarios = 32
	maxHourlyMicrousd = 100_000_000 // $100/replica-hour; user-supplied, not market data
	microsPerHour = 3_600_000_000
)

type trafficCondition struct {
	Name string `json:"name"`
	ArrivalScalePPM int64 `json:"arrival_scale_ppm"`
	PrefillRateScalePPM int64 `json:"prefill_rate_scale_ppm,omitempty"`
	DecodeStepScalePPM int64 `json:"decode_step_scale_ppm,omitempty"`
	FabricRateScalePPM int64 `json:"fabric_rate_scale_ppm,omitempty"`
}

type burstWindow struct {
	StartUS int64 `json:"start_us"`
	EndUS int64 `json:"end_us"`
}

type fleetOption struct {
	Name string
	Config sim.Config
	HourlyMicrousd int64
	PrefillHourlyMicrousd int64
	DecodeHourlyMicrousd int64
}

type twinScenario struct {
	ID int `json:"id"`
	Fleet string `json:"fleet"`
	Config sim.Config `json:"config"`
	FleetConfig *sim.Config `json:"fleet_config,omitempty"`
	HourlyMicrousd int64 `json:"replica_hourly_cost_microusd,omitempty"`
	PrefillHourlyMicrousd int64 `json:"prefill_hourly_cost_microusd,omitempty"`
	DecodeHourlyMicrousd int64 `json:"decode_hourly_cost_microusd,omitempty"`
	Result sim.Result `json:"result"`
	CostMicrousd uint64 `json:"modeled_cost_microusd_ceil"`
	CostPerSLO *uint64 `json:"modeled_cost_per_slo_request_microusd_ceil"`
	Eligible bool `json:"eligible"`
	Pareto bool `json:"pareto"`
	DominatedBy int `json:"dominated_by,omitempty"`
	Phases *sim.PhaseMetrics `json:"arrival_phases,omitempty"`
}

type twinCondition struct {
	Condition trafficCondition `json:"condition"`
	Fingerprint string `json:"replay_input_sha256"`
	Window *burstWindow `json:"transformed_burst_window,omitempty"`
	Scenarios []twinScenario `json:"scenarios"`
	Frontier []int `json:"frontier_ids"`
}

type twinReport struct {
	SchemaVersion int `json:"schema_version"`
	Kind string `json:"kind"`
	Model string `json:"model"`
	CostModel string `json:"cost_model"`
	SourceFingerprint string `json:"source_replay_sha256"`
	HashScope string `json:"replay_input_hash_scope"`
	Objectives []string `json:"pareto_objectives"`
	Conditions []twinCondition `json:"conditions"`
	Window *burstWindow `json:"burst_window,omitempty"`
}

func serveTwin(ctx context.Context, w http.ResponseWriter, body []byte) {
	reject := func(code, detail string) { fail(w, http.StatusUnprocessableEntity, code, detail) }
	cancelled := func() { fail(w, http.StatusGatewayTimeout, "replay_cancelled", "request deadline or cancellation reached") }
	fields, err := strictObject(body, map[string]bool{
		"trace":true, "config":true, "policies":true, "expected_replay_sha256":true, "conditions":true, "fleets":true, "burst_window":true,
	})
	if err != nil {
		reject("invalid_request", "expected one JSON object with trace, conditions and fleets")
		return
	}
	req, issue := parseFields(ctx, fields, false, false)
	if ctx.Err() != nil { cancelled(); return }
	if issue != nil { fail(w, issue.Status, issue.Code, issue.Detail); return }
	conditions, err := readConditions(fields["conditions"])
	if err != nil {
		reject("invalid_conditions", err.Error())
		return
	}
	fleets, err := readFleets(fields["fleets"], req.Config)
	if err != nil {
		reject("invalid_fleets", err.Error())
		return
	}
	window, err := readWindow(fields["burst_window"], req.Trace)
	if err != nil { reject("invalid_burst_window",err.Error()); return }
	count := len(conditions)*len(fleets)*len(req.Policies)
	if count > maxTwinScenarios {
		reject("twin_limit", "at most 32 condition/fleet/policy scenarios")
		return
	}
	var tokens int64
	for _, request := range req.Trace {
		n := int64(request.Prompt)+int64(request.Output)
		tokens += n
		if tokens > int64(MaxReplayTokens/count) {
			reject("work_limit", "combined prompt/output tokens across all scenarios exceed one million")
			return
		}
	}
	// Check every candidate before simulation. An infeasible memory plan is
	// a rejected experiment, not fabricated latency or a silently lost row.
	for _, fleet := range fleets {
		for _, request := range req.Trace {
			if fleet.Config.CheckActiveKV(request.Prompt,request.Output)!=nil {
				reject("infeasible_fleet", "a trace request exceeds a fleet's active KV reservation")
				return
			}
		}
	}
	// Validate all effective timings before starting any scenario. A valid
	// nominal configuration may become invalid after scaling (e.g. a
	// one-token/s rate below the supported minimum, or decode overflow).
	effective := make([][]sim.Config,len(conditions))
	for ci,c:=range conditions{
		effective[ci]=make([]sim.Config,len(fleets))
		for fi,f:=range fleets{
			cfg,err:=conditionConfig(f.Config,c)
			if err!=nil{
				reject("infeasible_condition","a condition scales fleet timings outside supported model bounds")
				return
			}
			effective[ci][fi]=cfg
		}
	}
	source, err := workload.ReplayFingerprint(ctx, req.Config.BlockTokens, req.Trace)
	if err != nil { cancelled(); return }
	if req.Expected != "" && source != req.Expected {
		fail(w,http.StatusConflict,"fingerprint_mismatch","replay input does not match expected SHA-256")
		return
	}
	out := twinReport{
		SchemaVersion:1, Kind:"infrastructure_twin", Model:"virtual_clock_simulation",
		CostModel:"constant_allocated_replicas_times_simulated_hours_times_operator_price",
		SourceFingerprint:source, HashScope:workload.ReplayHashScope,
		Objectives: []string{"min:p95_ttft_us","min:p95_end_to_end_us","max:slo_requests_per_second","min:modeled_cost_per_slo_request"},
		Conditions: make([]twinCondition,0,len(conditions)), Window:window,
	}
	for _, fleet := range fleets {
		if fleet.HourlyMicrousd==0{
			out.CostModel="constant_allocated_replica_pool_hours_times_operator_price"
			break
		}
	}
	for _, r := range req.Trace { if r.Output>1 { out.Objectives=append(out.Objectives,"min:p95_tpot_us"); break } }
	id := 0
	for ci, condition := range conditions {
		var trace []sim.Request
		var membership []sim.ArrivalPhase
		var transformed *burstWindow
		if window==nil { trace=compressArrivals(req.Trace,condition.ArrivalScalePPM) } else {
			trace,membership,transformed=compressWindow(req.Trace,condition.ArrivalScalePPM,*window)
		}
		hash, err := workload.ReplayFingerprint(ctx,req.Config.BlockTokens,trace)
		if err != nil { cancelled(); return }
		report := twinCondition{Condition:condition,Fingerprint:hash,Window:transformed,Scenarios:make([]twinScenario,0,len(fleets)*len(req.Policies))}
		for fi, fleet := range fleets {
			cfg:=effective[ci][fi]
			for _, policy := range req.Policies {
				var result sim.Result
				var phases *sim.PhaseMetrics
				if transformed==nil { result,err=sim.Replay(ctx,cfg,trace,policy) } else {
					var measured sim.PhaseMetrics
					result,measured,err=sim.ReplayWithPhases(ctx,cfg,trace,policy,membership,trace[0].At+transformed.EndUS)
					if err==nil { phases=&measured }
				}
				if err != nil {
					if ctx.Err()!=nil { cancelled() } else { fail(w,http.StatusInternalServerError,"replay_failed","simulator could not complete the experiment") }
					return
				}
				id++
				s := twinScenario{ID:id,Fleet:fleet.Name,Config:cfg,HourlyMicrousd:fleet.HourlyMicrousd,PrefillHourlyMicrousd:fleet.PrefillHourlyMicrousd,DecodeHourlyMicrousd:fleet.DecodeHourlyMicrousd,Result:result,Eligible:result.SLOMet>0,Phases:phases}
				if condition.timingStress(){ nominal:=fleet.Config;s.FleetConfig=&nominal }
				if !fillCosts(&s) {
					fail(w,http.StatusInternalServerError,"cost_overflow","modeled cost exceeds supported integer range")
					return
				}
				report.Scenarios=append(report.Scenarios,s)
			}
		}
		report.Frontier=costFrontier(report.Scenarios)
		out.Conditions=append(out.Conditions,report)
	}
	if ctx.Err()!=nil { cancelled(); return }
	writeJSON(w,http.StatusOK,out)
}

// Compress inter-arrival spacing relative to the first request. The workload
// and tenant/prefix relationships remain immutable; the virtual arrivals
// cannot increase because scale is at most one million. Split multiplication
// into quotient/remainder to avoid int64 overflow near MaxArrivalUS.
func compressArrivals(source []sim.Request, scale int64) []sim.Request {
	out := make([]sim.Request,len(source))
	first := source[0].At
	for i,r := range source {
		delta := r.At-first
		r.At = first+scaleSpan(delta,scale)
		out[i]=r
	}
	return out
}

func scaleSpan(delta,scale int64)int64{
	return (delta/partsPerMillion)*scale+(delta%partsPerMillion)*scale/partsPerMillion
}

func readWindow(raw json.RawMessage,trace []sim.Request)(*burstWindow,error){
	if raw==nil{return nil,nil}
	fields,err:=strictObject(raw,map[string]bool{"start_us":true,"end_us":true})
	var w burstWindow
	span:=trace[len(trace)-1].At-trace[0].At
	if err!=nil||len(fields)!=2||json.Unmarshal(raw,&w)!=nil||
		w.StartUS<0||w.EndUS<=w.StartUS||w.EndUS>span||w.EndUS-w.StartUS<10{
		return nil,fmt.Errorf("burst window is relative to first arrival, must be at least 10 us and end within the trace span")
	}
	for _,r:=range trace{
		delta:=r.At-trace[0].At
		if delta>=w.StartUS&&delta<w.EndUS{return &w,nil}
	}
	return nil,fmt.Errorf("burst window contains no source arrivals")
}

// Compress only the selected original arrival interval. Post-window
// arrivals shift earlier by the removed duration, preserving all their
// inter-arrival spacings. Membership uses original half-open source bounds
// so virtual timestamps tied by integer rounding retain their cohorts.
func compressWindow(source []sim.Request,scale int64,w burstWindow)([]sim.Request,[]sim.ArrivalPhase,*burstWindow){
	out:=make([]sim.Request,len(source))
	membership:=make([]sim.ArrivalPhase,len(source))
	first:=source[0].At
	end:=w.StartUS+scaleSpan(w.EndUS-w.StartUS,scale)
	for i,r:=range source{
		delta:=r.At-first
		switch{
		case delta<w.StartUS:
			membership[i]=sim.BeforeWindow
		case delta<w.EndUS:
			membership[i]=sim.DuringWindow
			r.At=first+w.StartUS+scaleSpan(delta-w.StartUS,scale)
		default:
			membership[i]=sim.AfterWindow
			r.At=first+end+(delta-w.EndUS)
		}
		out[i]=r
	}
	return out,membership,&burstWindow{StartUS:w.StartUS,EndUS:end}
}

func label(s string) bool {
	if len(s)<1 || len(s)>48 || strings.TrimSpace(s)!=s { return false }
	for _,c := range s { if unicode.IsControl(c) || c=='\uFFFD' { return false } }
	return true
}

func rawList(raw json.RawMessage, maximum int) ([]json.RawMessage,error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	start,err:=dec.Token()
	if err!=nil || start!=json.Delim('[') { return nil,fmt.Errorf("expected a nonempty array") }
	var out []json.RawMessage
	for dec.More() {
		if len(out)>=maximum { return nil,fmt.Errorf("too many entries; maximum %d",maximum) }
		var item json.RawMessage
		if dec.Decode(&item)!=nil { return nil,fmt.Errorf("invalid array entry") }
		out=append(out,item)
	}
	if _,err:=dec.Token();err!=nil||len(out)==0 { return nil,fmt.Errorf("expected a nonempty array") }
	return out,nil
}

// Optional timing factors use canonical zero for the unchanged case in
// returned JSON. A supplied zero is invalid; explicit neutral factors
// normalize to the omitted representation.
func timingFactor(ppm int64)int64{
	if ppm==0{return partsPerMillion}
	return ppm
}
func(c trafficCondition)timingStress()bool{
	return timingFactor(c.PrefillRateScalePPM)!=partsPerMillion||timingFactor(c.DecodeStepScalePPM)!=partsPerMillion||timingFactor(c.FabricRateScalePPM)!=partsPerMillion
}
func(c trafficCondition)key()[4]int64{
	return [4]int64{c.ArrivalScalePPM,timingFactor(c.PrefillRateScalePPM),timingFactor(c.DecodeStepScalePPM),timingFactor(c.FabricRateScalePPM)}
}

// Slowdown is an operator-declared deterministic counterfactual, not a
// random uncertainty model. Keep fleet topology, costs, cache and SLOs
// unchanged. Floor throughput and ceil compute duration conservatively;
// fabric throughput only applies to disaggregated serving. The nominal
// bounds guarantee products fit int64 before validation.
func conditionConfig(base sim.Config,c trafficCondition)(sim.Config,error){
	cfg:=base
	cfg.PrefillPerSecond=scaleSpan(base.PrefillPerSecond,timingFactor(c.PrefillRateScalePPM))
	n:=base.DecodeStepUS*timingFactor(c.DecodeStepScalePPM)
	cfg.DecodeStepUS=n/partsPerMillion
	if n%partsPerMillion!=0{cfg.DecodeStepUS++}
	if cfg.PrefillReplicas>0{
		cfg.FabricMiBPerSec=scaleSpan(base.FabricMiBPerSec,timingFactor(c.FabricRateScalePPM))
	}
	return cfg,cfg.Validate()
}

func readConditions(raw json.RawMessage) ([]trafficCondition,error) {
	items,err:=rawList(raw,maxTwinConditions)
	if err!=nil { return nil,err }
	out:=make([]trafficCondition,0,len(items))
	names:=make(map[string]bool)
	keys:=make(map[[4]int64]bool)
	for _,item:=range items {
		fields,err:=strictObject(item,map[string]bool{
			"name":true,"arrival_scale_ppm":true,
			"prefill_rate_scale_ppm":true,"decode_step_scale_ppm":true,"fabric_rate_scale_ppm":true,
		})
		var c trafficCondition
		if err!=nil||fields["name"]==nil||fields["arrival_scale_ppm"]==nil||
			json.Unmarshal(item,&c)!=nil||!label(c.Name)||c.ArrivalScalePPM<100_000||c.ArrivalScalePPM>partsPerMillion {
			return nil,fmt.Errorf("condition requires name and arrival_scale_ppm between 100000 and 1000000")
		}
		for _,factor:=range []struct{name string;value *int64;minimum,maximum int64}{
			{"prefill_rate_scale_ppm",&c.PrefillRateScalePPM,100_000,partsPerMillion},
			{"decode_step_scale_ppm",&c.DecodeStepScalePPM,partsPerMillion,5*partsPerMillion},
			{"fabric_rate_scale_ppm",&c.FabricRateScalePPM,100_000,partsPerMillion},
		}{
			if fields[factor.name]==nil{continue}
			if *factor.value<factor.minimum||*factor.value>factor.maximum{
				return nil,fmt.Errorf("%s outside supported range %d–%d",factor.name,factor.minimum,factor.maximum)
			}
			if *factor.value==partsPerMillion{*factor.value=0}
		}
		key:=c.key()
		if names[c.Name]||keys[key]{return nil,fmt.Errorf("condition names and effective factor combinations must be distinct")}
		names[c.Name],keys[key]=true,true
		out=append(out,c)
	}
	if !keys[[4]int64{partsPerMillion,partsPerMillion,partsPerMillion,partsPerMillion}]{
		return nil,fmt.Errorf("include an unmodified baseline condition (all factors 1000000 ppm)")
	}
	return out,nil
}

func readFleets(raw json.RawMessage,base sim.Config) ([]fleetOption,error) {
	items,err:=rawList(raw,maxTwinFleets)
	if err!=nil{return nil,err}
	allowedFields:=map[string]bool{"name":true,"replica_hourly_cost_microusd":true,"prefill_hourly_cost_microusd":true,"decode_hourly_cost_microusd":true,"overrides":true}
	allowedOverrides:=map[string]bool{
		"replicas":true,"prefill_replicas":true,"batch_size":true,"cache_blocks_per_replica":true,
		"active_kv_tokens_per_replica":true,"prefill_active_kv_tokens_per_replica":true,"decode_active_kv_tokens_per_replica":true,"kv_bypass_limit":true,"kv_fit_routing":true,"prefill_tokens_per_step":true,"mixed_prefill_tokens_per_step":true,
		"prefill_tokens_per_second":true,"step_overhead_us":true,"decode_step_us":true,
		"fabric_mib_per_second":true,"fabric_latency_us":true,
	}
	out:=make([]fleetOption,0,len(items))
	names:=make(map[string]bool)
	for _,item:=range items {
		fields,err:=strictObject(item,allowedFields)
		f:=fleetOption{Config:base}
		if err!=nil||fields["name"]==nil||json.Unmarshal(fields["name"],&f.Name)!=nil||!label(f.Name) {
			return nil,fmt.Errorf("fleet requires a nonempty name")
		}
		validPrice := func(raw json.RawMessage, price *int64)bool{
			return raw!=nil&&json.Unmarshal(raw,price)==nil&&*price>=1&&*price<=maxHourlyMicrousd
		}
		if raw:=fields["replica_hourly_cost_microusd"];raw!=nil {
			if fields["prefill_hourly_cost_microusd"]!=nil||fields["decode_hourly_cost_microusd"]!=nil||!validPrice(raw,&f.HourlyMicrousd) {
				return nil,fmt.Errorf("supply uniform price or both stage prices, not a combination; prices are 1–100000000 micro-USD/hour")
			}
		} else if !validPrice(fields["prefill_hourly_cost_microusd"],&f.PrefillHourlyMicrousd)||!validPrice(fields["decode_hourly_cost_microusd"],&f.DecodeHourlyMicrousd) {
			return nil,fmt.Errorf("supply uniform price or both stage prices; prices are 1–100000000 micro-USD/hour")
		}
		if names[f.Name] { return nil,fmt.Errorf("fleet names must be distinct") }
		names[f.Name]=true
		if overrides:=fields["overrides"];overrides!=nil {
			if _,err:=strictObject(overrides,allowedOverrides);err!=nil||json.Unmarshal(overrides,&f.Config)!=nil {
				return nil,fmt.Errorf("fleet overrides may only adjust replica, scheduling, memory, compute or fabric model parameters")
			}
		}
		if f.Config.Validate()!=nil||f.Config.Replicas>MaxReplicas||f.Config.BatchSize>MaxBatch||f.Config.CacheBlocks>MaxCacheBlocks {
			return nil,fmt.Errorf("fleet configuration exceeds model or service limits")
		}
		if f.HourlyMicrousd==0&&f.Config.PrefillReplicas==0{
			return nil,fmt.Errorf("separate stage prices require split serving")
		}
		out=append(out,f)
	}
	return out,nil
}

// Calculate exact rational USD micro-unit costs. Even valid int64 timing
// values can produce a numerator exceeding 64 bits, so use big.Int.
func costNumerator(s twinScenario) *big.Int {
	var price int64
	if s.HourlyMicrousd>0{
		price=int64(s.Config.Replicas)*s.HourlyMicrousd
	}else{
		prefill:=int64(s.Config.PrefillReplicas)
		decode:=int64(s.Config.Replicas)-prefill
		price=prefill*s.PrefillHourlyMicrousd+decode*s.DecodeHourlyMicrousd
	}
	return new(big.Int).Mul(big.NewInt(s.Result.SimulatedUS),big.NewInt(price))
}

func ceilRatio(n,den *big.Int)(uint64,bool) {
	var quotient,remainder big.Int
	quotient.QuoRem(n,den,&remainder)
	if remainder.Sign()>0 { quotient.Add(&quotient,big.NewInt(1)) }
	return quotient.Uint64(),quotient.IsUint64()
}

func fillCosts(s *twinScenario) bool {
	if s.Result.SimulatedUS<=0 { return false }
	n:=costNumerator(*s)
	cost,ok:=ceilRatio(n,big.NewInt(microsPerHour))
	if !ok{return false}
	s.CostMicrousd=cost
	if s.Eligible {
		den:=big.NewInt(int64(s.Result.SLOMet))
		den.Mul(den,big.NewInt(microsPerHour))
		per,ok:=ceilRatio(n,den)
		if !ok{return false}
		s.CostPerSLO=&per
	}
	return true
}

func costDominates(a,b twinScenario) bool {
	if !a.Eligible||!b.Eligible{return false}
	goodput:=experiment.CompareGoodput(a.Result,b.Result)
	left:=costNumerator(a)
	left.Mul(left,big.NewInt(int64(b.Result.SLOMet)))
	right:=costNumerator(b)
	right.Mul(right,big.NewInt(int64(a.Result.SLOMet)))
	cost:=left.Cmp(right)
	if a.Result.TTFT.P95>b.Result.TTFT.P95||a.Result.EndToEnd.P95>b.Result.EndToEnd.P95||goodput<0||cost>0{return false}
	strict:=a.Result.TTFT.P95<b.Result.TTFT.P95||a.Result.EndToEnd.P95<b.Result.EndToEnd.P95||goodput>0||cost<0
	if a.Result.TokenSpacing!=nil&&b.Result.TokenSpacing!=nil{
		if a.Result.TokenSpacing.TPOT.P95>b.Result.TokenSpacing.TPOT.P95{return false}
		strict=strict||a.Result.TokenSpacing.TPOT.P95<b.Result.TokenSpacing.TPOT.P95
	}
	return strict
}

// Never rank rows from different offered traffic conditions against each
// other: they are separate counterfactual workloads. Zero-compliant rows
// remain visible but cannot be recommended.
func costFrontier(rows []twinScenario) []int {
	out:=make([]int,0,len(rows))
	for i:=range rows{
		rows[i].DominatedBy=0
		for j:=range rows{
			if i!=j&&costDominates(rows[j],rows[i]){rows[i].DominatedBy=rows[j].ID;break}
		}
		rows[i].Pareto=rows[i].Eligible&&rows[i].DominatedBy==0
		if rows[i].Pareto{out=append(out,rows[i].ID)}
	}
	return out
}
