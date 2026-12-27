package sim

import (
	"context"
	"fmt"
)

// ArrivalPhase denotes the original request's membership in a source
// traffic window, even if transformed arrival timestamps tie at a boundary.
type ArrivalPhase uint8
const (
	BeforeWindow ArrivalPhase = iota
	DuringWindow
	AfterWindow
)

type PhaseResult struct {
	Name string `json:"name"`
	Requests int `json:"requests"`
	TTFT *Percentiles `json:"ttft"`
	EndToEnd *Percentiles `json:"end_to_end"`
	Queue *Percentiles `json:"queue"`
	SLOMet int `json:"slo_met"`
	SLOPercent *float64 `json:"slo_met_pct"`
	TokenSpacing *TokenSpacingResult `json:"token_spacing,omitempty"`
}

type PhaseMetrics struct {
	Cohorts []PhaseResult `json:"cohorts"`
	WindowEndUS int64 `json:"window_end_us"`
	PriorOutstanding int `json:"before_or_during_outstanding_at_window_end"`
	PriorCompletionTailUS int64 `json:"before_or_during_completion_tail_us"`
}

type phaseBucket struct {
	ttft,e2e,queue,tpot,worstGap []int64
	met int
}
type phaseMeasurements struct {
	membership []ArrivalPhase
	buckets [3]phaseBucket
	windowEnd int64
	outstanding int
	tailUS int64
}

// ReplayWithPhases performs one actual replay and measures request cohorts
// at completion. It does not replay isolated windows or alter scheduling;
// queues, reusable prefixes and active KV pressure flow across boundaries.
// The supplied phase membership follows request order and may distinguish
// two source requests that share a transformed virtual arrival timestamp.
func ReplayWithPhases(ctx context.Context, config Config, requests []Request, policy Policy,
	membership []ArrivalPhase, windowEndUS int64) (Result, PhaseMetrics, error) {
	var empty PhaseMetrics
	if len(membership)!=len(requests)||len(requests)==0||windowEndUS<0||windowEndUS>MaxArrivalUS {
		return Result{},empty,fmt.Errorf("invalid replay phase membership or window end")
	}
	var sizes,spacing [3]int
	var previous ArrivalPhase
	for i,p:=range membership {
		if i%4096==0 { if err:=ctx.Err();err!=nil{return Result{},empty,err} }
		if p>AfterWindow||p<previous||
			(p!=AfterWindow&&requests[i].At>windowEndUS)||(p==AfterWindow&&requests[i].At<windowEndUS) {
			return Result{},empty,fmt.Errorf("invalid arrival phase at request %d",i+1)
		}
		sizes[p]++
		if requests[i].Output>1{spacing[p]++}
		previous=p
	}
	if sizes[DuringWindow]==0{return Result{},empty,fmt.Errorf("window must contain a request")}
	m:=phaseMeasurements{membership:membership,windowEnd:windowEndUS}
	for i:=range m.buckets {
		b:=&m.buckets[i]
		b.ttft=make([]int64,0,sizes[i])
		b.e2e=make([]int64,0,sizes[i])
		b.queue=make([]int64,0,sizes[i])
		b.tpot=make([]int64,0,spacing[i])
		b.worstGap=make([]int64,0,spacing[i])
	}
	result,err:=replay(ctx,config,requests,policy,&m)
	if err!=nil{return Result{},empty,err}
	if err:=ctx.Err();err!=nil{return Result{},empty,err}
	totalMet:=0
	for i,b:=range m.buckets {
		if len(b.ttft)!=sizes[i]||len(b.e2e)!=sizes[i]||len(b.queue)!=sizes[i]||
			len(b.tpot)!=spacing[i]||len(b.worstGap)!=spacing[i] {
			return Result{},empty,fmt.Errorf("internal error: incomplete phase measurements")
		}
		totalMet+=b.met
	}
	if totalMet!=result.SLOMet{return Result{},empty,fmt.Errorf("internal error: phase SLO totals differ")}
	return result,m.summarize(),nil
}

func (m *phaseMeasurements) complete(s session, now,e2e,tpot int64,met bool) {
	b:=&m.buckets[s.request.phase]
	b.ttft=append(b.ttft,s.ttft)
	b.e2e=append(b.e2e,e2e)
	b.queue=append(b.queue,s.request.queuedUS)
	if s.request.Output>1{
		b.tpot=append(b.tpot,tpot)
		b.worstGap=append(b.worstGap,s.maxTokenGap)
	}
	if met{b.met++}
	// The event convention processes completions before new arrivals at the
	// same virtual timestamp. A completion exactly at the end is not pending.
	if s.request.phase!=AfterWindow&&now>m.windowEnd{
		m.outstanding++
		m.tailUS=max(m.tailUS,now-m.windowEnd)
	}
}

func (m *phaseMeasurements) summarize() PhaseMetrics{
	out:=PhaseMetrics{WindowEndUS:m.windowEnd,PriorOutstanding:m.outstanding,PriorCompletionTailUS:m.tailUS,Cohorts:make([]PhaseResult,0,3)}
	names:=[]string{"before","during","after"}
	for i,b:=range m.buckets{
		r:=PhaseResult{Name:names[i],Requests:len(b.e2e),SLOMet:b.met}
		if r.Requests>0{
			ttft,e2e,queue:=percentiles(b.ttft),percentiles(b.e2e),percentiles(b.queue)
			slo:=100*float64(b.met)/float64(r.Requests)
			r.TTFT,r.EndToEnd,r.Queue,r.SLOPercent=&ttft,&e2e,&queue,&slo
		}
		if len(b.tpot)>0{
			r.TokenSpacing=&TokenSpacingResult{Requests:len(b.tpot),TPOT:percentiles(b.tpot),WorstGap:percentiles(b.worstGap)}
		}
		out.Cohorts=append(out.Cohorts,r)
	}
	return out
}
