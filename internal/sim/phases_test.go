package sim

import (
	"context"
	"reflect"
	"testing"
)

func phaseFixtureConfig() Config {
	c:=DefaultConfig()
	c.Replicas,c.BatchSize,c.CacheBlocks,c.PrefillBudget=1,1,0,8
	c.PrefillPerSecond,c.StepOverheadUS,c.DecodeStepUS=1_000_000,1,5
	c.TTFTTargetUS,c.E2ETargetUS=20,20
	return c
}

func TestOneReplayMeasuresLocalizedBurstCarryover(t *testing.T){
	// Service time is 11 us. A 2x localized compression of [20,60)
	// produced these arrivals; later spacing is unchanged. Calculate
	// serial starts/completions independently of the event engine:
	// finish=11,31,42,53,64,75,91; queue=0,0,6,12,18,24,0.
	c:=phaseFixtureConfig()
	var requests []Request
	for _,at:=range []int64{0,20,25,30,35,40,80}{requests=append(requests,Request{At:at,Prompt:4,Output:1})}
	member:=[]ArrivalPhase{BeforeWindow,DuringWindow,DuringWindow,DuringWindow,DuringWindow,AfterWindow,AfterWindow}
	got,phases,err:=ReplayWithPhases(context.Background(),c,requests,RoundRobin,member,40)
	if err!=nil{t.Fatal(err)}
	plain,err:=Replay(context.Background(),c,requests,RoundRobin)
	if err!=nil||!reflect.DeepEqual(got,plain){t.Fatal("cohort collection changed scheduler or aggregate result")}
	if phases.PriorOutstanding!=3||phases.PriorCompletionTailUS!=24||got.SLOMet!=4||len(phases.Cohorts)!=3{
		t.Fatalf("incorrect queue carryover: %+v %+v",got,phases)
	}
	expected:=[]struct{n,met int;p95,queue int64}{{1,1,11,0},{4,2,29,18},{2,1,35,24}}
	for i,want:=range expected{
		b:=phases.Cohorts[i]
		if b.Requests!=want.n||b.SLOMet!=want.met||b.EndToEnd==nil||b.EndToEnd.P95!=want.p95||
			b.TTFT.P95!=want.p95||b.Queue.P95!=want.queue||b.TokenSpacing!=nil{
			t.Fatalf("cohort %d: got %+v, expected %+v",i,b,want)
		}
	}
}

func TestSplitPhaseQueueIncludesFabricAndDecode(t *testing.T){
	c:=phaseFixtureConfig()
	c.Replicas,c.PrefillReplicas=2,1
	c.KVBytesPerToken,c.FabricMiBPerSec,c.FabricLatencyUS=1,1,2
	arrivals:=[]int64{0,10,12,20,30}
	membership:=[]ArrivalPhase{BeforeWindow,DuringWindow,DuringWindow,AfterWindow,AfterWindow}
	var reqs []Request
	var preFree,wireFree,decodeFree,tail int64
	outstanding:=0
	var maxEnd,maxQueue [3]int64
	for i,at:=range arrivals{
		reqs=append(reqs,Request{At:at,Prompt:4,Output:1})
		// Independent serial-stage recurrence: prefill=5, wire=4,
		// propagation=2, decode=6. Track total wait across stages.
		preStart:=max(at,preFree)
		preFree=preStart+5
		wireStart:=max(preFree,wireFree)
		wireFree=wireStart+4
		received:=wireFree+2
		decodeStart:=max(received,decodeFree)
		decodeFree=decodeStart+6
		p:=membership[i]
		maxEnd[p]=max(maxEnd[p],decodeFree-at)
		maxQueue[p]=max(maxQueue[p],(preStart-at)+(wireStart-preFree)+(decodeStart-received))
		if p!=AfterWindow&&decodeFree>20{outstanding++;tail=max(tail,decodeFree-20)}
	}
	got,m,err:=ReplayWithPhases(context.Background(),c,reqs,RoundRobin,membership,20)
	if err!=nil{t.Fatal(err)}
	plain,err:=Replay(context.Background(),c,reqs,RoundRobin)
	if err!=nil||!reflect.DeepEqual(got,plain){t.Fatal("split cohort metrics changed normal replay")}
	for i,b:=range m.Cohorts{
		if b.EndToEnd.P95!=maxEnd[i]||b.Queue.P95!=maxQueue[i]{t.Fatalf("split stage cohort %d: %+v",i,b)}
	}
	if m.PriorOutstanding!=outstanding||m.PriorCompletionTailUS!=tail{t.Fatalf("wrong split tail: %+v",m)}
}

func TestPhaseEmptyCohortsTokenPacingAndBoundaryTie(t *testing.T){
	c:=phaseFixtureConfig()
	c.TTFTTargetUS,c.E2ETargetUS,c.TPOTTargetUS=100,100,6
	req:=[]Request{{At:10,Prompt:4,Output:3}}
	_,m,err:=ReplayWithPhases(context.Background(),c,req,RoundRobin,[]ArrivalPhase{DuringWindow},33)
	if err!=nil{t.Fatal(err)}
	b:=m.Cohorts[1]
	if b.TokenSpacing==nil||b.TokenSpacing.Requests!=1||b.TokenSpacing.TPOT.P95!=6||
		b.TokenSpacing.WorstGap.P95!=6||b.EndToEnd.P95!=23||m.PriorOutstanding!=0||m.PriorCompletionTailUS!=0{
		t.Fatalf("wrong pacing/boundary completion: %+v",m)
	}
	for _,i:=range []int{0,2}{
		p:=m.Cohorts[i]
		if p.Requests!=0||p.TTFT!=nil||p.EndToEnd!=nil||p.Queue!=nil||p.SLOPercent!=nil{
			t.Fatalf("empty cohort fabricated values: %+v",p)
		}
	}
	if _,_,err:=ReplayWithPhases(context.Background(),c,req,RoundRobin,[]ArrivalPhase{AfterWindow},0);err==nil{t.Fatal("accepted window with no source arrivals")}
	if _,_,err:=ReplayWithPhases(context.Background(),c,req,RoundRobin,[]ArrivalPhase{DuringWindow},9);err==nil{t.Fatal("accepted invalid cohort boundary")}
}
