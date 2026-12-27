package sim

import (
	"context"
	"reflect"
	"testing"
)

func TestSLOFailurePatternsExhaustive(t *testing.T) {
	c := smallConfig()
	c.TTFTTargetUS, c.E2ETargetUS, c.TPOTTargetUS = 10, 20, 5
	var b SLOFailureBreakdown
	for mask := 0; mask < 8; mask++ {
		ttft, e2e, tpot := int64(10), int64(20), int64(5)
		if mask&1 != 0 { ttft++ }
		if mask&2 != 0 { e2e++ }
		if mask&4 != 0 { tpot++ }
		if b.record(c,ttft,e2e,tpot,0,2) != (mask == 0) { t.Fatalf("mask %d",mask) }
	}
	if b.Any != 7 || b.TTFT != 4 || b.EndToEnd != 4 || b.TPOT != 4 || b.Multiple != 4 || len(b.Patterns) != 7 {
		t.Fatalf("unexpected counts: %+v",b)
	}
	for pattern,n := range b.Patterns { if n != 1 { t.Fatalf("%s=%d",pattern,n) } }
	if !b.record(c,10,20,999,999,1) { t.Fatal("single token has no interval") }
	c.TPOTTargetUS=0
	if !b.record(c,10,20,999,999,2) { t.Fatal("disabled TPOT must not cause a miss") }
}

func TestReplaySLOFailureAttribution(t *testing.T) {
	c:=smallConfig()
	c.BatchSize=2
	c.TTFTTargetUS,c.E2ETargetUS,c.TPOTTargetUS=10,25,7
	trace:=[]Request{{Prompt:4,Output:3},{At:11,Prompt:4,Output:1}}
	got,err:=Replay(context.Background(),c,trace,RoundRobin)
	if err!=nil { t.Fatal(err) }
	// First request emits at 11,21,27us; second emits at 27us
	// (=16us TTFT/E2E from arrival), hence one triple miss and one TTFT-only.
	b:=got.SLOFailures
	want:=map[string]int{"ttft+end_to_end+tpot":1,"ttft":1}
	if got.SLOMet!=0 || b.Any!=2 || b.TTFT!=2 || b.EndToEnd!=1 || b.TPOT!=1 || b.Multiple!=1 || !reflect.DeepEqual(b.Patterns,want) {
		t.Fatalf("unexpected breakdown: %+v in %+v",b,got)
	}
	for _, policy:=range Policies() {
		got,err:=Replay(context.Background(),c,trace,policy)
		if err!=nil {t.Fatal(err)}
		if got.Requests-got.SLOMet!=got.SLOFailures.Any {t.Fatal("failure partition must reconcile")}
	}
}

func TestWorstGapObjectiveIndependentOfAveragePacing(t *testing.T) {
	c:=smallConfig()
	c.BatchSize=2
	c.TTFTTargetUS,c.E2ETargetUS,c.TPOTTargetUS=100,100,8
	trace:=[]Request{{Prompt:4,Output:3},{At:11,Prompt:4,Output:1}}
	base,err:=Replay(context.Background(),c,trace,RoundRobin)
	if err!=nil { t.Fatal(err) }
	if base.SLOMet!=2 || base.TokenSpacing.TPOT.P95!=8 || base.TokenSpacing.WorstGap.P95!=10 {t.Fatalf("unexpected baseline %+v",base)}
	c.WorstGapTargetUS=9
	strict,err:=Replay(context.Background(),c,trace,RoundRobin)
	if err!=nil {t.Fatal(err)}
	if strict.SLOMet!=1 || strict.SLOFailures.WorstGap!=1 || strict.SLOFailures.TPOT!=0 ||
		strict.SLOFailures.Patterns["worst_gap"]!=1 || strict.SLOFailures.Any!=1 ||
		*strict.TokenSpacing!=*base.TokenSpacing || strict.SimulatedUS!=base.SimulatedUS ||
		strict.TTFT!=base.TTFT || strict.EndToEnd!=base.EndToEnd {
		t.Fatalf("unexpected strict result %+v",strict)
	}
	c.WorstGapTargetUS=10
	equal,err:=Replay(context.Background(),c,trace,RoundRobin)
	if err!=nil || equal.SLOMet!=2 {t.Fatalf("inclusive bound failed: %+v %v",equal,err)}
	c.WorstGapTargetUS=-1
	if c.Validate()==nil {t.Fatal("negative threshold accepted")}
}

func TestWorstGapAllMasks(t *testing.T) {
	c:=smallConfig()
	c.TTFTTargetUS,c.E2ETargetUS,c.TPOTTargetUS,c.WorstGapTargetUS=10,20,5,6
	var b SLOFailureBreakdown
	for mask:=0;mask<16;mask++{
		ttft,e2e,tpot,gap:=int64(10),int64(20),int64(5),int64(6)
		if mask&1!=0{ttft++};if mask&2!=0{e2e++};if mask&4!=0{tpot++};if mask&8!=0{gap++}
		if b.record(c,ttft,e2e,tpot,gap,2)!=(mask==0){t.Fatalf("mask %d",mask)}
	}
	if b.Any!=15||b.TTFT!=8||b.EndToEnd!=8||b.TPOT!=8||b.WorstGap!=8||b.Multiple!=11||len(b.Patterns)!=15 {
		t.Fatalf("wrong count %+v",b)
	}
	if !b.record(c,10,20,999,999,1){t.Fatal("single-token request must ignore both pacing criteria")}
}
