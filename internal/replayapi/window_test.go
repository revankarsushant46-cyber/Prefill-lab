package replayapi

import (
	"encoding/json"
	"math"
	"os"
	"reflect"
	"strings"
	"testing"

	"prefill-lab/internal/sim"
)

func TestLocalizedTwinWindowRetainsCohorts(t *testing.T){
	h:=makeHandler(t)
	fixture,err:=os.ReadFile("../../examples/windowed-twin.json")
	if err!=nil{t.Fatal(err)}
	w:=call(h,twinRequest(string(fixture)))
	var out twinReport
	if w.Code!=200||json.Unmarshal(w.Body.Bytes(),&out)!=nil||out.Window==nil||len(out.Conditions)!=2{
		t.Fatalf("windowed twin: %d %s",w.Code,w.Body)
	}
	base,burst:=out.Conditions[0],out.Conditions[1]
	if base.Fingerprint!=out.SourceFingerprint||burst.Fingerprint==base.Fingerprint||
		base.Window.StartUS!=20||base.Window.EndUS!=60||burst.Window.StartUS!=20||burst.Window.EndUS!=40{
		t.Fatalf("incorrect transformed window or fingerprint: %+v",out)
	}
	a,b:=base.Scenarios[0].Phases,burst.Scenarios[0].Phases
	if a==nil||b==nil||a.PriorOutstanding!=1||a.PriorCompletionTailUS!=4||
		b.PriorOutstanding!=3||b.PriorCompletionTailUS!=24||
		a.Cohorts[2].EndToEnd.P95!=15||b.Cohorts[2].EndToEnd.P95!=35||
		b.Cohorts[2].Queue.P95!=24||b.Cohorts[2].SLOMet!=1{
		t.Fatalf("window did not expose analytically expected carryover: baseline %+v burst %+v",a,b)
	}
	for i:=range a.Cohorts{
		if a.Cohorts[i].Requests!=b.Cohorts[i].Requests{t.Fatal("source cohort membership changed")}
	}
	code(t,call(h,twinRequest(strings.Replace(string(fixture),`"end_us": 60`,`"end_us": -9223372036854775808`,1))),422,"invalid_burst_window")
	code(t,call(h,twinRequest(strings.Replace(string(fixture),`"end_us": 60`,`"end_us": 999999`,1))),422,"invalid_burst_window")
	code(t,call(h,twinRequest(strings.Replace(string(fixture),`"start_us": 20`,`"start_us": 99`,1))),422,"invalid_burst_window")
	// Original API output is unchanged when no burst window is requested.
	w=call(h,twinRequest(twinFixture))
	if w.Code!=200||strings.Contains(w.Body.String(),"arrival_phases")||strings.Contains(w.Body.String(),"burst_window"){
		t.Fatalf("added fields unexpectedly to legacy response: %d %s",w.Code,w.Body)
	}
}

func TestWindowTransformKeepsOutsideSpacingsAndTiedSourceCohorts(t *testing.T){
	source:=[]sim.Request{}
	for i,at:=range []int64{7,27,37,38,48}{
		source=append(source,sim.Request{At:at,Prompt:4,Output:1,Blocks:[]uint64{uint64(i+1)}})
	}
	window:=burstWindow{20,31}
	out,phases,transformed:=compressWindow(source,100_000,window)
	want:=[]int64{7,27,28,28,38}
	wantMembership:=[]sim.ArrivalPhase{sim.BeforeWindow,sim.DuringWindow,sim.DuringWindow,sim.AfterWindow,sim.AfterWindow}
	for i,r:=range out{
		if r.At!=want[i]||!reflect.DeepEqual(r.Blocks,source[i].Blocks)||r.Prompt!=source[i].Prompt{t.Fatalf("request %d changed identity or arrival",i)}
	}
	if transformed.EndUS!=21||!reflect.DeepEqual(phases,wantMembership)||source[3].At!=38{t.Fatal("boundary tie or source mutation")}
	baseline,basePhases,_:=compressWindow(source,partsPerMillion,window)
	if !reflect.DeepEqual(baseline,source)||!reflect.DeepEqual(phases,basePhases){t.Fatal("baseline transform changed input or membership")}
	if _,err:=readWindow(json.RawMessage(`{"start_us":9223372036854775807,"end_us":-9223372036854775808}`),source);err==nil{
		t.Fatal("accepted overflowing invalid duration")
	}
	if scaleSpan(sim.MaxArrivalUS,partsPerMillion)!=sim.MaxArrivalUS||scaleSpan(math.MaxInt64,100_000)!=math.MaxInt64/10{
		t.Fatal("scale arithmetic overflow")
	}
}
