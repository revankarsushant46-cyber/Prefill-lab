
package sim

import (
	"context"
	"strings"
	"testing"
)

func asymmetricConfig() Config{
	c:=DefaultConfig()
	c.Replicas=2;c.PrefillReplicas=1;c.BatchSize=2;c.CacheBlocks=0
	c.ActiveKVTokens=5;c.PrefillKVTokens=4;c.DecodeKVTokens=10
	c.PrefillBudget=8;c.PrefillPerSecond=1000000;c.StepOverheadUS=1;c.DecodeStepUS=1
	c.KVBytesPerToken=1;c.FabricMiBPerSec=1000000;c.FabricLatencyUS=0
	return c
}

func TestAsymmetricStageKVAdmissionAnalytic(t *testing.T){
	config:=asymmetricConfig()
	trace:=[]Request{{At:0,Prompt:4,Output:4},{At:0,Prompt:4,Output:4}}
	got,err:=Replay(context.Background(),config,trace,RoundRobin)
	if err!=nil {t.Fatal(err)}
	// First prompt: prefill [0,5], transfer [5,6], decode [6,14].
	// Second: prefill [5,10], transfer [10,11], waits for decode
	// reservation at 14, emits its first token at 16 and finishes 22.
	// Prefill blocks admission once at 0, decode once at 12.
	m:=got.ActiveKV
	if got.Requests!=2||got.SimulatedUS!=22||got.EndToEnd.P95!=22||got.TTFT.P95!=16||
		m.CapacityTokensPerReplica!=5||m.PrefillCapacityTokensPerReplica!=4||m.DecodeCapacityTokensPerReplica!=10||
		m.PeakPrefillTokens!=4||m.PeakDecodeTokens!=8||m.PeakTokensPerReplica!=8||
		m.BlockedAdmissionSteps!=2||m.BlockedPrefillAdmissionSteps!=1||m.BlockedDecodeAdmissionSteps!=1||
		m.BlockedReplicaUS!=7||got.Split==nil||got.Split.DecodeQueue.P95!=3{
		t.Fatalf("unexpected virtual-clock or stage reservation telemetry: %+v",got)
	}
	// Legacy common capacity 5 correctly cannot fit the decode stage.
	legacy:=config;legacy.PrefillKVTokens=0;legacy.DecodeKVTokens=0
	if _,err:=Replay(context.Background(),legacy,trace,RoundRobin);err==nil||!strings.Contains(err.Error(),"requires 8 active KV tokens"){
		t.Fatalf("legacy infeasible decode reservation accepted: %v",err)
	}
	// Increasing the two actual budgets removes memory-induced admission
	// blocking, not the stage execution/queueing model.
	roomy:=config;roomy.PrefillKVTokens=8;roomy.DecodeKVTokens=16
	fast,err:=Replay(context.Background(),roomy,trace,RoundRobin)
	if err!=nil||fast.ActiveKV.BlockedAdmissionSteps!=0||fast.ActiveKV.PeakPrefillTokens!=8||
		fast.ActiveKV.PeakDecodeTokens!=16||fast.Requests!=2||fast.SimulatedUS>=got.SimulatedUS{
		t.Fatalf("stage expansion did not relieve pressure: %+v %v",fast,err)
	}
}

func TestStageCapacityFitAndValidation(t *testing.T){
	config:=asymmetricConfig()
	for _,tc:=range []struct{prompt,output int;stage string}{
		{5,1,"prefill active KV"},{4,7,"decode active KV"},
	}{
		err:=config.CheckActiveKV(tc.prompt,tc.output)
		if err==nil||!strings.Contains(err.Error(),tc.stage){t.Fatalf("bad stage admission: %v",err)}
		if _,err:=Replay(context.Background(),config,[]Request{{Prompt:tc.prompt,Output:tc.output}},RoundRobin);err==nil{
			t.Fatal("infeasible stage capacity replay accepted")
		}
	}
	config.ActiveKVTokens=0;config.PrefillKVTokens=4;config.DecodeKVTokens=0;config.KVBypassLimit=1
	if err:=config.Validate();err!=nil||config.EffectiveDecodeKVTokens()!=0||config.CheckActiveKV(4,100)!=nil{
		t.Fatalf("unbounded inherited decode or stage-only backfill invalid: %v",err)
	}
	config.PrefillReplicas=0
	if config.Validate()==nil{t.Fatal("colocated override accepted")}
	config.PrefillReplicas=1;config.PrefillKVTokens=-1
	if config.Validate()==nil{t.Fatal("negative stage override accepted")}
}

func TestStageKVBackfillUsesStageCapacity(t *testing.T){
	c:=asymmetricConfig();c.PrefillKVTokens=6;c.DecodeKVTokens=10;c.KVBypassLimit=1
	f:=fleet{config:c}
	makeQueue:=func()[]queuedRequest{return []queuedRequest{{Request:Request{Prompt:3,Output:1}},{Request:Request{Prompt:2,Output:1}}}}
	p:=replica{stage:prefillOnly,kvReserved:4,queue:makeQueue()}
	q,ok:=f.takeAdmissible(&p)
	if !ok||q.Prompt!=2||len(p.queue)!=1||p.queue[0].overtakes!=1{
		t.Fatalf("prefill stage did not backfill according to its cap: %+v %+v",q,p)
	}
	d:=replica{stage:decodeOnly,kvReserved:8,queue:makeQueue()}
	if _,ok:=f.takeAdmissible(&d);ok||len(d.queue)!=2||f.metrics.result.ActiveKV.BackfilledAdmissions!=1{
		t.Fatal("decode incorrectly used prompt-only stage capacity/reservation")
	}
}
