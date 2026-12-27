package sim

import (
 "context"
 "reflect"
 "testing"
)

func TestMixedPrefillCapReducesStreamingGapAtPriceOfNewPromptDelay(t *testing.T){
 c:=smallConfig()
 c.BatchSize=2
 c.TTFTTargetUS,c.E2ETargetUS,c.WorstGapTargetUS=100,100,8
 trace:=[]Request{{Prompt:4,Output:3},{At:11,Prompt:4,Output:1}}
 base,err:=Replay(context.Background(),c,trace,RoundRobin)
 if err!=nil{t.Fatal(err)}
 c.MixedPrefillBudget=1
 fit,err:=Replay(context.Background(),c,trace,RoundRobin)
 if err!=nil{t.Fatal(err)}
 // Baseline first request emits at 11,21,27us; cap=1 emits at
 // 11,18,25us, second request then completes at 34us.
 if base.TokenSpacing.WorstGap.P95!=10||base.SimulatedUS!=27||base.SLOMet!=1||
  fit.TokenSpacing.WorstGap.P95!=7||fit.TokenSpacing.TPOT.P95!=7||fit.SimulatedUS!=34||fit.SLOMet!=2||
  fit.MixedBatchSteps!=2||fit.MixedPrefillLimitedSteps!=2||fit.TTFT.P95!=23||fit.PromptTokens!=8||fit.OutputTokens!=4 {
  t.Fatalf("unexpected mixed scheduling: base=%+v fit=%+v",base,fit)
 }
 c.MixedPrefillBudget=4
 same,err:=Replay(context.Background(),c,trace,RoundRobin)
 if err!=nil||!reflect.DeepEqual(same,base){t.Fatalf("cap equal to normal budget must be identical: %+v %v",same,err)}
 c.MixedPrefillBudget=5
 if c.Validate()==nil{t.Fatal("mixed cap above ordinary budget accepted")}
}

func TestMixedPrefillCapDoesNotAffectSplitServing(t *testing.T){
 c:=smallConfig()
 c.Replicas,c.PrefillReplicas=2,1
 c.BatchSize,c.PrefillBudget=2,4
 c.KVBytesPerToken,c.FabricMiBPerSec=1,1_000_000
 trace:=[]Request{{Prompt:4,Output:3},{At:11,Prompt:4,Output:1}}
 base,err:=Replay(context.Background(),c,trace,RoundRobin)
 if err!=nil{t.Fatal(err)}
 c.MixedPrefillBudget=1
 got,err:=Replay(context.Background(),c,trace,RoundRobin)
 if err!=nil||!reflect.DeepEqual(got,base)||got.MixedBatchSteps!=0{t.Fatalf("split unaffected: %+v %v",got,err)}
}
