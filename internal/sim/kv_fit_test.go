package sim
import (
 "context"
 "testing"
)

func TestKVFitRoutingAvoidsHotButCommittedReplica(t *testing.T) {
 c:=smallConfig()
 c.Replicas,c.BatchSize,c.ActiveKVTokens=2,2,10
 trace:=[]Request{{Prompt:4,Output:1,Blocks:[]uint64{1}},{At:12,Prompt:4,Output:6,Blocks:[]uint64{1}},{At:13,Prompt:4,Output:1,Blocks:[]uint64{1}}}
 base,err:=Replay(context.Background(),c,trace,CacheFirst)
 if err!=nil{t.Fatal(err)}
 c.KVFitRouting=1
 fit,err:=Replay(context.Background(),c,trace,CacheFirst)
 if err!=nil{t.Fatal(err)}
 if fit.ActiveKV.FitReroutedIngress!=1||fit.Queue.P95!=0||base.Queue.P95<=fit.Queue.P95||
   base.ReusedTokens<=fit.ReusedTokens||fit.ActiveKV.PeakTokensPerReplica>10||fit.Requests!=3 {
  t.Fatalf("wrong fit preference: base=%+v fit=%+v",base,fit)
 }
 rr,err:=Replay(context.Background(),c,trace,RoundRobin)
 if err!=nil||rr.ActiveKV.FitReroutedIngress!=0{t.Fatalf("round robin must retain ingress rotation: %+v %v",rr,err)}
}

func TestDecodeKVFitRoutingAvoidsSmallerDebtWithTooLittleMemory(t *testing.T) {
 c:=smallConfig()
 c.Replicas,c.PrefillReplicas=3,1
 c.BatchSize,c.PrefillBudget=4,32
 c.CacheBlocks=0
 c.DecodeStepUS=100
 c.PrefillKVTokens,c.DecodeKVTokens=32,15
 c.KVBytesPerToken,c.FabricMiBPerSec=1,1_000_000
 trace:=[]Request{{Prompt:10,Output:2},{Prompt:2,Output:6},{Prompt:4,Output:1}}
 base,err:=Replay(context.Background(),c,trace,RoundRobin)
 if err!=nil{t.Fatal(err)}
 c.KVFitRouting=1
 fit,err:=Replay(context.Background(),c,trace,RoundRobin)
 if err!=nil{t.Fatal(err)}
 if fit.ActiveKV.FitReroutedDecode!=1||fit.ActiveKV.FitReroutedIngress!=0||
  fit.Split.DecodeQueue.P95>=base.Split.DecodeQueue.P95||
  fit.ActiveKV.PeakDecodeTokens>15||fit.ActiveKV.BlockedDecodeAdmissionSteps!=0||fit.Requests!=3 {
  t.Fatalf("wrong decode fit preference: base=%+v fit=%+v",base,fit)
 }
}

func TestKVFitIncludesPendingAndFallsBackWhenAllCandidatesFull(t *testing.T) {
 c:=smallConfig();c.ActiveKVTokens=10;c.KVFitRouting=1;c.Replicas=2
 f:=fleet{config:c,policy:LeastWork,workers:make([]replica,2)}
 a,b:=&f.workers[0],&f.workers[1]
 a.enqueue(queuedRequest{Request:Request{Prompt:8,Output:1}})
 r:=Request{Prompt:2,Output:1}
 if a.routeFits(r,10)||!b.routeFits(r,10)||f.pick(r)!=b{t.Fatal("pending reservations must count")}
 b.kvReserved=9
 if f.pick(r)!=a{t.Fatal("when neither fits, preserve original ranking")}
 q,ok:=f.takeAdmissible(a)
 if !ok||q.Prompt!=8||a.kvPending!=0{t.Fatal("admission must remove pending debt exactly")}
 c.KVFitRouting=2
 if c.Validate()==nil{t.Fatal("nonbinary configuration accepted")}
}
