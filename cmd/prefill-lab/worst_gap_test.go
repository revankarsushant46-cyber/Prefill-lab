package main
import (
 "bytes"
 "context"
 "encoding/json"
 "os"
 "path/filepath"
 "testing"
)
func TestWorstGapCLIEntryPoint(t *testing.T) {
 path:=filepath.Join(t.TempDir(),"trace.jsonl")
 data:="{\"arrival_us\":0,\"tenant\":\"demo\",\"prompt_tokens\":4,\"output_tokens\":3}\n{\"arrival_us\":11,\"tenant\":\"demo\",\"prompt_tokens\":4,\"output_tokens\":1}\n"
 if err:=os.WriteFile(path,[]byte(data),0600);err!=nil{t.Fatal(err)}
 var out,errout bytes.Buffer
 args:=[]string{"-trace",path,"-replicas","1","-batch","2","-cache-blocks","0","-prefill-budget","4","-prefill-rate","1000000","-step-overhead-us","1","-decode-step-us","5","-ttft-slo-us","100","-e2e-slo-us","100","-tpot-slo-us","8","-worst-gap-slo-us","9","-policies","round-robin","-format","json"}
 if err:=run(context.Background(),args,&out,&errout);err!=nil{t.Fatal(err)}
 var got report
 if err:=json.Unmarshal(out.Bytes(),&got);err!=nil{t.Fatal(err)}
 if got.Config.WorstGapTargetUS!=9||len(got.Results)!=1||got.Results[0].SLOMet!=1||got.Results[0].SLOFailures.WorstGap!=1{t.Fatalf("wrong CLI result %+v",got)}
}
