package main
import (
 "bytes"
 "context"
 "encoding/json"
 "os"
 "path/filepath"
 "testing"
)
func TestKVFitCLIActualEntryPoint(t *testing.T){
 path:=filepath.Join(t.TempDir(),"trace.jsonl")
 data:="{\"arrival_us\":0,\"tenant\":\"demo\",\"prefix_blocks\":[1],\"prompt_tokens\":4,\"output_tokens\":1}\n{\"arrival_us\":12,\"tenant\":\"demo\",\"prefix_blocks\":[1],\"prompt_tokens\":4,\"output_tokens\":6}\n{\"arrival_us\":13,\"tenant\":\"demo\",\"prefix_blocks\":[1],\"prompt_tokens\":4,\"output_tokens\":1}\n"
 if err:=os.WriteFile(path,[]byte(data),0600);err!=nil{t.Fatal(err)}
 var out,stderr bytes.Buffer
 args:=[]string{"-trace",path,"-replicas","2","-batch","2","-cache-blocks","2","-block-tokens","4","-active-kv-tokens","10","-prefill-budget","4","-prefill-rate","1000000","-step-overhead-us","1","-decode-step-us","5","-kv-fit-routing","1","-policies","cache-first","-format","json"}
 if err:=run(context.Background(),args,&out,&stderr);err!=nil{t.Fatal(err)}
 var got report
 if err:=json.Unmarshal(out.Bytes(),&got);err!=nil{t.Fatal(err)}
 if got.Config.KVFitRouting!=1||len(got.Results)!=1||got.Results[0].ActiveKV.FitReroutedIngress!=1||got.Results[0].Queue.P95!=0{t.Fatalf("wrong CLI result %+v",got)}
}
