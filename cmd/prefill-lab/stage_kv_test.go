
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestStageKVCLIActualEntryPoint(t *testing.T){
	path:=filepath.Join(t.TempDir(),"trace.jsonl")
	row:=`{"arrival_us":0,"tenant":"demo","prompt_tokens":4,"output_tokens":4}`
	if err:=os.WriteFile(path,[]byte(row+"\n"+row+"\n"),0600);err!=nil{t.Fatal(err)}
	args:=[]string{"-trace",path,"-replicas","2","-splits","1","-batch","2","-cache-blocks","0",
		"-active-kv-tokens","5","-prefill-active-kv-tokens","4","-decode-active-kv-tokens","10",
		"-prefill-budget","8","-prefill-rate","1000000","-step-overhead-us","1","-decode-step-us","1",
		"-kv-bytes-per-token","1","-fabric-mib-per-sec","1000000","-fabric-latency-us","0","-policies","round-robin"}
	var out,stderr bytes.Buffer
	if err:=run(context.Background(),append(args,"-format","json"),&out,&stderr);err!=nil{t.Fatal(err)}
	var got report
	if err:=json.Unmarshal(out.Bytes(),&got);err!=nil{t.Fatal(err)}
	if len(got.Results)!=1||got.Results[0].SimulatedUS!=22||got.Results[0].ActiveKV.BlockedDecodeAdmissionSteps!=1{
		t.Fatalf("wrong CLI split result: %+v",got)
	}
	out.Reset()
	if err:=run(context.Background(),append(args,"-format","table"),&out,&stderr);err!=nil||!strings.Contains(out.String(),"P:4 / D:10"){
		t.Fatalf("wrong CLI capacity table: %v %s",err,out.String())
	}
	out.Reset()
	bad:=append([]string(nil),args...)
	for i:=range bad{if bad[i]=="-splits"{bad[i+1]="0";break}}
	if err:=run(context.Background(),bad,&out,&stderr);err==nil||out.Len()!=0{
		t.Fatal("colocated stage override emitted report")
	}
}
