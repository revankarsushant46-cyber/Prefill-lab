//go:build js && wasm

// Prefill's browser build uses the same bounded replay handler in-process.
// No network connection is opened and no real bearer credential is needed.
package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"syscall/js"
	"time"

	"prefill-lab/internal/replayapi"
)

type response struct {
	Status int `json:"status"`
	Body json.RawMessage `json:"body"`
}

func main() {
	// This fixed string is only an in-process test adapter, not a secret.
	const marker = "prefill-browser-in-process-adapter"
	handler, err := replayapi.New(marker, 1, 15*time.Second)
	if err != nil { panic(err) }
	fn := js.FuncOf(func(_ js.Value,args []js.Value) any{
		reject := func()string{return `{"status":400,"body":{"error":"invalid_request","detail":"Invalid browser replay request"}}`}
		if len(args)!=2||args[0].Type()!=js.TypeString||args[1].Type()!=js.TypeString{return reject()}
		path:=args[0].String()
		if path!="/v1/twin"&&path!="/v1/calibrate"&&path!="/v1/replay"&&path!="/v1/sweep"{return reject()}
		body:=args[1].String()
		if len(body)>replayapi.MaxBodyBytes{return reject()}
		r:=httptest.NewRequest(http.MethodPost,path,bytes.NewBufferString(body))
		r.Header.Set("Authorization","Bearer "+marker)
		r.Header.Set("Content-Type","application/json")
		w:=httptest.NewRecorder()
		handler.ServeHTTP(w,r)
		result,err:=json.Marshal(response{Status:w.Code,Body:json.RawMessage(w.Body.Bytes())})
		if err!=nil{return reject()}
		return string(result)
	})
	js.Global().Set("prefillRun",fn)
	select{}
}
