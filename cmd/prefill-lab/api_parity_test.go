package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"prefill-lab/internal/replayapi"
)

func TestCLIAndAPINormalizedTraceParity(t *testing.T) {
	// Both entry points use exactly the same two-request fixture, policy,
	// and defaults. One is JSONL; the other is a JSON array.
	var stdout bytes.Buffer
	if err := run(context.Background(), []string{
		"-trace", "../../examples/kv-capacity.jsonl", "-policies", "balanced", "-fingerprint", "-format", "json",
	}, &stdout, io.Discard); err != nil {
		t.Fatal(err)
	}
	var cli report
	if err := json.Unmarshal(stdout.Bytes(), &cli); err != nil {
		t.Fatal(err)
	}
	if len(cli.TraceSHA256) != 64 {
		t.Fatal("CLI did not return fingerprint")
	}
	const token = "test-only-nonsecret-api-token-000001"
	h, err := replayapi.New(token, 1, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	row := `{"arrival_us":0,"tenant":"demo","prefix_blocks":[],"prompt_tokens":4,"output_tokens":1}`
	payload := `{"trace":[`+row+","+row+`],"policies":["balanced"],"expected_replay_sha256":"`+cli.TraceSHA256+`"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/replay", strings.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var api report
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &api) != nil {
		t.Fatalf("HTTP parity failed: %d %s", rec.Code, rec.Body)
	}
	if api.TraceSHA256 != cli.TraceSHA256 || api.Config != cli.Config || !reflect.DeepEqual(api.Results, cli.Results) {
		t.Fatalf("entrypoint mismatch: CLI %+v, API %+v", cli, api)
	}
}

func TestCLIAndAPISweepParity(t *testing.T) {
	var stdout bytes.Buffer
	args := []string{
		"-trace", "../../examples/kv-capacity.jsonl", "-replicas", "1", "-sweep-batches", "1,2",
		"-prefill-budget", "8", "-prefill-rate", "1000000", "-step-overhead-us", "1",
		"-decode-step-us", "5", "-cache-blocks", "0", "-policies", "round-robin,balanced", "-format", "json",
	}
	if err := run(context.Background(), args, &stdout, io.Discard); err != nil {
		t.Fatal(err)
	}
	var cli sweepReport
	if err := json.Unmarshal(stdout.Bytes(), &cli); err != nil {
		t.Fatal(err)
	}
	const token = "test-only-nonsecret-api-token-000001"
	h, err := replayapi.New(token, 1, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	row := `{"arrival_us":0,"tenant":"demo","prefix_blocks":[],"prompt_tokens":4,"output_tokens":1}`
	payload := `{"trace":[`+row+","+row+`],"config":{"replicas":1,"prefill_tokens_per_step":8,"prefill_tokens_per_second":1000000,"step_overhead_us":1,"decode_step_us":5,"cache_blocks_per_replica":0},"configurations":[{"batch_size":1},{"batch_size":2}],"policies":["round-robin","balanced"],"expected_replay_sha256":"`+cli.TraceSHA256+`"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/sweep", strings.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var api sweepReport
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &api) != nil {
		t.Fatalf("HTTP sweep parity failed: %d %s", rec.Code, rec.Body)
	}
	if api.Kind != cli.Kind || api.TraceSHA256 != cli.TraceSHA256 ||
		!reflect.DeepEqual(api.Scenarios, cli.Scenarios) ||
		!reflect.DeepEqual(api.Objectives, cli.Objectives) ||
		!reflect.DeepEqual(api.Frontier, cli.Frontier) {
		t.Fatalf("sweep entrypoint mismatch: CLI %+v, API %+v", cli, api)
	}
}
