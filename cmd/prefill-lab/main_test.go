package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"prefill-lab/internal/workload"
)

func TestPolicyResultsStayOrderedAndDeterministic(t *testing.T) {
	runReport := func(parallel string) report {
		t.Helper()
		var stdout, stderr bytes.Buffer
		args := []string{
			"-format", "json", "-requests", "128", "-replicas", "3",
			"-policies", "balanced,round-robin", "-splits", "0,1", "-parallel", parallel,
		}
		if err := run(context.Background(), args, &stdout, &stderr); err != nil {
			t.Fatalf("run: %v\n%s", err, &stderr)
		}
		var result report
		if err := json.Unmarshal(stdout.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	serial, parallel := runReport("1"), runReport("2")
	if len(parallel.Results) != 4 || parallel.Results[0].Policy != "balanced" ||
		parallel.Results[1].Policy != "round-robin" || parallel.Results[0].Split != nil ||
		parallel.Results[2].Split == nil || parallel.Results[2].Split.DecodeReplicas != 2 ||
		!reflect.DeepEqual(serial.Results, parallel.Results) {
		t.Fatalf("expected identical results in the requested policy order: %+v", parallel.Results)
	}
}

func TestTraceInputAndReportInvariants(t *testing.T) {
	var stdout, stderr bytes.Buffer
	path := filepath.Join("..", "..", "examples", "traffic.jsonl")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	requestCount := len(strings.Split(strings.TrimSpace(string(data)), "\n"))
	args := []string{"-trace", path, "-format", "json", "-policies", "balanced,round-robin", "-replicas", "3", "-splits", "0,1", "-parallel", "1"}
	if err := run(context.Background(), args, &stdout, &stderr); err != nil {
		t.Fatalf("run: %v; stderr: %s", err, stderr.String())
	}
	var result report
	if err := json.Unmarshal(stdout.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Source != "trace" || result.SchemaVersion != 1 || len(result.Results) != 4 {
		t.Fatalf("unexpected report metadata: %+v", result)
	}
	for _, r := range result.Results {
		if r.Requests != requestCount || r.ReusedTokens < 0 || r.ReusedTokens > r.PromptTokens || r.SLOMet < 0 || r.SLOMet > r.Requests {
			t.Fatalf("inconsistent counts: %+v", r)
		}
		if r.TTFT.P50 > r.TTFT.P95 || r.TTFT.P95 > r.TTFT.P99 || r.EndToEnd.P50 > r.EndToEnd.P95 || r.EndToEnd.P95 > r.EndToEnd.P99 || r.TTFT.P95 > r.EndToEnd.P95 {
			t.Fatalf("inconsistent percentiles: %+v", r)
		}
	}
}

func TestInvalidCLIOptionsProduceErrorsWithoutReports(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"unknown policy", []string{"-policies", "not-a-policy"}, "unknown policy"},
		{"duplicate policy", []string{"-policies", "balanced,balanced"}, "specified twice"},
		{"duplicate split", []string{"-splits", "0,0"}, "specified twice"},
		{"invalid output", []string{"-format", "xml"}, "format must be"},
		{"invalid parallel", []string{"-parallel", "0"}, "parallel must be"},
		{"invalid active KV capacity", []string{"-active-kv-tokens", "-1"}, "active KV token capacity"},
		{"invalid TPOT target", []string{"-tpot-slo-us", "-1"}, "TPOT target"},
		{"trace conflict", []string{"-trace", "unused.jsonl", "-seed", "2"}, "cannot be combined"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			err := run(context.Background(), tc.args, &stdout, &stderr)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("got %v, want error containing %q", err, tc.want)
			}
			if stdout.Len() != 0 {
				t.Fatalf("invalid command emitted report: %s", stdout.String())
			}
		})
	}
}

func TestActiveKVReportFromCLI(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "traffic.jsonl")
	data := []byte("{\"arrival_us\":0,\"tenant\":\"demo\",\"prefix_blocks\":[],\"prompt_tokens\":4,\"output_tokens\":1}\n{\"arrival_us\":0,\"tenant\":\"demo\",\"prefix_blocks\":[],\"prompt_tokens\":4,\"output_tokens\":1}\n")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	args := []string{"-trace", path, "-replicas", "1", "-batch", "2", "-prefill-budget", "8",
		"-active-kv-tokens", "5", "-policies", "round-robin"}
	var stdout, stderr bytes.Buffer
	if err := run(context.Background(), append(args, "-format", "json"), &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	var result report
	if err := json.Unmarshal(stdout.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Config.ActiveKVTokens != 5 || len(result.Results) != 1 ||
		result.Results[0].ActiveKV.PeakTokensPerReplica != 5 ||
		result.Results[0].ActiveKV.BlockedAdmissionSteps == 0 {
		t.Fatalf("missing active KV report: %+v", result)
	}
	stdout.Reset()
	if err := run(context.Background(), append(args, "-format", "table"), &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stdout.String(), "Active KV reservations") || !strings.Contains(stdout.String(), "MEMORY-BLOCKED STEPS") {
		t.Fatalf("missing active KV table: %s", stdout.String())
	}
}

func TestTokenSpacingReportFromCLI(t *testing.T) {
	path := filepath.Join("..", "..", "examples", "token-spacing.jsonl")
	args := []string{"-trace", path, "-replicas", "1", "-batch", "2", "-prefill-budget", "4",
		"-prefill-rate", "1000000", "-step-overhead-us", "1", "-decode-step-us", "5",
		"-policies", "round-robin", "-tpot-slo-us", "7"}
	var stdout, stderr bytes.Buffer
	if err := run(context.Background(), append(args, "-format", "json"), &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	var result report
	if err := json.Unmarshal(stdout.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Config.TPOTTargetUS != 7 || len(result.Results) != 1 || result.Results[0].SLOMet != 1 ||
		result.Results[0].TokenSpacing == nil || result.Results[0].TokenSpacing.TPOT.P95 != 8 ||
		result.Results[0].TokenSpacing.WorstGap.P95 != 10 {
		t.Fatalf("incorrect streaming report: %+v", result)
	}
	stdout.Reset()
	if err := run(context.Background(), append(args, "-format", "table"), &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stdout.String(), "P95 TPOT") || !strings.Contains(stdout.String(), "P95 WORST TOKEN GAP") {
		t.Fatalf("missing output pacing table: %s", stdout.String())
	}
}

func TestKVBackfillCLI(t *testing.T) {
	path := filepath.Join("..", "..", "examples", "kv-backfill.jsonl")
	args := []string{"-trace", path, "-replicas", "1", "-batch", "4", "-prefill-budget", "8",
		"-prefill-rate", "1000000", "-step-overhead-us", "1", "-decode-step-us", "5", "-cache-blocks", "0",
		"-active-kv-tokens", "8", "-kv-bypass-limit", "1", "-policies", "round-robin"}
	var stdout, stderr bytes.Buffer
	if err := run(context.Background(), append(args, "-format", "json"), &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	var result report
	if err := json.Unmarshal(stdout.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if result.Config.KVBypassLimit != 1 || len(result.Results) != 1 ||
		result.Results[0].ActiveKV.BackfilledAdmissions != 1 ||
		result.Results[0].ActiveKV.MaxStageOvertakes != 1 || result.Results[0].SimulatedUS != 36 {
		t.Fatalf("invalid JSON backfill results: %+v", result)
	}
	stdout.Reset()
	if err := run(context.Background(), append(args, "-format", "table"), &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stdout.String(), "BACKFILLED") || !strings.Contains(stdout.String(), "MAX OVERTAKES") {
		t.Fatalf("table missing fairness metrics: %s", stdout.String())
	}
}

func TestTraceRejectsDirectoriesAndChecksOpenedFileSize(t *testing.T) {
	var stdout, stderr bytes.Buffer
	dir := t.TempDir()
	for _, sweep := range []bool{false, true} {
		args := []string{"-trace", dir, "-format", "json", "-policies", "round-robin"}
		if sweep {
			args = append(args, "-sweep-batches", "1,2")
		}
		err := run(context.Background(), args, &stdout, &stderr)
		if err == nil || !strings.Contains(err.Error(), "trace must be a regular file") || stdout.Len() != 0 {
			t.Fatalf("sweep=%t: expected regular-file rejection, got %v; report=%s", sweep, err, stdout.String())
		}
	}
	path := filepath.Join(dir, "trace.jsonl")
	if err := os.WriteFile(path, []byte("not JSON\n"), 0600); err != nil {
		t.Fatal(err)
	}
	requests, err := readFile(context.Background(), path, 4, workload.TraceLimits{Bytes: 3})
	if err == nil || !strings.Contains(err.Error(), "3 encoded-byte limit") || requests != nil {
		t.Fatalf("oversized regular file should fail before JSON parsing: requests=%v, err=%v", requests, err)
	}
	data := []byte("{\"arrival_us\":0,\"tenant\":\"demo\",\"prompt_tokens\":4,\"output_tokens\":1}\n")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	requests, err = readFile(context.Background(), path, 4, workload.TraceLimits{Bytes: int64(len(data))})
	if err != nil || len(requests) != 1 {
		t.Fatalf("valid trace at exact encoded-byte limit rejected: requests=%v, err=%v", requests, err)
	}
}
