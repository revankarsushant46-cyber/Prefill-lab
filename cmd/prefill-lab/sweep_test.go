package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"prefill-lab/internal/sim"
)

func TestParetoKeepsTradeoffsAndExactTies(t *testing.T) {
	result := func(ttft, e2e, tpot, elapsed int64, slo int) sim.Result {
		return sim.Result{
			TTFT: sim.Percentiles{P95: ttft}, EndToEnd: sim.Percentiles{P95: e2e},
			SimulatedUS: elapsed, SLOMet: slo,
			TokenSpacing: &sim.TokenSpacingResult{TPOT: sim.Percentiles{P95: tpot}},
		}
	}
	scenarios := []sweepScenario{
		{ID: 1, Result: result(10, 100, 5, 100, 9)},
		{ID: 2, Result: result(10, 100, 5, 200, 18)},
		{ID: 3, Result: result(11, 100, 5, 100, 8)},
		{ID: 4, Result: result(9, 110, 5, 100, 7)},
	}
	if got := paretoFrontier(scenarios); !reflect.DeepEqual(got, []int{1, 2, 4}) ||
		scenarios[2].DominatedBy != 1 || scenarios[2].Pareto {
		t.Fatalf("incorrect frontier or witness: %v %+v", got, scenarios)
	}
	scenarios = append(scenarios, sweepScenario{ID: 5, Result: result(10, 100, 4, 100, 9)})
	if got := paretoFrontier(scenarios); !reflect.DeepEqual(got, []int{4, 5}) ||
		scenarios[0].DominatedBy != 5 || scenarios[1].DominatedBy != 5 {
		t.Fatalf("TPOT objective should remove slower ties: %v %+v", got, scenarios)
	}
}

func TestCompareGoodputDoesNotOverflowOrUseRoundedFloat(t *testing.T) {
	a := sim.Result{SLOMet: 2_000_000, SimulatedUS: math.MaxInt64 - 1}
	b := sim.Result{SLOMet: 2_000_000, SimulatedUS: math.MaxInt64}
	if compareGoodput(a, b) != 1 || compareGoodput(b, a) != -1 || compareGoodput(a, a) != 0 {
		t.Fatal("incorrect rational ordering for overflowing 64-bit cross products")
	}
	a = sim.Result{SLOMet: 999_999, SimulatedUS: 1_000_000_000}
	b = sim.Result{SLOMet: 1_999_998, SimulatedUS: 2_000_000_000}
	if compareGoodput(a, b) != 0 {
		t.Fatal("equivalent fractions should tie")
	}
	if dominates(a, b) || dominates(b, a) {
		t.Fatal("identical objective values should both remain Pareto")
	}
}

func TestReplayFingerprintIncludesOrderingAndBlockSemantics(t *testing.T) {
	ctx := context.Background()
	a := sim.Request{At: 0, Prompt: 4, Output: 1, Blocks: []uint64{1, 2}}
	b := sim.Request{At: 0, Prompt: 6, Output: 2, Blocks: []uint64{3}}
	hash := func(blocks int, requests []sim.Request) string {
		t.Helper()
		got, err := replayFingerprint(ctx, blocks, requests)
		if err != nil || len(got) != 64 {
			t.Fatalf("fingerprint %q: %v", got, err)
		}
		return got
	}
	initial := hash(1, []sim.Request{a, b})
	if initial != hash(1, []sim.Request{a, b}) ||
		initial == hash(1, []sim.Request{b, a}) ||
		initial == hash(2, []sim.Request{a, b}) {
		t.Fatal("fingerprint not sensitive to ordered input or block semantics")
	}
	a.Blocks = []uint64{2, 1}
	if initial == hash(1, []sim.Request{a, b}) {
		t.Fatal("fingerprint ignored prefix block order")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := replayFingerprint(canceled, 1, []sim.Request{a}); err == nil {
		t.Fatal("fingerprint ignored cancellation")
	}
}

func TestSweepAnalyticFixtureAndDeterminism(t *testing.T) {
	path := filepath.Join("..", "..", "examples", "kv-capacity.jsonl")
	args := []string{"-trace", path, "-replicas", "1", "-sweep-batches", "1,2", "-prefill-budget", "8",
		"-prefill-rate", "1000000", "-step-overhead-us", "1", "-decode-step-us", "5",
		"-cache-blocks", "0", "-policies", "round-robin,balanced"}
	runReport := func(parallel string) sweepReport {
		t.Helper()
		var stdout, stderr bytes.Buffer
		cmd := append(append([]string{}, args...), "-format", "json", "-parallel", parallel)
		if err := run(context.Background(), cmd, &stdout, &stderr); err != nil {
			t.Fatalf("run: %v; stderr: %s", err, stderr.String())
		}
		var r sweepReport
		if err := json.Unmarshal(stdout.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		return r
	}
	serial, parallel := runReport("1"), runReport("2")
	if serial.Kind != "configuration_sweep" || serial.SchemaVersion != 1 || len(serial.Scenarios) != 4 ||
		serial.Scenarios[0].Config.BatchSize != 1 || serial.Scenarios[2].Config.BatchSize != 2 ||
		serial.Scenarios[0].Result.EndToEnd.P95 != 22 || serial.Scenarios[2].Result.EndToEnd.P95 != 15 ||
		!reflect.DeepEqual(serial.Frontier, []int{3, 4}) || serial.Scenarios[0].DominatedBy != 3 ||
		len(serial.Objectives) != 3 || !serial.Scenarios[2].Pareto || len(serial.TraceSHA256) != 64 ||
		serial.TraceSHA256 != parallel.TraceSHA256 || !reflect.DeepEqual(serial.Scenarios, parallel.Scenarios) {
		t.Fatalf("unexpected analytic results: %+v", serial)
	}
	var stdout, stderr bytes.Buffer
	if err := run(context.Background(), append(append([]string{}, args...), "-format", "table"), &stdout, &stderr); err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{"Configuration sweep: 4 scenarios, 2 Pareto choices", "PARETO", "no (#3)", "N/A", serial.TraceSHA256} {
		if !strings.Contains(stdout.String(), expected) {
			t.Fatalf("table missing %q: %s", expected, stdout.String())
		}
	}
}

func TestSweepAllAxesAndValidation(t *testing.T) {
	var stdout, stderr bytes.Buffer
	args := []string{"-requests", "4", "-replicas", "2", "-splits", "0,1", "-policies", "balanced",
		"-active-kv-tokens", "2000000", "-sweep-batches", "2,3", "-sweep-prefill-budgets", "32,64",
		"-sweep-kv-bypass-limits", "0,1", "-format", "json", "-parallel", "2"}
	if err := run(context.Background(), args, &stdout, &stderr); err != nil {
		t.Fatalf("run: %v, stderr %s", err, stderr.String())
	}
	var report sweepReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if report.Source != "synthetic" || report.Synthetic == nil || len(report.Scenarios) != 16 ||
		report.Scenarios[0].Config.PrefillReplicas != 0 || report.Scenarios[1].Config.PrefillReplicas != 1 ||
		report.Scenarios[2].Config.KVBypassLimit != 1 || report.Scenarios[4].Config.PrefillBudget != 64 ||
		report.Scenarios[8].Config.BatchSize != 3 || len(report.Frontier) == 0 {
		t.Fatalf("incorrect grid ordering or metadata: %+v", report)
	}

	many := make([]string, 17)
	for i := range many {
		many[i] = fmt.Sprint(i + 1)
	}
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"-sweep-batches", ""}, "invalid integer"},
		{[]string{"-sweep-batches", "1,1"}, "specified twice"},
		{[]string{"-sweep-batches", "0"}, "batch size must"},
		{[]string{"-sweep-batches", "1,2", "-batch", "2"}, "cannot be combined"},
		{[]string{"-sweep-kv-bypass-limits", "0,1"}, "requires a positive active KV"},
		{[]string{"-sweep-batches", strings.Join(many, ",")}, "maximum is 64"},
		{[]string{"-sweep-batches", "1", "-parallel", "9"}, "sweep parallel must"},
		{[]string{"-sweep-batches", "1", "-requests", "2000001"}, "request-replay limit"},
	} {
		t.Run(strings.Join(tc.args, "_"), func(t *testing.T) {
			var out, errOut bytes.Buffer
			err := run(context.Background(), append([]string{"-requests", "4"}, tc.args...), &out, &errOut)
			if err == nil || !strings.Contains(err.Error(), tc.want) || out.Len() != 0 {
				t.Fatalf("want %q error and no report; got %v %s", tc.want, err, out.String())
			}
		})
	}
	grid := sweepGrid{count: 64}
	if grid.validateWorkload(31_250) != nil || grid.validateWorkload(31_251) == nil {
		t.Fatal("request-replay bound must allow the exact limit and reject excess")
	}
}

func TestSweepRecordedTraceLimitIsAppliedDuringRead(t *testing.T) {
	// 16 split choices * four policies = the maximum grid size. The
	// normalized replay cap allows 31,250 requests. The first excess row
	// must fail on the request cap rather than parsing its broken JSON.
	path := filepath.Join(t.TempDir(), "oversize.jsonl")
	const row = `{"arrival_us":0,"tenant":"x","prompt_tokens":16,"output_tokens":1}` + "\n"
	if err := os.WriteFile(path, []byte(strings.Repeat(row, 31_250)+"broken JSON\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var out, errOut bytes.Buffer
	err := run(context.Background(), []string{
		"-trace", path, "-replicas", "16", "-splits", "0,1,2,3,4,5,6,7,8,9,10,11,12,13,14,15",
		"-sweep-batches", "1", "-format", "json",
	}, &out, &errOut)
	if err == nil || !strings.Contains(err.Error(), "trace line 31251: trace exceeds the 31250 request limit") || out.Len() != 0 {
		t.Fatalf("want early request-limit rejection and no report; got %v %s", err, out.String())
	}
}

func TestReplayFingerprintCLIProvenanceAndGate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "trace.jsonl")
	const original = `{"arrival_us":0,"tenant":"a","prefix_blocks":[99],"prompt_tokens":4,"output_tokens":1}` + "\n" +
		`{"arrival_us":0,"tenant":"a","prefix_blocks":[99],"prompt_tokens":4,"output_tokens":2}` + "\n"
	if err := os.WriteFile(path, []byte(original), 0600); err != nil {
		t.Fatal(err)
	}
	args := []string{
		"-trace", path, "-replicas", "1", "-block-tokens", "4",
		"-prefill-budget", "8", "-policies", "round-robin",
	}
	runCLI := func(extra ...string) (string, error) {
		t.Helper()
		var out, errOut bytes.Buffer
		err := run(context.Background(), append(append([]string{}, args...), extra...), &out, &errOut)
		return out.String(), err
	}
	parseReport := func(extra ...string) report {
		t.Helper()
		output, err := runCLI(append([]string{"-format", "json"}, extra...)...)
		if err != nil {
			t.Fatal(err)
		}
		var r report
		if err := json.Unmarshal([]byte(output), &r); err != nil {
			t.Fatal(err)
		}
		return r
	}
	legacy, err := runCLI("-format", "json")
	if err != nil || strings.Contains(legacy, "replay_input_sha256") || strings.Contains(legacy, "replay_input_hash_scope") {
		t.Fatalf("ordinary report without opt-in changed: %v %s", err, legacy)
	}
	table, err := runCLI("-fingerprint")
	if err != nil {
		t.Fatal(err)
	}
	baseline := parseReport("-fingerprint")
	if len(baseline.TraceSHA256) != 64 || baseline.HashScope != replayHashScope ||
		!strings.Contains(table, "Replay input SHA-256: "+baseline.TraceSHA256) {
		t.Fatalf("missing fingerprint in ordinary report: %+v %s", baseline, table)
	}

	// Change only textual serialization. The parsed replay input is identical.
	rewritten := strings.ReplaceAll(original, `"tenant":"a"`, `"tenant" : "a"`)
	if err := os.WriteFile(path, []byte(rewritten), 0600); err != nil {
		t.Fatal(err)
	}
	expected := strings.ToUpper(baseline.TraceSHA256)
	verified := parseReport("-expect-replay-sha256", expected, "-batch", "1")
	if verified.TraceSHA256 != baseline.TraceSHA256 || verified.Config.BatchSize != 1 {
		t.Fatalf("expected gate should verify replay identity, not model configuration: %+v", verified)
	}
	output, err := runCLI("-format", "json", "-sweep-batches", "1,2", "-expect-replay-sha256", expected)
	if err != nil {
		t.Fatal(err)
	}
	var grid sweepReport
	if err := json.Unmarshal([]byte(output), &grid); err != nil {
		t.Fatal(err)
	}
	if grid.TraceSHA256 != baseline.TraceSHA256 || grid.HashScope != baseline.HashScope {
		t.Fatal("sweep and ordinary mode must use the same fingerprint scope")
	}

	// Change compiled prefix sharing without changing arrivals or token counts.
	divergent := strings.Replace(rewritten, `"prefix_blocks":[99]`, `"prefix_blocks":[100]`, 1)
	if err := os.WriteFile(path, []byte(divergent), 0600); err != nil {
		t.Fatal(err)
	}
	changed := parseReport("-fingerprint")
	if changed.TraceSHA256 == baseline.TraceSHA256 {
		t.Fatal("fingerprint ignored changed prefix reuse")
	}
	for _, mode := range [][]string{nil, {"-sweep-batches", "1,2"}} {
		// The intentionally undersized active KV capacity would fail inside
		// Replay. The preflight fingerprint error must be encountered first.
		extra := append([]string{"-format", "json", "-expect-replay-sha256", expected, "-active-kv-tokens", "1"}, mode...)
		output, err := runCLI(extra...)
		if err == nil || !strings.Contains(err.Error(), "SHA-256 mismatch") || !strings.Contains(err.Error(), "no replay performed") || output != "" {
			t.Fatalf("mismatch should block all replays and reports: %v %s", err, output)
		}
	}
	for _, invalid := range []string{"", "abc", strings.Repeat("z", 64)} {
		var out, errOut bytes.Buffer
		err := run(context.Background(), []string{"-trace", filepath.Join(dir, "missing.jsonl"), "-expect-replay-sha256", invalid}, &out, &errOut)
		if err == nil || !strings.Contains(err.Error(), "64-character hexadecimal") || out.Len() != 0 {
			t.Fatalf("invalid expected hash must fail before loading: %v %s", err, out.String())
		}
	}
}
