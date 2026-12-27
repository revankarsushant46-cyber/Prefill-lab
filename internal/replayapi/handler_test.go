package replayapi

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const testToken = "test-only-nonsecret-prefill-api-key-0001"
const row = `{"arrival_us":0,"tenant":"demo-private","prefix_blocks":[],"prompt_tokens":4,"output_tokens":1}`
const fixture = `{"trace":[` + row + "," + row + `],"config":{"replicas":1,"batch_size":2,"prefill_tokens_per_step":8,"prefill_tokens_per_second":1000000,"step_overhead_us":1,"decode_step_us":5,"cache_blocks_per_replica":0},"policies":["round-robin","balanced"]}`

func makeHandler(t *testing.T) *Handler {
	t.Helper()
	h, err := New(testToken, 1, time.Second*5)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func request(body string) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/v1/replay", strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+testToken)
	r.Header.Set("Content-Type", "application/json")
	return r
}

func call(h *Handler, r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func code(t *testing.T, w *httptest.ResponseRecorder, status int, name string) {
	t.Helper()
	var msg map[string]string
	if w.Code != status || json.Unmarshal(w.Body.Bytes(), &msg) != nil || msg["error"] != name {
		t.Fatalf("want %d %s, got %d %s", status, name, w.Code, w.Body.String())
	}
	if w.Header().Get("Cache-Control") != "no-store" {
		t.Fatal("response must not be cached")
	}
}

func TestReplayEndpointAndFingerprintGate(t *testing.T) {
	h := makeHandler(t)
	w := call(h, request(fixture))
	if w.Code != http.StatusOK {
		t.Fatalf("replay: %d %s", w.Code, w.Body.String())
	}
	var got replayResponse
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.SchemaVersion != 1 || got.Model != "virtual_clock_simulation" ||
		len(got.Fingerprint) != 64 || got.Config.BatchSize != 2 || len(got.Results) != 2 ||
		got.Results[0].Policy != "round-robin" || got.Results[1].Policy != "balanced" ||
		got.Results[0].EndToEnd.P95 != 15 || got.Results[0].ActiveKV.PeakTokensPerReplica != 10 {
		t.Fatalf("analytic fixture mismatch: %+v", got)
	}
	if strings.Contains(w.Body.String(), "demo-private") {
		t.Fatal("response echoed raw tenant identity")
	}
	pinned := strings.TrimSuffix(fixture, "}") + `,"expected_replay_sha256":"` + strings.ToUpper(got.Fingerprint) + `"}`
	w = call(h, request(pinned))
	if w.Code != http.StatusOK {
		t.Fatalf("matching replay rejected: %d %s", w.Code, w.Body.String())
	}
	w = call(h, request(strings.Replace(pinned, strings.ToUpper(got.Fingerprint), strings.Repeat("0", 64), 1)))
	code(t, w, http.StatusConflict, "fingerprint_mismatch")
	if strings.Contains(w.Body.String(), "results") {
		t.Fatal("mismatched replay emitted metrics")
	}
	a := call(h, request(fixture))
	b := call(h, request(fixture))
	if !bytes.Equal(a.Body.Bytes(), b.Body.Bytes()) {
		t.Fatal("fresh replays differed")
	}
}

func TestStrictRequestValidation(t *testing.T) {
	h := makeHandler(t)
	cases := []struct{ body, errorCode string }{
		{`{"Trace":[]}`, "invalid_request"},
		{`{"trace":[`+row+`],"trace":[`+row+`]}`, "invalid_request"},
		{`{"trace":[`+row+`]} {}`, "invalid_request"},
		{`{"trace":[`+row+`],"config":{"Replicas":1}}`, "invalid_config"},
		{`{"trace":[`+row+`],"config":{"replicas":null}}`, "invalid_config"},
		{`{"trace":[`+row+`],"config":{"replicas":1,"replicas":2}}`, "invalid_config"},
		{`{"trace":[`+row+`],"config":{"replicas":17}}`, "config_limit"},
		{`{"trace":[`+row+`],"policies":["balanced","balanced"]}`, "invalid_policies"},
		{`{"trace":[`+row+`],"policies":[null]}`, "invalid_policies"},
		{`{"trace":[`+row+`],"expected_replay_sha256":""}`, "invalid_fingerprint"},
		{`{"trace":[]}`, "invalid_trace"},
		{`{"trace":[`+strings.Replace(row,"demo-private",`\ud800`,1)+`]}`, "invalid_trace"},
		{`{"trace":[`+row+`],"config":{"active_kv_tokens_per_replica":4}}`, "invalid_trace"},
		{`{"trace":[`+strings.Replace(row,`"prompt_tokens":4`,`"prompt_tokens":300000`,1)+`]}`, "work_limit"},
		{`{"trace":[`+strings.Repeat(row+",",MaxRequests)+row+`]}`, "trace_limit"},
	}
	for _, c := range cases {
		code(t, call(h, request(c.body)), http.StatusUnprocessableEntity, c.errorCode)
	}
}

type noRead struct{ t *testing.T }
func (n noRead) Read([]byte) (int, error) {
	n.t.Fatal("rejected request body was read")
	return 0, io.EOF
}
func (n noRead) Close() error { return nil }

func TestAdmissionBodyLimitAndCancellation(t *testing.T) {
	h := makeHandler(t)
	r := request(fixture)
	r.Header.Del("Authorization")
	r.Body = noRead{t}
	code(t, call(h, r), http.StatusUnauthorized, "unauthorized")
	r = request(fixture)
	r.Header.Set("Content-Encoding", "gzip")
	code(t, call(h, r), http.StatusUnsupportedMediaType, "unsupported_media_type")
	r = request(fixture)
	r.Body = noRead{t}
	h.slots <- struct{}{}
	code(t, call(h, r), http.StatusTooManyRequests, "busy")
	<-h.slots

	r = request(fixture)
	r.ContentLength = MaxBodyBytes + 1
	r.Body = noRead{t}
	code(t, call(h, r), http.StatusRequestEntityTooLarge, "body_too_large")
	r = request(strings.Repeat(" ", MaxBodyBytes+1))
	r.ContentLength = -1
	code(t, call(h, r), http.StatusRequestEntityTooLarge, "body_too_large")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	code(t, call(h, request(fixture).WithContext(ctx)), http.StatusGatewayTimeout, "replay_cancelled")
	if len(h.slots) != 0 {
		t.Fatal("rejected requests leaked admission slots")
	}
	if w := call(h, request(fixture)); w.Code != http.StatusOK {
		t.Fatalf("slot not reusable: %d %s", w.Code, w.Body)
	}
}

func TestMethodAndCredentialValidation(t *testing.T) {
	h := makeHandler(t)
	r := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	if w := call(h, r); w.Code != http.StatusOK {
		t.Fatal("health unavailable")
	}
	r = httptest.NewRequest(http.MethodGet, "/v1/replay", nil)
	code(t, call(h, r), http.StatusMethodNotAllowed, "method_not_allowed")
	for _, token := range []string{"", "short", strings.Repeat("x", 257), testToken+" "} {
		if _, err := New(token, 1, time.Second); err == nil {
			t.Fatal("invalid token accepted")
		}
	}
}

func sweepRequest(body string) *http.Request {
	r := request(body)
	r.URL.Path = "/v1/sweep"
	return r
}

func TestSweepFrontierAndLimits(t *testing.T) {
	h := makeHandler(t)
	input := strings.TrimSuffix(fixture, "}") + `,"configurations":[{"batch_size":1},{"batch_size":2}]}`
	w := call(h, sweepRequest(input))
	if w.Code != http.StatusOK {
		t.Fatalf("sweep: %d %s", w.Code, w.Body)
	}
	var got sweepResponse
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.Kind != "configuration_sweep" || got.Model != "virtual_clock_simulation" ||
		len(got.Fingerprint) != 64 || len(got.Scenarios) != 4 || len(got.Frontier) != 2 ||
		got.Frontier[0] != 3 || got.Frontier[1] != 4 || len(got.Objectives) != 3 {
		t.Fatalf("unexpected sweep: %+v", got)
	}
	if got.Scenarios[0].Result.EndToEnd.P95 != 22 ||
		got.Scenarios[2].Result.EndToEnd.P95 != 15 ||
		got.Scenarios[0].DominatedBy != 3 || got.Scenarios[1].DominatedBy != 3 {
		t.Fatalf("incorrect analytic frontier: %+v", got.Scenarios)
	}
	if got.Scenarios[0].Config.BatchSize != 1 || got.Scenarios[1].Result.Policy != "balanced" ||
		got.Scenarios[2].Config.BatchSize != 2 || got.Scenarios[2].Result.Policy != "round-robin" {
		t.Fatal("configuration or policy order changed")
	}
	bad := func(configurations string) string {
		return strings.TrimSuffix(fixture, "}") + `,"configurations":` + configurations + "}"
	}
	code(t, call(h, sweepRequest(fixture)), 422, "invalid_configurations")
	code(t, call(h, sweepRequest(bad("[]"))), 422, "invalid_configurations")
	code(t, call(h, sweepRequest(bad(`[{"block_tokens":4}]`))), 422, "invalid_configurations")
	code(t, call(h, sweepRequest(bad(`[{"batch_size":null}]`))), 422, "invalid_configurations")
	code(t, call(h, sweepRequest(bad(`[{"batch_size":129}]`))), 422, "invalid_configurations")
	code(t, call(h, sweepRequest(bad(`[{},{"batch_size":2}]`))), 422, "duplicate_configuration")
	code(t, call(h, sweepRequest(bad(`[{"batch_size":1},{"batch_size":2},{"batch_size":3},{"batch_size":4},{"batch_size":5},{"batch_size":6},{"batch_size":7},{"batch_size":8},{"batch_size":9}]`))), 422, "sweep_limit")
	work := `{"trace":[`+strings.Replace(row,`"prompt_tokens":4`,`"prompt_tokens":60000`,1)+`],"configurations":[{"batch_size":1},{"batch_size":2},{"batch_size":3},{"batch_size":4},{"batch_size":5}]}`
	code(t, call(h, sweepRequest(work)), 422, "work_limit")
	// Replay endpoint does not silently accept or discard sweep options.
	code(t, call(h, request(input)), 422, "invalid_request")
	mismatch := strings.TrimSuffix(input, "}") + `,"expected_replay_sha256":"` + strings.Repeat("0", 64) + `"}`
	code(t, call(h, sweepRequest(mismatch)), 409, "fingerprint_mismatch")
	h.slots <- struct{}{}
	code(t, call(h, sweepRequest(input)), 429, "busy")
	// Replay and sweep share the very same concurrency budget.
	code(t, call(h, request(fixture)), 429, "busy")
	<-h.slots
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	code(t, call(h, sweepRequest(input).WithContext(ctx)), 504, "replay_cancelled")
	if len(h.slots) != 0 {
		t.Fatal("sweep rejection leaked admission slot")
	}
}
