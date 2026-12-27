// Package replayapi exposes bounded, local-first simulator replays over HTTP.
package replayapi

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"reflect"
	"strings"
	"time"
	"unicode/utf8"

	"prefill-lab/internal/experiment"
	"prefill-lab/internal/sim"
	"prefill-lab/internal/workload"
)

const (
	MaxBodyBytes   = 2 * 1024 * 1024
	MaxRequests    = 1024
	MaxPrefixEntries = 65_536
	MaxReplayTokens = 1_000_000
	MaxReplicas    = 16
	MaxBatch       = 128
	MaxCacheBlocks = 8192
	MaxConfigurations = 8
	MaxSweepScenarios = 32
)

type Handler struct {
	tokenHash [sha256.Size]byte
	slots     chan struct{}
	timeout   time.Duration
}

// New requires an operator-supplied bearer token; there is no anonymous mode.
// This handler is a building block for a trusted local integration, not a
// multi-tenant public internet service.
func New(token string, concurrent int, timeout time.Duration) (*Handler, error) {
	if len(token) < 32 || len(token) > 256 {
		return nil, fmt.Errorf("API token must contain 32 to 256 visible ASCII characters")
	}
	for _, c := range token {
		if c < 33 || c > 126 {
			return nil, fmt.Errorf("API token must contain visible ASCII characters without whitespace")
		}
	}
	if concurrent < 1 || concurrent > 4 || timeout <= 0 || timeout > 30*time.Second {
		return nil, fmt.Errorf("invalid replay concurrency or deadline")
	}
	return &Handler{tokenHash: sha256.Sum256([]byte(token)), slots: make(chan struct{}, concurrent), timeout: timeout}, nil
}

type apiError struct {
	Status int
	Code   string
	Detail string
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	// The response shape contains bounded simulator metrics only.
	_ = json.NewEncoder(w).Encode(value)
}

func fail(w http.ResponseWriter, status int, code, detail string) {
	writeJSON(w, status, map[string]string{"error": code, "detail": detail})
}

func (h *Handler) authorized(r *http.Request) bool {
	values := r.Header.Values("Authorization")
	if len(values) != 1 || !strings.HasPrefix(values[0], "Bearer ") {
		return false
	}
	got := sha256.Sum256([]byte(strings.TrimPrefix(values[0], "Bearer ")))
	return subtle.ConstantTimeCompare(got[:], h.tokenHash[:]) == 1
}

type replayRequest struct {
	Config sim.Config
	Configurations []sim.Config
	Trace  []sim.Request
	Policies []sim.Policy
	Expected string
}

type replayResponse struct {
	SchemaVersion int          `json:"schema_version"`
	Model         string       `json:"model"`
	Config        sim.Config   `json:"config"`
	Fingerprint   string       `json:"replay_input_sha256"`
	HashScope     string       `json:"replay_input_hash_scope"`
	Results       []sim.Result `json:"results"`
}

type sweepResponse struct {
	SchemaVersion int                   `json:"schema_version"`
	Model         string                `json:"model"`
	Kind          string                `json:"kind"`
	Fingerprint   string                `json:"replay_input_sha256"`
	HashScope     string                `json:"replay_input_hash_scope"`
	Objectives    []string              `json:"pareto_objectives"`
	Scenarios     []experiment.Scenario `json:"scenarios"`
	Frontier      []int                 `json:"frontier_ids"`
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if workbench(w,r){return}
	if r.URL.Path == "/healthz" && r.Method == http.MethodGet && r.URL.RawQuery == "" {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		return
	}
	isSweep := r.URL.Path == "/v1/sweep"
	isTwin := r.URL.Path == "/v1/twin"
	isCalibration := r.URL.Path == "/v1/calibrate"
	if r.URL.Path != "/v1/replay" && !isSweep && !isTwin && !isCalibration {
		fail(w, http.StatusNotFound, "not_found", "use POST /v1/replay, /v1/sweep, /v1/twin or /v1/calibrate")
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", http.MethodPost)
		fail(w, http.StatusMethodNotAllowed, "method_not_allowed", "use POST")
		return
	}
	if !h.authorized(r) {
		w.Header().Set("WWW-Authenticate", "Bearer")
		fail(w, http.StatusUnauthorized, "unauthorized", "bearer token required")
		return
	}
	if r.URL.RawQuery != "" {
		fail(w, http.StatusBadRequest, "invalid_request", "query parameters are not supported")
		return
	}
	media, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || media != "application/json" || r.Header.Get("Content-Encoding") != "" {
		fail(w, http.StatusUnsupportedMediaType, "unsupported_media_type", "send uncompressed application/json")
		return
	}
	if r.ContentLength > MaxBodyBytes {
		fail(w, http.StatusRequestEntityTooLarge, "body_too_large", "request body exceeds 2 MiB")
		return
	}
	// Admit before reading or allocating the body. No unbounded waiting queue.
	select {
	case h.slots <- struct{}{}:
		defer func() { <-h.slots }()
	default:
		w.Header().Set("Retry-After", "1")
		fail(w, http.StatusTooManyRequests, "busy", "replay capacity is occupied; retry later")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), h.timeout)
	defer cancel()
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxBodyBytes))
	if err != nil {
		var oversized *http.MaxBytesError
		if errors.As(err, &oversized) {
			fail(w, http.StatusRequestEntityTooLarge, "body_too_large", "request body exceeds 2 MiB")
		} else {
			fail(w, http.StatusBadRequest, "invalid_request", "request body could not be read")
		}
		return
	}
	if isTwin {
		serveTwin(ctx, w, body)
		return
	}
	if isCalibration {
		serveCalibration(ctx, w, body)
		return
	}
	req, problem := parse(ctx, body, isSweep)
	if ctx.Err() != nil {
		fail(w, http.StatusGatewayTimeout, "replay_cancelled", "request deadline or cancellation reached")
		return
	}
	if problem != nil {
		fail(w, problem.Status, problem.Code, problem.Detail)
		return
	}
	hash, err := workload.ReplayFingerprint(ctx, req.Config.BlockTokens, req.Trace)
	if err != nil {
		fail(w, http.StatusGatewayTimeout, "replay_cancelled", "request deadline or cancellation reached")
		return
	}
	if req.Expected != "" && hash != req.Expected {
		fail(w, http.StatusConflict, "fingerprint_mismatch", "replay input does not match expected SHA-256")
		return
	}
	// All configurations and policies replay independently in caller order.
	// One slot and one deadline cover the entire experiment, with no queue.
	results := make([]experiment.Scenario, 0, len(req.Configurations)*len(req.Policies))
	for _, config := range req.Configurations {
		for _, policy := range req.Policies {
			result, err := sim.Replay(ctx, config, req.Trace, policy)
			if err != nil {
				if ctx.Err() != nil {
					fail(w, http.StatusGatewayTimeout, "replay_cancelled", "request deadline or cancellation reached")
				} else {
					fail(w, http.StatusInternalServerError, "replay_failed", "simulator could not complete the request")
				}
				return
			}
			results = append(results, experiment.Scenario{ID: len(results)+1, Config: config, Result: result})
		}
	}
	if ctx.Err() != nil {
		fail(w, http.StatusGatewayTimeout, "replay_cancelled", "request deadline or cancellation reached")
		return
	}
	if isSweep {
		frontier := experiment.ParetoFrontier(results)
		if ctx.Err() != nil {
			fail(w, http.StatusGatewayTimeout, "replay_cancelled", "request deadline or cancellation reached")
			return
		}
		writeJSON(w, http.StatusOK, sweepResponse{
			SchemaVersion: 1, Model: "virtual_clock_simulation", Kind: "configuration_sweep",
			Fingerprint: hash, HashScope: workload.ReplayHashScope, Scenarios: results,
			Frontier: frontier, Objectives: experiment.Objectives(results),
		})
		return
	}
	out := replayResponse{
		SchemaVersion: 1, Model: "virtual_clock_simulation", Config: req.Config,
		Fingerprint: hash, HashScope: workload.ReplayHashScope,
		Results: make([]sim.Result, 0, len(results)),
	}
	for _, scenario := range results {
		out.Results = append(out.Results, scenario.Result)
	}
	writeJSON(w, http.StatusOK, out)
}

// strictObject retains values as raw JSON, avoiding silent Go decoder
// duplicate-key overwrites and case-insensitive struct matching.
func strictObject(data []byte, allowed map[string]bool) (map[string]json.RawMessage, error) {
	if !utf8.Valid(data) {
		return nil, fmt.Errorf("object must use valid UTF-8")
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	start, err := dec.Token()
	if err != nil || start != json.Delim('{') {
		return nil, fmt.Errorf("expected JSON object")
	}
	out := make(map[string]json.RawMessage)
	for dec.More() {
		key, err := dec.Token()
		name, ok := key.(string)
		if err != nil || !ok || !allowed[name] || out[name] != nil {
			return nil, fmt.Errorf("unknown or duplicate field")
		}
		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil || bytes.Equal(raw, []byte("null")) {
			return nil, fmt.Errorf("invalid value or null")
		}
		out[name] = raw
	}
	if _, err := dec.Token(); err != nil {
		return nil, fmt.Errorf("invalid object")
	}
	if dec.Decode(new(json.RawMessage)) != io.EOF {
		return nil, fmt.Errorf("expected exactly one JSON object")
	}
	return out, nil
}

func parse(ctx context.Context, body []byte, isSweep bool) (replayRequest, *apiError) {
	allowedFields := map[string]bool{
		"trace": true, "config": true, "policies": true, "expected_replay_sha256": true,
	}
	if isSweep {
		allowedFields["configurations"] = true
	}
	fields, err := strictObject(body, allowedFields)
	if err != nil {
		return replayRequest{}, &apiError{http.StatusUnprocessableEntity, "invalid_request", "expected one JSON object with a trace array and supported fields"}
	}
	return parseFields(ctx, fields, isSweep, true)
}

func parseFields(ctx context.Context, fields map[string]json.RawMessage, isSweep, checkBaseKV bool) (replayRequest, *apiError) {
	req := replayRequest{Config: sim.DefaultConfig(), Policies: sim.Policies()}
	bad := func(code, detail string) (replayRequest, *apiError) {
		return replayRequest{}, &apiError{http.StatusUnprocessableEntity, code, detail}
	}
	if fields["trace"] == nil {
		return bad("invalid_request", "expected one JSON object with a trace array and supported fields")
	}
	var err error
	if raw := fields["config"]; raw != nil {
		allowed := make(map[string]bool)
		typ := reflect.TypeOf(req.Config)
		for i := range typ.NumField() {
			allowed[strings.Split(typ.Field(i).Tag.Get("json"), ",")[0]] = true
		}
		if _, err := strictObject(raw, allowed); err != nil || json.Unmarshal(raw, &req.Config) != nil {
			return bad("invalid_config", "config must use documented numeric fields, without duplicates or nulls")
		}
	}
	if req.Config.Validate() != nil {
		return bad("invalid_config", "simulator configuration out of range or inconsistent")
	}
	if req.Config.Replicas > MaxReplicas || req.Config.BatchSize > MaxBatch || req.Config.CacheBlocks > MaxCacheBlocks {
		return bad("config_limit", "service limits: 16 replicas, batch 128, 8192 cache blocks per replica")
	}
	if raw := fields["policies"]; raw != nil {
		var policies []sim.Policy
		if json.Unmarshal(raw, &policies) != nil || len(policies) < 1 || len(policies) > 4 {
			return bad("invalid_policies", "choose one to four unique routing policies")
		}
		req.Policies = policies
		seen := make(map[sim.Policy]bool)
		for _, p := range req.Policies {
			if !p.Valid() || seen[p] {
				return bad("invalid_policies", "choose one to four unique routing policies")
			}
			seen[p] = true
		}
	}
	if raw := fields["expected_replay_sha256"]; raw != nil {
		if json.Unmarshal(raw, &req.Expected) != nil {
			return bad("invalid_fingerprint", "expected SHA-256 must be a 64-character hexadecimal string")
		}
		req.Expected, err = workload.NormalizeExpectedFingerprint(req.Expected)
		if err != nil {
			return bad("invalid_fingerprint", "expected SHA-256 must be a 64-character hexadecimal string")
		}
	}
	req.Configurations = []sim.Config{req.Config}
	if isSweep {
		var issue *apiError
		req.Configurations, issue = parseConfigurations(fields["configurations"], req.Config)
		if issue != nil {
			return replayRequest{}, issue
		}
		if len(req.Configurations)*len(req.Policies) > MaxSweepScenarios {
			return bad("sweep_limit", "at most 32 configuration-policy scenarios")
		}
	}
	// Keep trace records as raw bytes rather than decoding and re-encoding
	// tenant strings. The existing JSONL compiler performs strict Unicode,
	// field and ordering validation and interns per-tenant prefixes.
	dec := json.NewDecoder(bytes.NewReader(fields["trace"]))
	start, err := dec.Token()
	if err != nil || start != json.Delim('[') {
		return bad("invalid_trace", "trace must be a nonempty array of JSONL-compatible records")
	}
	var jsonl bytes.Buffer
	count := 0
	for dec.More() {
		if ctx.Err() != nil {
			return bad("invalid_trace", "request cancelled")
		}
		if count >= MaxRequests {
			return bad("trace_limit", "at most 1024 trace records")
		}
		var raw json.RawMessage
		if dec.Decode(&raw) != nil || json.Compact(&jsonl, raw) != nil {
			return bad("invalid_trace", "malformed trace record")
		}
		jsonl.WriteByte('\n')
		count++
	}
	if _, err := dec.Token(); err != nil || count == 0 {
		return bad("invalid_trace", "trace must be nonempty")
	}
	req.Trace, err = workload.ReadLimited(ctx, &jsonl, req.Config.BlockTokens, workload.TraceLimits{
		Requests: MaxRequests, PrefixBlocks: MaxPrefixEntries, Bytes: MaxBodyBytes,
	})
	if err != nil {
		return bad("invalid_trace", "invalid record, ordering, tenant identity, or trace input limit")
	}
	// A request can have many output tokens, so request count alone is not
	// a computation bound. Sum a conservative token-work upper budget.
	budget := int64(MaxReplayTokens / (len(req.Policies)*len(req.Configurations)))
	var tokens int64
	for _, r := range req.Trace {
		n := int64(r.Prompt) + int64(r.Output)
		if checkBaseKV {
			// Sweeps can override stage capacities and topology. Validate
			// every effective candidate rather than the unused base only.
			for _,cfg:=range req.Configurations{
				if cfg.CheckActiveKV(r.Prompt,r.Output)!=nil{
					return bad("invalid_trace","a request exceeds an effective stage active KV capacity")
				}
			}
		}
		tokens += n
		if tokens > budget {
			return bad("work_limit", "combined prompt/output tokens across all scenarios exceed one million")
		}
	}
	return req, nil
}

func parseConfigurations(raw json.RawMessage, base sim.Config) ([]sim.Config, *apiError) {
	bad := func(code, detail string) ([]sim.Config, *apiError) {
		return nil, &apiError{http.StatusUnprocessableEntity, code, detail}
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	start, err := dec.Token()
	if err != nil || start != json.Delim('[') {
		return bad("invalid_configurations", "sweep requires a nonempty configurations array")
	}
	allowed := map[string]bool{
		"batch_size": true, "prefill_tokens_per_step": true, "mixed_prefill_tokens_per_step":true,
		"kv_bypass_limit": true, "kv_fit_routing":true, "prefill_replicas": true,
		"active_kv_tokens_per_replica":true,"prefill_active_kv_tokens_per_replica":true,"decode_active_kv_tokens_per_replica":true,
	}
	var configs []sim.Config
	seen := make(map[sim.Config]bool)
	for dec.More() {
		if len(configs) >= MaxConfigurations {
			return bad("sweep_limit", "at most 8 configurations")
		}
		var overrides json.RawMessage
		if dec.Decode(&overrides) != nil {
			return bad("invalid_configurations", "invalid configuration object")
		}
		cfg := base
		if _, err := strictObject(overrides, allowed); err != nil || json.Unmarshal(overrides, &cfg) != nil {
			return bad("invalid_configurations", "sweep overrides may only change batch size, prefill budget/split or active KV capacities/backfill")
		}
		if cfg.Validate() != nil || cfg.BatchSize > MaxBatch {
			return bad("invalid_configurations", "configuration override out of range or inconsistent")
		}
		if seen[cfg] {
			return bad("duplicate_configuration", "each effective scenario configuration must be distinct")
		}
		seen[cfg] = true
		configs = append(configs, cfg)
	}
	if _, err := dec.Token(); err != nil || len(configs) == 0 {
		return bad("invalid_configurations", "sweep requires a nonempty configurations array")
	}
	return configs, nil
}
