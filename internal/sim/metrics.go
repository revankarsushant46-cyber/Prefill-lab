package sim

import "slices"

type Percentiles struct {
	P50 int64 `json:"p50_us"`
	P95 int64 `json:"p95_us"`
	P99 int64 `json:"p99_us"`
}

type Result struct {
	Policy             Policy              `json:"policy"`
	Requests           int                 `json:"requests"`
	TTFT               Percentiles         `json:"ttft"`
	EndToEnd           Percentiles         `json:"end_to_end"`
	Queue              Percentiles         `json:"queue"`
	PromptTokens       int64               `json:"prompt_tokens"`
	ReusedTokens       int64               `json:"reused_prompt_tokens"`
	OutputTokens       int64               `json:"output_tokens"`
	CacheHitPercent    float64             `json:"prompt_tokens_reused_pct"`
	Evictions          int64               `json:"cache_evictions"`
	SLOMet             int                 `json:"slo_met"`
	SLOFailures        SLOFailureBreakdown `json:"slo_failures"`
	SLOPercent         float64             `json:"slo_met_pct"`
	Goodput            float64             `json:"slo_requests_per_second"`
	SimulatedUS        int64               `json:"simulated_us"`
	ReplicaBusyPct     float64             `json:"replica_busy_pct"`
	Iterations         int64               `json:"iterations"`
	MixedBatchSteps    int64               `json:"mixed_batch_steps,omitempty"`
	MixedPrefillLimitedSteps int64         `json:"mixed_prefill_limited_steps,omitempty"`
	RouteCacheLookups  int64               `json:"routing_cache_lookups"`
	ActiveKV           ActiveKVResult      `json:"active_kv"`
	TokenSpacing       *TokenSpacingResult `json:"token_spacing,omitempty"`
	Split              *SplitResult        `json:"split,omitempty"`
}

// SLOFailureBreakdown counts exact per-request violations. Individual
// criteria overlap, so use Any for distinct failed requests and Multiple
// for requests failing more than one criterion.
type SLOFailureBreakdown struct {
	Any       int            `json:"any"`
	TTFT      int            `json:"ttft"`
	EndToEnd  int            `json:"end_to_end"`
	TPOT      int            `json:"tpot"`
	WorstGap  int            `json:"worst_gap,omitempty"`
	Multiple  int            `json:"multiple"`
	Patterns  map[string]int `json:"patterns"`
}

func (b *SLOFailureBreakdown) record(c Config, ttft, e2e, tpot, worstGap int64, output int) bool {
	var mask uint8
	if ttft > c.TTFTTargetUS { b.TTFT++; mask |= 1 }
	if e2e > c.E2ETargetUS { b.EndToEnd++; mask |= 2 }
	if c.TPOTTargetUS > 0 && output > 1 && tpot > c.TPOTTargetUS { b.TPOT++; mask |= 4 }
	if c.WorstGapTargetUS > 0 && output > 1 && worstGap > c.WorstGapTargetUS { b.WorstGap++; mask |= 8 }
	if mask == 0 { return true }
	b.Any++
	if mask & (mask-1) != 0 { b.Multiple++ }
	if b.Patterns == nil { b.Patterns = make(map[string]int, 15) }
	names := [...]string{"", "ttft", "end_to_end", "ttft+end_to_end", "tpot", "ttft+tpot", "end_to_end+tpot", "ttft+end_to_end+tpot"}
	pattern := names[mask&7]
	if mask&8 != 0 {
		if pattern != "" { pattern += "+" }
		pattern += "worst_gap"
	}
	b.Patterns[pattern]++
	return false
}

// TokenSpacingResult summarizes per-request generation pacing. One-token
// outputs do not have an inter-token interval and are excluded.
type TokenSpacingResult struct {
	Requests   int         `json:"requests_with_intervals"`
	TPOT       Percentiles `json:"tpot"`
	WorstGap   Percentiles `json:"worst_inter_token_gap"`
}

// ActiveKVResult exposes reservations rather than actual GPU memory usage.
type ActiveKVResult struct {
	CapacityTokensPerReplica int64   `json:"capacity_tokens_per_replica"`
	PeakTokensPerReplica     int64   `json:"peak_reserved_tokens_per_replica"`
	PrefillCapacityTokensPerReplica int64 `json:"prefill_capacity_tokens_per_replica,omitempty"`
	DecodeCapacityTokensPerReplica int64 `json:"decode_capacity_tokens_per_replica,omitempty"`
	PeakPrefillTokens        int64   `json:"peak_prefill_reserved_tokens_per_replica,omitempty"`
	PeakDecodeTokens         int64   `json:"peak_decode_reserved_tokens_per_replica,omitempty"`
	BlockedAdmissionSteps    int64   `json:"memory_blocked_admission_steps"`
	BlockedPrefillAdmissionSteps int64 `json:"memory_blocked_prefill_admission_steps,omitempty"`
	BlockedDecodeAdmissionSteps int64 `json:"memory_blocked_decode_admission_steps,omitempty"`
	BlockedReplicaUS         float64 `json:"memory_blocked_replica_us"`
	BackfilledAdmissions     int64   `json:"backfilled_admissions"`
	MaxStageOvertakes        int     `json:"max_overtakes_per_request_stage"`
	FitReroutedIngress       int64   `json:"kv_fit_rerouted_ingress,omitempty"`
	FitReroutedDecode        int64   `json:"kv_fit_rerouted_decode,omitempty"`
}

type SplitResult struct {
	PrefillReplicas int         `json:"prefill_replicas"`
	DecodeReplicas  int         `json:"decode_replicas"`
	PrefillQueue    Percentiles `json:"prefill_queue"`
	FabricQueue     Percentiles `json:"fabric_queue"`
	Transfer        Percentiles `json:"kv_transfer"`
	DecodeQueue     Percentiles `json:"decode_queue"`
	KVBytes         uint64      `json:"kv_bytes_transferred"`
	PrefillBusyPct  float64     `json:"prefill_busy_pct"`
	FabricBusyPct   float64     `json:"fabric_busy_pct"`
	DecodeBusyPct   float64     `json:"decode_busy_pct"`
}

type splitMeasurements struct {
	result                              SplitResult
	prefillQueue, fabricQueue, transfer []int64
	decodeQueue                         []int64
	prefillBusyUS, fabricBusyUS         float64
}

type measurements struct {
	result           Result
	ttft, e2e, queue []int64
	tpot, worstGap   []int64
	replicaBusyUS    float64
	split            *splitMeasurements
}

func newMeasurements(policy Policy, count, spacingCount int, config Config) measurements {
	m := measurements{
		result:   Result{Policy: policy, SLOFailures: SLOFailureBreakdown{Patterns: make(map[string]int)}, ActiveKV: ActiveKVResult{CapacityTokensPerReplica: config.ActiveKVTokens}},
		ttft:     make([]int64, 0, count),
		e2e:      make([]int64, 0, count),
		queue:    make([]int64, 0, count),
		tpot:     make([]int64, 0, spacingCount),
		worstGap: make([]int64, 0, spacingCount),
	}
	if config.PrefillReplicas > 0 {
		m.result.ActiveKV.PrefillCapacityTokensPerReplica=config.EffectivePrefillKVTokens()
		m.result.ActiveKV.DecodeCapacityTokensPerReplica=config.EffectiveDecodeKVTokens()
		m.split = &splitMeasurements{
			result: SplitResult{
				PrefillReplicas: config.PrefillReplicas,
				DecodeReplicas:  config.Replicas - config.PrefillReplicas,
			},
			prefillQueue: make([]int64, 0, count),
			fabricQueue:  make([]int64, 0, count),
			transfer:     make([]int64, 0, count),
			decodeQueue:  make([]int64, 0, count),
		}
	}
	return m
}

func (m *measurements) summarize(elapsed int64, replicas int) Result {
	r := m.result
	r.Requests = len(m.e2e)
	r.TTFT, r.EndToEnd, r.Queue = percentiles(m.ttft), percentiles(m.e2e), percentiles(m.queue)
	if len(m.tpot) > 0 {
		r.TokenSpacing = &TokenSpacingResult{
			Requests: len(m.tpot),
			TPOT:     percentiles(m.tpot),
			WorstGap: percentiles(m.worstGap),
		}
	}
	r.CacheHitPercent = 100 * float64(r.ReusedTokens) / float64(r.PromptTokens)
	r.SLOPercent = 100 * float64(r.SLOMet) / float64(r.Requests)
	r.SimulatedUS = elapsed
	r.Goodput = float64(r.SLOMet) * 1_000_000 / float64(elapsed)
	r.ReplicaBusyPct = 100 * m.replicaBusyUS / (float64(elapsed) * float64(replicas))
	if s := m.split; s != nil {
		s.result.PrefillQueue = percentiles(s.prefillQueue)
		s.result.FabricQueue = percentiles(s.fabricQueue)
		s.result.Transfer = percentiles(s.transfer)
		s.result.DecodeQueue = percentiles(s.decodeQueue)
		s.result.PrefillBusyPct = 100 * s.prefillBusyUS / (float64(elapsed) * float64(s.result.PrefillReplicas))
		s.result.FabricBusyPct = 100 * s.fabricBusyUS / float64(elapsed)
		s.result.DecodeBusyPct = 100 * (m.replicaBusyUS - s.prefillBusyUS) / (float64(elapsed) * float64(s.result.DecodeReplicas))
		r.Split = &s.result
	}
	return r
}

func percentiles(values []int64) Percentiles {
	slices.Sort(values)
	rank := func(p int) int { return (p*len(values)+99)/100 - 1 }
	return Percentiles{P50: values[rank(50)], P95: values[rank(95)], P99: values[rank(99)]}
}
