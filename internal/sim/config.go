// Package sim replays inference requests against a fleet of model replicas.
package sim

import (
	"fmt"
	"slices"
)

type Request struct {
	At     int64
	Blocks []uint64
	Prompt int
	Output int
}

type Config struct {
	Replicas         int   `json:"replicas"`
	PrefillReplicas  int   `json:"prefill_replicas,omitempty"`
	BatchSize        int   `json:"batch_size"`
	CacheBlocks      int   `json:"cache_blocks_per_replica"`
	ActiveKVTokens   int64 `json:"active_kv_tokens_per_replica"`
	PrefillKVTokens  int64 `json:"prefill_active_kv_tokens_per_replica,omitempty"`
	DecodeKVTokens   int64 `json:"decode_active_kv_tokens_per_replica,omitempty"`
	KVBypassLimit    int   `json:"kv_bypass_limit"`
	KVFitRouting     int   `json:"kv_fit_routing,omitempty"`
	BlockTokens      int   `json:"block_tokens"`
	PrefillBudget    int   `json:"prefill_tokens_per_step"`
	MixedPrefillBudget int `json:"mixed_prefill_tokens_per_step,omitempty"`
	PrefillPerSecond int64 `json:"prefill_tokens_per_second"`
	StepOverheadUS   int64 `json:"step_overhead_us"`
	DecodeStepUS     int64 `json:"decode_step_us"`
	TTFTTargetUS     int64 `json:"ttft_target_us"`
	E2ETargetUS      int64 `json:"e2e_target_us"`
	TPOTTargetUS     int64 `json:"tpot_target_us"`
	WorstGapTargetUS int64 `json:"worst_gap_target_us,omitempty"`
	KVBytesPerToken  int64 `json:"kv_bytes_per_token"`
	FabricMiBPerSec  int64 `json:"fabric_mib_per_second"`
	FabricLatencyUS  int64 `json:"fabric_latency_us"`
}

func DefaultConfig() Config {
	return Config{
		Replicas: 8, BatchSize: 24, CacheBlocks: 4096, BlockTokens: 16,
		PrefillBudget: 768, PrefillPerSecond: 24_000,
		StepOverheadUS: 250, DecodeStepUS: 1000,
		TTFTTargetUS: 250_000, E2ETargetUS: 3_000_000,
		KVBytesPerToken: 128 * 1024, FabricMiBPerSec: 25_000, FabricLatencyUS: 10,
	}
}

func (c Config) Validate() error {
	for _, field := range []struct {
		name       string
		value, max int64
		minimum    int64
	}{
		{"replicas", int64(c.Replicas), 256, 1},
		{"batch size", int64(c.BatchSize), 1024, 1},
		{"cache blocks per replica", int64(c.CacheBlocks), 1_048_576, 0},
		{"active KV token capacity per replica", c.ActiveKVTokens, 1 << 40, 0},
		{"prefill active KV override per replica", c.PrefillKVTokens, 1 << 40, 0},
		{"decode active KV override per replica", c.DecodeKVTokens, 1 << 40, 0},
		{"KV bypass limit", int64(c.KVBypassLimit), 1024, 0},
		{"KV fit routing (0 off, 1 on)", int64(c.KVFitRouting), 1, 0},
		{"block tokens", int64(c.BlockTokens), 4096, 1},
		{"prefill budget", int64(c.PrefillBudget), 1_048_576, 1},
		{"mixed prefill budget (0 inherits)", int64(c.MixedPrefillBudget), int64(c.PrefillBudget), 0},
		{"prefill tokens per second", c.PrefillPerSecond, 1_000_000_000, 1},
		{"step overhead (µs)", c.StepOverheadUS, 1_000_000_000, 0},
		{"decode step duration (µs)", c.DecodeStepUS, 1_000_000_000, 1},
		{"TTFT target (µs)", c.TTFTTargetUS, 1_000_000_000, 1},
		{"end-to-end target (µs)", c.E2ETargetUS, 1_000_000_000, 1},
		{"TPOT target (µs; zero disables)", c.TPOTTargetUS, 1_000_000_000, 0},
		{"worst inter-token gap target (µs; zero disables)", c.WorstGapTargetUS, 1_000_000_000, 0},
	} {
		if field.value < field.minimum || field.value > field.max {
			return fmt.Errorf("%s must be between %d and %d", field.name, field.minimum, field.max)
		}
	}
	if c.PrefillReplicas == 0 && (c.PrefillKVTokens > 0 || c.DecodeKVTokens > 0) {
		return fmt.Errorf("stage-specific KV capacity requires split serving")
	}
	if c.KVBypassLimit > 0 && c.ActiveKVTokens == 0 && c.PrefillKVTokens == 0 && c.DecodeKVTokens == 0 {
		return fmt.Errorf("KV bypass limit requires a positive active KV token capacity")
	}
	if c.PrefillReplicas < 0 || c.PrefillReplicas >= c.Replicas {
		return fmt.Errorf("prefill replicas must be zero or leave at least one decode replica")
	}
	if c.PrefillReplicas > 0 {
		if c.KVBytesPerToken < 1 || c.KVBytesPerToken > 1_048_576 {
			return fmt.Errorf("KV bytes per token must be between 1 and 1048576")
		}
		if c.FabricMiBPerSec < 1 || c.FabricMiBPerSec > 1_000_000 {
			return fmt.Errorf("fabric throughput must be between 1 and 1000000 MiB/s")
		}
		if c.FabricLatencyUS < 0 || c.FabricLatencyUS > 1_000_000_000 {
			return fmt.Errorf("fabric latency must be between 0 and 1000000000 µs")
		}
	}
	return nil
}

// Zero stage overrides inherit the common per-replica limit. A zero
// effective capacity disables the limit, not actual GPU-memory accounting.
func (c Config) EffectivePrefillKVTokens() int64 {
	if c.PrefillKVTokens > 0 { return c.PrefillKVTokens }
	return c.ActiveKVTokens
}
func (c Config) EffectiveDecodeKVTokens() int64 {
	if c.DecodeKVTokens > 0 { return c.DecodeKVTokens }
	return c.ActiveKVTokens
}
func (c Config) kvCapacity(s stage) int64 {
	switch s {
	case prefillOnly: return c.EffectivePrefillKVTokens()
	case decodeOnly: return c.EffectiveDecodeKVTokens()
	default: return c.ActiveKVTokens
	}
}

// CheckActiveKV validates that a request can fit an empty replica at each
// required stage. Prefill-only reserves prompt KV; decode/colocated reserves
// prompt plus the known output length. Prefix reuse does not reduce these
// conservative active reservations.
func (c Config) CheckActiveKV(prompt,output int) error {
	if c.PrefillReplicas > 0 && (c.PrefillKVTokens>0||c.DecodeKVTokens>0) {
		if cap:=c.EffectivePrefillKVTokens();cap>0&&int64(prompt)>cap{
			return fmt.Errorf("requires %d prefill active KV tokens but capacity is %d",prompt,cap)
		}
		if cap:=c.EffectiveDecodeKVTokens();cap>0&&int64(prompt)+int64(output)>cap{
			return fmt.Errorf("requires %d decode active KV tokens but capacity is %d",int64(prompt)+int64(output),cap)
		}
		return nil
	}
	if c.ActiveKVTokens>0&&int64(prompt)+int64(output)>c.ActiveKVTokens{
		return fmt.Errorf("requires %d active KV tokens but capacity is %d",int64(prompt)+int64(output),c.ActiveKVTokens)
	}
	return nil
}

type Policy string

const (
	RoundRobin Policy = "round-robin"
	LeastWork  Policy = "least-work"
	CacheFirst Policy = "cache-first"
	Balanced   Policy = "balanced"
)

func Policies() []Policy {
	return []Policy{RoundRobin, LeastWork, CacheFirst, Balanced}
}

func (p Policy) Valid() bool {
	return slices.Contains(Policies(), p)
}

const (
	MaxPromptTokens = 1_048_576
	MaxOutputTokens = 65_536
)
