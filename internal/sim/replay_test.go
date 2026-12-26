package sim

import (
	"context"
	"strings"
	"testing"
)

func smallConfig() Config {
	return Config{
		Replicas: 1, BatchSize: 1, CacheBlocks: 2, BlockTokens: 4,
		PrefillBudget: 4, PrefillPerSecond: 1_000_000, StepOverheadUS: 1, DecodeStepUS: 5,
		TTFTTargetUS: 12, E2ETargetUS: 20,
	}
}

func TestReplayCountsPrefillReuseAndSLO(t *testing.T) {
	requests := []Request{
		{At: 0, Blocks: []uint64{1, 2}, Prompt: 8, Output: 2},
		{At: 22, Blocks: []uint64{1, 2}, Prompt: 8, Output: 1},
	}
	result, err := Replay(context.Background(), smallConfig(), requests, Balanced)
	if err != nil {
		t.Fatal(err)
	}
	if result.ReusedTokens != 7 || result.PromptTokens != 16 || result.OutputTokens != 3 {
		t.Fatalf("wrong token totals: %+v", result)
	}
	if result.TTFT != (Percentiles{P50: 8, P95: 16, P99: 16}) ||
		result.EndToEnd.P95 != 22 || result.SLOMet != 1 || result.SimulatedUS != 30 {
		t.Fatalf("wrong latency or SLO: %+v", result)
	}
}

func TestReplayBatchesEqualTimeArrivals(t *testing.T) {
	config := smallConfig()
	config.BatchSize = 2
	requests := []Request{{Prompt: 4, Output: 1}, {Prompt: 4, Output: 1}}
	result, err := Replay(context.Background(), config, requests, RoundRobin)
	if err != nil {
		t.Fatal(err)
	}
	if result.Queue.P95 != 0 || result.Iterations != 3 || result.TTFT.P50 != 15 || result.TTFT.P95 != 21 {
		t.Fatalf("wrong batch timing: %+v", result)
	}
}

func TestCacheCompletionBecomesVisibleAtArrivalTime(t *testing.T) {
	config := smallConfig()
	config.BatchSize = 2
	requests := []Request{
		{At: 0, Blocks: []uint64{1, 2}, Prompt: 8, Output: 2},
		{At: 10, Blocks: []uint64{1, 2}, Prompt: 8, Output: 1},
	}
	result, err := Replay(context.Background(), config, requests, Balanced)
	if err != nil {
		t.Fatal(err)
	}
	if result.ReusedTokens != 7 || result.Queue.P95 != 0 {
		t.Fatalf("arrival at prefill completion should see the published prefix: %+v", result)
	}
}

func TestCacheFirstAndBalancedTreatHotReplicaDifferently(t *testing.T) {
	config := smallConfig()
	f := fleet{config: config, policy: CacheFirst, workers: make([]replica, 2)}
	f.workers[0].cache.capacity = 2
	f.workers[0].cache.store([]uint64{1, 2})
	f.workers[0].prefillDebt = 100
	request := Request{Blocks: []uint64{1, 2}, Prompt: 8, Output: 1}
	if f.pick(request) != &f.workers[0] {
		t.Fatal("cache-first should prefer the hot replica")
	}
	f.policy = Balanced
	if f.pick(request) != &f.workers[1] {
		t.Fatal("balanced should prefer the idle replica when the queue erases the cache savings")
	}
}

func TestPrefixCacheEvictsAndStopsAtGaps(t *testing.T) {
	cache := prefixCache{capacity: 2}
	cache.store([]uint64{1, 2, 3})
	if cache.match([]uint64{1, 2, 3}) != 2 || cache.match([]uint64{9, 2}) != 0 {
		t.Fatal("cache should retain a contiguous leading prefix")
	}
	cache.store([]uint64{4})
	if cache.match([]uint64{1, 2}) != 1 || cache.evictions != 1 {
		t.Fatal("cache should evict the least recently used block")
	}
}

func TestSplitAddsFabricContentionAndDecodeWait(t *testing.T) {
	config := smallConfig()
	config.Replicas, config.PrefillReplicas = 2, 1
	config.BatchSize, config.PrefillBudget = 2, 8
	config.KVBytesPerToken, config.FabricMiBPerSec, config.FabricLatencyUS = 1, 1, 7
	requests := []Request{{Prompt: 4, Output: 1}, {Prompt: 4, Output: 1}}
	result, err := Replay(context.Background(), config, requests, Balanced)
	if err != nil {
		t.Fatal(err)
	}
	s := result.Split
	if s == nil || s.KVBytes != 8 || s.PrefillQueue.P95 != 0 || s.FabricQueue.P95 != 4 ||
		s.Transfer.P95 != 11 || s.DecodeQueue.P95 != 2 {
		t.Fatalf("wrong split stage timings: %+v", s)
	}
	if result.TTFT.P50 != 26 || result.TTFT.P95 != 32 || result.Queue.P95 != 6 ||
		result.SimulatedUS != 32 || s.FabricBusyPct != 25 || s.DecodeBusyPct != 37.5 {
		t.Fatalf("wrong split aggregate metrics: %+v, %+v", result, s)
	}
}

func TestSplitTransfersFullKVWhenPrefillReusesTokens(t *testing.T) {
	config := smallConfig()
	config.Replicas, config.PrefillReplicas = 2, 1
	config.KVBytesPerToken, config.FabricMiBPerSec = 16, 1024
	requests := []Request{
		{At: 0, Blocks: []uint64{1, 2}, Prompt: 8, Output: 1},
		{At: 10, Blocks: []uint64{1, 2}, Prompt: 8, Output: 1},
	}
	result, err := Replay(context.Background(), config, requests, CacheFirst)
	if err != nil {
		t.Fatal(err)
	}
	if result.ReusedTokens != 7 || result.Split.KVBytes != 256 || result.TTFT.P50 != 13 || result.TTFT.P95 != 17 {
		t.Fatalf("wrong split cache accounting: %+v, %+v", result, result.Split)
	}
}

func TestActiveKVCapacityLimitsConcurrentAdmission(t *testing.T) {
	config := smallConfig()
	config.BatchSize, config.PrefillBudget, config.CacheBlocks = 2, 8, 0
	requests := []Request{{Prompt: 4, Output: 1}, {Prompt: 4, Output: 1}}
	unlimited, err := Replay(context.Background(), config, requests, RoundRobin)
	if err != nil {
		t.Fatal(err)
	}
	if unlimited.EndToEnd.P95 != 15 || unlimited.Queue.P95 != 0 ||
		unlimited.ActiveKV.PeakTokensPerReplica != 10 || unlimited.ActiveKV.BlockedAdmissionSteps != 0 {
		t.Fatalf("unexpected unlimited replay: %+v", unlimited)
	}
	config.ActiveKVTokens = 5
	limited, err := Replay(context.Background(), config, requests, RoundRobin)
	if err != nil {
		t.Fatal(err)
	}
	if limited.Requests != 2 || limited.EndToEnd.P95 != 22 || limited.Queue.P95 != 11 ||
		limited.ActiveKV.CapacityTokensPerReplica != 5 || limited.ActiveKV.PeakTokensPerReplica != 5 ||
		limited.ActiveKV.BlockedAdmissionSteps != 2 || limited.ActiveKV.BlockedReplicaUS != 11 {
		t.Fatalf("unexpected memory-limited replay: %+v", limited)
	}
}

func TestActiveKVCapacitySplitReleasesPrefillReservation(t *testing.T) {
	config := smallConfig()
	config.Replicas, config.PrefillReplicas = 2, 1
	config.BatchSize, config.PrefillBudget = 2, 8
	config.ActiveKVTokens = 8
	config.KVBytesPerToken, config.FabricMiBPerSec, config.FabricLatencyUS = 1, 1, 7
	requests := []Request{{Prompt: 4, Output: 3}, {Prompt: 4, Output: 3}, {At: 60, Prompt: 4, Output: 3}}
	result, err := Replay(context.Background(), config, requests, Balanced)
	if err != nil {
		t.Fatal(err)
	}
	if result.Requests != 3 || result.Split.KVBytes != 12 ||
		result.ActiveKV.PeakPrefillTokens != 8 || result.ActiveKV.PeakDecodeTokens != 7 ||
		result.ActiveKV.PeakTokensPerReplica != 8 || result.ActiveKV.BlockedAdmissionSteps == 0 ||
		result.Split.DecodeQueue.P95 == 0 {
		t.Fatalf("unexpected split reservations or backpressure: %+v", result)
	}
}

func TestActiveKVCapacityRejectsImpossibleTrace(t *testing.T) {
	config := smallConfig()
	config.ActiveKVTokens = 4
	requests := []Request{{Prompt: 4, Output: 1}}
	for _, split := range []int{0, 1} {
		config.Replicas, config.PrefillReplicas = 2, split
		config.KVBytesPerToken, config.FabricMiBPerSec = 1, 1
		_, err := Replay(context.Background(), config, requests, Balanced)
		if err == nil || !strings.Contains(err.Error(), "requires 5 active KV tokens but capacity is 4") {
			t.Fatalf("split=%d: expected capacity error, got %v", split, err)
		}
	}
	config.ActiveKVTokens = -1
	if config.Validate() == nil {
		t.Fatal("negative capacity must be rejected")
	}
}

func TestActiveKVCapacityDoesNotDiscountCachedPrefix(t *testing.T) {
	config := smallConfig()
	config.ActiveKVTokens = 10
	requests := []Request{
		{Blocks: []uint64{1, 2}, Prompt: 8, Output: 2},
		{At: 22, Blocks: []uint64{1, 2}, Prompt: 8, Output: 2},
	}
	result, err := Replay(context.Background(), config, requests, CacheFirst)
	if err != nil {
		t.Fatal(err)
	}
	if result.ReusedTokens != 7 || result.ActiveKV.PeakTokensPerReplica != 10 ||
		result.ActiveKV.BlockedAdmissionSteps != 0 || result.Requests != 2 {
		t.Fatalf("reservation should remain conservative when prefill compute is reused: %+v", result)
	}
}

func TestTokenSpacingCapturesMixedPrefillStallAndOptionalSLO(t *testing.T) {
	config := smallConfig()
	config.BatchSize = 2
	config.TTFTTargetUS, config.E2ETargetUS = 100, 100
	requests := []Request{{Prompt: 4, Output: 3}, {At: 11, Prompt: 4, Output: 1}}
	result, err := Replay(context.Background(), config, requests, RoundRobin)
	if err != nil {
		t.Fatal(err)
	}
	spacing := result.TokenSpacing
	// Request one emits at 11us, 21us and 27us: a prefill makes
	// its second token slower than the normal 6us decode iteration.
	if spacing == nil || spacing.Requests != 1 || spacing.TPOT != (Percentiles{8, 8, 8}) ||
		spacing.WorstGap != (Percentiles{10, 10, 10}) || result.SLOMet != 2 {
		t.Fatalf("unexpected token spacing: %+v, result: %+v", spacing, result)
	}
	config.TPOTTargetUS = 7
	stricter, err := Replay(context.Background(), config, requests, RoundRobin)
	if err != nil {
		t.Fatal(err)
	}
	if stricter.SLOMet != 1 || stricter.TokenSpacing == nil || stricter.TokenSpacing.Requests != 1 ||
		*stricter.TokenSpacing != *spacing || stricter.TTFT != result.TTFT || stricter.EndToEnd != result.EndToEnd {
		t.Fatalf("target should only change SLO accounting; got %+v", stricter)
	}
}

func TestTokenSpacingRoundsUpAndDoesNotInventSingleTokenIntervals(t *testing.T) {
	config := smallConfig()
	config.BatchSize = 2
	requests := []Request{{Prompt: 4, Output: 4}, {At: 11, Prompt: 4, Output: 1}}
	result, err := Replay(context.Background(), config, requests, RoundRobin)
	if err != nil {
		t.Fatal(err)
	}
	// First request emits at 11, 21, 27, 33: ceil(22/3)=8us.
	if result.TokenSpacing == nil || result.TokenSpacing.TPOT.P95 != 8 || result.TokenSpacing.WorstGap.P95 != 10 {
		t.Fatalf("wrong rounded TPOT: %+v", result.TokenSpacing)
	}
	config.TPOTTargetUS = 1
	single, err := Replay(context.Background(), config, []Request{{Prompt: 4, Output: 1}}, RoundRobin)
	if err != nil {
		t.Fatal(err)
	}
	if single.TokenSpacing != nil || single.SLOMet != 1 {
		t.Fatalf("one-token output has no measurable interval: %+v", single)
	}
}

func TestSplitTokenSpacingExcludesPrefillAndTransfer(t *testing.T) {
	config := smallConfig()
	config.Replicas, config.PrefillReplicas = 2, 1
	config.KVBytesPerToken, config.FabricMiBPerSec, config.FabricLatencyUS = 1, 1, 7
	result, err := Replay(context.Background(), config, []Request{{Prompt: 4, Output: 3}}, Balanced)
	if err != nil {
		t.Fatal(err)
	}
	if result.TokenSpacing == nil || result.TokenSpacing.Requests != 1 ||
		result.TokenSpacing.TPOT.P95 != 6 || result.TokenSpacing.WorstGap.P95 != 6 ||
		result.TTFT.P95 != 22 || result.EndToEnd.P95 != 34 {
		t.Fatalf("wrong split token spacing: %+v", result)
	}
}
