package sim

import (
	"context"
	"math"
	"math/rand"
	"sort"
	"testing"
)

// This oracle deliberately does not use the event heap, replica queues,
// routing implementation, or production percentile/metrics functions.
// With one active request per worker, no cache and round-robin routing,
// each stage is a serial resource: start = max(arrival, resource free).
// The same recurrence applies to a single prefill worker, FIFO fabric and
// single decode worker, even when propagation overlaps later transmissions.
func TestReplayAgainstSerialStageOracle(t *testing.T) {
	rng := rand.New(rand.NewSource(20261227))
	for trial := 0; trial < 128; trial++ {
		for _, split := range []bool{false, true} {
			c := smallConfig()
			c.Replicas = 1 + rng.Intn(4)
			c.CacheBlocks = 0
			c.ActiveKVTokens = 64
			c.KVBypassLimit = rng.Intn(3)
			c.PrefillBudget = 1 + rng.Intn(12)
			c.PrefillPerSecond = int64(300_000 + rng.Intn(2_700_001))
			c.StepOverheadUS = int64(rng.Intn(5))
			c.DecodeStepUS = int64(1 + rng.Intn(9))
			c.TTFTTargetUS = int64(1 + rng.Intn(200))
			c.E2ETargetUS = int64(1 + rng.Intn(400))
			c.TPOTTargetUS = int64(rng.Intn(14))
			if split {
				c.Replicas, c.PrefillReplicas = 2, 1
				c.KVBytesPerToken = int64(1 + rng.Intn(17))
				c.FabricMiBPerSec = int64(1 + rng.Intn(8))
				c.FabricLatencyUS = int64(rng.Intn(21))
			}

			requests := make([]Request, 1+rng.Intn(40))
			at := int64(rng.Intn(200))
			for i := range requests {
				if i != 0 {
					at += int64(rng.Intn(21))
					if rng.Intn(5) == 0 {
						at += int64(100 + rng.Intn(500))
					}
				}
				requests[i] = Request{At: at, Prompt: 1 + rng.Intn(30), Output: 1 + rng.Intn(10)}
			}
			// Explicitly include traces with exclusively single-token outputs.
			if trial%9 == 0 {
				for i := range requests {
					requests[i].Output = 1
				}
			}
			result, err := Replay(context.Background(), c, requests, RoundRobin)
			if err != nil {
				t.Fatalf("trial=%d split=%t: %v", trial, split, err)
			}
			validateSerialStageOracle(t, trial, split, c, requests, result)
		}
	}
}

// Use sorting and integer rank independently of production percentiles.
func oraclePercentiles(samples []int64) Percentiles {
	sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
	q := func(p int) int64 {
		// Find the smallest observed rank at or above the target fraction.
		for i, v := range samples {
			if (i+1)*100 >= p*len(samples) {
				return v
			}
		}
		panic("empty oracle percentile")
	}
	return Percentiles{P50: q(50), P95: q(95), P99: q(99)}
}

func validateSerialStageOracle(t *testing.T, trial int, split bool, c Config, requests []Request, got Result) {
	t.Helper()
	var ttft, e2e, queue, pacing []int64
	var preQueue, linkQueue, linkTime, decodeQueue []int64
	free := make([]int64, c.Replicas)
	var wireFree, lastFinish, preBusy, decodeBusy, wireBusy, iterations int64
	var prompt, output, peakPrefill, peakFull int64
	var slo int
	for i, r := range requests {
		prompt += int64(r.Prompt)
		output += int64(r.Output)
		peakPrefill = max(peakPrefill, int64(r.Prompt))
		peakFull = max(peakFull, int64(r.Prompt+r.Output))

		// Integer prefill billing: each whole chunk pays the fixed
		// overhead plus its own ceiling-rounded compute time; the
		// remainder is a separate chunk if present.
		full := int64(r.Prompt / c.PrefillBudget)
		tail := int64(r.Prompt % c.PrefillBudget)
		chunkDuration := func(tokens int64) int64 {
			x := tokens * 1_000_000
			t := x / c.PrefillPerSecond
			if x%c.PrefillPerSecond != 0 {
				t++
			}
			return c.StepOverheadUS + t
		}
		prefillDuration := full * chunkDuration(int64(c.PrefillBudget))
		iterations += full
		if tail != 0 {
			prefillDuration += chunkDuration(tail)
			iterations++
		}
		tokenPeriod := c.StepOverheadUS + c.DecodeStepUS
		decodeDuration := int64(r.Output) * tokenPeriod
		iterations += int64(r.Output)
		preBusy += prefillDuration
		decodeBusy += decodeDuration

		preID, decodeID := i%c.Replicas, i%c.Replicas
		if split {
			preID, decodeID = 0, 1
		}
		begin := max(r.At, free[preID])
		queued := begin - r.At
		prefilled := begin + prefillDuration
		firstDecode := prefilled
		if split {
			free[preID] = prefilled
			preQueue = append(preQueue, queued)

			wireStart := max(wireFree, prefilled)
			wireWait := wireStart - prefilled
			queued += wireWait
			wireDuration := int64(math.Ceil(float64(r.Prompt)*float64(c.KVBytesPerToken)*1_000_000 /
				float64(c.FabricMiBPerSec*(1<<20))))
			wireFree = wireStart + wireDuration
			received := wireFree + c.FabricLatencyUS
			wireBusy += wireDuration
			linkQueue = append(linkQueue, wireWait)
			linkTime = append(linkTime, received-wireStart)
			firstDecode = max(received, free[decodeID])
			decodeWait := firstDecode - received
			queued += decodeWait
			decodeQueue = append(decodeQueue, decodeWait)
		}
		finish := firstDecode + decodeDuration
		free[decodeID] = finish
		lastFinish = max(lastFinish, finish)
		first := firstDecode + tokenPeriod - r.At
		latency := finish - r.At
		ttft = append(ttft, first)
		e2e = append(e2e, latency)
		queue = append(queue, queued)
		if r.Output > 1 {
			pacing = append(pacing, tokenPeriod)
		}
		if first <= c.TTFTTargetUS && latency <= c.E2ETargetUS &&
			(c.TPOTTargetUS == 0 || r.Output == 1 || tokenPeriod <= c.TPOTTargetUS) {
			slo++
		}
	}

	elapsed := lastFinish - requests[0].At
	if got.Requests != len(requests) || got.PromptTokens != prompt || got.OutputTokens != output ||
		got.ReusedTokens != 0 || got.Evictions != 0 || got.RouteCacheLookups != 0 ||
		got.Iterations != iterations || got.SimulatedUS != elapsed || got.SLOMet != slo ||
		got.TTFT != oraclePercentiles(ttft) || got.EndToEnd != oraclePercentiles(e2e) ||
		got.Queue != oraclePercentiles(queue) {
		t.Fatalf("trial=%d split=%t: serial timing/token oracle mismatch: %+v", trial, split, got)
	}
	near := func(a, b float64) bool {
		return math.Abs(a-b) <= 1e-10*max(1.0, math.Abs(b))
	}
	if !near(got.Goodput, float64(slo)*1_000_000/float64(elapsed)) ||
		!near(got.SLOPercent, 100*float64(slo)/float64(len(requests))) ||
		!near(got.ReplicaBusyPct, 100*float64(preBusy+decodeBusy)/float64(elapsed*int64(c.Replicas))) {
		t.Fatalf("trial=%d split=%t: serial utilization/SLO oracle mismatch: %+v", trial, split, got)
	}
	if got.ActiveKV.CapacityTokensPerReplica != c.ActiveKVTokens ||
		got.ActiveKV.PeakTokensPerReplica != peakFull ||
		got.ActiveKV.BlockedAdmissionSteps != 0 || got.ActiveKV.BlockedReplicaUS != 0 ||
		got.ActiveKV.MaxStageOvertakes != 0 || got.ActiveKV.BackfilledAdmissions != 0 {
		t.Fatalf("trial=%d split=%t: serial KV oracle mismatch: %+v", trial, split, got.ActiveKV)
	}
	if len(pacing) == 0 {
		if got.TokenSpacing != nil {
			t.Fatalf("trial=%d split=%t: unexpected outputs with intervals", trial, split)
		}
	} else if expected := oraclePercentiles(pacing); got.TokenSpacing == nil ||
		got.TokenSpacing.Requests != len(pacing) || got.TokenSpacing.TPOT != expected || got.TokenSpacing.WorstGap != expected {
		t.Fatalf("trial=%d split=%t: serial output-spacing oracle mismatch: %+v", trial, split, got.TokenSpacing)
	}
	if split {
		s := got.Split
		if s == nil || s.PrefillReplicas != 1 || s.DecodeReplicas != 1 ||
			s.KVBytes != uint64(prompt*c.KVBytesPerToken) ||
			s.PrefillQueue != oraclePercentiles(preQueue) || s.FabricQueue != oraclePercentiles(linkQueue) ||
			s.Transfer != oraclePercentiles(linkTime) || s.DecodeQueue != oraclePercentiles(decodeQueue) ||
			!near(s.PrefillBusyPct, 100*float64(preBusy)/float64(elapsed)) ||
			!near(s.FabricBusyPct, 100*float64(wireBusy)/float64(elapsed)) ||
			!near(s.DecodeBusyPct, 100*float64(decodeBusy)/float64(elapsed)) ||
			got.ActiveKV.PeakPrefillTokens != peakPrefill || got.ActiveKV.PeakDecodeTokens != peakFull {
			t.Fatalf("trial=%d: split-stage oracle mismatch: %+v, KV %+v", trial, s, got.ActiveKV)
		}
	} else if got.Split != nil || got.ActiveKV.PeakPrefillTokens != 0 || got.ActiveKV.PeakDecodeTokens != 0 {
		t.Fatalf("trial=%d: colocated replay emitted split measurements", trial)
	}
}
