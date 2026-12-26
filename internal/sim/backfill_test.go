package sim

import (
	"context"
	"testing"
)

func TestKVBackfillImprovesShortRequestQueueAtBoundedCost(t *testing.T) {
	config := smallConfig()
	config.BatchSize, config.PrefillBudget, config.CacheBlocks = 4, 8, 0
	config.ActiveKVTokens = 8
	requests := []Request{
		{Prompt: 3, Output: 3}, // 6 tokens reserved
		{Prompt: 5, Output: 1}, // 6 tokens, blocks the FIFO head
		{Prompt: 1, Output: 1}, // 2 tokens, fits alongside request one
		{Prompt: 1, Output: 1}, // another small request, must wait after one overtake
	}
	fifo, err := Replay(context.Background(), config, requests, RoundRobin)
	if err != nil {
		t.Fatal(err)
	}
	config.KVBypassLimit = 1
	backfill, err := Replay(context.Background(), config, requests, RoundRobin)
	if err != nil {
		t.Fatal(err)
	}
	// FIFO admission times: 0,22,22,35; with backfill: 0,23,0,23.
	// The long request's own completion goes from 22 to 23 µs.
	// All times are analytically derived from the virtual-clock model.
	if fifo.Queue != (Percentiles{22, 35, 35}) ||
		fifo.SimulatedUS != 43 || fifo.ActiveKV.BackfilledAdmissions != 0 {
		t.Fatalf("unexpected FIFO result: %+v", fifo)
	}
	if backfill.Queue != (Percentiles{0, 23, 23}) ||
		backfill.SimulatedUS != 36 || backfill.SLOMet != 1 ||
		backfill.ActiveKV.BackfilledAdmissions != 1 ||
		backfill.ActiveKV.MaxStageOvertakes != 1 ||
		backfill.ActiveKV.PeakTokensPerReplica != 8 ||
		backfill.Requests != len(requests) {
		t.Fatalf("unexpected backfill result: %+v", backfill)
	}
}

func TestKVBackfillTracksEverySkippedRequestAndPreservesOrder(t *testing.T) {
	f := fleet{config: Config{ActiveKVTokens: 10, KVBypassLimit: 2}}
	w := replica{
		kvReserved: 8,
		queue: []queuedRequest{
			{Request: Request{At: 1, Prompt: 5, Output: 1}},
			{Request: Request{At: 2, Prompt: 4, Output: 1}},
			{Request: Request{At: 3, Prompt: 1, Output: 1}},
			{Request: Request{At: 4, Prompt: 1, Output: 1}},
			{Request: Request{At: 5, Prompt: 1, Output: 1}},
		},
	}
	for _, wantAt := range []int64{3, 4} {
		got, ok := f.takeAdmissible(&w)
		if !ok || got.At != wantAt {
			t.Fatalf("oldest fitting request should win: got %+v", got)
		}
	}
	if len(w.queue) != 3 || w.queue[0].At != 1 || w.queue[1].At != 2 ||
		w.queue[2].At != 5 || w.queue[0].overtakes != 2 || w.queue[1].overtakes != 2 {
		t.Fatalf("queue order or fairness accounting changed: %+v", w.queue)
	}
	if _, ok := f.takeAdmissible(&w); ok {
		t.Fatal("exhausted head must prevent additional bypasses")
	}
	// Even if the head has credit, the next exhausted request is a
	// barrier: selecting beyond it would exceed its own overtake limit.
	w.queue[0].overtakes = 0
	if _, ok := f.takeAdmissible(&w); ok {
		t.Fatal("exhausted non-head must also prevent bypass")
	}
	w.kvReserved = 0
	got, ok := f.takeAdmissible(&w)
	if !ok || got.At != 1 || f.metrics.result.ActiveKV.MaxStageOvertakes != 2 {
		t.Fatalf("fitting head should have priority: %+v", got)
	}
}

func TestKVBackfillLookaheadAndDisabledDefault(t *testing.T) {
	f := fleet{config: Config{ActiveKVTokens: 10, KVBypassLimit: 1}}
	w := replica{kvReserved: 8}
	for i := range maxBackfillLookahead+1 {
		w.queue = append(w.queue, queuedRequest{Request: Request{At: int64(i), Prompt: 5, Output: 1}})
	}
	w.queue = append(w.queue, queuedRequest{Request: Request{Prompt: 1, Output: 1}})
	if _, ok := f.takeAdmissible(&w); ok {
		t.Fatal("must not scan beyond the bounded lookahead")
	}
	// Move the fitting request to the last eligible index.
	w.queue[maxBackfillLookahead] = w.queue[maxBackfillLookahead+1]
	f.config.KVBypassLimit = 0
	if _, ok := f.takeAdmissible(&w); ok {
		t.Fatal("zero limit must preserve FIFO")
	}
	f.config.KVBypassLimit = 1
	if _, ok := f.takeAdmissible(&w); !ok {
		t.Fatal("last eligible lookahead should be considered")
	}
	for i := range maxBackfillLookahead {
		if w.queue[i].At != int64(i) || w.queue[i].overtakes != 1 {
			t.Fatalf("queue order or credit changed at %d", i)
		}
	}
}

func TestKVBackfillStageCreditResetsOnDecodeDelivery(t *testing.T) {
	f := fleet{config: Config{PrefillReplicas: 1}, workers: make([]replica, 2)}
	f.deliver(transfer{request: queuedRequest{Request: Request{Prompt: 1, Output: 1}, overtakes: 3}, arrival: 7})
	q := f.workers[1].queue[0]
	if q.overtakes != 0 || q.enteredAt != 7 {
		t.Fatalf("decode queue must receive fresh stage credits: %+v", q)
	}
}

func TestKVBackfillConfigRequiresCapacity(t *testing.T) {
	c := smallConfig()
	c.KVBypassLimit = 1
	if c.Validate() == nil {
		t.Fatal("positive bypass limit without active KV cap has no meaning")
	}
	c.ActiveKVTokens = 99
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, limit := range []int{-1, 1025} {
		c.KVBypassLimit = limit
		if c.Validate() == nil {
			t.Fatalf("invalid bypass limit %d accepted", limit)
		}
	}
}

func TestKVBackfillReplayDrainsColocatedAndSplitFleets(t *testing.T) {
	for _, split := range []int{0, 1} {
		for variation := range 12 {
			c := smallConfig()
			c.Replicas, c.PrefillReplicas = 2, split
			c.BatchSize, c.CacheBlocks, c.PrefillBudget = 4, 0, 7
			c.ActiveKVTokens, c.KVBypassLimit = 12, variation%3+1
			c.KVBytesPerToken, c.FabricMiBPerSec, c.FabricLatencyUS = 16, 8, 3
			var requests []Request
			var prompts, outputs int64
			for i := range 30 {
				p, o := (i*5+variation)%7+1, (i*3+variation)%5+1
				requests = append(requests, Request{At: int64(i/4*3), Prompt: p, Output: o})
				prompts += int64(p)
				outputs += int64(o)
			}
			r, err := Replay(context.Background(), c, requests, Balanced)
			if err != nil {
				t.Fatalf("split=%d variation=%d: %v", split, variation, err)
			}
			if r.Requests != len(requests) || r.PromptTokens != prompts || r.OutputTokens != outputs ||
				r.ActiveKV.PeakTokensPerReplica > c.ActiveKVTokens ||
				r.ActiveKV.MaxStageOvertakes > c.KVBypassLimit ||
				(split > 0 && (r.Split == nil || r.Split.KVBytes != uint64(prompts*c.KVBytesPerToken))) {
				t.Fatalf("queue drain, capacity, fairness or transfer invariant failed: %+v", r)
			}
		}
	}
}
