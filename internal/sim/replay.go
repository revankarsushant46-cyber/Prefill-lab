package sim

import (
	"container/heap"
	"context"
	"fmt"
	"math"
)

const MaxArrivalUS = 1_000_000_000_000_000

type stage uint8

const (
	colocated stage = iota
	prefillOnly
	decodeOnly
)

type queuedRequest struct {
	Request
	enteredAt int64
	queuedUS  int64
	overtakes int
	phase ArrivalPhase
}

type session struct {
	request         queuedRequest
	prefill, output int
	ttft            int64
	lastTokenAt     int64
	maxTokenGap     int64
}

type replica struct {
	id          int
	stage       stage
	cache       prefixCache
	queue       []queuedRequest
	active      []session
	prefillDebt int64
	outputDebt  int64
	kvReserved  int64
	kvPending   int64
	finish      int64
	stepPrefillBudget int
	busy, ready bool
}

type eventHeap []*replica

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].finish == h[j].finish {
		return h[i].id < h[j].id
	}
	return h[i].finish < h[j].finish
}
func (h eventHeap) Swap(i, j int)  { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(item any) { *h = append(*h, item.(*replica)) }
func (h *eventHeap) Pop() any {
	last := len(*h) - 1
	item := (*h)[last]
	*h = (*h)[:last]
	return item
}

type fleet struct {
	config   Config
	policy   Policy
	workers  []replica
	events   eventHeap
	link     fabric
	ready    []*replica
	rotation int
	metrics  measurements
	phases *phaseMeasurements
}

// Replay starts with empty caches and leaves the input request slice unchanged.
func Replay(ctx context.Context, config Config, requests []Request, policy Policy) (Result, error) {
	return replay(ctx,config,requests,policy,nil)
}

func replay(ctx context.Context, config Config, requests []Request, policy Policy, phases *phaseMeasurements) (Result, error) {
	if err := config.Validate(); err != nil {
		return Result{}, err
	}
	if !policy.Valid() {
		return Result{}, fmt.Errorf("unknown policy %q", policy)
	}
	if len(requests) == 0 {
		return Result{}, fmt.Errorf("trace contains no requests")
	}
	var previous int64
	spacingCount := 0
	for i, r := range requests {
		if i%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return Result{}, err
			}
		}
		if r.At < previous || r.At > MaxArrivalUS {
			return Result{}, fmt.Errorf("request %d has an invalid arrival time or is out of order", i+1)
		}
		if r.Prompt < 1 || r.Prompt > MaxPromptTokens || r.Output < 1 || r.Output > MaxOutputTokens ||
			len(r.Blocks) > r.Prompt/config.BlockTokens {
			return Result{}, fmt.Errorf("request %d has invalid prompt, output, or prefix lengths", i+1)
		}
		// Every request must fit each required empty stage. Validate
		// before replay so a too-large queue head cannot deadlock the fleet.
		if err:=config.CheckActiveKV(r.Prompt,r.Output);err!=nil{
			return Result{},fmt.Errorf("request %d %w",i+1,err)
		}
		if r.Output > 1 {
			spacingCount++
		}
		previous = r.At
	}
	f := fleet{
		config: config, policy: policy, workers: make([]replica, config.Replicas),
		metrics: newMeasurements(policy, len(requests), spacingCount, config),
		phases: phases,
	}
	for i := range f.workers {
		w := &f.workers[i]
		w.id = i
		w.cache.capacity = config.CacheBlocks
		w.active = make([]session, 0, config.BatchSize)
		if config.PrefillReplicas > 0 {
			w.stage = prefillOnly
			if i >= config.PrefillReplicas {
				w.stage = decodeOnly
				w.cache.capacity = 0
			}
		}
	}

	var now int64
	for next := 0; next < len(requests) || len(f.events) > 0 || len(f.link.inFlight) > 0; {
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
		now = math.MaxInt64
		if next < len(requests) {
			now = requests[next].At
		}
		if len(f.events) > 0 {
			now = min(now, f.events[0].finish)
		}
		if len(f.link.inFlight) > 0 {
			now = min(now, f.link.inFlight[0].arrival)
		}
		for len(f.events) > 0 && f.events[0].finish == now {
			w := heap.Pop(&f.events).(*replica)
			if err := f.finishStep(w, now); err != nil {
				return Result{}, err
			}
			f.markReady(w)
		}
		for len(f.link.inFlight) > 0 && f.link.inFlight[0].arrival == now {
			t := f.link.inFlight[0]
			f.link.inFlight[0] = transfer{}
			f.link.inFlight = f.link.inFlight[1:]
			f.deliver(t)
		}
		for next < len(requests) && requests[next].At == now {
			if next%256 == 0 {
				if err := ctx.Err(); err != nil {
					return Result{}, err
				}
			}
			if phases==nil { f.dispatch(requests[next]) } else { f.dispatchPhased(requests[next],phases.membership[next]) }
			next++
		}
		for _, w := range f.ready {
			if err := f.startStep(w, now); err != nil {
				return Result{}, err
			}
		}
		f.ready = f.ready[:0]
	}
	for i := range f.workers {
		w := &f.workers[i]
		if len(w.active) != 0 || len(w.queue) != 0 || w.kvReserved != 0 || w.kvPending != 0 {
			return Result{}, fmt.Errorf("internal error: replica %d did not drain", i)
		}
		f.metrics.result.Evictions += w.cache.evictions
	}
	if len(f.metrics.e2e) != len(requests) {
		return Result{}, fmt.Errorf("internal error: replay completed %d of %d requests", len(f.metrics.e2e), len(requests))
	}
	if len(f.metrics.tpot) != spacingCount || len(f.metrics.worstGap) != spacingCount {
		return Result{}, fmt.Errorf("internal error: incomplete token spacing measurements")
	}
	return f.metrics.summarize(now-requests[0].At, config.Replicas), nil
}

func (f *fleet) markReady(w *replica) {
	if !w.busy && !w.ready {
		w.ready = true
		f.ready = append(f.ready, w)
	}
}

func (f *fleet) dispatch(r Request) { f.dispatchPhased(r,BeforeWindow) }

func (f *fleet) dispatchPhased(r Request, phase ArrivalPhase) {
	w := f.pick(r)
	w.enqueue(queuedRequest{Request: r, enteredAt: r.At, phase:phase})
	w.prefillDebt += int64(r.Prompt)
	if w.stage == colocated {
		w.outputDebt += int64(r.Output)
	}
	f.metrics.result.PromptTokens += int64(r.Prompt)
	f.metrics.result.OutputTokens += int64(r.Output)
	f.markReady(w)
}

func (f *fleet) pick(r Request) *replica {
	workers := f.workers
	if f.config.PrefillReplicas > 0 {
		workers = workers[:f.config.PrefillReplicas]
	}
	if f.policy == RoundRobin {
		w := &workers[f.rotation]
		f.rotation = (f.rotation + 1) % len(workers)
		return w
	}
	best, bestReuse, bestCost := 0, -1, math.Inf(1)
	fitBest, fitReuse, fitCost := -1, -1, math.Inf(1)
	for i := range workers {
		w := &workers[i]
		cost := float64(w.prefillDebt)*1_000_000/float64(f.config.PrefillPerSecond) +
			float64(w.outputDebt)*float64(f.config.DecodeStepUS)/float64(f.config.BatchSize)
		reuse := 0
		if f.policy != LeastWork {
			reuse = f.reuse(r, w.cache.match(r.Blocks))
			f.metrics.result.RouteCacheLookups++
		}
		if f.policy == Balanced {
			cost += float64(r.Prompt-reuse) * 1_000_000 / float64(f.config.PrefillPerSecond)
		}
		// Preserve the original cache-first/least-work/balanced ranking
		// for the unconstrained candidate and among feasible candidates.
		better := func(priorReuse int, priorCost float64) bool {
			if f.policy == CacheFirst && reuse != priorReuse { return reuse > priorReuse }
			return cost < priorCost
		}
		if better(bestReuse,bestCost) {
			best, bestReuse, bestCost = i, reuse, cost
		}
		if f.config.KVFitRouting == 1 && w.routeFits(r, f.config.kvCapacity(w.stage)) &&
			(fitBest < 0 || better(fitReuse,fitCost)) {
			fitBest, fitReuse, fitCost = i, reuse, cost
		}
	}
	if fitBest >= 0 && fitBest != best {
		f.metrics.result.ActiveKV.FitReroutedIngress++
		return &workers[fitBest]
	}
	return &workers[best]
}

func (f *fleet) reuse(r Request, blocks int) int {
	return min(r.Prompt-1, blocks*f.config.BlockTokens)
}

// A conservative reservation covers the complete active request. Prefix reuse
// changes compute time, not this reservation. Prefill-only workers hand off
// the prompt KV state, so they leave output capacity to the decode fleet.
func (w *replica) reservation(r Request) int64 {
	if w.stage == prefillOnly {
		return int64(r.Prompt)
	}
	return int64(r.Prompt) + int64(r.Output)
}

// Pending reservation debt is updated on enqueue/admission, not scanned
// during each routing decision. It includes all queued requests and is
// conservative: no reclaim from in-progress sessions is predicted.
func (w *replica) enqueue(q queuedRequest) {
	w.queue = append(w.queue,q)
	w.kvPending += w.reservation(q.Request)
}

func (w *replica) routeFits(r Request, limit int64) bool {
	if limit == 0 { return true }
	remaining := limit - w.kvReserved
	return remaining >= w.kvPending && remaining-w.kvPending >= w.reservation(r)
}

func (f *fleet) reserve(w *replica, r Request) {
	w.kvReserved += w.reservation(r)
	m := &f.metrics.result.ActiveKV
	m.PeakTokensPerReplica = max(m.PeakTokensPerReplica, w.kvReserved)
	if w.stage == prefillOnly {
		m.PeakPrefillTokens = max(m.PeakPrefillTokens, w.kvReserved)
	} else if w.stage == decodeOnly {
		m.PeakDecodeTokens = max(m.PeakDecodeTokens, w.kvReserved)
	}
}

// Bound the scan and shifts regardless of queue depth. Every skipped
// request spends one credit, so an exhausted request becomes a barrier
// against any later request, not just while it occupies the queue head.
const maxBackfillLookahead = 32

func (f *fleet) takeAdmissible(w *replica) (queuedRequest, bool) {
	limit := f.config.kvCapacity(w.stage)
	fits := func(q queuedRequest) bool {
		return limit == 0 || w.reservation(q.Request) <= limit-w.kvReserved
	}
	index := 0
	if !fits(w.queue[0]) {
		index = -1
		for i := 1; i <= maxBackfillLookahead && i < len(w.queue); i++ {
			if w.queue[i-1].overtakes >= f.config.KVBypassLimit {
				break
			}
			if fits(w.queue[i]) {
				index = i
				break
			}
		}
	}
	if index < 0 {
		return queuedRequest{}, false
	}
	q := w.queue[index]
	if index > 0 {
		m := &f.metrics.result.ActiveKV
		m.BackfilledAdmissions++
		for i := 0; i < index; i++ {
			w.queue[i].overtakes++
			m.MaxStageOvertakes = max(m.MaxStageOvertakes, w.queue[i].overtakes)
		}
		// Remove the selected item without shifting the unbounded tail.
		// The skipped prefix keeps its original order.
		copy(w.queue[1:index+1], w.queue[:index])
	}
	w.queue[0] = queuedRequest{}
	w.queue = w.queue[1:]
	w.kvPending -= w.reservation(q.Request)
	return q, true
}

func (f *fleet) startStep(w *replica, now int64) error {
	w.ready = false
	memoryBlocked := false
	for len(w.active) < f.config.BatchSize && len(w.queue) > 0 {
		q, ok := f.takeAdmissible(w)
		if !ok {
			memoryBlocked = true
			break
		}
		f.reserve(w, q.Request)
		wait := now - q.enteredAt
		q.queuedUS += wait
		if w.stage == decodeOnly {
			w.active = append(w.active, session{request: q, output: q.Output})
			f.metrics.split.decodeQueue = append(f.metrics.split.decodeQueue, wait)
			f.metrics.queue = append(f.metrics.queue, q.queuedUS)
			continue
		}
		matched := w.cache.match(q.Blocks)
		w.cache.touch(q.Blocks[:matched])
		reused := f.reuse(q.Request, matched)
		w.prefillDebt -= int64(reused)
		w.active = append(w.active, session{request: q, prefill: q.Prompt - reused, output: q.Output})
		f.metrics.result.ReusedTokens += int64(reused)
		if w.stage == prefillOnly {
			f.metrics.split.prefillQueue = append(f.metrics.split.prefillQueue, wait)
		} else {
			f.metrics.queue = append(f.metrics.queue, q.queuedUS)
		}
	}
	if len(w.active) == 0 {
		if memoryBlocked {
			return fmt.Errorf("internal error: active KV capacity cannot admit queue head on empty replica")
		}
		return nil
	}
	prefill, decoding := 0, false
	for _, s := range w.active {
		prefill = min(f.config.PrefillBudget, prefill+s.prefill)
		decoding = decoding || s.prefill == 0
	}
	// A mixed iteration can prioritize streaming cadence by limiting
	// new prefill work. Store the exact selected work for finishStep;
	// arrivals during this iteration cannot change its token budget.
	if w.stage == colocated && decoding && prefill > 0 {
		f.metrics.result.MixedBatchSteps++
		if f.config.MixedPrefillBudget > 0 && prefill > f.config.MixedPrefillBudget {
			prefill = f.config.MixedPrefillBudget
			f.metrics.result.MixedPrefillLimitedSteps++
		}
	}
	w.stepPrefillBudget = prefill
	// Round up prefill time to a whole microsecond.
	duration := f.config.StepOverheadUS +
		(int64(prefill)*1_000_000+f.config.PrefillPerSecond-1)/f.config.PrefillPerSecond
	if decoding {
		duration += f.config.DecodeStepUS
	}
	if now > math.MaxInt64-duration {
		return fmt.Errorf("simulation clock overflow")
	}
	if memoryBlocked {
		m:=&f.metrics.result.ActiveKV
		m.BlockedAdmissionSteps++
		m.BlockedReplicaUS += float64(duration)
		if w.stage==prefillOnly {
			m.BlockedPrefillAdmissionSteps++
		} else if w.stage==decodeOnly {
			m.BlockedDecodeAdmissionSteps++
		}
	}
	w.finish = now + duration
	w.busy = true
	f.metrics.replicaBusyUS += float64(duration)
	if w.stage == prefillOnly {
		f.metrics.split.prefillBusyUS += float64(duration)
	}
	f.metrics.result.Iterations++
	heap.Push(&f.events, w)
	return nil
}

func (f *fleet) finishStep(w *replica, now int64) error {
	w.busy = false
	budget := w.stepPrefillBudget
	kept := w.active[:0]
	for _, s := range w.active {
		if s.prefill > 0 {
			used := min(budget, s.prefill)
			s.prefill -= used
			budget -= used
			w.prefillDebt -= int64(used)
			if s.prefill == 0 {
				w.cache.store(s.request.Blocks)
				if w.stage == prefillOnly {
					w.kvReserved -= w.reservation(s.request.Request)
					if err := f.transfer(s.request, now); err != nil {
						return err
					}
					continue
				}
			}
		} else {
			if s.output == s.request.Output {
				s.ttft = now - s.request.At
				f.metrics.ttft = append(f.metrics.ttft, s.ttft)
			} else {
				s.maxTokenGap = max(s.maxTokenGap, now-s.lastTokenAt)
			}
			s.lastTokenAt = now
			s.output--
			w.outputDebt--
		}
		if s.output > 0 {
			kept = append(kept, s)
			continue
		}
		w.kvReserved -= w.reservation(s.request.Request)
		e2e := now - s.request.At
		f.metrics.e2e = append(f.metrics.e2e, e2e)
		// Keep two request-sized series, not all emitted-token timestamps.
		// Ceiling to whole microseconds preserves an integer SLO threshold.
		tpot := int64(0)
		if s.request.Output > 1 {
			elapsed := e2e - s.ttft
			intervals := int64(s.request.Output - 1)
			tpot = elapsed / intervals
			if elapsed%intervals != 0 {
				tpot++
			}
			f.metrics.tpot = append(f.metrics.tpot, tpot)
			f.metrics.worstGap = append(f.metrics.worstGap, s.maxTokenGap)
		}
		met := f.metrics.result.SLOFailures.record(f.config, s.ttft, e2e, tpot, s.maxTokenGap, s.request.Output)
		if met { f.metrics.result.SLOMet++ }
		if f.phases!=nil { f.phases.complete(s,now,e2e,tpot,met) }
	}
	clear(w.active[len(kept):])
	w.active = kept
	return nil
}
