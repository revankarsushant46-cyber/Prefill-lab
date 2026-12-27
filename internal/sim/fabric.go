package sim

import (
	"fmt"
	"math"
)

type transfer struct {
	request queuedRequest
	arrival int64
}

// One FIFO link serializes transfers at the configured aggregate bandwidth.
// Propagation latency may overlap the serialization of the next transfer.
type fabric struct {
	available int64
	inFlight  []transfer
}

func (f *fleet) transfer(q queuedRequest, now int64) error {
	payload := int64(q.Prompt) * f.config.KVBytesPerToken
	rate := f.config.FabricMiBPerSec * (1 << 20)
	wireTime := (payload*1_000_000 + rate - 1) / rate
	start := max(now, f.link.available)
	if start > math.MaxInt64-wireTime-f.config.FabricLatencyUS {
		return fmt.Errorf("simulation clock overflow while scheduling KV transfer")
	}
	m := f.metrics.split
	if uint64(payload) > math.MaxUint64-m.result.KVBytes {
		return fmt.Errorf("total KV transfer size overflow")
	}
	f.link.available = start + wireTime
	arrival := f.link.available + f.config.FabricLatencyUS
	q.queuedUS += start - now
	f.link.inFlight = append(f.link.inFlight, transfer{request: q, arrival: arrival})
	m.result.KVBytes += uint64(payload)
	m.fabricBusyUS += float64(wireTime)
	m.fabricQueue = append(m.fabricQueue, start-now)
	m.transfer = append(m.transfer, arrival-start)
	return nil
}

func (f *fleet) deliver(t transfer) {
	workers := f.workers[f.config.PrefillReplicas:]
	best := &workers[0]
	var fitBest *replica
	q := t.request
	for i := range workers {
		w := &workers[i]
		if w.outputDebt < best.outputDebt { best = w }
		if f.config.KVFitRouting == 1 && w.routeFits(q.Request,f.config.kvCapacity(w.stage)) &&
			(fitBest == nil || w.outputDebt < fitBest.outputDebt) { fitBest = w }
	}
	if fitBest != nil && fitBest != best {
		f.metrics.result.ActiveKV.FitReroutedDecode++
		best = fitBest
	}
	q.enteredAt = t.arrival
	q.overtakes = 0 // admission fairness is scoped to each replica queue stage
	best.enqueue(q)
	best.outputDebt += int64(q.Output)
	f.markReady(best)
}
