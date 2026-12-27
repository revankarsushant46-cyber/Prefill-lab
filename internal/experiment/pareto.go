// Package experiment describes and ranks replay scenarios independently of transport.
package experiment

import (
	"math/bits"

	"prefill-lab/internal/sim"
)

type Scenario struct {
	ID          int        `json:"id"`
	Config      sim.Config `json:"config"`
	Result      sim.Result `json:"result"`
	Pareto      bool       `json:"pareto"`
	DominatedBy int        `json:"dominated_by,omitempty"`
}

// Compare SLO counts / simulated times exactly. Cross products can exceed
// signed 64-bit integers; two uint64 words preserve the rational ordering.
func CompareGoodput(a, b sim.Result) int {
	ah, al := bits.Mul64(uint64(a.SLOMet), uint64(b.SimulatedUS))
	bh, bl := bits.Mul64(uint64(b.SLOMet), uint64(a.SimulatedUS))
	if ah < bh || ah == bh && al < bl {
		return -1
	}
	if ah > bh || ah == bh && al > bl {
		return 1
	}
	return 0
}

// All scenarios replay the same requests and hence have the same TPOT
// eligibility. Equal objectives do not dominate: retain equivalent choices.
func Dominates(a, b sim.Result) bool {
	goodput := CompareGoodput(a, b)
	if a.TTFT.P95 > b.TTFT.P95 || a.EndToEnd.P95 > b.EndToEnd.P95 || goodput < 0 {
		return false
	}
	strict := a.TTFT.P95 < b.TTFT.P95 || a.EndToEnd.P95 < b.EndToEnd.P95 || goodput > 0
	if a.TokenSpacing != nil && b.TokenSpacing != nil {
		if a.TokenSpacing.TPOT.P95 > b.TokenSpacing.TPOT.P95 {
			return false
		}
		strict = strict || a.TokenSpacing.TPOT.P95 < b.TokenSpacing.TPOT.P95
	}
	return strict
}

// The grid is bounded to 64 scenarios. A transparent O(n²) scan emits the
// first dominating witness in requested grid order; no ranking weights.
func ParetoFrontier(scenarios []Scenario) []int {
	frontier := make([]int, 0, len(scenarios))
	for i := range scenarios {
		scenarios[i].DominatedBy = 0
		for j := range scenarios {
			if i != j && Dominates(scenarios[j].Result, scenarios[i].Result) {
				scenarios[i].DominatedBy = scenarios[j].ID
				break
			}
		}
		scenarios[i].Pareto = scenarios[i].DominatedBy == 0
		if scenarios[i].Pareto {
			frontier = append(frontier, scenarios[i].ID)
		}
	}
	return frontier
}

func Objectives(scenarios []Scenario) []string {
	out := []string{"min:p95_ttft_us", "min:p95_end_to_end_us", "max:slo_requests_per_second"}
	if len(scenarios) > 0 && scenarios[0].Result.TokenSpacing != nil {
		out = append(out, "min:p95_tpot_us")
	}
	return out
}
