package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"math/bits"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"prefill-lab/internal/sim"
	"prefill-lab/internal/workload"
)

const (
	maxSweepScenarios      = 64
	maxSweepRequestReplays = 2_000_000
	maxSweepParallel       = 8
	maxSweepTraceBytes     = 128 * 1024 * 1024
	maxSweepPrefixEntries  = 8_000_000
)

type sweepFlags struct {
	batches, budgets, bypasses *string
}

func registerSweepFlags(flags *flag.FlagSet) sweepFlags {
	return sweepFlags{
		batches: flags.String("sweep-batches", "", "comma-separated batch sizes for a configuration sweep"),
		budgets: flags.String("sweep-prefill-budgets", "", "comma-separated prefill token budgets for a sweep"),
		bypasses: flags.String("sweep-kv-bypass-limits", "", "comma-separated overtaking limits for a sweep"),
	}
}

type sweepGrid struct {
	configs []sim.Config
	count   int
}

func (s sweepFlags) grid(flags *flag.FlagSet, base sim.Config, policies []sim.Policy, splits []int, parallel int) (*sweepGrid, error) {
	explicit := make(map[string]bool)
	flags.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
	if !explicit["sweep-batches"] && !explicit["sweep-prefill-budgets"] && !explicit["sweep-kv-bypass-limits"] {
		return nil, nil
	}
	if parallel > maxSweepParallel {
		return nil, fmt.Errorf("sweep parallel must be at most %d", maxSweepParallel)
	}
	axis := func(sweepName, baseName, raw string, defaultValue int) ([]int, error) {
		if !explicit[sweepName] {
			return []int{defaultValue}, nil
		}
		if explicit[baseName] {
			return nil, fmt.Errorf("-%s cannot be combined with -%s", sweepName, baseName)
		}
		values := strings.Split(raw, ",")
		if len(values) > maxSweepScenarios {
			return nil, fmt.Errorf("-%s has more than %d values", sweepName, maxSweepScenarios)
		}
		out := make([]int, 0, len(values))
		for _, value := range values {
			n, err := strconv.Atoi(strings.TrimSpace(value))
			if err != nil {
				return nil, fmt.Errorf("-%s has invalid integer %q", sweepName, value)
			}
			if slices.Contains(out, n) {
				return nil, fmt.Errorf("-%s value %d was specified twice", sweepName, n)
			}
			out = append(out, n)
		}
		return out, nil
	}
	batches, err := axis("sweep-batches", "batch", *s.batches, base.BatchSize)
	if err != nil {
		return nil, err
	}
	budgets, err := axis("sweep-prefill-budgets", "prefill-budget", *s.budgets, base.PrefillBudget)
	if err != nil {
		return nil, err
	}
	bypasses, err := axis("sweep-kv-bypass-limits", "kv-bypass-limit", *s.bypasses, base.KVBypassLimit)
	if err != nil {
		return nil, err
	}
	// All axes are bounded before multiplication (including validated splits
	// and policies). Reject a large grid before reading or generating a trace.
	count := len(batches) * len(budgets) * len(bypasses) * len(policies) * len(splits)
	if count > maxSweepScenarios {
		return nil, fmt.Errorf("sweep has %d scenarios; maximum is %d", count, maxSweepScenarios)
	}
	grid := &sweepGrid{count: count}
	for _, batch := range batches {
		for _, budget := range budgets {
			for _, bypass := range bypasses {
				cfg := base
				cfg.BatchSize, cfg.PrefillBudget, cfg.KVBypassLimit = batch, budget, bypass
				for _, split := range splits {
					cfg.PrefillReplicas = split
					if err := cfg.Validate(); err != nil {
						return nil, fmt.Errorf("sweep batch=%d budget=%d bypass=%d split=%d: %w", batch, budget, bypass, split, err)
					}
				}
				cfg.PrefillReplicas = 0
				grid.configs = append(grid.configs, cfg)
			}
		}
	}
	return grid, nil
}

// Limit trace loading itself, not just replay after an unbounded parse.
func (g sweepGrid) traceLimits() workload.TraceLimits {
	return workload.TraceLimits{
		Requests:     maxSweepRequestReplays / g.count,
		PrefixBlocks: maxSweepPrefixEntries,
		Bytes:        maxSweepTraceBytes,
	}
}

func (g sweepGrid) validateWorkload(requests int) error {
	// Division avoids overflowing on unusually large traces.
	if g.count < 1 || requests < 1 || requests > maxSweepRequestReplays/g.count {
		return fmt.Errorf("sweep exceeds the %d request-replay limit (or trace is empty); use a smaller grid or trace", maxSweepRequestReplays)
	}
	return nil
}

type sweepScenario struct {
	ID          int        `json:"id"`
	Config      sim.Config `json:"config"`
	Result      sim.Result `json:"result"`
	Pareto      bool       `json:"pareto"`
	DominatedBy int        `json:"dominated_by,omitempty"`
}

type sweepReport struct {
	SchemaVersion int                 `json:"schema_version"`
	Kind          string              `json:"kind"`
	Source        string              `json:"source"`
	Synthetic     *workload.Synthetic `json:"synthetic,omitempty"`
	TraceSHA256   string              `json:"replay_input_sha256"`
	HashScope     string              `json:"replay_input_hash_scope"`
	Parallel      int                 `json:"parallel_replays"`
	ReplaySeconds float64             `json:"replay_wall_seconds"`
	Objectives    []string            `json:"pareto_objectives"`
	Scenarios     []sweepScenario     `json:"scenarios"`
	Frontier      []int               `json:"frontier_ids"`
}

const replayHashScope = "prefill-lab/replay-input/v1 (ordered normalized requests and block tokens)"

func normalizeExpectedFingerprint(input string) (string, error) {
	if len(input) != sha256.Size*2 {
		return "", fmt.Errorf("-expect-replay-sha256 must be a 64-character hexadecimal SHA-256")
	}
	if _, err := hex.DecodeString(input); err != nil {
		return "", fmt.Errorf("-expect-replay-sha256 must be a 64-character hexadecimal SHA-256")
	}
	return strings.ToLower(input), nil
}

// Hash the ordered, normalized simulator input, not the textual source file.
// Fixed-width values and lengths distinguish requests and reusable prefixes.
func replayFingerprint(ctx context.Context, blocks int, requests []sim.Request) (string, error) {
	h := sha256.New()
	h.Write([]byte("prefill-lab/replay-input/v1\x00"))
	var encoded [8]byte
	write := func(n uint64) {
		binary.BigEndian.PutUint64(encoded[:], n)
		h.Write(encoded[:])
	}
	write(uint64(blocks))
	write(uint64(len(requests)))
	for i, request := range requests {
		if i%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return "", err
			}
		}
		write(uint64(request.At))
		write(uint64(request.Prompt))
		write(uint64(request.Output))
		write(uint64(len(request.Blocks)))
		for j, block := range request.Blocks {
			if j%4096 == 0 {
				if err := ctx.Err(); err != nil {
					return "", err
				}
			}
			write(block)
		}
	}
	return hex.EncodeToString(h.Sum(nil)), ctx.Err()
}

func runSweep(ctx context.Context, grid sweepGrid, base report, requests []sim.Request, policies []sim.Policy, splits []int) (sweepReport, error) {
	if err := grid.validateWorkload(len(requests)); err != nil {
		return sweepReport{}, err
	}
	r := sweepReport{
		SchemaVersion: 1, Kind: "configuration_sweep", Source: base.Source,
		Synthetic: base.Synthetic, TraceSHA256: base.TraceSHA256,
		HashScope: base.HashScope,
		Parallel: base.Parallel, Scenarios: make([]sweepScenario, 0, grid.count),
		Objectives: []string{"min:p95_ttft_us", "min:p95_end_to_end_us", "max:slo_requests_per_second"},
	}
	started := time.Now()
	for _, config := range grid.configs {
		// Each group uses the same bounded worker pool as legacy comparisons.
		results, err := compare(ctx, config, requests, policies, splits, base.Parallel)
		if err != nil {
			return sweepReport{}, fmt.Errorf("sweep batch=%d budget=%d bypass=%d: %w", config.BatchSize, config.PrefillBudget, config.KVBypassLimit, err)
		}
		for i, result := range results {
			scenario := config
			scenario.PrefillReplicas = splits[i/len(policies)]
			r.Scenarios = append(r.Scenarios, sweepScenario{ID: len(r.Scenarios) + 1, Config: scenario, Result: result})
		}
	}
	r.ReplaySeconds = time.Since(started).Seconds()
	if r.Scenarios[0].Result.TokenSpacing != nil {
		r.Objectives = append(r.Objectives, "min:p95_tpot_us")
	}
	r.Frontier = paretoFrontier(r.Scenarios)
	return r, ctx.Err()
}

// Compare SLO counts / simulated times exactly. Cross products can exceed
// signed 64-bit integers; two uint64 words preserve the rational ordering.
func compareGoodput(a, b sim.Result) int {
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
func dominates(a, b sim.Result) bool {
	goodput := compareGoodput(a, b)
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
func paretoFrontier(scenarios []sweepScenario) []int {
	frontier := make([]int, 0, len(scenarios))
	for i := range scenarios {
		scenarios[i].DominatedBy = 0
		for j := range scenarios {
			if i != j && dominates(scenarios[j].Result, scenarios[i].Result) {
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

func printSweep(out io.Writer, r sweepReport) error {
	if _, err := fmt.Fprintf(out, "Configuration sweep: %d scenarios, %d Pareto choices; virtual-clock model, not GPU measurements\nReplay input SHA-256: %s\nObjectives: %s\n\n",
		len(r.Scenarios), len(r.Frontier), r.TraceSHA256, strings.Join(r.Objectives, ", ")); err != nil {
		return err
	}
	w := tabwriter.NewWriter(out, 0, 4, 3, ' ', 0)
	fmt.Fprintln(w, "ID\tFLEET\tPOLICY\tBATCH\tPREFILL BUDGET\tBYPASS\tP95 TTFT\tP95 E2E\tP95 TPOT\tGOODPUT/s\tPARETO")
	for _, scenario := range r.Scenarios {
		result, cfg := scenario.Result, scenario.Config
		tpot := "N/A"
		if result.TokenSpacing != nil {
			tpot = fmt.Sprintf("%.3fms", float64(result.TokenSpacing.TPOT.P95)/1000)
		}
		status := "yes"
		if !scenario.Pareto {
			status = fmt.Sprintf("no (#%d)", scenario.DominatedBy)
		}
		fmt.Fprintf(w, "%d\t%s\t%s\t%d\t%d\t%d\t%.3fms\t%.3fms\t%s\t%.3f\t%s\n",
			scenario.ID, fleetLabel(result.Split), result.Policy, cfg.BatchSize, cfg.PrefillBudget, cfg.KVBypassLimit,
			float64(result.TTFT.P95)/1000, float64(result.EndToEnd.P95)/1000, tpot, result.Goodput, status)
	}
	return w.Flush()
}
