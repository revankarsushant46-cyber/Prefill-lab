package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"text/tabwriter"
	"time"

	"prefill-lab/internal/sim"
	"prefill-lab/internal/workload"
)

type report struct {
	SchemaVersion int                 `json:"schema_version"`
	Source        string              `json:"source"`
	Synthetic     *workload.Synthetic `json:"synthetic,omitempty"`
	Config        sim.Config          `json:"config"`
	Splits        []int               `json:"prefill_replica_counts"`
	Parallel      int                 `json:"parallel_policies"`
	ReplaySeconds float64             `json:"replay_wall_seconds"`
	TraceSHA256   string              `json:"replay_input_sha256,omitempty"`
	HashScope     string              `json:"replay_input_hash_scope,omitempty"`
	Results       []sim.Result        `json:"results"`
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "prefill-lab:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	config := sim.DefaultConfig()
	synthetic := workload.Synthetic{Requests: 20_000, Rate: 160, Profile: "burst", Seed: 42}
	flags := flag.NewFlagSet("prefill-lab", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.Usage = func() {
		fmt.Fprintln(stderr, "Replay an LLM inference trace across routing policies.")
		fmt.Fprintln(stderr, "Usage: prefill-lab [flags]")
		flags.PrintDefaults()
	}
	trace := flags.String("trace", "", "arrival-ordered JSON Lines file")
	flags.IntVar(&synthetic.Requests, "requests", synthetic.Requests, "synthetic request count")
	flags.Float64Var(&synthetic.Rate, "rate", synthetic.Rate, "mean synthetic arrival rate (requests/s)")
	flags.StringVar(&synthetic.Profile, "profile", synthetic.Profile, "synthetic arrival profile (steady or burst)")
	flags.Int64Var(&synthetic.Seed, "seed", synthetic.Seed, "synthetic trace seed")
	flags.IntVar(&config.Replicas, "replicas", config.Replicas, "number of inference replicas")
	splitList := flags.String("splits", "0", "comma-separated prefill replica counts (0 uses colocated replicas)")
	flags.IntVar(&config.BatchSize, "batch", config.BatchSize, "maximum active requests per replica")
	flags.Int64Var(&config.ActiveKVTokens, "active-kv-tokens", config.ActiveKVTokens, "active KV reserved-token capacity per replica (0 disables capacity limit)")
	flags.Int64Var(&config.PrefillKVTokens,"prefill-active-kv-tokens",config.PrefillKVTokens,"split prefill active KV override per replica (0 inherits common limit)")
	flags.Int64Var(&config.DecodeKVTokens,"decode-active-kv-tokens",config.DecodeKVTokens,"split decode active KV override per replica (0 inherits common limit)")
	flags.IntVar(&config.KVBypassLimit, "kv-bypass-limit", config.KVBypassLimit, "maximum overtakes per queued request per stage (0 preserves FIFO; needs active KV capacity)")
	flags.IntVar(&config.KVFitRouting, "kv-fit-routing", config.KVFitRouting, "prefer replica whose active plus queued KV can fit request (0 off, 1 on)")
	flags.IntVar(&config.CacheBlocks, "cache-blocks", config.CacheBlocks, "reusable prefix blocks per replica (0 disables reuse)")
	flags.IntVar(&config.BlockTokens, "block-tokens", config.BlockTokens, "tokens per prefix block")
	flags.IntVar(&config.PrefillBudget, "prefill-budget", config.PrefillBudget, "maximum prefill tokens per replica iteration")
	flags.IntVar(&config.MixedPrefillBudget, "mixed-prefill-budget", config.MixedPrefillBudget, "cap prefill tokens during colocated decode iterations (0 inherits regular budget)")
	flags.Int64Var(&config.PrefillPerSecond, "prefill-rate", config.PrefillPerSecond, "prefill tokens per second per replica")
	flags.Int64Var(&config.StepOverheadUS, "step-overhead-us", config.StepOverheadUS, "fixed overhead per iteration in microseconds")
	flags.Int64Var(&config.DecodeStepUS, "decode-step-us", config.DecodeStepUS, "time to decode one token per active decoding request in a batch")
	flags.Int64Var(&config.TTFTTargetUS, "ttft-slo-us", config.TTFTTargetUS, "time-to-first-token target in microseconds")
	flags.Int64Var(&config.E2ETargetUS, "e2e-slo-us", config.E2ETargetUS, "end-to-end target in microseconds")
	flags.Int64Var(&config.TPOTTargetUS, "tpot-slo-us", config.TPOTTargetUS, "maximum average time per output-token interval (0 disables)")
	flags.Int64Var(&config.WorstGapTargetUS, "worst-gap-slo-us", config.WorstGapTargetUS, "maximum duration of any inter-token interval (0 disables)")
	flags.Int64Var(&config.KVBytesPerToken, "kv-bytes-per-token", config.KVBytesPerToken, "KV bytes transferred per prompt token in a split fleet")
	flags.Int64Var(&config.FabricMiBPerSec, "fabric-mib-per-sec", config.FabricMiBPerSec, "shared KV transfer bandwidth in MiB/s")
	flags.Int64Var(&config.FabricLatencyUS, "fabric-latency-us", config.FabricLatencyUS, "fixed KV transfer latency in microseconds")
	names := flags.String("policies", "round-robin,least-work,cache-first,balanced", "comma-separated routing policies")
	parallel := flags.Int("parallel", min(4, runtime.GOMAXPROCS(0)), "maximum concurrent replays")
	format := flags.String("format", "table", "output format (table or json)")
	fingerprint := flags.Bool("fingerprint", false, "include normalized replay-input SHA-256 (always included in sweeps)")
	expectFingerprint := flags.String("expect-replay-sha256", "", "require a matching normalized replay-input SHA-256 before replay")
	sweep := registerSweepFlags(flags)
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected positional argument %q", flags.Arg(0))
	}
	var requireFingerprint bool
	flags.Visit(func(f *flag.Flag) {
		if f.Name == "expect-replay-sha256" {
			requireFingerprint = true
		}
	})
	if requireFingerprint {
		expected, err := normalizeExpectedFingerprint(*expectFingerprint)
		if err != nil {
			return err
		}
		*expectFingerprint = expected
	}
	// parseSplits validates each effective topology and its stage limits.
	// Stage overrides are meaningful only for the selected split counts.
	if *parallel < 1 {
		return fmt.Errorf("parallel must be at least 1")
	}
	if *format != "json" && *format != "table" {
		return fmt.Errorf("format must be table or json")
	}
	policies, err := parsePolicies(*names)
	if err != nil {
		return err
	}
	splits, err := parseSplits(*splitList, config)
	if err != nil {
		return err
	}
	grid, err := sweep.grid(flags, config, policies, splits, *parallel)
	if err != nil {
		return err
	}
	output := report{
		SchemaVersion: 1, Config: config, Splits: splits,
		Parallel: min(*parallel, len(policies)*len(splits)),
	}
	var requests []sim.Request
	if *trace == "" {
		if grid != nil {
			if err := grid.validateWorkload(synthetic.Requests); err != nil {
				return err
			}
		}
		output.Source, output.Synthetic = "synthetic", &synthetic
		requests, err = workload.Generate(ctx, synthetic, config.BlockTokens)
	} else {
		var conflictingFlag string
		flags.Visit(func(f *flag.Flag) {
			switch f.Name {
			case "requests", "rate", "seed", "profile":
				conflictingFlag = f.Name
			}
		})
		if conflictingFlag != "" {
			return fmt.Errorf("-trace cannot be combined with -%s", conflictingFlag)
		}
		output.Source = "trace"
		var limits workload.TraceLimits
		if grid != nil {
			limits = grid.traceLimits()
		}
		requests, err = readFile(ctx, *trace, config.BlockTokens, limits)
	}
	if err != nil {
		return err
	}
	if grid != nil || *fingerprint || requireFingerprint {
		output.TraceSHA256, err = replayFingerprint(ctx, config.BlockTokens, requests)
		if err != nil {
			return err
		}
		output.HashScope = replayHashScope
		if requireFingerprint && output.TraceSHA256 != *expectFingerprint {
			return fmt.Errorf("replay input SHA-256 mismatch: expected %s, got %s; no replay performed", *expectFingerprint, output.TraceSHA256)
		}
	}
	if grid != nil {
		sweepOutput, err := runSweep(ctx, *grid, output, requests, policies, splits)
		if err != nil {
			return err
		}
		if *format == "json" {
			enc := json.NewEncoder(stdout)
			enc.SetIndent("", "  ")
			return enc.Encode(sweepOutput)
		}
		return printSweep(stdout, sweepOutput)
	}
	started := time.Now()
	output.Results, err = compare(ctx, config, requests, policies, splits, output.Parallel)
	if err != nil {
		return err
	}
	output.ReplaySeconds = time.Since(started).Seconds()
	if *format == "json" {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(output)
	}
	return printTable(stdout, output)
}

func parseSplits(input string, config sim.Config) ([]int, error) {
	var splits []int
	for _, value := range strings.Split(input, ",") {
		count, err := strconv.Atoi(strings.TrimSpace(value))
		if err != nil {
			return nil, fmt.Errorf("invalid split %q: expected a prefill replica count", value)
		}
		if slices.Contains(splits, count) {
			return nil, fmt.Errorf("split %d was specified twice", count)
		}
		config.PrefillReplicas = count
		if err := config.Validate(); err != nil {
			return nil, fmt.Errorf("split %d: %w", count, err)
		}
		splits = append(splits, count)
	}
	return splits, nil
}

func parsePolicies(input string) ([]sim.Policy, error) {
	var policies []sim.Policy
	for _, name := range strings.Split(input, ",") {
		policy := sim.Policy(strings.TrimSpace(name))
		if !policy.Valid() {
			return nil, fmt.Errorf("unknown policy %q", policy)
		}
		if slices.Contains(policies, policy) {
			return nil, fmt.Errorf("policy %q was specified twice", policy)
		}
		policies = append(policies, policy)
	}
	return policies, nil
}

func readFile(ctx context.Context, path string, blockTokens int, limits workload.TraceLimits) ([]sim.Request, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// A trace pathname denotes a regular file. Inspect it before opening:
	// opening a named pipe without a writer can block before any scanner
	// byte limits or context checks have a chance to run.
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("trace must be a regular file: %q", path)
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	// Check the opened object as well, rather than trusting pre-open metadata.
	info, err = file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("trace must be a regular file: %q", path)
	}
	if limits.Bytes > 0 && info.Size() > limits.Bytes {
		return nil, fmt.Errorf("trace exceeds the %d encoded-byte limit", limits.Bytes)
	}
	// Keep the incremental parser limits: files can grow after inspection.
	return workload.ReadLimited(ctx, file, blockTokens, limits)
}

func compare(ctx context.Context, config sim.Config, requests []sim.Request, policies []sim.Policy, splits []int, parallel int) ([]sim.Result, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	count := len(policies) * len(splits)
	jobs := make(chan int, count)
	for i := range count {
		jobs <- i
	}
	close(jobs)
	results := make([]sim.Result, count)
	var group sync.WaitGroup
	for range parallel {
		group.Go(func() {
			for i := range jobs {
				policy := policies[i%len(policies)]
				scenario := config
				scenario.PrefillReplicas = splits[i/len(policies)]
				result, err := sim.Replay(ctx, scenario, requests, policy)
				if err != nil {
					cancel(fmt.Errorf("%s with %d dedicated prefill replicas: %w", policy, scenario.PrefillReplicas, err))
					return
				}
				results[i] = result
			}
		})
	}
	group.Wait()
	return results, context.Cause(ctx)
}

func printTable(out io.Writer, r report) error {
	if _, err := fmt.Fprintf(out, "%d requests across %d replicas (%s), replayed in %.2fs\n\n",
		r.Results[0].Requests, r.Config.Replicas, r.Source, r.ReplaySeconds); err != nil {
		return err
	}
	if r.TraceSHA256 != "" {
		if _, err := fmt.Fprintf(out, "Replay input SHA-256: %s\n\n", r.TraceSHA256); err != nil {
			return err
		}
	}
	w := tabwriter.NewWriter(out, 0, 4, 3, ' ', 0)
	fmt.Fprintln(w, "FLEET\tPOLICY\tREUSE %\tP95 QUEUE\tP95 TTFT\tP99 TTFT\tP95 E2E\tSLO %\tGOODPUT/s")
	hasSplit := false
	for _, result := range r.Results {
		hasSplit = hasSplit || result.Split != nil
		fmt.Fprintf(w, "%s\t%s\t%.1f\t%.1fms\t%.1fms\t%.1fms\t%.1fms\t%.1f\t%.1f\n",
			fleetLabel(result.Split), result.Policy, result.CacheHitPercent, float64(result.Queue.P95)/1000,
			float64(result.TTFT.P95)/1000, float64(result.TTFT.P99)/1000,
			float64(result.EndToEnd.P95)/1000, result.SLOPercent, result.Goodput)
	}
	if err := w.Flush(); err != nil {
		return err
	}
	tpotSLO := "disabled"
	if r.Config.TPOTTargetUS > 0 {
		tpotSLO = fmt.Sprintf("%.3fms", float64(r.Config.TPOTTargetUS)/1000)
	}
	gapSLO := "disabled"
	if r.Config.WorstGapTargetUS > 0 { gapSLO = fmt.Sprintf("%.3fms", float64(r.Config.WorstGapTargetUS)/1000) }
	fmt.Fprintf(w, "\nOutput pacing (excludes first token; TPOT SLO %s; worst-gap SLO %s)\n", tpotSLO, gapSLO)
	fmt.Fprintln(w, "FLEET\tPOLICY\tREQUESTS WITH INTERVALS\tP95 TPOT\tP95 WORST TOKEN GAP")
	for _, result := range r.Results {
		if s := result.TokenSpacing; s != nil {
			fmt.Fprintf(w, "%s\t%s\t%d\t%.3fms\t%.3fms\n", fleetLabel(result.Split), result.Policy, s.Requests,
				float64(s.TPOT.P95)/1000, float64(s.WorstGap.P95)/1000)
		} else {
			fmt.Fprintf(w, "%s\t%s\t0\tN/A\tN/A\n", fleetLabel(result.Split), result.Policy)
		}
	}
	if err := w.Flush(); err != nil {
		return err
	}
	fmt.Fprintf(w, "\nActive KV reservations (tokens per replica; conservative, not physical VRAM, overtaking limit %d)\n", r.Config.KVBypassLimit)
	fmt.Fprintln(w, "FLEET\tPOLICY\tCAPACITY\tPEAK\tMEMORY-BLOCKED STEPS\tMEMORY-BLOCKED REPLICA-MS\tBACKFILLED\tMAX OVERTAKES")
	for _, result := range r.Results {
		capacity := "unlimited"
		if result.ActiveKV.CapacityTokensPerReplica > 0 {
			capacity = strconv.FormatInt(result.ActiveKV.CapacityTokensPerReplica, 10)
		}
		if m:=result.ActiveKV;result.Split!=nil&&(m.PrefillCapacityTokensPerReplica!=m.CapacityTokensPerReplica||m.DecodeCapacityTokensPerReplica!=m.CapacityTokensPerReplica){
			format:=func(n int64)string{if n==0{return "unlimited"};return strconv.FormatInt(n,10)}
			capacity="P:"+format(m.PrefillCapacityTokensPerReplica)+" / D:"+format(m.DecodeCapacityTokensPerReplica)
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%d\t%d\t%.1f\t%d\t%d\n", fleetLabel(result.Split), result.Policy,
			capacity, result.ActiveKV.PeakTokensPerReplica, result.ActiveKV.BlockedAdmissionSteps,
			result.ActiveKV.BlockedReplicaUS/1000, result.ActiveKV.BackfilledAdmissions, result.ActiveKV.MaxStageOvertakes)
	}
	if err := w.Flush(); err != nil || !hasSplit {
		return err
	}
	fmt.Fprintln(w, "\nSplit fleet stages")
	fmt.Fprintln(w, "FLEET\tPOLICY\tP95 PREFILL QUEUE\tP95 LINK QUEUE\tP95 TRANSFER\tP95 DECODE QUEUE\tPREFILL BUSY\tLINK BUSY\tDECODE BUSY")
	for _, result := range r.Results {
		if s := result.Split; s != nil {
			fmt.Fprintf(w, "%s\t%s\t%.1fms\t%.1fms\t%.1fms\t%.1fms\t%.1f%%\t%.1f%%\t%.1f%%\n",
				fleetLabel(s), result.Policy, float64(s.PrefillQueue.P95)/1000, float64(s.FabricQueue.P95)/1000,
				float64(s.Transfer.P95)/1000, float64(s.DecodeQueue.P95)/1000,
				s.PrefillBusyPct, s.FabricBusyPct, s.DecodeBusyPct)
		}
	}
	return w.Flush()
}

func fleetLabel(split *sim.SplitResult) string {
	if split == nil {
		return "colocated"
	}
	return fmt.Sprintf("%dP+%dD", split.PrefillReplicas, split.DecodeReplicas)
}
