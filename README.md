<div align="center">

# Prefill Lab

**An infrastructure digital twin for LLM inference routing.**

A deterministic discrete-event simulator for prefix caching, scheduling, KV memory pressure, colocated and split serving, and latency/goodput tradeoffs.

[![CI](https://github.com/revankarsushant46-cyber/prefill-lab/actions/workflows/ci.yml/badge.svg)](https://github.com/revankarsushant46-cyber/prefill-lab/actions/workflows/ci.yml)
![Go 1.25+](https://img.shields.io/badge/Go-1.25%2B-00ADD8?logo=go&logoColor=white)
![Model](https://img.shields.io/badge/model-virtual%20clock-475569)

[Workbench](#visual-workbench) · [Quick start](#quick-start) · [Replay API](#local-replay-api) · [Configuration sweeps](#search-configuration-tradeoffs) · [Architecture](#system-design) · [Tests](#verify)

</div>

> **What it is:** a reproducible planning and experimentation tool, with a
> CLI and a bounded authenticated local HTTP integration. It runs a model of
> inference scheduling, not an LLM, an actual GPU load test, or a deployed
> multi-tenant SaaS. Calibrate timings to your own measurements before using
> the results to make infrastructure decisions.

## Why Prefill Lab?

A warm prefix cache can save prefill work, but a congested warm replica may
still deliver the first token later than an idle cold replica. Prefill Lab
allows you to replay the exact same input under several policies and
configuration choices, making such tradeoffs inspectable.

| Explore | Measure |
| --- | --- |
| Four deterministic routing policies | TTFT, queue and E2E p50/p95/p99 |
| LRU prefix reuse and bounded KV admission | Reuse, evictions, peak reservation and backfill |
| Colocated vs split prefill/decode | KV transfers, stage queues and utilization |
| Configuration grids and Pareto frontiers | SLO goodput and token pacing |
| Normalized workload fingerprints | Reproducible input identity across CLI/API |

## Quick start

Go 1.25+; the simulator and HTTP server use the Go standard library.

```sh
git clone https://github.com/revankarsushant46-cyber/prefill-lab.git
cd prefill-lab
go run ./cmd/prefill-lab -requests 1000 -seed 42
go run ./cmd/prefill-lab -trace examples/traffic.jsonl -fingerprint -format json
```

The CLI uses an in-memory virtual clock and starts each replay with empty
caches. No GPU, model credentials, external provider, or database is
required. [Inference Gateway API](https://github.com/kubernetes-sigs/gateway-api-inference-extension) · [NVIDIA Dynamo router design](https://docs.nvidia.com/dynamo/latest/knowledge-base/modular-components/router/router-design)

## Visual workbench

Start the local authenticated service (instructions below), then open
**http://127.0.0.1:8080/** in a browser. The workbench is compiled into the
Go binary and needs no external JavaScript, fonts or provider accounts.

1. Enter your local API bearer token; it is held only in the page.
2. Use the synthetic demo or import metadata-only JSONL. The browser
   replaces tenant strings and prefix IDs with local pseudonyms before
   submitting the request, preserving their equality and prefix order.
   It keeps timestamps and token counts: these may still be sensitive.
   Import supports exact safe-integer prefix IDs and the default 16-token
   block size; use the raw CLI/API for larger uint64 IDs or other block sizes.
3. Edit nominal, sustained-capacity-loss and split-serving fleets, price
   assumptions, traffic pressure (whole trace or a localized burst window)
   and model/SLO settings. The calibration
   panel fits operator-supplied isolated-step observations and shows
   residuals before optionally applying them.
4. Run the actual local simulator, switch among condition-specific
   cost–latency charts, inspect the decision table and export the versioned
   report. Cancellation does not replace a previous complete report.

The embedded UI has no shared login, database, cloud deployment or global
user identity. It is a trusted local engineering workbench; use authorized
metadata only. CI checks the Go API, local anonymization parser, and a
real headless Chrome run with synthetic data, including desktop and mobile
layout overflow, uploaded trace pseudonyms, calibration and actual report
rendering. The browser job also attaches a rendered demo screenshot.

## Fleet sizing example

The visual workstation presents three stages: Scenario (synthetic trace,
arrival pressure and routing), Configure (nominal, sustained-capacity-loss
and split serving fleet options, with editable costs and service objectives),
and Compare. The built-in example compares an 8-replica colocated fleet
against 6 available replicas and 4+4 split serving using 96 synthetic metadata
records. Choose **Load sizing example**, then **Run experiment** to reproduce
the comparison. The decision panel uses the same model's actual compliance
counts in each condition; a fixed fleet/policy qualifies only if its coverage
meets the chosen floor in every condition. Among those qualifying plans, it
finds the exact minimum worst-condition modeled cost per SLO-compliant
request (integer rationals; rounded display cannot break ties). This is a
conservative planning criterion, not a hardware guarantee, cloud bill,
probabilistic forecast or measured service performance. The tested synthetic
example (two policies, normal and 2× traffic, 95% coverage) qualified six
of six plans and selected six replicas with least-work routing at a rounded
worst-condition modeled cost of $0.000018 per compliant request. This result
is specific to the included synthetic inputs and pricing assumptions. No qualifying
plans means no recommendation. Adjust the coverage floor on the completed
report without rerunning; raw JSON export preserves the original engine report.

## SLO failure attribution

Each result now counts distinct failed requests, overlapping individual
TTFT/E2E/TPOT/worst-gap misses, multi-criterion misses and exact failed-criterion
patterns (a bounded fifteen-key histogram). A request is counted once in
`any`, so `requests - slo_met == slo_failures.any`. Individual columns
can overlap; TPOT is evaluated only when enabled and when at least two
output tokens exist. The workbench exposes the actual counts for each
fleet/policy in Compare; disabling TPOT changes neither latency nor
failure counts for other criteria. All values are modeled, not GPU
observations.

## Worst inter-token gap objective

The optional `-worst-gap-slo-us` (API and Twin configuration
`worst_gap_target_us`, Configure → Model timing) limits the largest
single interval between output tokens. Zero disables it. TPOT remains
an independently optional average-interval target; one-token responses
are exempt from both pacing constraints. Exact counts reconcile with the
distinct SLO-failure attribution, including combinations. The new
threshold changes SLO goodput, not the event clock or routing. As an
analytic case, tokens emitted at 11, 21 and 27 µs have TPOT 8 µs and
worst gap 10 µs. A 9 µs worst-gap SLO rejects that request even if its
8 µs TPOT target passes.

## Decode-paced mixed prefill scheduling

The optional `-mixed-prefill-budget` (configuration
`mixed_prefill_tokens_per_step`, Configure → Model timing) caps the
prefill work in colocated iterations that also produce decode tokens.
Zero inherits the regular budget; a positive cap cannot exceed that
budget. Prefill-only and decode-only split stages are unchanged. The
same selected work determines both elapsed iteration time and token
consumption; arrivals cannot retroactively change an in-progress step.
Results report mixed iterations and those actually limited. Compare
shows these alongside per-request TPOT and worst-gap percentiles.

In the two-request analytic mixed-prefill fixture, the baseline first
response emits at 11, 21 and 27 µs (worst gap 10 µs), while a one-token
mixed cap emits at 11, 18 and 25 µs (worst gap 7 µs). The second response
then completes at 34 rather than 27 µs: a genuine scheduling tradeoff,
not an unconditional speedup. With an 8 µs worst-gap SLO the first
request moves from failure to passing. These are virtual-clock
model expectations, not GPU measurements.

## Committed-KV fit routing

Enable `-kv-fit-routing 1` (API/Twin config `kv_fit_routing: 1`, or
Scenario → Prefer committed KV fit) to experiment with a conservative
memory-aware placement heuristic. Replica queue insertion maintains a
constant-time pending token-reservation sum, removed on admission. Among
replicas where active plus queued reservations and the new request fit the
stage's effective limit, the existing routing score chooses the winner.
With no fitting replica it falls back to the original score, and without
a capacity limit all candidates remain eligible. Ingress round-robin
retains its strict rotation; split decode placement can use the fit
preference irrespective of ingress policy. No existing queued request is
migrated; there is no token eviction or physical GPU allocator.

The reports count ingress and decode decisions changed by this
preference. A warm-but-memory-full cache-first replica can be skipped in
favor of a cold replica, trading prefix reuse for lower queue delay.
An analytic split test routes a small request away from a worker with
lower output debt but insufficient remaining KV commitment, reducing
decode queue delay without exceeding the cap. Benefits are model- and
trace-dependent, not guaranteed or measured GPU accelerations.

## Asymmetric active KV budgets

Split serving can use different memory budgets for prefill and decode
hardware. The existing `active_kv_tokens_per_replica` remains the shared
fallback (0 means unbounded in the model). Optional positive
`prefill_active_kv_tokens_per_replica` and
`decode_active_kv_tokens_per_replica` override it independently in
split configurations; 0 inherits the shared value. Colocated replicas
use the common limit and reject stage-specific overrides. These are
conservative token reservations, not actual physical VRAM.

Prefill-only admission reserves the prompt; decode and colocated
admission reserve prompt plus the known output length. Each request is
preflighted against every effective stage of every candidate before
replay, including sweep and Twin overrides. Stage-specific limits use
the same bounded oldest-fit backfill and fairness credits. Results
retain aggregate memory-blocked iterations and now include effective
prefill/decode capacities, stage-level blocked admission counts, and
separate peak reservations. The browser's **Memory and queue diagnostics**
shows these actual model outputs beside queue and transfer percentiles.

For an analytic two-request split example, use one prefill and one decode
replica, batch 2, common fallback 5 tokens, prefill limit 4, decode limit
10, and two simultaneous 4-prompt/4-output requests. At 1M prefill
tokens/s, 1µs overhead, 1µs decode and 1µs transfer serialization, the
simulation completes at 22µs with one memory-blocked step at each stage.
The old common limit of 5 correctly cannot admit the full decode request;
the asymmetric overrides make this plan feasible. Increasing the budgets
to 8/16 removes memory-induced blocking. No physical GPU timing is
claimed. Reproduce the case with the included two-record fixture:

```sh
go run ./cmd/prefill-lab -trace examples/asymmetric-kv.jsonl -replicas 2 -splits 1 -batch 2 -cache-blocks 0 -active-kv-tokens 5 -prefill-active-kv-tokens 4 -decode-active-kv-tokens 10 -prefill-budget 8 -prefill-rate 1000000 -step-overhead-us 1 -decode-step-us 1 -kv-bytes-per-token 1 -fabric-mib-per-sec 1000000 -fabric-latency-us 0 -policies round-robin -format json
```

CLI flags: `-prefill-active-kv-tokens` and `-decode-active-kv-tokens`
are available with positive `-splits` values; zero inherits
`-active-kv-tokens`. The HTTP replay/sweep/Twin endpoints accept the
same model configuration fields. In Twin, adjust each split fleet's
stage overrides separately in Configure, run, and inspect the
per-condition diagnostics. Timing stress preserves the same allocation
and stage capacities.

## Timing sensitivity experiments

Optional Twin condition fields model deterministic adverse timings,
independently of arrival compression. `prefill_rate_scale_ppm` and
`fabric_rate_scale_ppm` accept 100,000–1,000,000 (10–100% throughput),
and `decode_step_scale_ppm` accepts 1,000,000–5,000,000 (100–500% of
nominal decode compute duration). Omission means 100%; an unchanged
baseline is required. Conditions must have unique names and effective
factor combinations. Throughput is rounded down and duration up to
integer model units; invalid effective timings reject the whole
experiment. Fabric scale affects only split-serving configurations.
Prices, topology, capacity, SLOs, fixed iteration overhead and fabric
propagation latency remain unchanged.

In the visual workstation, select traffic pressure and turn on
**Include slower compute and fabric**. The default adverse case keeps
70% of prefill rate, 150% of decode duration and 50% of split throughput,
and replays the same pressure condition. It is additional to nominal
and arrival-only conditions, not a replacement; the existing 32-scenario
and aggregate token-work limits still apply. The response returns the
actually simulated effective `config` plus unchanged nominal
`fleet_config` on stressed rows. The minimax selector verifies effective
timings and nominal allocation before comparing one fixed plan across
conditions. Workload fingerprints intentionally identify arrivals and
token/prefix records, not the timing model. This deterministic sensitivity
case is not a confidence interval, probability of failure, GPU
measurement, or claim about a real cloud provider.

Analytic regression: a four-token request with 1µs overhead, 1M
prefill tokens/s and 5µs decode completes in 11µs in the original
model. Halving prefill throughput and doubling decode duration yields
20µs under identical arrivals; both requests miss a 15µs completion SLO.
A 0.5MiB split transfer at 1000MiB/s plus 10µs propagation is 510µs,
versus 1010µs at half throughput. These are integer virtual-clock
test fixtures, not hardware measurements.

## Browser-local WebAssembly edition

Build the same Go simulator as a static browser worker (Go 1.25+, Bash):

```sh
bash scripts/build-browser.sh dist
```

Serve `dist/` using an ordinary HTTP static server; opening the HTML file
directly is not supported. The worker loads only its local runtime files,
then performs the same bounded Twin and calibration computations in-process.
No bearer token, remote API, provider calls, trace upload, or persistent
storage are needed. Cancel terminates the worker; the UI also enforces a
30-second deadline. The compiled runtime and source SHA are uploaded by
CI only after actual Chromium parity (the result equals the native Go API
on the same synthetic fixture), interaction, cancel and responsive checks.
This remains a virtual-clock simulation, not a physical GPU test. The
native local API remains available unchanged with its bearer-token guard.

## Local replay API

Integrate the exact same simulation engine with your own dashboard, CI
runner or experiment orchestrator. The server listens **only** on a numeric
loopback IP and requires an operator-supplied bearer token. It does not
persist traces, execute a shell, invoke providers or access arbitrary files.

On a POSIX shell, create a fresh local credential and start the server:

```sh
export PREFILL_LAB_API_TOKEN="$(openssl rand -hex 32)"
go run ./cmd/prefill-api
```

In PowerShell 7:

```powershell
$env:PREFILL_LAB_API_TOKEN = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
go run ./cmd/prefill-api
```

In another terminal with the same operator token securely set in its
environment, send the included [analytic request fixture](examples/replay-api.json).
The following shell example uses the existing environment variable; do not
copy the credential into a repository or share it in logs.

```sh
curl -fsS http://127.0.0.1:8080/healthz
curl -fsS http://127.0.0.1:8080/v1/replay \
  -H "Authorization: Bearer $PREFILL_LAB_API_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary @examples/replay-api.json
```

PowerShell 7 equivalent:

```powershell
Invoke-RestMethod -Uri http://127.0.0.1:8080/v1/replay -Method Post `
  -Headers @{ Authorization = "Bearer $env:PREFILL_LAB_API_TOKEN" } `
  -ContentType 'application/json' -InFile examples/replay-api.json
```

| Endpoint | Contract |
| --- | --- |
| `GET /healthz` | Minimal liveness, no credentials or config disclosed |
| `POST /v1/replay` | Authenticated JSON object: `trace` (array of the same records accepted by JSONL), optional `config` (numeric overrides of the CLI defaults), `policies` (1–4 distinct names, defaults to all four), optional `expected_replay_sha256` |
| `POST /v1/sweep` | Same authenticated input and a required `configurations` list of bounded numeric overrides; returns exact Pareto frontier with witnesses |
| Successful replay | Schema version 1, effective config, virtual-clock model label, normalized replay SHA-256, and complete ordered results |
| Rejected replay | JSON `error` and `detail`; no partial metrics |

The included two-request fixture produces model-expected p95 completion
latency of 15 µs for each policy with identical ten-token peak reservations.
It is a deterministic virtual-clock regression, **not GPU performance**.

The service bounds each body to 2 MiB, 1,024 trace records, 65,536 prefix
entries and one million combined prompt/output tokens across every policy/configuration scenario. It
caps a scenario to 16 replicas, batch size 128 and 8,192 reusable cache
blocks per replica. It rejects excess concurrency with HTTP 429 instead
of queueing unbounded work (default two active requests; `-concurrent`
accepts 1–4). `-deadline` defaults to 15s with a 30s maximum, and request
and header reads have separate timeouts. These are conservative admission
limits, not a measured memory or throughput guarantee.

Status codes: 401 missing/incorrect token, 409 input fingerprint mismatch,
413 oversized body, 415 unsupported media/encoding, 422 malformed or
out-of-range experiment, 429 busy, 504 cancelled/deadline. Results are
noncacheable and don't include source records. The CLI and API share one
versioned normalized fingerprint implementation. Separate replays cannot
share cache or request state.

### Compare configurations through the API

Try the [two-configuration sweep fixture](examples/sweep-api.json), which
uses the same two requests and model constants as the replay fixture.

```sh
curl -fsS http://127.0.0.1:8080/v1/sweep \
  -H "Authorization: Bearer $PREFILL_LAB_API_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary @examples/sweep-api.json
```

The JSON has the same `trace`, `config`, optional `policies` and fingerprint
gate as `/v1/replay`, plus `configurations`: an ordered array of up to eight
distinct effective configurations. Each overrides only `batch_size`,
`prefill_tokens_per_step`, `kv_bypass_limit`, `prefill_replicas`, and/or
shared or stage-specific active KV capacity fields from the base configuration. This keeps the underlying workload, block
size, SLO and compute constants identical. There are at most 32
configuration-policy scenarios; the one-million-token-work limit counts
all of them. A single admission slot and deadline cover the entire sweep;
all scenarios run sequentially from empty caches on one immutable trace.
A failed or cancelled scenario produces no partial frontier.

The versioned result contains ordered `scenarios` with effective configs and
metrics, `pareto_objectives`, `frontier_ids` and a deterministic `dominated_by`
witness for dominated scenarios. The CLI and API share the same exact
integer-ratio Pareto implementation. The analytic fixture verifies 22 µs
versus 15 µs simulated p95 completion; the two batch-size-two policy
scenarios tie and both remain on the frontier. The actual entrypoint
parity test compares all scenarios, objectives, witnesses and the fingerprint.

### Infrastructure digital twin

`POST /v1/twin` runs an authenticated bounded stress experiment using the
same simulator. Start from the included [cost and traffic fixture](examples/twin-api.json):

```sh
curl -fsS http://127.0.0.1:8080/v1/twin \
  -H "Authorization: Bearer $PREFILL_LAB_API_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary @examples/twin-api.json
```

The envelope uses the same `trace`, base `config`, `policies`, and
`expected_replay_sha256`. Add:

- `conditions`: 1–4 named simulation conditions with distinct effective
  factor combinations. `arrival_scale_ppm` is 100,000 to 1,000,000. Include
  the unmodified 1,000,000 baseline (all timing factors neutral); 500,000 halves all inter-arrival spacing relative to
  the first arrival, preserving request order, token lengths and prefix
  relationships. This is a compressed counterfactual workload (not a
  guarantee of exactly double throughput or a recorded production burst).
- `fleets`: 1–4 named fleet options with an operator-supplied price
  (1 to 100,000,000 micro-USD per replica-hour). Supply either
  `replica_hourly_cost_microusd` for a uniform fleet, or both
  `prefill_hourly_cost_microusd` and `decode_hourly_cost_microusd`
  for split serving. The two price formats are mutually exclusive.
  Optional `overrides` that adjust replicas, prefill split,
  batch/cache/KV capacity, bypass, prefill budget, compute timing or
  transfer throughput/latency. Workload block size and SLO thresholds
  remain fixed. Reduced replicas model **sustained unavailable capacity**,
  not timed failure detection, retry, failover or recovery.

Conditions × fleets × policies must total at most 32 scenarios, with the
same combined token-work, body, trace, concurrency and deadline bounds.
A candidate fleet that cannot admit an entire request under its effective active KV
reservation is rejected before any replay. The base config is a template, not a separate candidate. The service does not invent
results for infeasible plans.

The response reports each condition's transformed workload fingerprint, full
model config, scenario metrics and **separate per-condition Pareto frontier**
(TTFT/E2E, TPOT for multi-token outputs, SLO goodput, estimated USD cost per
compliant request). Never rank different offered-load conditions on the same
frontier. Scenarios with zero compliant requests report null cost per
compliant request and are not recommended.

Modeled cost is allocated replicas × simulated elapsed hours × supplied
replica-hour price. It assumes all configured replicas are billed for the
whole simulated interval regardless of utilization, ignores minimum billing,
storage, network and transition costs, and is not an actual cloud bill.
Big-integer rational comparisons avoid overflow and rounding-induced false
ties; displayed micro-USD values are rounded upward. The example’s
virtual-clock elapsed times, 111 µs baseline and 61 µs compressed, and
costs are analytically checked, not measured GPU speed or actual prices.

### Localized pressure and post-burst carryover

Whole-trace scaling is still the default. To test a transient offered-load
spike, enable **Apply pressure only in a window** in the workbench, or add
`burst_window` to `POST /v1/twin`. Its integer `start_us` and `end_us` are
relative to the first original arrival. Use a half-open interval at least
10 µs long, contained within the recorded arrival span and containing at
least one source request. All conditions share the same source window.

Only arrival spacing **inside** that interval is compressed. Pre-window
arrivals are unchanged; post-window arrivals shift earlier by the removed
duration but retain all their inter-arrival spacings. The one-million-ppm
baseline is unchanged. Request order, token counts and tenant/prefix
relationships are preserved. Because integer virtual-time scaling can
create coincident arrivals, cohort membership is determined by the
original source timestamps rather than reassigned after compression.

Each scenario runs once continuously, carrying queue, active KV and prefix
state across the boundaries. Optional `arrival_phases` includes before,
during and after cohorts with request counts, exact TTFT/completion/queue
percentiles, SLO counts and rates, and TPOT/gap where applicable; empty
cohorts have null percentile/rate values. The condition's
`transformed_burst_window` is relative to first arrival; the phase
`window_end_us` is the absolute virtual-clock boundary. The backlog fields
count before/during source arrivals whose completion exceeds that boundary
and the time from boundary to their last completion. A completion exactly
at the boundary is not outstanding. These are completion-tail diagnostics,
**not** a guaranteed fleet recovery time, failure detection or a period
of fully restored SLO service; post-window arrivals can still queue.

Try the independently checked [localized burst fixture](examples/windowed-twin.json):

```sh
curl -fsS http://127.0.0.1:8080/v1/twin \
  -H "Authorization: Bearer $PREFILL_LAB_API_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary @examples/windowed-twin.json
```

With one serial replica, each request takes 11 virtual µs. The original
source window [20,60) has one outstanding prior arrival and a 4 µs
completion tail; compressing it by 2× yields [20,40), three outstanding
prior arrivals, a 24 µs tail and post-window cohort p95 end-to-end latency
35 µs rather than 15 µs. The actual simulator and separate serial-stage
test assert these values, including split-stage queue accounting and
unchanged aggregate results with phase collection. They are deterministic
model expectations, not measured GPU latency.

### Calibrate model timings from isolated-step observations

`POST /v1/calibrate` takes `prefill` (2–32 objects with `tokens` and
`elapsed_us`, at least two distinct token counts) plus `decode_elapsed_us`
(1–32 isolated decode-step timings including fixed overhead).

```sh
curl -fsS http://127.0.0.1:8080/v1/calibrate \
  -H "Authorization: Bearer $PREFILL_LAB_API_TOKEN" \
  -H 'Content-Type: application/json' \
  --data-binary @examples/calibrate-api.json
```

The fitted prefill rate uses a Theil–Sen median pairwise slope, fixed
overhead uses the median intercept, and decode cost uses the median
observed decode iteration less fitted overhead. The report provides
rounded simulator parameters and mean/max absolute residuals computed
against the integer-ceiling simulator equation, plus observed token-count
range. Apply these parameter values to your base config (or a fleet
override). The supplied fixture is deliberately synthetic and includes an
outlier; its residual exposes that the linear model does not explain every
sample. No live benchmark is run, and residuals are not confidence intervals,
holdout verification or evidence that unmeasured operating points are accurate.
Use isolated steps from a known, consistent batch/hardware configuration,
then validate separately against recorded traffic.

**Deployment boundary.** This implementation is for trusted loopback
clients. It does not implement TLS, public identity/organizations, per-user
quotas, durable experiment storage, billing, background jobs, or public
internet isolation. Do not expose it using a tunnel or reverse proxy without
designing those controls. Use the CLI for larger local experiments. Python,
JavaScript or Go clients can consume the versioned JSON responses directly.

## What a request goes through

Imagine a support chatbot that puts the same 1,024-token handbook before each customer's question. The model first reads the prompt and builds an internal record called the **KV cache**. This step is **prefill**. The model then uses that record to generate the answer one token at a time. This step is **decode**.

If a replica still has the handbook's KV state, it can reuse it even when the question changes. Suppose that saves 40 ms of reading, but the warm replica has 150 ms more work queued than a cold replica. Routing to the cold replica can get the first token out sooner. If the warm replica is only 10 ms busier, the same cache hit can pay off.

Each simulated request has an arrival time, a list of reusable prefix blocks, an input length, and an output length. The simulator advances a virtual clock through queueing, compute, and evictions. It gives every routing policy the same inputs so differences come from how the policy handles the workload. A p95 time to first token of 630 ms means at least 95% of requests started answering within about 630 ms.

## Run

Requires Go 1.25 or later. The CLI uses the Go standard library.

```sh
go run ./cmd/prefill-lab
go run ./cmd/prefill-lab -requests 100000 -rate 160 -profile burst -seed 42
go run ./cmd/prefill-lab -trace examples/traffic.jsonl -format json
go run ./cmd/prefill-lab -h
```

The table reports prompt token reuse, queue latency, time to first token (TTFT), end-to-end latency, and SLO goodput. A request meets the SLO if it finishes within both thresholds and, when enabled, meets the TPOT target for multi-token outputs. The defaults are 250 ms for TTFT and 3 seconds for end-to-end latency. Goodput divides the number that meet both thresholds by the simulated time from first arrival to last completion. JSON includes the configuration, p50/p95/p99 latencies, eviction counts, and replica utilization.

| Policy | Endpoint selection |
| --- | --- |
| `round-robin` | Rotate through replicas. |
| `least-work` | Minimize estimated outstanding prefill and decode work. |
| `cache-first` | Maximize contiguous prefix reuse, then minimize outstanding work. |
| `balanced` | Minimize outstanding work plus the estimated prefill time for this request's uncached tokens. |

## One million requests

```sh
go run ./cmd/prefill-lab -requests 1000000 -rate 160 -profile burst -seed 42 -parallel 4
```

This historical replay predates the active KV and token-pacing metrics; rerun the command for the newer implementation. Each policy replayed the same synthetic burst trace across eight replicas with 4,096 reusable blocks per replica. The four replays processed 77,775,073 simulated replica iterations in 46.43 seconds of wall time on an AMD Ryzen 5 5625U using Go 1.27.0 on Windows.

| Policy | Prompt reuse | p95 TTFT | p99 TTFT | p95 end to end | SLO met | SLO goodput |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Round robin | 68.1% | 864 ms | 1,292 ms | 1,641 ms | 71.6% | 114.5 req/s |
| Least work | 68.3% | 740 ms | 958 ms | 1,494 ms | 73.0% | 116.7 req/s |
| Cache first | 81.2% | 3,287 ms | 6,337 ms | 3,767 ms | 79.7% | 127.5 req/s |
| Balanced | 78.3% | 614 ms | 807 ms | 1,218 ms | 77.1% | 123.4 req/s |

Balanced cut p95 TTFT by 29% versus round robin. Cache first delivered the most SLO-compliant requests per second, with a p99 TTFT of 6.34 seconds. This trace exposes the tradeoff between serving more requests inside a fixed SLO and protecting the latency tail during hotspots.

## Split prefill and decode

A colocated replica reads the prompt and generates the answer on the same worker. A disaggregated fleet assigns those phases to separate pools. Each pool can be sized independently. Every request also needs to move its prompt KV state over the network before decoding can start. [NVIDIA Dynamo disaggregated serving](https://docs.nvidia.com/dynamo/v1.7.1/kubernetes/disaggregated-serving/overview)

```sh
go run ./cmd/prefill-lab -requests 50000 -rate 160 -seed 42 -policies balanced -splits 0,4,6
go run ./cmd/prefill-lab -requests 50000 -rate 160 -seed 42 -policies balanced -splits 0,4,6 -fabric-mib-per-sec 65000
```

`-splits 0,4,6` compares colocated serving, four prefill plus four decode replicas, and six prefill plus two decode replicas. All three get the same total of eight replicas and the same arrivals. `-kv-bytes-per-token`, `-fabric-mib-per-sec`, and `-fabric-latency-us` control the transfer model. JSON reports p50/p95/p99 for each stage, total bytes transferred, and utilization per pool and link.

| Fleet | Fabric bandwidth | p95 TTFT | p95 prefill queue | p95 link queue |
| --- | ---: | ---: | ---: | ---: |
| Colocated | — | 0.63 s | — | — |
| 4 prefill / 4 decode | 25,000 MiB/s | 234.29 s | 50.46 s | 183.36 s |
| 4 prefill / 4 decode | 65,000 MiB/s | 51.13 s | 50.46 s | 0.02 s |
| 6 prefill / 2 decode | 65,000 MiB/s | 1.53 s | 0.48 s | 0.67 s |

In this simulated burst workload, raising bandwidth cleared most of the transfer backlog while keeping the prefill bottleneck. Moving two replicas to prefill cut that queue, and the colocated fleet still had the best p95. Stage percentiles are computed independently. The p95 requests for different stages can be different requests.

## Model active KV memory pressure

A batch-size limit alone can admit many long prompts even when the active KV
state would exceed the memory available to a replica. Set
`-active-kv-tokens` to impose a separate, conservative capacity for active
requests (0 keeps unlimited admission and still reports peak reservations).

```sh
go run ./cmd/prefill-lab -requests 10000 -seed 42 -policies balanced -active-kv-tokens 32768
go run ./cmd/prefill-lab -requests 10000 -seed 42 -policies balanced -splits 0,4,6 -active-kv-tokens 32768 -format json
```

Colocated and decode workers reserve the entire prompt plus planned output
length when a request is admitted. A prefill-only worker reserves the prompt
and releases that reservation at handoff to the fabric. The decode worker
reserves the full prompt-plus-output size again when it admits the delivered
request. Completed requests release their reservation. A request that exceeds
capacity even on an empty decode worker is rejected before replay; otherwise
admission stays FIFO by default when the head will not fit, even if a smaller
request behind it might fit.

This intentionally models a worst-case reservation, not a physical GPU
allocator: the future output length is known from the trace, reusable prefix
cache blocks are managed separately, and shared prefixes do not reduce active
reservations. Prompt KV in flight between pools is not counted in replica
residency. No paging, swapping or actual GPU allocations are performed.

The table and JSON expose the peak reserved tokens on any replica,
memory-blocked admission iterations and summed replica-microseconds during
which an otherwise open batch slot could not admit the queue head. The latter
can overlap between replicas: it is not elapsed wall time and is not a
per-request latency. JSON also includes separate prefill and decode peaks for
split fleets. To compare with a baseline, replay the same trace or seed with
capacity 0; the routing policies themselves do not change in this model.

### Reproduce a small scheduler check

The bundled [two-request trace](examples/kv-capacity.jsonl) uses two
four-token prompts and one output token each, arriving together. Compare
unlimited residency against a five-token capacity:

```sh
go run ./cmd/prefill-lab -trace examples/kv-capacity.jsonl -replicas 1 -batch 2 -prefill-budget 8 -prefill-rate 1000000 -step-overhead-us 1 -decode-step-us 5 -cache-blocks 0 -policies round-robin -active-kv-tokens 0 -format json
go run ./cmd/prefill-lab -trace examples/kv-capacity.jsonl -replicas 1 -batch 2 -prefill-budget 8 -prefill-rate 1000000 -step-overhead-us 1 -decode-step-us 5 -cache-blocks 0 -policies round-robin -active-kv-tokens 5 -format json
```

The regression test asserts that unlimited capacity admits both requests,
peaking at 10 reserved tokens and 15 µs p95 end-to-end latency. A capacity of
five admits one at a time, peaking at five tokens, with an 11 µs p95 queue and
22 µs p95 end-to-end latency. These are virtual-clock model expectations, not
hardware benchmark measurements.

### Compare FIFO admission with bounded backfill

When KV capacity is enabled, add `-kv-bypass-limit N` (default 0, up to
1024) to admit a smaller request when the oldest queue entry cannot fit.
The scheduler checks up to 32 entries after the head, takes the oldest
fitting request, and increments the overtake count for **every** skipped
request. Any request whose count has reached N is a barrier against later
admissions, even when it is not at the head. A fitting head always has
priority. The counter applies within a replica queue stage and resets at
split decode delivery. This bounds reordering, not absolute wait time.
The search and queue shifts have bounded cost; no unbounded search or
sorting of waiting requests is needed.

For example, the analytic [four-request trace](examples/kv-backfill.jsonl)
contains a 6-token reservation, a second 6-token reservation, and two
2-token reservations, all at the same arrival time. With capacity 8 and
one allowed overtake, the first small request can fill unused memory; the
second waits until the blocked large request is admitted.

```sh
go run ./cmd/prefill-lab -trace examples/kv-backfill.jsonl -replicas 1 -batch 4 -prefill-budget 8 -prefill-rate 1000000 -step-overhead-us 1 -decode-step-us 5 -cache-blocks 0 -policies round-robin -active-kv-tokens 8 -kv-bypass-limit 0 -format json
go run ./cmd/prefill-lab -trace examples/kv-backfill.jsonl -replicas 1 -batch 4 -prefill-budget 8 -prefill-rate 1000000 -step-overhead-us 1 -decode-step-us 5 -cache-blocks 0 -policies round-robin -active-kv-tokens 8 -kv-bypass-limit 1 -format json
```

The deterministic model assertions are FIFO p95 queue 35 µs and makespan
43 µs, versus bounded-backfill p95 queue 23 µs and makespan 36 µs, with
peak reservation 8 in both cases. Request one finishes 1 µs later during
backfill, illustrating its potential impact on long jobs. These results
are virtual-clock values, not hardware speedups. JSON and the table expose
backfilled admissions and maximum overtakes per request stage; blocked
iteration counts represent an open slot with a queue head that cannot fit
and no allowable fitting replacement.

## Measure streaming latency, not just completion

Two policies can have similar time to first token (TTFT) and end-to-end
latency but give very different streaming experiences. A long mixed
prefill/decode iteration can delay the next token while other intervals remain
short.

Prefill Lab reports both **time per output token (TPOT)** and a worst
inter-token gap per request. For an output of N tokens with N ≥ 2:

- TPOT = ceil((end-to-end latency − TTFT) / (N − 1)), in microseconds.
- Worst gap = maximum delay between consecutive output-token completion times.

JSON includes p50/p95/p99 of these **per-request** values in
`token_spacing`, with the number of requests containing intervals. The table
shows p95 TPOT and p95 worst gap. They exclude the time before the first token;
single-token outputs have no interval and do not enter these percentiles. An
all-single-token trace reports N/A rather than made-up zero latency.

Use `-tpot-slo-us` for an optional third SLO criterion. Zero (default) disables
it and preserves the original TTFT/E2E goodput definition. A positive value
requires multi-token requests to meet the average interval threshold in
addition to their existing SLOs. Single-token requests continue to use the
TTFT/E2E criteria. This threshold does not change routing or scheduling.

### Reproduce a mixed-batch stall

```sh
go run ./cmd/prefill-lab -trace examples/token-spacing.jsonl -replicas 1 -batch 2 -prefill-budget 4 -prefill-rate 1000000 -step-overhead-us 1 -decode-step-us 5 -policies round-robin -tpot-slo-us 7 -format json
```

This analytic fixture has a three-token output followed by a one-token
output that arrives during decode. The first request
completes tokens at 11, 21 and 27 µs in the model; regression tests assert
TPOT 8 µs and worst gap 10 µs.
The second request has no token interval. A 7 µs TPOT target reduces
SLO-compliant requests from two to one, with the same simulated timings.
These values describe the virtual clock, not measured GPU performance.

The simulator stores only the previous token timestamp and largest gap for
each active session. Exact pacing percentiles require two arrays sized to
requests with intervals, not arrays of every token timestamp.

## Search configuration tradeoffs

A routing policy that wins at one batch size or prefill chunk size may lose
at another. Opt into a bounded configuration sweep rather than running
separate commands and manually collecting results. Every candidate replays
the **same** immutable trace from empty caches, with the same replica count,
active-KV and prefix-cache capacities, model time constants and SLOs.

```sh
go run ./cmd/prefill-lab -requests 2000 -seed 42 -policies balanced,least-work -splits 0,4 -sweep-batches 8,24 -sweep-prefill-budgets 256,768 -format json
go run ./cmd/prefill-lab -trace examples/kv-backfill.jsonl -replicas 1 -batch 4 -prefill-budget 8 -prefill-rate 1000000 -step-overhead-us 1 -decode-step-us 5 -cache-blocks 0 -active-kv-tokens 8 -policies round-robin -sweep-kv-bypass-limits 0,1
```

The optional axes are `-sweep-batches`, `-sweep-prefill-budgets` and
`-sweep-kv-bypass-limits`. Each takes a comma-separated integer list.
An omitted axis uses the usual single setting; an explicitly swept axis
cannot also be set with its single-setting flag. Grid order is batch →
prefill budget → bypass limit → split → policy, in the supplied list
orders, regardless of parallel execution. A positive bypass candidate
requires a positive fixed active-KV capacity.

The sweep validates every configuration before replay, rejects repeated
axis values and caps the Cartesian product at **64 scenarios**, the total
request/scenario product at two million, and concurrent replays at eight.
For recorded traces, the request cap is enforced during parsing, before
retaining excess requests. Sweep trace ingestion also stops at 128 MiB
of encoded input or eight million total prefix entries (including repeated
prefixes); these caps reduce allocation risk while loading the trace, not
a guarantee of peak process memory. Seeded traces retain their existing
shared-prefix generator. The ordinary CLI does not have these new sweep caps.
The bound counts request replays, not all simulated compute iterations;
use small traces for rapid iteration. Work is grouped by configuration
and each group uses the existing parallel policy/split worker pool.
If any replay fails or the run is cancelled, no partial frontier is emitted.
The ordinary (non-sweep) CLI retains its existing output without explicit fingerprint options.

A candidate is marked Pareto-optimal if no other candidate is no worse
on every objective and strictly better on at least one:

- Minimize p95 time to first token and p95 end-to-end latency.
- Minimize p95 TPOT when the trace has multi-token outputs.
- Maximize SLO goodput, comparing the exact fraction SLO passes / simulated
  duration rather than rounded decimal rates.

No arbitrary score weights are used. Tied configurations remain on the
frontier; dominated rows name a specific dominating scenario. Since all
scenarios have the same model-visible requests, TPOT eligibility is the
same throughout. The small grid uses a direct O(scenarios²) dominance
scan. This is a frontier **within the explored configurations** and
model objectives, not a proof of global optimum or a measurement of
hardware efficiency. It does not rank real cost or actual GPU VRAM.

Sweep JSON uses `kind: configuration_sweep`, schema version 1, full
configuration and existing metrics for each scenario, explicit objectives,
a list of frontier IDs and one dominating witness per dominated scenario.
It includes a SHA-256 fingerprint of the normalized replay input: a
versioned, fixed-width encoding of block size, request count, arrival
times, prompt/output lengths and ordered compiled prefix-block IDs.
The digest verifies replay input identity, not the original trace file's
bytes or the identity of its author. It deliberately excludes file paths,
tenant strings, and textual serialization. This is not a privacy guarantee
for a shared digest; keep confidential workload fingerprints private.
The seeded generator's options are also included for synthetic runs.

### Pin a replay input across separate experiments

Ordinary policy comparisons can opt into the same normalized digest with
`-fingerprint` (table and JSON); without this option their existing output
format is unchanged. Save the digest from a successful run and pass it to
any ordinary comparison or sweep with `-expect-replay-sha256 SHA256`. The
CLI validates the 64 hexadecimal characters before loading a trace, hashes
the compiled input once, and rejects a mismatch before simulating any
candidate or writing a report. Supplying an expected digest automatically
includes the digest in the report.

For example, obtain a baseline digest and use it to guard a later sweep
(replace `SHA256_FROM_BASELINE` with the reported value):

```sh
go run ./cmd/prefill-lab -trace examples/kv-capacity.jsonl -policies balanced -fingerprint
go run ./cmd/prefill-lab -trace examples/kv-capacity.jsonl -policies balanced -sweep-batches 1,2 -expect-replay-sha256 SHA256_FROM_BASELINE -format json
```

The fingerprint pins the normalized workload and block size, not the routing
policy, model timings, simulator version or original file bytes. Keep the
reported configurations and exact source revision alongside the digest for
reproducible experiments. Input identity does not establish hardware
performance or provenance of the source trace.

For an exact regression case, compare batch sizes one and two using
`examples/kv-capacity.jsonl` with no active-KV capacity limit:

```sh
go run ./cmd/prefill-lab -trace examples/kv-capacity.jsonl -replicas 1 -sweep-batches 1,2 -prefill-budget 8 -prefill-rate 1000000 -step-overhead-us 1 -decode-step-us 5 -cache-blocks 0 -policies round-robin
```

The two-request virtual-clock fixture gives 22 µs versus 15 µs p95
end-to-end latency, with all SLOs met in both. Batch two dominates batch
one in the tested grid; the regression test verifies the witness and
frontier. These are simulated timing expectations, not GPU benchmarks.

## Trace input

Supply arrival-ordered JSON Lines using microseconds relative to the start of the trace. The `-trace` pathname must resolve to a regular file, not a directory, named pipe or other special file. In sweep mode a regular file already larger than the encoded-byte limit is rejected before parsing; the incremental parser still enforces the limit while reading. Records with the same timestamp retain their input order.

```json
{"arrival_us":22000,"tenant":"docs","prefix_blocks":[11,12,13],"prompt_tokens":224,"output_tokens":30}
```

`prefix_blocks` contains ordered IDs for the reusable leading token blocks. The default block size is 16 tokens. Give identical blocks the same ID within a tenant. Prefill Lab interns each block with its preceding prefix and tenant, so matching stops at the first divergent block. Omit the array or use an empty array for a request with no reusable prefix. Null values and duplicate or incorrectly cased field names are rejected rather than silently changing the trace. Invalid UTF-8 and unpaired UTF-16 surrogate escapes in a tenant identifier are rejected to prevent different malformed identifiers collapsing into the same cache identity. Valid Unicode and paired escapes are accepted. Each row supplies the complete prompt length and a recorded or planned output length.

The synthetic workload uses Zipf-distributed prefix popularity across eight tenants. The `burst` profile periodically concentrates requests on one prefix while raising the arrival rate. The `steady` profile keeps the arrival rate and popularity distribution constant.

## System design

```mermaid
flowchart LR
    A[Trace or seeded generator] --> B[Immutable arrival stream]
    B --> C[One replay per routing policy]
    C --> D[Endpoint picker]
    D --> E[Per-replica admission queue and active batch]
    E --> F[Prefill iterations]
    F --> G[Per-replica LRU prefix cache]
    G --> D
    F -->|Colocated| H[Decode iterations]
    F -->|Split| I[Shared KV link]
    I --> J[Decode pool queue]
    J --> H
    H --> K[TTFT, completion, and SLO metrics]
```

- The simulation clock jumps to the next request arrival or replica iteration completion. It processes completions before arrivals at the same timestamp, then fills open batch slots from each replica's queue.
- An iteration processes up to the configured prefill token budget, shared FIFO among active prefills. Each active decoder emits one token in that iteration. A prefill that completes in this iteration starts emitting on the next one.
- Iteration time is fixed overhead plus prefill token time, with a decode-step cost when a batch emits output. A replica publishes reusable prefix blocks when prefill finishes. The router reads cache state without touching LRU order. Admission refreshes matching blocks and charges at least one prefill token.
- The work estimate converts queued and active prefill tokens to time, then adds outstanding output tokens times the decode-step cost divided by batch capacity. Queued prefills carry their full prompt cost until admission. Policies use replica order for exact score ties.
- In split mode the router selects a prefill replica. Its slot is released when prefill finishes. The full prompt KV payload then enters a shared FIFO link, including any blocks reused at prefill. The link serializes payloads at the configured bandwidth. Propagation latency can overlap transmission of the next payload. After delivery, the decode pool sends the request to the replica with the fewest remaining output tokens.
- Independent configurations and policies run in parallel over one immutable trace. Cache-aware selection checks each eligible replica and stops each prefix lookup at the first miss. The completion heap holds at most one compute event per replica. Exact percentiles use three request-sized latency arrays per replay, up to two more for requests with output intervals, and four more for split stages.

## Model scope

The simulator represents homogeneous replicas within each stage with an idealized view of cache and queue state. It uses a linear prefill cost, a fixed batched decode cost, and separate capacity limits for active sessions and reusable cache blocks. Split serving assumes one shared link, full-prompt KV transfers, and no backpressure from the decode pool to prefill. The model optionally caps conservative active KV reservations, but omits shared-block accounting, allocator fragmentation, paging/swapping, tokenizer time, telemetry lag and hardware-specific throughput variation. Use calibrated timings and recorded traces to approximate a target deployment.

## Verify

```sh
go test ./...
go vet ./...
go test -race ./...
go test ./internal/workload -run '^$' -bench BenchmarkReplayBalanced -benchmem
```
