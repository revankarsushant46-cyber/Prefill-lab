# Prefill Lab

Prefill Lab replays LLM inference traffic against a simulated GPU replica pool. It measures when routing to a warm prefix cache improves time to first token, and when the queue at that replica costs more than the cache saves.

An inference gateway can use both replica load and prefix-cache state when picking an endpoint. Prefill Lab lets you vary traffic, cache size, and fleet capacity on the same seeded or recorded trace. Each replay starts with empty caches and runs through the last completion. [Kubernetes Gateway API Inference Extension](https://github.com/kubernetes-sigs/gateway-api-inference-extension) · [NVIDIA Dynamo router design](https://docs.nvidia.com/dynamo/latest/knowledge-base/modular-components/router/router-design)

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

The simulator represents a homogeneous fleet with an idealized view of cache and queue state. It uses a linear prefill cost, a fixed batched decode cost, and separate capacity limits for active sessions and reusable cache blocks. Split serving assumes one shared link, full-prompt KV transfers, and no backpressure from the decode pool to prefill. The model optionally caps conservative active KV reservations, but omits shared-block accounting, allocator fragmentation, paging/swapping, tokenizer time, telemetry lag and hardware-specific throughput variation. Use calibrated timings and recorded traces to approximate a target deployment.

## Verify

```sh
go test ./...
go vet ./...
go test -race ./...
go test ./internal/workload -run '^$' -bench BenchmarkReplayBalanced -benchmem
```
