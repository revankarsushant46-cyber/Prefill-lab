# Product brief

Prefill Lab is a local-first digital-twin workbench for LLM inference
infrastructure engineers and students who need to compare routing,
scheduling, fleet capacity and asymmetric stage memory pressure before deploying hardware.

**Job:** choose one fixed fleet and routing policy that satisfies the desired
coverage under each modeled traffic condition, then compare exact
worst-condition cost per compliant request. Replay the same metadata trace against explicit fleet options,
stress arrival spacing and declared adverse compute/fabric timings, inspect latency, SLO goodput and estimated cost,
and reproduce that experiment through the CLI or API.

**Proof:** real virtual-clock engine, explicit simulator assumptions,
trace fingerprints, per-condition exact Pareto comparisons, calibration
residuals, reproducible synthetic fixtures and cross-platform CI. Never
present model outputs, supplied price assumptions or calibration input as
GPU measurements or actual cloud bills.

**Boundary:** trusted loopback operator or browser-local WASM only. Bearer credential lives in
the page for the current session; no account persistence, cloud
authentication, billing, tunnel, deployment or confidential trace storage.
The client anonymizes tenant identifiers and prefix IDs, but times and
sizes may remain sensitive. Import only authorized metadata. A public SaaS
would require independently designed identity, tenant isolation, storage,
quota, network and operational controls.

**Work surface:** a full-browser-width, instrument-like engineering
workspace, responsive for narrow screens, not a marketing landing page.
Keep controls obvious, labels concrete, results tied to a completed run,
and test the actual simulation and UI entry points.
