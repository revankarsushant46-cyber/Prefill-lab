#!/usr/bin/env bash
set -euo pipefail
out=${1:?Provide a new output directory}
mkdir -p "$out/assets"
src=internal/replayapi/web
cp "$src"/{workbench.css,workbench.mjs,trace.mjs,decision.mjs,browser-worker.js} "$out/assets/"
commit=$(git rev-parse HEAD)
sed -e 's/data-runtime="native"/data-runtime="wasm"/' -e "s@<p id=\"source-version\" hidden></p>@<p id=\"source-version\" hidden>Source version: <a href=\"https://github.com/revankarsushant46-cyber/prefill-lab/tree/$commit\">$commit</a></p>@" "$src/index.html" > "$out/index.html"
GOOS=js GOARCH=wasm go build -trimpath -o "$out/assets/prefill.wasm" ./cmd/prefill-wasm
cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" "$out/assets/"
printf '%s\n' "$commit" > "$out/SOURCE_COMMIT"
