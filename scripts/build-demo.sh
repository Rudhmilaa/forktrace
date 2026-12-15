#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
out=web/public/replay
mkdir -p "$out"
go build -o bin/forktrace ./cmd/forktrace
python3 scripts/capture.py
GOOS=js GOARCH=wasm go build -trimpath -ldflags="-s -w" -o "$out/retry.wasm" ./cmd/retrywasm
cp "$(go env GOROOT)/lib/wasm/wasm_exec.js" "$out/"
license="$(go env GOROOT)/LICENSE"
if [[ ! -f "$license" ]]; then license="$(go env GOROOT)/../LICENSE"; fi
cp "$license" "$out/GO-LICENSE.txt"
