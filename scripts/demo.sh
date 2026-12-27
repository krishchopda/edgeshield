#!/usr/bin/env bash
# Local PoP demo: 2 origins + 3 edge nodes on one machine.
#   1. baseline: load straight at the origins
#   2. same load through the edge PoP
#   3. kill an origin mid-run and show the PoP keeps serving
set -euo pipefail
cd "$(dirname "$0")/.."

DUR=${DUR:-15s}
CONC=${CONC:-64}
LAT=${LAT:-40ms}

go build -o bin/ ./cmd/...
pids=()
cleanup() { kill "${pids[@]}" 2>/dev/null || true; wait 2>/dev/null || true; }
trap cleanup EXIT

./bin/origin -listen :9001 -name origin-1 -latency "$LAT" >/tmp/origin-1.log 2>&1 & pids+=($!)
./bin/origin -listen :9002 -name origin-2 -latency "$LAT" >/tmp/origin-2.log 2>&1 & o2=$!; pids+=($o2)

PEERS=http://127.0.0.1:8081,http://127.0.0.1:8082,http://127.0.0.1:8083
for i in 1 2 3; do
  ./bin/edge -name "edge-$i" -listen ":808$i" -admin ":919$i" -self "http://127.0.0.1:808$i" \
    -peers "$PEERS" -origins http://127.0.0.1:9001,http://127.0.0.1:9002 -cache-mb 128 \
    >/tmp/edge-$i.log 2>&1 & pids+=($!)
done
sleep 1

stats() { for p in 9001 9002; do curl -s "127.0.0.1:$p/stats"; done; }

echo "== 1. baseline: $CONC workers straight at origins for $DUR (origin latency $LAT) =="
./bin/loadgen -targets http://127.0.0.1:9001,http://127.0.0.1:9002 -c "$CONC" -d "$DUR"
echo; echo "origin requests so far:"; stats

echo; echo "== 2. same load through the 3-node edge PoP =="
./bin/loadgen -targets "$PEERS" -c "$CONC" -d "$DUR"
echo; echo "origin requests so far (delta = edge origin fetches):"; stats

echo; echo "== 3. failover: kill origin-2 three seconds into a 10s run =="
( sleep 3; kill "$o2"; echo "   >>> origin-2 killed" ) &
./bin/loadgen -targets "$PEERS" -c "$CONC" -d 10s -prefix /fresh/
echo; echo "edge-1 metrics:"
curl -s 127.0.0.1:9191/metrics | grep -E '^edge_(requests_total|origin_requests_total|peer_requests_total|origins_available|cache_entries)'
