#!/usr/bin/env bash
# Reproducible benchmark: throughput, latency, edge memory ceiling, and
# edge CPU-seconds per million requests (a proxy for cost per request).
#   HOT_MB=0 ./scripts/bench.sh    # hot-object cache off
#   HOT_MB=16 ./scripts/bench.sh   # on (default)
set -euo pipefail
cd "$(dirname "$0")/.."
HOT_MB=${HOT_MB:-16}; DUR=${DUR:-15s}; CONC=${CONC:-64}

go build -o bin/ ./cmd/...
pids=(); cleanup() { kill "${pids[@]}" 2>/dev/null || true; wait 2>/dev/null || true; }; trap cleanup EXIT
./bin/origin -listen :9001 -name o1 -latency 40ms >/dev/null 2>&1 & pids+=($!)
./bin/origin -listen :9002 -name o2 -latency 40ms >/dev/null 2>&1 & pids+=($!)
P=http://127.0.0.1:8081,http://127.0.0.1:8082,http://127.0.0.1:8083
edges=()
for i in 1 2 3; do
  ./bin/edge -name edge-$i -listen :808$i -admin :919$i -self http://127.0.0.1:808$i -peers $P \
    -origins http://127.0.0.1:9001,http://127.0.0.1:9002 -cache-mb 128 -hot-mb "$HOT_MB" >/dev/null 2>&1 &
  pids+=($!); edges+=($!)
done
sleep 1
./bin/loadgen -targets $P -c "$CONC" -d 5s >/dev/null   # warm-up

ticks() { local t=0; for p in "${edges[@]}"; do t=$((t + $(awk '{print $14+$15}' /proc/$p/stat))); done; echo $t; }
t0=$(ticks)
out=$(./bin/loadgen -targets $P -c "$CONC" -d "$DUR" -json)
t1=$(ticks)
hz=$(getconf CLK_TCK)
rss=0; for p in "${edges[@]}"; do r=$(awk '/VmHWM/{print $2}' /proc/$p/status); (( r > rss )) && rss=$r; done
python3 - "$out" "$t0" "$t1" "$hz" "$rss" "$HOT_MB" <<'EOF'
import json, sys
o = json.loads(sys.argv[1]); t0, t1, hz, rss, hot = map(int, sys.argv[2:])
cpu = (t1 - t0) / hz
print(f"hot-mb={hot}: {o['rps']:.0f} req/s  p50 {o['p50_ms']:.2f}ms  p99 {o['p99_ms']:.2f}ms  "
      f"errors {o['error_rate']:.3%}  edge CPU {cpu/o['requests']*1e6:.0f} s per 1M req  "
      f"peak edge RSS {rss/1024:.0f} MiB  cache {o['cache']}")
EOF
