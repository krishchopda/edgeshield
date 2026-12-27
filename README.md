# edgeshield

A small edge caching tier (a mini CDN point of presence) written in Go with **no third-party dependencies**. Several edge nodes sit in front of a pool of origin servers. Each node can do the following:

- **Consistent-hash routing between peers.** Every object has exactly one owner node in the PoP, so the PoP's cache capacity is the *sum* of its nodes and each object is fetched from origin only once.
- **A hot-object cache.** Non-owner nodes keep short-lived copies of popular objects, so the hottest keys don't cost a peer hop on every request. This came out of profiling (see below).
- **Request coalescing.** When 1,000 clients ask for the same object at the same moment, the origin gets one request.
- **Stale-if-error.** If the origins are down, the node serves the expired copy instead of a 502.
- **Origin pool health checks.** Active health checks, passive outlier ejection, and a retry onto a different origin.
- **Per-client token-bucket rate limiting.**
- **A sharded, byte-bounded LRU cache** that follows RFC 9111 shared-cache rules (`s-maxage` > `max-age` > `Expires`, and it never stores `private`, `no-store` or `Set-Cookie` responses).
- **Observability on a separate admin port.** Prometheus `/metrics`, `/healthz` and `/readyz` for Kubernetes probes, `/debug/pprof`, ring lookup, and purge.
- **Kubernetes manifests**: a StatefulSet with stable peer DNS, a headless Service, a PodDisruptionBudget, and a Gateway API `Gateway` + `HTTPRoute`.

```
                 clients
                    │
          Gateway / L4 load balancer
        ┌───────────┼───────────┐
     edge-0       edge-1      edge-2        ◄── consistent-hash ring (160 vnodes/node)
   [main LRU]   [main LRU]  [main LRU]          owner caches the object
   [hot L1  ]   [hot L1  ]  [hot L1  ]          non-owners keep ≤5 s copies of hot keys
        │  ◄── X-Edge-Hop ──►  │              non-owner forwards to owner, one hop max
        └───────────┼───────────┘
            origin pool (health-checked, round robin, eject + retry)
          origin-1        origin-2
```

## Request path

1. **Rate limit**: a token bucket per client IP. Requests forwarded by a peer are exempt, so a client isn't counted twice. Peers prove who they are with a shared secret (`EDGE_PEER_TOKEN`). Behind a load balancer (`-trust-xff`), the client is the last `X-Forwarded-For` entry, because earlier ones can be forged.
2. **Local cache**: a fresh hit is served immediately (`X-Cache: HIT`).
3. **Route to owner**: if another node owns the key, the node first checks its hot cache (`HOT_HIT`). Otherwise it forwards the request once with `X-Edge-Hop` and keeps a copy for at most `-hot-ttl`. If the owner can't be reached, this node fills the object locally, so losing a peer costs cache efficiency, not availability.
4. **Coalesced fill**: concurrent misses for a key share one origin fetch (`MISS` for the leader, `COALESCED` for followers). The fill runs on a context detached from the client, so if the leader's client disconnects, the followers aren't failed. Uncacheable (private) responses are never handed to a different client.
5. **Origin failure**: the node serves the stale copy within `-stale-ttl` (`STALE`). Otherwise it returns a 502. `/readyz` stays green while origins are down, so Kubernetes keeps sending traffic to nodes that can still serve from cache.

## Results

These were measured with `scripts/demo.sh`, starting from a cold cache, on a 2-vCPU VM with every process (2 origins, 3 edges and the load generator) on the same machine. There were 64 concurrent clients, Zipf(1.1) traffic over 10k objects, and the origins had 40 ms of latency.

| | Straight to origin | Through 3-node edge PoP |
|---|---|---|
| Throughput | 1,400 req/s | **22,262 req/s (15.9×)** |
| p50 latency | 45.6 ms | **1.2 ms** |
| Requests reaching origin | 100% | **2.9%** (97% offload) |
| Errors | 0 | 0 |

- **Each object was fetched from origin exactly once per PoP.** The origin request delta (9,653) equals the PoP-wide MISS count (9,653), even though requests were spread at random across all 3 nodes.
- **Failover:** killing one of two origins 3 seconds into a 10 s run at about 18k req/s caused **0 client errors**.
- The p99 (49 ms) is set by cold misses, which go to the 40 ms origin. On this cold run, misses are 2.9% of requests, so the 99th percentile lands on one.

## Profiling: finding and removing the peer-hop bottleneck

**Symptom.** With 3 nodes, ⅔ of requests land on a node that doesn't own the key, and every one of them paid an extra HTTP round trip to the owner, even for the hottest objects.

**How I found it.** I took a 10 s CPU profile from a node under load:

```bash
curl -o cpu.pprof 'localhost:9191/debug/pprof/profile?seconds=10'
go tool pprof -top -cum bin/edge cpu.pprof
```

- `edge.(*Server).forward`: **31%** of CPU.
- The peer client's `persistConn.readLoop` + `writeLoop`: another **~20%**.
- Raw syscalls: **25%** of all samples.
- About half the node's CPU went to moving hot objects between peers that had already been served thousands of times.

**Fix.** Non-owner nodes keep a small, separate LRU (`-hot-mb`, default 16 MiB) of the responses they got from owners. Each copy lives for at most `-hot-ttl` (5 s) and is never served stale. The owner still does the single origin fill, so origin offload doesn't change. Because the traffic is Zipf-shaped, a tiny L1 catches most forwards.

**Measured with `scripts/bench.sh`** (warm cache, 15 s, 2 runs each, averaged):

| | hot cache off | hot cache on (16 MiB) |
|---|---|---|
| Throughput | 17,374 req/s | **28,844 req/s (+66%)** |
| p50 latency | 2.50 ms | **1.48 ms** |
| p99 latency | 47.7 ms | **12.8 ms** |
| Edge CPU-seconds per 1M requests | 70.5 | **33.5 (−52%)** |
| Peak edge memory (RSS) | 52 MiB | 88 MiB |

**Honest reading of these numbers:**
- **p99:** part of the drop is real (less CPU contention means less queueing). Part of it is that misses fell below 1% of requests, so p99 no longer lands on a 40 ms origin fetch.
- **Cost:** about 36 MiB more memory per node, in exchange for half the CPU per request.
- **Freshness:** a hot copy can lag a purge by up to `-hot-ttl`. Purge only clears the node it's sent to. A PoP-wide purge would need to fan out to every node, which isn't built yet.

## Things that went wrong

1. **Uneven consistent-hash ring.** My first ring used CRC32, and the balance test failed: one node owned 26% fewer keys than ideal and another 16% more. Near-identical keys (`/obj/1`, `/obj/2`, …) hash to clustered values under CRC32 and raw FNV. Adding a murmur3 64-bit finalizer after FNV-1a spreads every input bit across the output, and all nodes are now within 15% of ideal. *Lesson: test distribution with realistic keys, not random strings.*
2. **Peer-hop CPU hotspot.** Covered above. The cache design was correct on paper but expensive in practice, and only a profile under realistic (skewed) traffic showed it.

## What I'd do differently

- **Stream large objects** instead of buffering them. Buffering keeps coalescing and stale-serving simple, but memory per in-flight request grows with object size. Objects are capped at 32 MiB.
- **Dynamic membership.** The ring is set by flags. In production I'd watch Kubernetes EndpointSlices, rebuild the ring on change, and use the 1/N remap property to keep the rest of the cache warm.
- **Sample which keys are hot** instead of caching every forwarded object in L1. That would spend the L1 budget only on keys that are actually hot.
- **Conditional revalidation** (`ETag` / `If-None-Match` → 304) so expiry doesn't mean re-downloading. Also `Vary` and range requests.
- **Measure on separate machines.** All numbers here share 2 vCPUs with the load generator, so they're useful for comparisons, not as absolute capacity.

## Run it

```bash
go test -race ./...           # unit + integration tests
./scripts/demo.sh             # baseline vs edge PoP vs origin failover
HOT_MB=0 ./scripts/bench.sh   # benchmark with hot cache off
./scripts/bench.sh            # and on
```

Run a single node by hand:

```bash
go build -o bin/ ./cmd/...
./bin/origin -listen :9000 -latency 40ms &
./bin/edge -listen :8080 -admin :9090 -origins http://127.0.0.1:9000
curl -i localhost:8080/obj/1          # X-Cache: MISS
curl -i localhost:8080/obj/1          # X-Cache: HIT
curl -s localhost:9090/metrics | grep edge_
```

On Kubernetes (build and push the image from the `Dockerfile` first):

```bash
kubectl create secret generic edge-peer --from-literal=token="$(openssl rand -hex 32)"
kubectl apply -f deploy/k8s/
```

## Metrics

| Metric | Meaning |
|---|---|
| `edge_requests_total{cache}` | HIT / HOT_HIT / MISS / COALESCED / STALE / PEER / ERROR / RATE_LIMITED |
| `edge_request_duration_seconds` | End-to-end latency histogram |
| `edge_origin_requests_total{result}`, `edge_origin_fetch_duration_seconds` | Origin fill count and latency |
| `edge_peer_requests_total{result}` | Peer forwarding health |
| `edge_cache_bytes`, `edge_cache_entries`, `edge_cache_evictions_total` | Cache state |
| `edge_origins_available` | Origins healthy and not ejected |

## Layout

```
cmd/edge       edge node
cmd/origin     test origin (latency + failure injection)
cmd/loadgen    Zipf load generator with percentiles and X-Cache breakdown
internal/cache      sharded LRU + TTL + stale window (main and hot caches)
internal/ring       consistent hashing with virtual nodes
internal/flight     request coalescing
internal/ratelimit  per-client token buckets
internal/upstream   origin pool: health checks, ejection, retry
internal/metrics    Prometheus text exposition, no deps
internal/edge       request path + cache policy + admin endpoints
deploy/k8s          StatefulSet, Services, PDB, Gateway API
scripts/            demo.sh, bench.sh
```
