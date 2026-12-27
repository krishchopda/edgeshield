# edgeshield

A small edge caching tier (a mini CDN point of presence) written in Go with **no third-party dependencies**. Several edge nodes sit in front of a pool of origin servers. Each node can do the following:

- **Consistent-hash routing between peers.** Every object has exactly one owner node in the PoP, so the PoP's cache capacity is the *sum* of its nodes and each object is fetched from origin only once.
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
        │  ◄── X-Edge-Hop ──►  │              non-owner forwards to owner, one hop max
        └───────────┼───────────┘
            origin pool (health-checked, round robin, eject + retry)
          origin-1        origin-2
```

## Request path

1. **Rate limit**: a token bucket per client IP. Requests forwarded by a peer are exempt, so a client isn't counted twice.
2. **Local cache**: a fresh hit is served immediately (`X-Cache: HIT`).
3. **Route to owner**: if another node owns the key, the request is forwarded once with `X-Edge-Hop`. If the owner can't be reached, this node fills the object locally, so losing a peer costs cache efficiency, not availability.
4. **Coalesced fill**: concurrent misses for a key share one origin fetch (`MISS` for the leader, `COALESCED` for followers). The fill runs on a context detached from the client, so if the leader's client disconnects, the followers aren't failed. Uncacheable (private) responses are never handed to a different client.
5. **Origin failure**: the node serves the stale copy within `-stale-ttl` (`STALE`). Otherwise it returns a 502.

## Results

These were measured with `scripts/demo.sh` on a 2-vCPU VM, with every process (2 origins, 3 edges and the load generator) on the same machine. There were 64 concurrent clients, Zipf(1.1) traffic over 10k objects, and the origins had 40 ms of latency.

| | Straight to origin | Through 3-node edge PoP |
|---|---|---|
| Throughput | 1,396 req/s | **11,963 req/s (8.6×)** |
| p50 latency | 45.7 ms | **2.6 ms** |
| p99 latency | 50.9 ms | 52.0 ms (cold misses) |
| Requests reaching origin | 100% | **4.9%** (95% offload) |
| Errors | 0 | 0 |

- **Each object was fetched from origin exactly once per PoP.** The origin request delta (8,823) equals the PoP-wide MISS count (8,823), even though requests were spread at random across all 3 nodes.
- **Failover:** killing one of two origins 3 seconds into a 10 s run at roughly 10k req/s caused **0 client errors**. Health checks and passive ejection drained the dead origin, and in-flight failures were retried on the healthy one.
- The cache `Get` takes **86 ns/op** with parallel readers (`go test -bench . ./internal/cache`).

## Run it

```bash
go test -race ./...          # unit + integration tests
./scripts/demo.sh            # local PoP: baseline vs edge vs origin failover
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

On Kubernetes: `kubectl apply -f deploy/k8s/` (build and push the image from the `Dockerfile` first).

## Metrics

| Metric | Meaning |
|---|---|
| `edge_requests_total{cache}` | HIT / MISS / COALESCED / STALE / PEER / ERROR / RATE_LIMITED |
| `edge_request_duration_seconds` | End-to-end latency histogram |
| `edge_origin_requests_total{result}`, `edge_origin_fetch_duration_seconds` | Origin fill count and latency |
| `edge_peer_requests_total{result}` | Peer forwarding health |
| `edge_cache_bytes`, `edge_cache_entries`, `edge_cache_evictions_total` | Cache state |
| `edge_origins_available` | Origins healthy and not ejected |

## Design notes and tradeoffs

- **Why consistent hashing and not `hash % N`?** When a node is lost, only about 1/N of the keys move (this is tested in `ring_test.go`), so the rest of the PoP's cache stays warm. Raw CRC32/FNV clustered near-identical keys (`/obj/1`, `/obj/2`) up to 26% off an even split. A murmur3 finalizer fixed it (now within 15%).
- **Why buffer bodies?** It keeps coalescing and stale-serving simple. The tradeoff is memory per in-flight object. Objects are capped at 32 MiB, and streaming large objects is the obvious next step.
- **Why a separate admin port?** Metrics, pprof and purge should never be reachable from client traffic.
- **Not implemented (yet):** conditional revalidation (`ETag` / `If-None-Match`), `Vary`, range requests, dynamic peer membership (the ring is currently static, set by flags), and TLS termination (left to the Gateway).

## Layout

```
cmd/edge       edge node
cmd/origin     test origin (latency + failure injection)
cmd/loadgen    Zipf load generator with percentiles and X-Cache breakdown
internal/cache      sharded LRU + TTL + stale window
internal/ring       consistent hashing with virtual nodes
internal/flight     request coalescing
internal/ratelimit  per-client token buckets
internal/upstream   origin pool: health checks, ejection, retry
internal/metrics    Prometheus text exposition, no deps
internal/edge       request path + cache policy + admin endpoints
deploy/k8s          StatefulSet, Services, PDB, Gateway API
```
