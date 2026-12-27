// Package edge is the request path of an edge node: rate limiting, cache
// lookup, consistent-hash routing to the owning peer, request coalescing,
// origin fill, and stale-if-error.
package edge

import (
	"context"
	"crypto/subtle"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"strconv"
	"strings"
	"time"

	"github.com/krishchopda/edgeshield/internal/cache"
	"github.com/krishchopda/edgeshield/internal/flight"
	"github.com/krishchopda/edgeshield/internal/metrics"
	"github.com/krishchopda/edgeshield/internal/ratelimit"
	"github.com/krishchopda/edgeshield/internal/ring"
	"github.com/krishchopda/edgeshield/internal/upstream"
)

// HopHeader marks a request forwarded by a peer so it is served locally and
// never forwarded again (loop prevention).
const HopHeader = "X-Edge-Hop"

// PeerTokenHeader carries the PoP's shared secret on forwarded requests.
// HopHeader alone proves nothing: any client can send it.
const PeerTokenHeader = "X-Edge-Peer-Token"

// Config configures a node.
type Config struct {
	NodeName    string
	Self        string   // this node's peer URL, e.g. http://edge-0.edge-peers:8080
	Peers       []string // all peer URLs, including Self
	VNodes      int
	DefaultTTL  time.Duration // when origin sends no freshness info
	StaleTTL    time.Duration // how long past expiry we may serve on origin error
	RateLimit   float64       // requests/sec per client; 0 disables
	Burst       float64
	TrustXFF    bool
	PeerTimeout time.Duration
	FillTimeout time.Duration
	AccessLog   bool
	// HotTTL bounds how long a non-owner keeps its own copy of an object it
	// fetched from the owning peer (0 disables the hot-object cache).
	HotTTL time.Duration
	// PeerToken is a secret shared by all nodes in the PoP. Only requests that
	// present it skip the rate limit. Without it, forwarded requests are
	// rate limited like any other.
	PeerToken string
}

// Server is an edge node.
type Server struct {
	cfg     Config
	cache   *cache.Cache
	hot     *cache.Cache // small L1 for objects owned by other peers; may be nil
	ring    *ring.Ring
	fills   flight.Group
	limiter *ratelimit.Limiter
	pool    *upstream.Pool
	peers   map[string]bool
	peerCli *http.Client
	log     *slog.Logger
	now     func() time.Time

	Metrics    *metrics.Registry
	requests   *metrics.CounterVec
	originReqs *metrics.CounterVec
	peerReqs   *metrics.CounterVec
	latency    *metrics.Histogram
	originLat  *metrics.Histogram
}

// New builds a node.
// hot may be nil to disable the hot-object cache.
func New(cfg Config, c, hot *cache.Cache, pool *upstream.Pool, log *slog.Logger) *Server {
	if cfg.VNodes <= 0 {
		cfg.VNodes = 160
	}
	if cfg.PeerTimeout <= 0 {
		cfg.PeerTimeout = 2 * time.Second
	}
	if cfg.FillTimeout <= 0 {
		cfg.FillTimeout = 10 * time.Second
	}
	if len(cfg.Peers) == 0 {
		cfg.Peers = []string{cfg.Self}
	}
	s := &Server{
		cfg:     cfg,
		cache:   c,
		hot:     hot,
		ring:    ring.New(cfg.VNodes, cfg.Peers...),
		limiter: ratelimit.New(cfg.RateLimit, cfg.Burst),
		pool:    pool,
		peers:   make(map[string]bool),
		peerCli: &http.Client{Timeout: cfg.PeerTimeout, Transport: &http.Transport{MaxIdleConnsPerHost: 256}},
		log:     log,
		now:     time.Now,
		Metrics: &metrics.Registry{},
	}
	// Relay redirects instead of following them, so the peer token can never be
	// sent to another host.
	s.peerCli.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	for _, p := range cfg.Peers {
		s.peers[p] = true
	}
	m := s.Metrics
	s.requests = m.NewCounterVec("edge_requests_total", "Client requests by cache result.", "cache")
	s.originReqs = m.NewCounterVec("edge_origin_requests_total", "Origin fills by result.", "result")
	s.peerReqs = m.NewCounterVec("edge_peer_requests_total", "Requests forwarded to the owning peer by result.", "result")
	s.latency = m.NewHistogram("edge_request_duration_seconds", "End-to-end request latency.", metrics.DefBuckets)
	s.originLat = m.NewHistogram("edge_origin_fetch_duration_seconds", "Origin fill latency.", metrics.DefBuckets)
	m.NewGaugeFunc("edge_cache_bytes", "Bytes held in cache.", func() float64 { return float64(c.Bytes()) })
	m.NewGaugeFunc("edge_cache_entries", "Objects held in cache.", func() float64 { return float64(c.Len()) })
	m.NewGaugeFunc("edge_cache_evictions_total", "LRU capacity evictions.", func() float64 { return float64(c.Evictions()) })
	m.NewGaugeFunc("edge_origins_available", "Origins passing health checks and not ejected.", func() float64 { return float64(pool.Available()) })
	m.NewGaugeFunc("edge_ratelimit_clients", "Clients tracked by the rate limiter.", func() float64 { return float64(s.limiter.Len()) })
	return s
}

// Run starts background loops (origin health checks, limiter sweeps).
func (s *Server) Run(ctx context.Context) {
	go s.pool.HealthLoop(ctx, 2*time.Second)
	go func() {
		t := time.NewTicker(time.Minute)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case now := <-t.C:
				s.limiter.Sweep(now, 5*time.Minute)
			}
		}
	}()
}

// ServeHTTP is the data-plane handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	result := s.serve(w, r)
	s.requests.Inc(result)
	d := time.Since(start)
	s.latency.Observe(d.Seconds())
	if s.cfg.AccessLog {
		s.log.Info("access", "method", r.Method, "uri", r.URL.RequestURI(), "cache", result,
			"dur_ms", float64(d.Microseconds())/1000, "client", s.clientIP(r))
	}
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) string {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return "METHOD_NOT_ALLOWED"
	}
	hop := r.Header.Get(HopHeader)
	fromPeer := hop != "" && hop != s.cfg.Self && s.peers[hop] && s.validPeerToken(r)
	exempt := fromPeer && s.cfg.PeerToken != ""

	now := s.now()
	if !exempt && !s.limiter.Allow(s.clientIP(r), now) {
		w.Header().Set("Retry-After", "1")
		http.Error(w, "rate limited", http.StatusTooManyRequests)
		return "RATE_LIMITED"
	}

	key := r.URL.RequestURI()
	stale, fresh, haveStale := s.cache.Get(key, now)
	if haveStale && fresh {
		s.write(w, r, stale, "HIT")
		return "HIT"
	}

	// Route to the node that owns this key so each object is cached once per PoP.
	if owner := s.ring.Get(key); !fromPeer && owner != "" && owner != s.cfg.Self {
		if s.hot != nil {
			if e, fresh, ok := s.hot.Get(key, now); ok && fresh {
				s.write(w, r, e, "HOT_HIT")
				return "HOT_HIT"
			}
		}
		if ok := s.forward(w, r, owner, key); ok {
			return "PEER"
		}
		// Owner unreachable: degrade gracefully and fill locally.
	}

	v, err, shared := s.fills.Do(key, func() (any, error) { return s.fill(key, r.Header) })
	if err == nil && shared && !v.(*fillResult).cacheable {
		// Never hand a private/uncacheable response to a different client.
		v, err = s.fill(key, r.Header)
		shared = false
	}
	if err != nil {
		if haveStale {
			s.write(w, r, stale, "STALE")
			return "STALE"
		}
		http.Error(w, "bad gateway", http.StatusBadGateway)
		return "ERROR"
	}
	label := "MISS"
	if shared {
		label = "COALESCED"
	}
	s.write(w, r, v.(*fillResult).entry, label)
	return label
}

type fillResult struct {
	entry     *cache.Entry
	cacheable bool
}

// fill fetches from origin and stores the result. It runs detached from the
// triggering client's context so one client disconnecting does not fail the
// requests coalesced behind it.
func (s *Server) fill(key string, in http.Header) (*fillResult, error) {
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.FillTimeout)
	defer cancel()
	hdr := http.Header{}
	for _, h := range []string{"Accept", "Accept-Language", "User-Agent"} {
		if v := in.Get(h); v != "" {
			hdr.Set(h, v)
		}
	}
	hdr.Set("Via", "1.1 "+s.cfg.NodeName)

	t0 := time.Now()
	resp, err := s.pool.Fetch(ctx, key, hdr)
	s.originLat.Observe(time.Since(t0).Seconds())
	if err != nil {
		s.originReqs.Inc("error")
		return nil, err
	}
	s.originReqs.Inc("ok")

	now := s.now()
	ttl, cacheable := freshness(resp.Status, resp.Header, s.cfg.DefaultTTL, now)
	e := &cache.Entry{
		Status:     resp.Status,
		Header:     stripHopByHop(resp.Header),
		Body:       resp.Body,
		StoredAt:   now,
		Expires:    now.Add(ttl),
		StaleUntil: now.Add(ttl + s.cfg.StaleTTL),
	}
	if cacheable {
		s.cache.Set(key, e)
	}
	return &fillResult{entry: e, cacheable: cacheable}, nil
}

// forward fetches the object from the owning peer and relays it. Popular
// objects are also kept briefly in the hot cache, so the hottest keys are
// served by every node instead of costing a peer hop on every request.
// It returns false (having written nothing) if the peer is unreachable or
// failing, so the caller can fall back to a local fill.
func (s *Server) forward(w http.ResponseWriter, r *http.Request, owner, key string) bool {
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, owner+key, nil)
	if err != nil {
		return false
	}
	for _, h := range []string{"Accept", "Accept-Language", "User-Agent"} {
		if v := r.Header.Get(h); v != "" {
			req.Header.Set(h, v)
		}
	}
	req.Header.Set(HopHeader, s.cfg.Self)
	if s.cfg.PeerToken != "" {
		req.Header.Set(PeerTokenHeader, s.cfg.PeerToken)
	}
	resp, err := s.peerCli.Do(req)
	if err != nil {
		s.peerReqs.Inc("error")
		return false
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxPeerBody+1))
	if err != nil || resp.StatusCode >= 500 || len(body) > maxPeerBody {
		s.peerReqs.Inc("error")
		return false
	}
	s.peerReqs.Inc("ok")

	now := s.now()
	// Date the copy from when the owner stored it, not from now. Otherwise an
	// old (or already stale) object would start a new lifetime here.
	storedAt := now.Add(-ageOf(resp.Header))
	e := &cache.Entry{Status: resp.StatusCode, Header: stripHopByHop(resp.Header), Body: body, StoredAt: storedAt}
	e.Header.Set("X-Edge-Owner", owner)
	if s.hot != nil && s.cfg.HotTTL > 0 {
		ttl, ok := freshness(resp.StatusCode, resp.Header, 0, storedAt)
		if left := storedAt.Add(ttl).Sub(now); ok && left > 0 {
			e.Expires = now.Add(min(left, s.cfg.HotTTL))
			e.StaleUntil = e.Expires // never serve a stale L1 copy
			s.hot.Set(key, e)
		}
	}
	label := resp.Header.Get("X-Cache") // the owner's result
	if label == "" {
		label = "PEER"
	}
	s.write(w, r, e, label)
	return true
}

const maxPeerBody = 32 << 20

func (s *Server) write(w http.ResponseWriter, r *http.Request, e *cache.Entry, label string) {
	h := w.Header()
	for k, vv := range e.Header {
		h[k] = append([]string(nil), vv...) // copy: never alias cached slices
	}
	age := int(s.now().Sub(e.StoredAt).Seconds())
	h.Set("Age", strconv.Itoa(max(age, 0)))
	h.Set("X-Cache", label)
	h.Set("X-Edge-Node", s.cfg.NodeName)
	h.Set("Content-Length", strconv.Itoa(len(e.Body)))
	w.WriteHeader(e.Status)
	if r.Method != http.MethodHead {
		w.Write(e.Body)
	}
}

// validPeerToken reports whether r carries this PoP's peer token. With no
// token configured every request passes, but none is exempt from rate limits.
func (s *Server) validPeerToken(r *http.Request) bool {
	got := r.Header.Get(PeerTokenHeader)
	return s.cfg.PeerToken == "" || subtle.ConstantTimeCompare([]byte(got), []byte(s.cfg.PeerToken)) == 1
}

// clientIP identifies the client for rate limiting. With TrustXFF it uses the
// last X-Forwarded-For entry, the one our own load balancer appended. Earlier
// entries come from the client and can be forged. This assumes exactly one
// trusted proxy in front of the node.
func (s *Server) clientIP(r *http.Request) string {
	if s.cfg.TrustXFF {
		xff := strings.Join(r.Header.Values("X-Forwarded-For"), ",")
		if ip := strings.TrimSpace(xff[strings.LastIndex(xff, ",")+1:]); ip != "" {
			return ip
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// AdminHandler serves health, readiness, metrics, pprof, ring lookups and purge
// on a separate port from client traffic.
func (s *Server) AdminHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { io.WriteString(w, "ok\n") })
	// Ready even when every origin is down: the node can still serve cached and
	// stale objects. Failing here would make Kubernetes pull every edge pod at
	// once, exactly when stale-if-error is needed. Alert on
	// edge_origins_available instead.
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		io.WriteString(w, "ready\n")
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		s.Metrics.Render(w)
	})
	mux.HandleFunc("/debug/ring", func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, s.ring.Get(r.URL.Query().Get("key"))+"\n")
	})
	mux.HandleFunc("/purge", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		if s.cache.Delete(r.URL.Query().Get("key")) {
			io.WriteString(w, "purged\n")
			return
		}
		http.Error(w, "not cached here", http.StatusNotFound)
	})
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}
