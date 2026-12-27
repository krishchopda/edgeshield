package edge

import (
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krishchopda/edgeshield/internal/cache"
	"github.com/krishchopda/edgeshield/internal/upstream"
)

type origin struct {
	*httptest.Server
	hits  atomic.Int64
	fail  atomic.Bool
	delay time.Duration
}

func newOrigin(t *testing.T, delay time.Duration) *origin {
	o := &origin{delay: delay}
	o.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			return
		}
		o.hits.Add(1)
		time.Sleep(o.delay)
		if o.fail.Load() {
			http.Error(w, "down", http.StatusInternalServerError)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/private/") {
			w.Header().Set("Cache-Control", "private")
		} else {
			w.Header().Set("Cache-Control", "public, max-age=1")
		}
		fmt.Fprintf(w, "body of %s", r.URL.Path)
	}))
	t.Cleanup(o.Close)
	return o
}

func newPool(t *testing.T, bases ...string) *upstream.Pool {
	p, err := upstream.NewPool(bases, upstream.Config{EjectAfter: 3, EjectFor: time.Second, Attempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

var quiet = slog.New(slog.NewTextHandler(io.Discard, nil))

func standalone(t *testing.T, o *origin, cfg Config) (*Server, *httptest.Server) {
	cfg.Self = "self"
	cfg.NodeName = "edge-test"
	s := New(cfg, cache.New(1<<20, 4), nil, newPool(t, o.URL), quiet)
	ts := httptest.NewServer(s)
	t.Cleanup(ts.Close)
	return s, ts
}

func get(t *testing.T, url string) (*http.Response, string) {
	t.Helper()
	resp, err := http.Get(url)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	return resp, string(b)
}

func TestThunderingHerdCollapsedToOneOriginFetch(t *testing.T) {
	o := newOrigin(t, 150*time.Millisecond)
	_, ts := standalone(t, o, Config{})

	var wg sync.WaitGroup
	labels := make(chan string, 50)
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, body := get(t, ts.URL+"/hot")
			if body != "body of /hot" {
				t.Errorf("body %q", body)
			}
			labels <- resp.Header.Get("X-Cache")
		}()
	}
	wg.Wait()
	close(labels)
	count := map[string]int{}
	for l := range labels {
		count[l]++
	}
	if o.hits.Load() != 1 {
		t.Fatalf("origin hit %d times, want 1 (labels %v)", o.hits.Load(), count)
	}
	if count["MISS"] != 1 {
		t.Fatalf("want exactly one MISS, got %v", count)
	}
	if resp, _ := get(t, ts.URL+"/hot"); resp.Header.Get("X-Cache") != "HIT" {
		t.Fatalf("follow-up should HIT, got %s", resp.Header.Get("X-Cache"))
	}
}

func TestStaleIfError(t *testing.T) {
	o := newOrigin(t, 0)
	s, ts := standalone(t, o, Config{StaleTTL: time.Minute})
	get(t, ts.URL+"/a") // fill, max-age=1

	o.fail.Store(true)
	s.now = func() time.Time { return time.Now().Add(5 * time.Second) } // past max-age
	resp, body := get(t, ts.URL+"/a")
	if resp.StatusCode != 200 || resp.Header.Get("X-Cache") != "STALE" || body != "body of /a" {
		t.Fatalf("want stale 200, got %d %s %q", resp.StatusCode, resp.Header.Get("X-Cache"), body)
	}
	if resp, _ := get(t, ts.URL+"/never-cached"); resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("uncached + origin down should 502, got %d", resp.StatusCode)
	}
}

func TestPrivateResponsesNeverCached(t *testing.T) {
	o := newOrigin(t, 0)
	_, ts := standalone(t, o, Config{})
	for i := 0; i < 3; i++ {
		if resp, _ := get(t, ts.URL+"/private/me"); resp.Header.Get("X-Cache") != "MISS" {
			t.Fatalf("private response served as %s", resp.Header.Get("X-Cache"))
		}
	}
	if o.hits.Load() != 3 {
		t.Fatalf("origin hits = %d, want 3", o.hits.Load())
	}
}

func TestRateLimit(t *testing.T) {
	o := newOrigin(t, 0)
	_, ts := standalone(t, o, Config{RateLimit: 1, Burst: 2})
	codes := []int{}
	for i := 0; i < 3; i++ {
		resp, _ := get(t, ts.URL+"/x")
		codes = append(codes, resp.StatusCode)
	}
	if codes[0] != 200 || codes[1] != 200 || codes[2] != 429 {
		t.Fatalf("codes = %v, want [200 200 429]", codes)
	}
}

// Two nodes share one PoP: a request landing on the non-owner is routed to
// the owner, so the object is fetched from origin and cached exactly once.
func TestPeerRoutingCachesOncePerPoP(t *testing.T) {
	o := newOrigin(t, 0)
	tsA := httptest.NewUnstartedServer(nil)
	tsB := httptest.NewUnstartedServer(nil)
	urlA, urlB := "http://"+tsA.Listener.Addr().String(), "http://"+tsB.Listener.Addr().String()
	peers := []string{urlA, urlB}
	a := New(Config{NodeName: "a", Self: urlA, Peers: peers}, cache.New(1<<20, 4), nil, newPool(t, o.URL), quiet)
	b := New(Config{NodeName: "b", Self: urlB, Peers: peers}, cache.New(1<<20, 4), nil, newPool(t, o.URL), quiet)
	tsA.Config.Handler, tsB.Config.Handler = a, b
	tsA.Start()
	tsB.Start()
	t.Cleanup(tsA.Close)
	t.Cleanup(tsB.Close)

	key := ""
	for i := 0; ; i++ {
		if k := fmt.Sprintf("/obj/%d", i); a.ring.Get(k) == urlB {
			key = k
			break
		}
	}
	resp, body := get(t, urlA+key)
	if resp.Header.Get("X-Edge-Owner") != urlB || resp.Header.Get("X-Cache") != "MISS" || body != "body of "+key {
		t.Fatalf("want MISS via owner B, got owner=%q cache=%q", resp.Header.Get("X-Edge-Owner"), resp.Header.Get("X-Cache"))
	}
	if resp, _ := get(t, urlB+key); resp.Header.Get("X-Cache") != "HIT" {
		t.Fatalf("owner should now HIT, got %s", resp.Header.Get("X-Cache"))
	}
	if resp, _ := get(t, urlA+key); resp.Header.Get("X-Cache") != "HIT" {
		t.Fatalf("non-owner should get owner's HIT, got %s", resp.Header.Get("X-Cache"))
	}
	if a.cache.Len() != 0 || o.hits.Load() != 1 {
		t.Fatalf("non-owner cached %d objects, origin hits %d; want 0 and 1", a.cache.Len(), o.hits.Load())
	}
}

func TestDeadPeerFallsBackToLocalFill(t *testing.T) {
	o := newOrigin(t, 0)
	dead := "http://127.0.0.1:1" // nothing listens here
	tsA := httptest.NewUnstartedServer(nil)
	urlA := "http://" + tsA.Listener.Addr().String()
	a := New(Config{NodeName: "a", Self: urlA, Peers: []string{urlA, dead}, PeerTimeout: 200 * time.Millisecond},
		cache.New(1<<20, 4), nil, newPool(t, o.URL), quiet)
	tsA.Config.Handler = a
	tsA.Start()
	t.Cleanup(tsA.Close)

	key := ""
	for i := 0; ; i++ {
		if k := fmt.Sprintf("/obj/%d", i); a.ring.Get(k) == dead {
			key = k
			break
		}
	}
	resp, body := get(t, urlA+key)
	if resp.StatusCode != 200 || resp.Header.Get("X-Cache") != "MISS" || body != "body of "+key {
		t.Fatalf("want local MISS, got %d %s", resp.StatusCode, resp.Header.Get("X-Cache"))
	}
	if a.peerReqs.Get("error") != 1 {
		t.Fatal("peer error should be counted")
	}
}

func TestHeadHasNoBody(t *testing.T) {
	o := newOrigin(t, 0)
	_, ts := standalone(t, o, Config{})
	resp, err := http.Head(ts.URL + "/h")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if len(b) != 0 || resp.ContentLength != int64(len("body of /h")) {
		t.Fatalf("HEAD body len %d, content-length %d", len(b), resp.ContentLength)
	}
}

func TestMetricsExposition(t *testing.T) {
	o := newOrigin(t, 0)
	s, ts := standalone(t, o, Config{})
	get(t, ts.URL+"/m")
	get(t, ts.URL+"/m")
	rec := httptest.NewRecorder()
	s.AdminHandler().ServeHTTP(rec, httptest.NewRequest("GET", "/metrics", nil))
	out := rec.Body.String()
	for _, want := range []string{`edge_requests_total{cache="HIT"} 1`, `edge_requests_total{cache="MISS"} 1`,
		`edge_origin_requests_total{result="ok"} 1`, "edge_request_duration_seconds_count 2", "edge_cache_entries 1"} {
		if !strings.Contains(out, want) {
			t.Errorf("metrics missing %q", want)
		}
	}
}

// With the hot cache on, a non-owner keeps a short-lived copy of what it
// fetched from the owner, so repeat requests skip the peer hop entirely.
func TestHotCacheSkipsPeerHop(t *testing.T) {
	o := newOrigin(t, 0)
	tsA := httptest.NewUnstartedServer(nil)
	tsB := httptest.NewUnstartedServer(nil)
	urlA, urlB := "http://"+tsA.Listener.Addr().String(), "http://"+tsB.Listener.Addr().String()
	peers := []string{urlA, urlB}
	a := New(Config{NodeName: "a", Self: urlA, Peers: peers, HotTTL: time.Minute},
		cache.New(1<<20, 4), cache.New(1<<20, 4), newPool(t, o.URL), quiet)
	b := New(Config{NodeName: "b", Self: urlB, Peers: peers}, cache.New(1<<20, 4), nil, newPool(t, o.URL), quiet)
	tsA.Config.Handler, tsB.Config.Handler = a, b
	tsA.Start()
	tsB.Start()
	t.Cleanup(tsA.Close)
	t.Cleanup(tsB.Close)

	key := ""
	for i := 0; ; i++ {
		if k := fmt.Sprintf("/obj/%d", i); a.ring.Get(k) == urlB {
			key = k
			break
		}
	}
	get(t, urlA+key) // MISS at owner, copied into A's hot cache
	resp, body := get(t, urlA+key)
	if resp.Header.Get("X-Cache") != "HOT_HIT" || body != "body of "+key {
		t.Fatalf("want HOT_HIT, got %s", resp.Header.Get("X-Cache"))
	}
	if a.peerReqs.Get("ok") != 1 || a.cache.Len() != 0 || o.hits.Load() != 1 {
		t.Fatalf("peer reqs %d, A main cache %d, origin hits %d; want 1, 0, 1",
			a.peerReqs.Get("ok"), a.cache.Len(), o.hits.Load())
	}
	// Uncacheable responses must never enter the hot cache.
	pk := ""
	for i := 0; ; i++ {
		if k := fmt.Sprintf("/private/%d", i); a.ring.Get(k) == urlB {
			pk = k
			break
		}
	}
	get(t, urlA+pk)
	if resp, _ := get(t, urlA+pk); resp.Header.Get("X-Cache") == "HOT_HIT" {
		t.Fatal("private response served from hot cache")
	}
}

// keyOwnedBy returns a path with the given prefix that the ring assigns to owner.
func keyOwnedBy(s *Server, owner, prefix string) string {
	for i := 0; ; i++ {
		if k := fmt.Sprintf("%s%d", prefix, i); s.ring.Get(k) == owner {
			return k
		}
	}
}

func getWith(t *testing.T, url string, hdr map[string]string) int {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp.StatusCode
}

// If readiness failed with the origins, Kubernetes would stop routing to every
// edge pod and the stale copies could never be served.
func TestReadyWhileServingStale(t *testing.T) {
	o := newOrigin(t, 0)
	pool, err := upstream.NewPool([]string{o.URL}, upstream.Config{EjectAfter: 1, EjectFor: time.Minute, Attempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	s := New(Config{NodeName: "n", Self: "self", StaleTTL: time.Minute}, cache.New(1<<20, 4), nil, pool, quiet)
	ts := httptest.NewServer(s)
	t.Cleanup(ts.Close)
	get(t, ts.URL+"/a")

	o.fail.Store(true)
	s.now = func() time.Time { return time.Now().Add(5 * time.Second) }
	get(t, ts.URL+"/a") // fails at origin and ejects it
	if pool.Available() != 0 {
		t.Fatal("origin should be ejected")
	}
	rec := httptest.NewRecorder()
	s.AdminHandler().ServeHTTP(rec, httptest.NewRequest("GET", "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/readyz = %d with origins down, want 200", rec.Code)
	}
	if resp, _ := get(t, ts.URL+"/a"); resp.Header.Get("X-Cache") != "STALE" {
		t.Fatalf("want STALE, got %s", resp.Header.Get("X-Cache"))
	}
}

func TestForgedHopHeaderIsRateLimited(t *testing.T) {
	const peer = "http://127.0.0.1:1"
	for _, token := range []string{"secret", ""} {
		o := newOrigin(t, 0)
		s, ts := standalone(t, o, Config{Peers: []string{"self", peer}, PeerToken: token, RateLimit: 0.001, Burst: 1})
		url := ts.URL + keyOwnedBy(s, "self", "/obj/")
		forged := map[string]string{HopHeader: peer, PeerTokenHeader: "guess"}
		if c := getWith(t, url, forged); c != 200 {
			t.Fatalf("token %q: first request = %d, want 200", token, c)
		}
		if c := getWith(t, url, forged); c != 429 {
			t.Fatalf("token %q: forged peer request = %d, want 429", token, c)
		}
	}
}

func TestRealPeerIsNotRateLimited(t *testing.T) {
	o := newOrigin(t, 0)
	tsA := httptest.NewUnstartedServer(nil)
	tsB := httptest.NewUnstartedServer(nil)
	urlA, urlB := "http://"+tsA.Listener.Addr().String(), "http://"+tsB.Listener.Addr().String()
	peers := []string{urlA, urlB}
	a := New(Config{NodeName: "a", Self: urlA, Peers: peers, PeerToken: "secret"},
		cache.New(1<<20, 4), nil, newPool(t, o.URL), quiet)
	b := New(Config{NodeName: "b", Self: urlB, Peers: peers, PeerToken: "secret", RateLimit: 0.001, Burst: 1},
		cache.New(1<<20, 4), nil, newPool(t, o.URL), quiet)
	tsA.Config.Handler, tsB.Config.Handler = a, b
	tsA.Start()
	tsB.Start()
	t.Cleanup(tsA.Close)
	t.Cleanup(tsB.Close)

	key := keyOwnedBy(a, urlB, "/obj/")
	for i := 0; i < 3; i++ {
		if resp, _ := get(t, urlA+key); resp.StatusCode != 200 {
			t.Fatalf("forwarded request %d = %d, want 200", i, resp.StatusCode)
		}
	}
	if n := a.peerReqs.Get("ok"); n != 3 {
		t.Fatalf("peer served %d requests, want 3", n)
	}
}

func TestForgedXFFIsRateLimited(t *testing.T) {
	o := newOrigin(t, 0)
	_, ts := standalone(t, o, Config{TrustXFF: true, RateLimit: 0.001, Burst: 1})
	// The load balancer appends the real address after whatever the client sent.
	for _, c := range []struct {
		xff  string
		want int
	}{
		{"1.1.1.1, 9.9.9.9", 200},
		{"2.2.2.2, 9.9.9.9", 429}, // same client, new forged prefix
		{"1.1.1.1, 8.8.8.8", 200}, // different client
	} {
		if got := getWith(t, ts.URL+"/x", map[string]string{"X-Forwarded-For": c.xff}); got != c.want {
			t.Fatalf("XFF %q = %d, want %d", c.xff, got, c.want)
		}
	}
}

// A stale copy served by the owner must not start a new lifetime in the
// non-owner's hot cache.
func TestStaleOwnerCopyNotHotCached(t *testing.T) {
	o := newOrigin(t, 0)
	tsA := httptest.NewUnstartedServer(nil)
	tsB := httptest.NewUnstartedServer(nil)
	urlA, urlB := "http://"+tsA.Listener.Addr().String(), "http://"+tsB.Listener.Addr().String()
	peers := []string{urlA, urlB}
	a := New(Config{NodeName: "a", Self: urlA, Peers: peers, HotTTL: time.Minute},
		cache.New(1<<20, 4), cache.New(1<<20, 4), newPool(t, o.URL), quiet)
	b := New(Config{NodeName: "b", Self: urlB, Peers: peers, StaleTTL: time.Minute},
		cache.New(1<<20, 4), nil, newPool(t, o.URL), quiet)
	tsA.Config.Handler, tsB.Config.Handler = a, b
	tsA.Start()
	tsB.Start()
	t.Cleanup(tsA.Close)
	t.Cleanup(tsB.Close)

	key := keyOwnedBy(a, urlB, "/obj/")
	get(t, urlB+key) // owner caches it, max-age=1
	o.fail.Store(true)
	later := func() time.Time { return time.Now().Add(5 * time.Second) }
	a.now, b.now = later, later
	for i := 0; i < 2; i++ {
		resp, _ := get(t, urlA+key)
		if resp.Header.Get("X-Cache") != "STALE" {
			t.Fatalf("request %d: X-Cache %s, want STALE", i, resp.Header.Get("X-Cache"))
		}
		if resp.Header.Get("Age") == "0" {
			t.Fatalf("request %d: owner's Age was lost", i)
		}
	}
}
