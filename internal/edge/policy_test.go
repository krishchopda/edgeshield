package edge

import (
	"net/http"
	"testing"
	"time"
)

func TestFreshness(t *testing.T) {
	now := time.Now()
	def := 30 * time.Second
	cases := []struct {
		name   string
		status int
		hdr    map[string]string
		ttl    time.Duration
		ok     bool
	}{
		{"max-age", 200, map[string]string{"Cache-Control": "public, max-age=120"}, 2 * time.Minute, true},
		{"s-maxage wins", 200, map[string]string{"Cache-Control": "max-age=10, s-maxage=600"}, 10 * time.Minute, true},
		{"no-store", 200, map[string]string{"Cache-Control": "no-store"}, 0, false},
		{"private", 200, map[string]string{"Cache-Control": "private, max-age=60"}, 0, false},
		{"set-cookie", 200, map[string]string{"Set-Cookie": "sid=1"}, 0, false},
		{"max-age=0", 200, map[string]string{"Cache-Control": "max-age=0"}, 0, false},
		{"5xx", 503, map[string]string{"Cache-Control": "max-age=60"}, 0, false},
		{"default", 200, nil, def, true},
		{"expires", 200, map[string]string{"Expires": now.Add(time.Hour).UTC().Format(http.TimeFormat)}, time.Hour, true},
	}
	for _, c := range cases {
		h := http.Header{}
		for k, v := range c.hdr {
			h.Set(k, v)
		}
		ttl, ok := freshness(c.status, h, def, now)
		if ok != c.ok || (c.ok && (ttl-c.ttl > time.Second || c.ttl-ttl > time.Second)) {
			t.Errorf("%s: got (%v, %v), want (%v, %v)", c.name, ttl, ok, c.ttl, c.ok)
		}
	}
}

func TestStripHopByHop(t *testing.T) {
	h := http.Header{}
	h.Set("Connection", "X-Secret")
	h.Set("X-Secret", "1")
	h.Set("Transfer-Encoding", "chunked")
	h.Set("Content-Type", "text/plain")
	out := stripHopByHop(h)
	if out.Get("X-Secret") != "" || out.Get("Transfer-Encoding") != "" || out.Get("Content-Type") == "" {
		t.Fatalf("bad strip: %v", out)
	}
}
