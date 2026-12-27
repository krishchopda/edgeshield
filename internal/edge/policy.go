package edge

import (
	"net/http"
	"strconv"
	"strings"
	"time"
)

var cacheableStatus = map[int]bool{200: true, 203: true, 204: true, 300: true, 301: true, 404: true, 410: true}

// freshness decides whether a response may be stored and for how long,
// following the shared-cache rules of RFC 9111 that matter at the edge:
// no-store/private/Set-Cookie are never shared; s-maxage beats max-age beats
// Expires; responses with no freshness info get defaultTTL.
func freshness(status int, h http.Header, defaultTTL time.Duration, now time.Time) (time.Duration, bool) {
	if !cacheableStatus[status] || h.Get("Set-Cookie") != "" {
		return 0, false
	}
	dirs := parseCacheControl(h.Get("Cache-Control"))
	if _, ok := dirs["no-store"]; ok {
		return 0, false
	}
	if _, ok := dirs["private"]; ok {
		return 0, false
	}
	if _, ok := dirs["no-cache"]; ok {
		return 0, false // would require revalidation, which we don't implement
	}
	for _, d := range []string{"s-maxage", "max-age"} {
		if v, ok := dirs[d]; ok {
			n, err := strconv.Atoi(v)
			if err != nil || n <= 0 {
				return 0, false
			}
			return time.Duration(n) * time.Second, true
		}
	}
	if exp := h.Get("Expires"); exp != "" {
		t, err := http.ParseTime(exp)
		if err != nil || !t.After(now) {
			return 0, false
		}
		return t.Sub(now), true
	}
	return defaultTTL, defaultTTL > 0
}

// ageOf returns the response's Age, or 0 if it is missing or invalid.
func ageOf(h http.Header) time.Duration {
	n, err := strconv.Atoi(h.Get("Age"))
	if err != nil || n < 0 {
		return 0
	}
	return time.Duration(n) * time.Second
}

func parseCacheControl(v string) map[string]string {
	out := map[string]string{}
	for _, part := range strings.Split(v, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, val, _ := strings.Cut(part, "=")
		out[strings.ToLower(strings.TrimSpace(k))] = strings.Trim(strings.TrimSpace(val), `"`)
	}
	return out
}

var hopByHop = []string{"Connection", "Keep-Alive", "Proxy-Connection", "Proxy-Authenticate",
	"Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade", "Content-Length"}

func stripHopByHop(h http.Header) http.Header {
	out := h.Clone()
	for _, c := range strings.Split(h.Get("Connection"), ",") {
		if c = strings.TrimSpace(c); c != "" {
			out.Del(c)
		}
	}
	for _, k := range hopByHop {
		out.Del(k)
	}
	return out
}
