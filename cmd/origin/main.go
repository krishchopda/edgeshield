// Command origin is a test origin server with configurable latency and
// failure injection, used to exercise the edge.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

func main() {
	listen := flag.String("listen", ":9000", "listen address")
	name := flag.String("name", "origin", "origin name")
	latency := flag.Duration("latency", 50*time.Millisecond, "base response latency (simulates a distant origin)")
	jitter := flag.Duration("jitter", 10*time.Millisecond, "random extra latency")
	failRate := flag.Float64("fail-rate", 0, "fraction of requests answered with 503")
	maxAge := flag.Int("max-age", 60, "Cache-Control max-age seconds")
	size := flag.Int("size", 4096, "default body size in bytes (override with ?size=)")
	flag.Parse()

	var served atomic.Uint64
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprintln(w, "ok") })
	mux.HandleFunc("/stats", func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(map[string]any{"name": *name, "served": served.Load()})
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		served.Add(1)
		d := *latency
		if *jitter > 0 {
			d += time.Duration(rand.Int64N(int64(*jitter)))
		}
		time.Sleep(d)
		if *failRate > 0 && rand.Float64() < *failRate {
			http.Error(w, "injected failure", http.StatusServiceUnavailable)
			return
		}
		n := *size
		if v, err := strconv.Atoi(r.URL.Query().Get("size")); err == nil && v >= 0 && v <= 16<<20 {
			n = v
		}
		switch {
		case strings.HasPrefix(r.URL.Path, "/private/"):
			w.Header().Set("Cache-Control", "private")
		case strings.HasPrefix(r.URL.Path, "/nostore/"):
			w.Header().Set("Cache-Control", "no-store")
		default:
			w.Header().Set("Cache-Control", "public, max-age="+strconv.Itoa(*maxAge))
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("X-Origin", *name)
		w.Write([]byte(strings.Repeat("x", n)))
	})
	log.Printf("origin %s listening on %s (latency %v, fail-rate %.2f)", *name, *listen, *latency, *failRate)
	log.Fatal(http.ListenAndServe(*listen, mux))
}
