// Command loadgen drives Zipf-distributed traffic (a few hot objects, a long
// tail, like real CDN traffic) at one or more edge nodes and reports latency
// percentiles and cache outcomes.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"time"
)

type sample struct {
	lat    time.Duration
	status int
	cache  string
}

func main() {
	targets := flag.String("targets", "http://127.0.0.1:8080", "comma-separated edge URLs; requests are spread across them")
	conc := flag.Int("c", 64, "concurrent workers")
	dur := flag.Duration("d", 15*time.Second, "test duration")
	keys := flag.Uint64("keys", 10000, "distinct objects")
	zipfS := flag.Float64("zipf", 1.1, "Zipf skew (>1; higher = hotter head)")
	prefix := flag.String("prefix", "/obj/", "object path prefix")
	jsonOut := flag.Bool("json", false, "print summary as JSON")
	flag.Parse()

	tg := strings.Split(*targets, ",")
	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: *conc}}
	ctx, cancel := context.WithTimeout(context.Background(), *dur)
	defer cancel()

	results := make([][]sample, *conc)
	var wg sync.WaitGroup
	start := time.Now()
	for i := 0; i < *conc; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(i) + time.Now().UnixNano()))
			z := rand.NewZipf(rng, *zipfS, 1, *keys-1)
			for ctx.Err() == nil {
				url := tg[rng.Intn(len(tg))] + *prefix + fmt.Sprint(z.Uint64())
				t0 := time.Now()
				resp, err := client.Get(url)
				s := sample{lat: time.Since(t0)}
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					s.cache = "CLIENT_ERROR"
				} else {
					io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
					s.lat = time.Since(t0)
					s.status = resp.StatusCode
					s.cache = resp.Header.Get("X-Cache")
					if s.cache == "" {
						s.cache = fmt.Sprintf("HTTP_%d", resp.StatusCode)
					}
				}
				results[i] = append(results[i], s)
			}
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)

	var all []sample
	for _, r := range results {
		all = append(all, r...)
	}
	if len(all) == 0 {
		fmt.Fprintln(os.Stderr, "no requests completed")
		os.Exit(1)
	}
	lats := make([]time.Duration, len(all))
	byCache := map[string]int{}
	errs := 0
	for i, s := range all {
		lats[i] = s.lat
		byCache[s.cache]++
		if s.status == 0 || s.status >= 500 {
			errs++
		}
	}
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	pct := func(p float64) float64 {
		return float64(lats[min(len(lats)-1, int(p*float64(len(lats))))].Microseconds()) / 1000
	}
	served := byCache["HIT"] + byCache["HOT_HIT"] + byCache["COALESCED"] + byCache["STALE"]
	sum := map[string]any{
		"requests":      len(all),
		"duration_s":    elapsed.Seconds(),
		"rps":           float64(len(all)) / elapsed.Seconds(),
		"p50_ms":        pct(0.50),
		"p90_ms":        pct(0.90),
		"p99_ms":        pct(0.99),
		"max_ms":        float64(lats[len(lats)-1].Microseconds()) / 1000,
		"error_rate":    float64(errs) / float64(len(all)),
		"cache":         byCache,
		"edge_hit_rate": float64(served) / float64(len(all)),
	}
	if *jsonOut {
		json.NewEncoder(os.Stdout).Encode(sum)
		return
	}
	fmt.Printf("requests     %d in %.1fs  (%.0f req/s)\n", len(all), elapsed.Seconds(), sum["rps"])
	fmt.Printf("latency ms   p50 %.2f  p90 %.2f  p99 %.2f  max %.2f\n", pct(.5), pct(.9), pct(.99), sum["max_ms"])
	fmt.Printf("errors       %.3f%%\n", 100*sum["error_rate"].(float64))
	fmt.Printf("X-Cache      ")
	ks := make([]string, 0, len(byCache))
	for k := range byCache {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	for _, k := range ks {
		fmt.Printf("%s=%d ", k, byCache[k])
	}
	fmt.Println()
	fmt.Printf("note         PEER responses carry the owner's X-Cache, so they are counted under HIT/MISS/COALESCED\n")
}
