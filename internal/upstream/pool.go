// Package upstream manages a pool of origin servers with active health checks,
// passive outlier ejection, and retry onto a different origin.
package upstream

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"time"
)

// ErrNoHealthyOrigin is returned when every origin is down or ejected.
var ErrNoHealthyOrigin = errors.New("upstream: no healthy origin")

// ErrTooLarge is returned when an origin response exceeds MaxBody.
var ErrTooLarge = errors.New("upstream: response body too large")

// Response is a fully buffered origin response.
type Response struct {
	Status int
	Header http.Header
	Body   []byte
	Origin string
}

// Origin is one backend.
type Origin struct {
	Base         string // e.g. http://10.0.0.5:9000 (no trailing slash)
	healthy      atomic.Bool
	consecFails  atomic.Int32
	ejectedUntil atomic.Int64 // unix nanos
}

func (o *Origin) available(now time.Time) bool {
	return o.healthy.Load() && now.UnixNano() >= o.ejectedUntil.Load()
}

// Config tunes the pool.
type Config struct {
	HealthPath   string        // active check path, e.g. /healthz
	EjectAfter   int32         // consecutive failures before ejection
	EjectFor     time.Duration // ejection duration
	MaxBody      int64         // max response body to buffer
	Attempts     int           // total attempts across different origins
	FetchTimeout time.Duration
}

// Pool load-balances (round robin) across available origins.
type Pool struct {
	cfg     Config
	origins []*Origin
	rr      atomic.Uint64
	client  *http.Client
}

// NewPool builds a pool. All origins start healthy.
func NewPool(bases []string, cfg Config) (*Pool, error) {
	if len(bases) == 0 {
		return nil, errors.New("upstream: at least one origin required")
	}
	if cfg.Attempts < 1 {
		cfg.Attempts = 2
	}
	if cfg.EjectAfter < 1 {
		cfg.EjectAfter = 3
	}
	p := &Pool{cfg: cfg, client: &http.Client{
		Transport: &http.Transport{
			MaxIdleConnsPerHost: 256,
			IdleConnTimeout:     90 * time.Second,
		},
	}}
	for _, b := range bases {
		b = strings.TrimRight(strings.TrimSpace(b), "/")
		if !strings.HasPrefix(b, "http://") && !strings.HasPrefix(b, "https://") {
			return nil, fmt.Errorf("upstream: origin %q must start with http:// or https://", b)
		}
		o := &Origin{Base: b}
		o.healthy.Store(true)
		p.origins = append(p.origins, o)
	}
	return p, nil
}

func (p *Pool) pick(now time.Time, exclude map[*Origin]bool) *Origin {
	n := uint64(len(p.origins))
	start := p.rr.Add(1)
	for i := uint64(0); i < n; i++ {
		o := p.origins[(start+i)%n]
		if !exclude[o] && o.available(now) {
			return o
		}
	}
	return nil
}

// Fetch issues a GET for pathQuery, retrying on a different origin on
// connection errors and 5xx responses.
func (p *Pool) Fetch(ctx context.Context, pathQuery string, hdr http.Header) (*Response, error) {
	tried := make(map[*Origin]bool, p.cfg.Attempts)
	var lastErr error = ErrNoHealthyOrigin
	for attempt := 0; attempt < p.cfg.Attempts; attempt++ {
		o := p.pick(time.Now(), tried)
		if o == nil {
			break
		}
		tried[o] = true
		resp, err := p.do(ctx, o, pathQuery, hdr)
		if err == nil && resp.Status < 500 {
			p.report(o, true)
			return resp, nil
		}
		if errors.Is(err, ErrTooLarge) {
			// The origin is fine; the object is just over our limit. Don't
			// count it against the origin or download it again elsewhere.
			p.report(o, true)
			return nil, err
		}
		p.report(o, false)
		if err == nil {
			err = fmt.Errorf("upstream: %s returned %d", o.Base, resp.Status)
		}
		lastErr = err
		if ctx.Err() != nil {
			break
		}
	}
	return nil, lastErr
}

func (p *Pool) do(ctx context.Context, o *Origin, pathQuery string, hdr http.Header) (*Response, error) {
	if p.cfg.FetchTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, p.cfg.FetchTimeout)
		defer cancel()
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, o.Base+pathQuery, nil)
	if err != nil {
		return nil, err
	}
	for k, vv := range hdr {
		req.Header[k] = vv
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	limit := p.cfg.MaxBody
	if limit <= 0 {
		limit = 32 << 20
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > limit {
		return nil, ErrTooLarge
	}
	return &Response{Status: resp.StatusCode, Header: resp.Header.Clone(), Body: body, Origin: o.Base}, nil
}

// report feeds passive health: N consecutive failures eject the origin.
func (p *Pool) report(o *Origin, ok bool) {
	if ok {
		o.consecFails.Store(0)
		return
	}
	if o.consecFails.Add(1) >= p.cfg.EjectAfter {
		o.consecFails.Store(0)
		o.ejectedUntil.Store(time.Now().Add(p.cfg.EjectFor).UnixNano())
	}
}

// HealthLoop actively probes every origin until ctx is done.
func (p *Pool) HealthLoop(ctx context.Context, every time.Duration) {
	if p.cfg.HealthPath == "" {
		return
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		for _, o := range p.origins {
			p.probe(ctx, o)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (p *Pool) probe(ctx context.Context, o *Origin) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, o.Base+p.cfg.HealthPath, nil)
	resp, err := p.client.Do(req)
	if err != nil {
		o.healthy.Store(false)
		return
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	o.healthy.Store(resp.StatusCode == http.StatusOK)
}

// Available returns how many origins can currently take traffic.
func (p *Pool) Available() int {
	now := time.Now()
	n := 0
	for _, o := range p.origins {
		if o.available(now) {
			n++
		}
	}
	return n
}
