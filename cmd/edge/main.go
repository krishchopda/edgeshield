// Command edge runs one edgeshield edge node.
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/krishchopda/edgeshield/internal/cache"
	"github.com/krishchopda/edgeshield/internal/edge"
	"github.com/krishchopda/edgeshield/internal/upstream"
)

func main() {
	var (
		listen    = flag.String("listen", ":8080", "data-plane listen address")
		admin     = flag.String("admin", ":9090", "admin listen address (metrics, health, pprof)")
		name      = flag.String("name", hostname(), "node name reported in X-Edge-Node")
		self      = flag.String("self", "http://127.0.0.1:8080", "this node's URL as peers reach it")
		peers     = flag.String("peers", "", "comma-separated peer URLs (include self); empty = standalone")
		origins   = flag.String("origins", "http://127.0.0.1:9000", "comma-separated origin base URLs")
		cacheMB   = flag.Int64("cache-mb", 256, "cache capacity in MiB")
		shards    = flag.Int("shards", 64, "cache shards")
		ttl       = flag.Duration("default-ttl", 60*time.Second, "TTL when origin sends no freshness info")
		stale     = flag.Duration("stale-ttl", 5*time.Minute, "serve stale on origin error for this long past expiry")
		rps       = flag.Float64("rate", 0, "per-client requests/sec (0 = unlimited)")
		burst     = flag.Float64("burst", 50, "per-client burst")
		trustXFF  = flag.Bool("trust-xff", false, "use X-Forwarded-For for client identity (only behind exactly one trusted LB)")
		accessLog = flag.Bool("access-log", false, "emit JSON access logs")
		hotMB     = flag.Int64("hot-mb", 16, "hot-object cache for keys owned by other peers, MiB (0 disables)")
		hotTTL    = flag.Duration("hot-ttl", 5*time.Second, "max lifetime of a hot-cache copy")
	)
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	// From the environment, not a flag, so it doesn't show up in process lists.
	peerToken := os.Getenv("EDGE_PEER_TOKEN")
	if *rps > 0 && len(split(*peers)) > 1 && peerToken == "" {
		log.Error("-rate with multiple -peers requires EDGE_PEER_TOKEN, or peers would rate limit each other")
		os.Exit(2)
	}

	pool, err := upstream.NewPool(split(*origins), upstream.Config{
		HealthPath:   "/healthz",
		EjectAfter:   3,
		EjectFor:     10 * time.Second,
		MaxBody:      32 << 20,
		Attempts:     2,
		FetchTimeout: 5 * time.Second,
	})
	if err != nil {
		log.Error("bad origins", "err", err)
		os.Exit(2)
	}

	srv := edge.New(edge.Config{
		NodeName:   *name,
		Self:       *self,
		Peers:      split(*peers),
		DefaultTTL: *ttl,
		StaleTTL:   *stale,
		RateLimit:  *rps,
		Burst:      *burst,
		TrustXFF:   *trustXFF,
		AccessLog:  *accessLog,
		HotTTL:     *hotTTL,
		PeerToken:  peerToken,
	}, cache.New(*cacheMB<<20, *shards), hotCache(*hotMB), pool, log)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	srv.Run(ctx)

	data := &http.Server{Addr: *listen, Handler: srv, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 120 * time.Second}
	adm := &http.Server{Addr: *admin, Handler: srv.AdminHandler(), ReadHeaderTimeout: 5 * time.Second}
	for _, s := range []*http.Server{data, adm} {
		go func(s *http.Server) {
			if err := s.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Error("listen", "addr", s.Addr, "err", err)
				stop()
			}
		}(s)
	}
	log.Info("edge started", "name", *name, "listen", *listen, "admin", *admin, "peers", split(*peers), "origins", split(*origins))

	<-ctx.Done()
	// Graceful drain: stop accepting, let in-flight requests finish.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	data.Shutdown(shutdownCtx)
	adm.Shutdown(shutdownCtx)
	log.Info("edge stopped")
}

func split(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, strings.TrimRight(p, "/"))
		}
	}
	return out
}

func hotCache(mb int64) *cache.Cache {
	if mb <= 0 {
		return nil
	}
	return cache.New(mb<<20, 16)
}

func hostname() string {
	h, _ := os.Hostname()
	return h
}
