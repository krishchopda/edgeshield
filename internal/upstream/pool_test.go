package upstream

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestTooLargeDoesNotEjectOrigin(t *testing.T) {
	var hits atomic.Int64
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path == "/big" {
			w.Write([]byte(strings.Repeat("x", 100)))
			return
		}
		w.Write([]byte("ok"))
	})
	o1, o2 := httptest.NewServer(h), httptest.NewServer(h)
	t.Cleanup(o1.Close)
	t.Cleanup(o2.Close)
	p, err := NewPool([]string{o1.URL, o2.URL}, Config{MaxBody: 10, EjectAfter: 1, EjectFor: time.Minute, Attempts: 2})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Fetch(context.Background(), "/big", nil); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("err = %v, want ErrTooLarge", err)
	}
	if hits.Load() != 1 {
		t.Fatalf("oversized object downloaded %d times, want 1", hits.Load())
	}
	if p.Available() != 2 {
		t.Fatalf("available origins = %d, want 2", p.Available())
	}
	if _, err := p.Fetch(context.Background(), "/small", nil); err != nil {
		t.Fatal(err)
	}
}
