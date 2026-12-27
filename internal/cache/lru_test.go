package cache

import (
	"fmt"
	"testing"
	"time"
)

func entry(n int, now time.Time, ttl, stale time.Duration) *Entry {
	return &Entry{Status: 200, Body: make([]byte, n), StoredAt: now, Expires: now.Add(ttl), StaleUntil: now.Add(ttl + stale)}
}

func TestFreshStaleExpired(t *testing.T) {
	c := New(1<<20, 1)
	now := time.Now()
	c.Set("k", entry(10, now, time.Second, time.Second))

	if _, fresh, ok := c.Get("k", now); !ok || !fresh {
		t.Fatal("want fresh hit")
	}
	if _, fresh, ok := c.Get("k", now.Add(1500*time.Millisecond)); !ok || fresh {
		t.Fatal("want stale hit")
	}
	if _, _, ok := c.Get("k", now.Add(3*time.Second)); ok {
		t.Fatal("want miss after stale window")
	}
	if c.Len() != 0 {
		t.Fatal("expired entry should be removed")
	}
}

func TestLRUEvictsLeastRecentlyUsed(t *testing.T) {
	now := time.Now()
	per := int64(1000 + entryOverhead)
	c := New(3*per, 1) // room for exactly three 1000-byte bodies
	for i := 0; i < 3; i++ {
		c.Set(fmt.Sprint(i), entry(1000, now, time.Hour, 0))
	}
	c.Get("0", now) // 0 is now most recent; 1 is LRU
	c.Set("3", entry(1000, now, time.Hour, 0))

	if _, _, ok := c.Get("1", now); ok {
		t.Fatal("1 should have been evicted")
	}
	for _, k := range []string{"0", "2", "3"} {
		if _, _, ok := c.Get(k, now); !ok {
			t.Fatalf("%s should be cached", k)
		}
	}
	if c.Evictions() != 1 {
		t.Fatalf("evictions = %d, want 1", c.Evictions())
	}
	if c.Bytes() > 3*per {
		t.Fatalf("over budget: %d", c.Bytes())
	}
}

func TestOversizedObjectRejected(t *testing.T) {
	c := New(1000, 1)
	if c.Set("big", entry(5000, time.Now(), time.Hour, 0)) {
		t.Fatal("oversized object should not be stored")
	}
}

func TestReplaceAccountsBytes(t *testing.T) {
	c := New(1<<20, 4)
	now := time.Now()
	c.Set("k", entry(100, now, time.Hour, 0))
	c.Set("k", entry(300, now, time.Hour, 0))
	if got, want := c.Bytes(), int64(300+entryOverhead); got != want {
		t.Fatalf("bytes = %d, want %d", got, want)
	}
}

func BenchmarkGetParallel(b *testing.B) {
	c := New(64<<20, 64)
	now := time.Now()
	for i := 0; i < 10000; i++ {
		c.Set(fmt.Sprint(i), entry(1024, now, time.Hour, 0))
	}
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			c.Get(fmt.Sprint(i%10000), now)
			i++
		}
	})
}
