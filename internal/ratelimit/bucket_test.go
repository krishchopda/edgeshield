package ratelimit

import (
	"testing"
	"time"
)

func TestBurstThenRefill(t *testing.T) {
	l := New(10, 5) // 10/s, burst 5
	now := time.Now()
	for i := 0; i < 5; i++ {
		if !l.Allow("ip", now) {
			t.Fatalf("request %d within burst denied", i)
		}
	}
	if l.Allow("ip", now) {
		t.Fatal("6th request should be denied")
	}
	if !l.Allow("ip", now.Add(100*time.Millisecond)) {
		t.Fatal("one token should refill after 100ms at 10/s")
	}
	if !l.Allow("other", now) {
		t.Fatal("clients must be isolated")
	}
}

func TestDisabled(t *testing.T) {
	l := New(0, 0)
	for i := 0; i < 1000; i++ {
		if !l.Allow("x", time.Now()) {
			t.Fatal("rate 0 means unlimited")
		}
	}
}

func TestSweep(t *testing.T) {
	l := New(1, 1)
	now := time.Now()
	l.Allow("a", now)
	l.Allow("b", now.Add(time.Minute))
	if n := l.Sweep(now.Add(90*time.Second), time.Minute); n != 1 || l.Len() != 1 {
		t.Fatalf("swept %d, left %d", n, l.Len())
	}
}
