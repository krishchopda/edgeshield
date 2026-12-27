package flight

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestCoalesces(t *testing.T) {
	var g Group
	var calls atomic.Int32
	release := make(chan struct{})
	var wg sync.WaitGroup
	var sharedCount atomic.Int32
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			v, err, shared := g.Do("k", func() (any, error) {
				calls.Add(1)
				<-release
				return 42, nil
			})
			if err != nil || v.(int) != 42 {
				t.Errorf("got %v, %v", v, err)
			}
			if shared {
				sharedCount.Add(1)
			}
		}()
	}
	time.Sleep(50 * time.Millisecond) // let everyone queue behind the leader
	close(release)
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("fn ran %d times, want 1", calls.Load())
	}
	if sharedCount.Load() != 99 {
		t.Fatalf("shared = %d, want 99", sharedCount.Load())
	}
}

func TestKeyReleasedAfterCall(t *testing.T) {
	var g Group
	n := 0
	for i := 0; i < 3; i++ {
		g.Do("k", func() (any, error) { n++; return nil, nil })
	}
	if n != 3 {
		t.Fatalf("sequential calls should each run, got %d", n)
	}
}
