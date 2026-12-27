package ring

import (
	"fmt"
	"math"
	"testing"
)

func TestBalance(t *testing.T) {
	nodes := []string{"a", "b", "c", "d"}
	r := New(160, nodes...)
	counts := map[string]int{}
	const n = 100000
	for i := 0; i < n; i++ {
		counts[r.Get(fmt.Sprintf("/obj/%d", i))]++
	}
	ideal := float64(n) / float64(len(nodes))
	for _, node := range nodes {
		if dev := math.Abs(float64(counts[node])-ideal) / ideal; dev > 0.15 {
			t.Errorf("node %s has %d keys (%.0f%% off ideal)", node, counts[node], dev*100)
		}
	}
}

// Removing one of N nodes should move only ~1/N of keys — the whole point of
// consistent hashing versus hash(key) % N.
func TestMinimalRemapOnNodeLoss(t *testing.T) {
	before := New(160, "a", "b", "c", "d")
	after := New(160, "a", "b", "c")
	const n = 100000
	moved := 0
	for i := 0; i < n; i++ {
		k := fmt.Sprintf("/obj/%d", i)
		was, is := before.Get(k), after.Get(k)
		if was != is {
			moved++
			if was != "d" {
				t.Fatalf("key %s moved from surviving node %s to %s", k, was, is)
			}
		}
	}
	if frac := float64(moved) / n; frac > 0.32 {
		t.Fatalf("%.1f%% of keys moved, want ~25%%", frac*100)
	}
}

func TestEmpty(t *testing.T) {
	if New(10).Get("x") != "" {
		t.Fatal("empty ring should return empty owner")
	}
}
