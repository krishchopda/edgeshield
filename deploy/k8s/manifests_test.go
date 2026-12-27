// Package k8s holds tests for the Kubernetes manifests in this directory.
package k8s

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

// The edge can only fail over between origins it is given separately. A single
// Service URL hides the replicas and leaves nothing to retry.
func TestEdgeListsEachOriginPod(t *testing.T) {
	edge, err := os.ReadFile("edge.yaml")
	if err != nil {
		t.Fatal(err)
	}
	origin, err := os.ReadFile("origin.yaml")
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`-origins=(\S+)`).FindSubmatch(edge)
	if m == nil {
		t.Fatal("edge.yaml has no -origins flag")
	}
	const want = "http://origin-0.origin:9000,http://origin-1.origin:9000"
	if string(m[1]) != want {
		t.Fatalf("-origins=%s, want %s", m[1], want)
	}
	// Those per-pod names only resolve with a StatefulSet and headless Service.
	for _, s := range []string{"kind: StatefulSet", "serviceName: origin", "replicas: 2", "clusterIP: None"} {
		if !strings.Contains(string(origin), s) {
			t.Errorf("origin.yaml is missing %q", s)
		}
	}
}
