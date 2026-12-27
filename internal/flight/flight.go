// Package flight collapses concurrent requests for the same key into a single
// upstream call ("request coalescing"), protecting the origin from a
// thundering herd when a popular object expires.
package flight

import "sync"

type call struct {
	wg  sync.WaitGroup
	val any
	err error
}

// Group deduplicates in-flight work by key.
type Group struct {
	mu sync.Mutex
	m  map[string]*call
}

// Do runs fn once per key at a time. Callers that arrive while fn is running
// wait for and share its result; for them shared is true.
func (g *Group) Do(key string, fn func() (any, error)) (v any, err error, shared bool) {
	g.mu.Lock()
	if g.m == nil {
		g.m = make(map[string]*call)
	}
	if c, ok := g.m[key]; ok {
		g.mu.Unlock()
		c.wg.Wait()
		return c.val, c.err, true
	}
	c := &call{}
	c.wg.Add(1)
	g.m[key] = c
	g.mu.Unlock()

	defer func() {
		g.mu.Lock()
		delete(g.m, key)
		g.mu.Unlock()
		c.wg.Done()
	}()
	c.val, c.err = fn()
	return c.val, c.err, false
}
