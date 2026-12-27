// Package cache implements a sharded, byte-bounded LRU cache with TTL and
// stale-while-error support, the storage layer of an edge node.
package cache

import (
	"container/list"
	"hash/fnv"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Entry is a cached HTTP response.
type Entry struct {
	Status     int
	Header     http.Header
	Body       []byte
	StoredAt   time.Time
	Expires    time.Time // fresh until
	StaleUntil time.Time // may be served on origin failure until
}

// entryOverhead approximates per-entry bookkeeping (headers, map/list nodes).
const entryOverhead = 512

func (e *Entry) size() int64 { return int64(len(e.Body)) + entryOverhead }

type item struct {
	key   string
	entry *Entry
}

type shard struct {
	mu    sync.Mutex
	ll    *list.List
	items map[string]*list.Element
	bytes int64
	max   int64
}

// Cache is safe for concurrent use. Sharding keeps lock contention low under
// many concurrent readers.
type Cache struct {
	shards    []*shard
	evictions atomic.Uint64
}

// New returns a cache bounded to maxBytes split across nShards shards.
func New(maxBytes int64, nShards int) *Cache {
	if nShards < 1 {
		nShards = 1
	}
	c := &Cache{shards: make([]*shard, nShards)}
	per := maxBytes / int64(nShards)
	for i := range c.shards {
		c.shards[i] = &shard{ll: list.New(), items: make(map[string]*list.Element), max: per}
	}
	return c
}

func (c *Cache) shardFor(key string) *shard {
	h := fnv.New32a()
	h.Write([]byte(key))
	return c.shards[h.Sum32()%uint32(len(c.shards))]
}

// Get returns the entry for key. fresh reports whether it is within its TTL;
// a non-fresh entry is still returned while inside its stale window so the
// caller can serve it if the origin is down.
func (c *Cache) Get(key string, now time.Time) (e *Entry, fresh bool, ok bool) {
	s := c.shardFor(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	el, found := s.items[key]
	if !found {
		return nil, false, false
	}
	it := el.Value.(*item)
	if now.After(it.entry.StaleUntil) {
		s.remove(el)
		return nil, false, false
	}
	s.ll.MoveToFront(el)
	return it.entry, now.Before(it.entry.Expires), true
}

// Set stores e under key, evicting least-recently-used entries as needed.
// Objects larger than a shard's budget are not stored.
func (c *Cache) Set(key string, e *Entry) bool {
	s := c.shardFor(key)
	sz := e.size()
	if sz > s.max {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if el, found := s.items[key]; found {
		s.remove(el)
	}
	s.items[key] = s.ll.PushFront(&item{key: key, entry: e})
	s.bytes += sz
	for s.bytes > s.max {
		back := s.ll.Back()
		if back == nil {
			break
		}
		s.remove(back)
		c.evictions.Add(1)
	}
	return true
}

// Delete removes key (used for purge).
func (c *Cache) Delete(key string) bool {
	s := c.shardFor(key)
	s.mu.Lock()
	defer s.mu.Unlock()
	if el, found := s.items[key]; found {
		s.remove(el)
		return true
	}
	return false
}

func (s *shard) remove(el *list.Element) {
	it := el.Value.(*item)
	s.ll.Remove(el)
	delete(s.items, it.key)
	s.bytes -= it.entry.size()
}

// Len returns the number of entries.
func (c *Cache) Len() int {
	n := 0
	for _, s := range c.shards {
		s.mu.Lock()
		n += len(s.items)
		s.mu.Unlock()
	}
	return n
}

// Bytes returns the accounted size of all entries.
func (c *Cache) Bytes() int64 {
	var n int64
	for _, s := range c.shards {
		s.mu.Lock()
		n += s.bytes
		s.mu.Unlock()
	}
	return n
}

// Evictions returns the total number of capacity evictions.
func (c *Cache) Evictions() uint64 { return c.evictions.Load() }
