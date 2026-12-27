// Package ring implements consistent hashing with virtual nodes. Edge nodes in
// a PoP use it to agree on which node owns (caches) each object, so the PoP's
// total cache capacity is the sum of its nodes instead of one node's.
package ring

import (
	"hash/fnv"
	"sort"
	"strconv"
)

// Ring maps keys to nodes. It is immutable after construction; rebuild it on
// membership changes.
type Ring struct {
	hashes []uint32
	owners map[uint32]string
	nodes  []string
}

// New builds a ring with the given number of virtual nodes per real node.
func New(vnodes int, nodes ...string) *Ring {
	r := &Ring{owners: make(map[uint32]string), nodes: append([]string(nil), nodes...)}
	for _, n := range nodes {
		for i := 0; i < vnodes; i++ {
			h := hash(n + "#" + strconv.Itoa(i))
			if _, taken := r.owners[h]; taken {
				continue // vanishingly rare collision; skip
			}
			r.owners[h] = n
			r.hashes = append(r.hashes, h)
		}
	}
	sort.Slice(r.hashes, func(i, j int) bool { return r.hashes[i] < r.hashes[j] })
	return r
}

// hash is FNV-1a followed by the murmur3 64-bit finalizer. Raw FNV/CRC32
// cluster badly on near-identical keys like "/obj/1", "/obj/2"; the
// finalizer avalanches every input bit across the output.
func hash(s string) uint32 {
	h := fnv.New64a()
	h.Write([]byte(s))
	x := h.Sum64()
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	return uint32(x >> 32)
}

// Get returns the node that owns key, or "" for an empty ring.
func (r *Ring) Get(key string) string {
	if len(r.hashes) == 0 {
		return ""
	}
	h := hash(key)
	i := sort.Search(len(r.hashes), func(i int) bool { return r.hashes[i] >= h })
	if i == len(r.hashes) {
		i = 0
	}
	return r.owners[r.hashes[i]]
}

// Nodes returns the members of the ring.
func (r *Ring) Nodes() []string { return append([]string(nil), r.nodes...) }
