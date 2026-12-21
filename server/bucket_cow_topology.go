// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"crypto/sha256"
	"sync"
	"sync/atomic"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

// Topology is configuration, not an object cache. A published image is immutable
// and retained by readers until their I/O finishes. Only clone edges, namespace
// identity and deletion change its revision; ACL, quota and receipt updates do
// not invalidate it. Publication never takes this cache's build mutex while
// holding a bucket mutex.
type cowTopologyCache struct {
	revision atomic.Uint64
	image    atomic.Pointer[cowTopologySnapshot]
	build    sync.Mutex
}
type cowTopologySnapshot struct {
	inheritedBefore map[volume.ID]uint64
	revision        uint64
	graph           cowGraph
	proofs          map[volume.ID][32]byte
	logicalProofs   map[volume.ID][32]byte
	readPeers       map[volume.ID][]volume.ID
	writePeers      map[volume.ID][]volume.ID
	identityMasks   map[volume.ID]*stripelock.Set
	err             error
}

func (g *cowTopologySnapshot) proof(bucket volume.ID) ([32]byte, error) {
	proof, ok := g.proofs[bucket]
	if !ok {
		return [32]byte{}, ErrBucketNotFound
	}
	return proof, nil
}

// Logical counters depend on read ancestors and their sharing tokens, never
// on directed descendants which only receive preimages. Legacy symmetric
// components deliberately retain the conservative whole-component proof.
func (g *cowTopologySnapshot) logicalReadProof(bucket volume.ID) ([32]byte, error) {
	proof, ok := g.logicalProofs[bucket]
	if !ok {
		return [32]byte{}, ErrBucketNotFound
	}
	return proof, nil
}
func (s *Server) cowTopology() (*cowTopologySnapshot, error) {
	cache := &s.cowTopologyCache
	if image := cache.image.Load(); image != nil && image.revision == cache.revision.Load() {
		return image, image.err
	}
	cache.build.Lock()
	defer cache.build.Unlock()
	for range 8 {
		// Copies only the fields needed by topology validation, on a topology edit.
		// ClonePeers belongs to an immutable description and is never modified here.
		s.bucketMu.RLock()
		revision := cache.revision.Load()
		if image := cache.image.Load(); image != nil && image.revision == revision {
			s.bucketMu.RUnlock()
			return image, image.err
		}
		descriptions := make([]BucketDescription, 0, len(s.bucketsByID))
		for _, bucket := range s.bucketsByID {
			bucket.mu.RLock()
			d := bucket.description
			descriptions = append(descriptions, BucketDescription{ID: d.ID, State: d.State, DeletionComplete: d.DeletionComplete, ClonePeers: d.ClonePeers})
			bucket.mu.RUnlock()
		}
		s.bucketMu.RUnlock()
		if revision != cache.revision.Load() {
			continue
		}
		image := buildCowTopology(descriptions)
		image.revision = revision
		// The captured configuration is a valid immutable cut even if another
		// edit arrives while it is validated. Do not starve readers behind a
		// stream of edits; the next acquisition (including post-I/O validation)
		// checks this revision and obtains the replacement image.
		cache.image.Store(image)
		return image, image.err
	}
	return nil, fail(503, "clone graph changed repeatedly during publication")
}
func buildCowTopology(descriptions []BucketDescription) *cowTopologySnapshot {
	image := &cowTopologySnapshot{logicalProofs: make(map[volume.ID][32]byte, len(descriptions)), proofs: make(map[volume.ID][32]byte, len(descriptions)), readPeers: make(map[volume.ID][]volume.ID), writePeers: make(map[volume.ID][]volume.ID)}
	image.inheritedBefore = make(map[volume.ID]uint64)
	image.identityMasks = make(map[volume.ID]*stripelock.Set, len(descriptions))
	image.graph, image.err = cowGraphDescriptions(descriptions)
	if image.err != nil {
		return image
	}
	live := make(map[volume.ID]BucketDescription, len(descriptions))
	for _, d := range descriptions {
		if d.DeletionComplete {
			continue
		}
		id, err := bucketID(d.ID)
		if err != nil {
			image.err = err
			return image
		}
		live[id] = d
	}
	for id, d := range live {
		for _, edge := range d.ClonePeers {
			peer, err := bucketID(edge.Bucket)
			if err != nil {
				image.err = err
				return image
			}
			if edge.Direction == "parent" {
				image.inheritedBefore[id] = edge.Generation
			}
			if edge.Direction != "child" {
				image.readPeers[id] = append(image.readPeers[id], peer)
			}
			if edge.Direction != "parent" {
				// A deleted directed leaf has no reader or descendant left to
				// protect. Preserving another preimage there would fail during
				// rebase and needlessly reject writes to its live parent.
				if edge.Direction == "child" && deletingCowLeaf(live[peer]) {
					continue
				}
				image.writePeers[id] = append(image.writePeers[id], peer)
			}
		}
	}
	// Every member of an undirected lifetime component has the same canonical
	// proof. Compute it once when configuration changes, never per object read.
	for start := range live {
		if _, done := image.proofs[start]; done {
			continue
		}
		component := image.graph.component(start)
		// One metadata lifetime identity covers the graph component. Reading
		// every member stripe would saturate the pool for large clone families
		// and serialize otherwise independent payload objects.
		lifetime := &stripelock.Set{}
		lifetime.Add(stripelock.Identity(component[0][:]), false)
		e := client.Encoder{}
		legacy := false
		for _, id := range component {
			d, ok := live[id]
			if !ok {
				image.err = ErrBucketNotFound
				return image
			}
			e.ID(client.ID(id))
			if d.State == BucketDeleting || d.CloneDetach {
				e.Text("retiring")
			}
			for _, edge := range d.ClonePeers {
				legacy = legacy || edge.Direction == ""
				peer, err := bucketID(edge.Bucket)
				if err != nil {
					image.err = err
					return image
				}
				link, err := bucketID(edge.Link)
				if err != nil {
					image.err = err
					return image
				}
				e.ID(client.ID(peer))
				e.ID(client.ID(link))
				e.Text(edge.Direction)
				if edge.Generation != 0 {
					e.U64(edge.Generation)
				}
			}
			e.ID(client.ID{})
		}
		proof := sha256.Sum256(e.B)
		for _, id := range component {
			image.proofs[id] = proof
			image.identityMasks[id] = lifetime
			if legacy {
				image.logicalProofs[id] = proof
			}
		}
	}
	// Memoized iterative parent walks avoid per-request ancestry traversal and
	// recursion-depth limits. Every directed namespace is hashed once per image.
	for start := range live {
		if _, known := image.logicalProofs[start]; known {
			continue
		}
		var path []volume.ID
		seen := map[volume.ID]bool{}
		at := start
		for {
			if _, known := image.logicalProofs[at]; known {
				break
			}
			if seen[at] {
				image.err = fail(503, "clone read dependency cycle")
				return image
			}
			seen[at] = true
			path = append(path, at)
			var parent volume.ID
			for _, edge := range live[at].ClonePeers {
				if edge.Direction == "parent" {
					parent, _ = bucketID(edge.Bucket)
					break
				}
			}
			if parent == (volume.ID{}) {
				break
			}
			at = parent
		}
		for i := len(path) - 1; i >= 0; i-- {
			id := path[i]
			e := client.Encoder{}
			e.Text("STQR logical read dependencies")
			e.ID(client.ID(id))
			var parent, link volume.ID
			for _, edge := range live[id].ClonePeers {
				if edge.Direction == "parent" {
					parent, _ = bucketID(edge.Bucket)
					link, _ = bucketID(edge.Link)
					break
				}
			}
			e.Bool(parent != (volume.ID{}))
			if parent != (volume.ID{}) {
				e.ID(client.ID(parent))
				e.ID(client.ID(link))
				if gen := image.inheritedBefore[id]; gen != 0 {
					e.U64(gen)
				}
				proof := image.logicalProofs[parent]
				e.B = append(e.B, proof[:]...)
			}
			image.logicalProofs[id] = sha256.Sum256(e.B)
		}
	}
	return image
}

func deletingCowLeaf(d BucketDescription) bool {
	if d.State != BucketDeleting || d.DeletionComplete {
		return false
	}
	for _, edge := range d.ClonePeers {
		if edge.Direction != "parent" {
			return false
		}
	}
	return true
}
