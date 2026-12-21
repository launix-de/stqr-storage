// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"io"
	"sort"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// A clone is a connection between namespaces, not a filesystem or an object
// revision. Each physical record is a materialization boundary, including an
// explicit tombstone. A record must never be purged while a clone depends on it.
type cowGraph map[volume.ID][]volume.ID

type cowSnapshot struct {
	bucket         volume.ID
	node, transfer client.ID
	Info           volume.Info
	Data           io.ReaderAt
	Extents        []volume.Extent
	Close          func() error
	// Local-only finite publication cut, not an object version or wire metadata.
	store      *volume.Volume
	generation uint64
}

func (s *cowSnapshot) close() {
	if s != nil && s.Close != nil {
		_ = s.Close()
	}
}

// capture returns nil only for an ID which has never been materialized. Deleted
// records return a tombstone snapshot. Snapshots retain their read's actual bytes
// independently of subsequent writes. materialize atomically creates a record
// only if NO record exists; a tombstone must never be overwritten by this path.
type cowObjects interface {
	capture(context.Context, volume.ID, volume.ObjectID) (*cowSnapshot, error)
	materialize(context.Context, volume.ID, volume.ObjectID, *cowSnapshot) error
}

// A zero cutoff denotes an older edge with explicit absence records.
func (g *cowTopologySnapshot) inherits(child volume.ID, info volume.Info) bool {
	if g == nil {
		return true
	}
	cut := g.inheritedBefore[child]
	return cut == 0 || info.Generation < cut
}

// resolve searches only through unmaterialized namespaces. Recheck the local
// record after consulting a peer: a concurrent writer may have installed our
// preimage before changing the peer we read. Returning that local preimage is
// what prevents read-through from exposing the peer's later mutation.
func (g cowGraph) resolve(ctx context.Context, store cowObjects, bucket volume.ID, object volume.ObjectID, seen map[volume.ID]bool) (*cowSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	own, err := store.capture(ctx, bucket, object)
	if err != nil || own != nil {
		return own, err
	}
	if seen[bucket] {
		return nil, nil
	}
	if len(seen) >= 4096 {
		return nil, fail(503, "clone graph exceeds traversal budget")
	}
	seen[bucket] = true
	peers, err := g.readPeers(store, bucket, false)
	if err != nil {
		return nil, err
	}
	for _, peer := range peers {
		if seen[peer] {
			continue
		}
		candidate, err := g.resolve(ctx, store, peer, object, seen)
		if err != nil {
			return nil, err
		}
		own, err = store.capture(ctx, bucket, object)
		if err != nil || own != nil {
			candidate.close()
			return own, err
		}
		if candidate != nil {
			if st, ok := store.(cowServerObjects); ok && !st.topology.inherits(bucket, candidate.Info) {
				candidate.close()
				continue
			}
			return candidate, nil
		}
	}
	return nil, nil
}

// prepareWrite preserves the old logical contents for children (and legacy
// symmetric neighbors) before the ordinary mutation may acquire its volume write lock. Connections must be
// revalidated under the server's mutation lock before applying that mutation.
// Concurrent preservation is safe because materialize never replaces a record.
func (g cowGraph) prepareWrite(ctx context.Context, store cowObjects, bucket volume.ID, object volume.ObjectID) error {
	if len(g[bucket]) == 0 {
		return nil
	}
	// Positive physical presence is permanent while this graph remains linked.
	// Once every preservation target has its own record, an overwrite need not read
	// or copy the object's payload again.
	peers, err := g.readPeers(store, bucket, true)
	if err != nil {
		return err
	}
	var missing []volume.ID
	st, fast := store.(cowServerObjects)
	ownPresent := false
	if fast {
		metadata := cowServerObjects{server: st.server, metadata: true}
		own, err := metadata.capture(ctx, bucket, object)
		if err != nil {
			return err
		}
		ownPresent = own != nil
		own.close()
		for _, peer := range peers {
			if ownPresent && !st.topology.inherits(peer, own.Info) {
				continue
			}
			// A key created in a root after the clone has no preimage.
			// Neither endpoint needs an absence record.
			if !ownPresent && st.topology != nil && len(st.topology.readPeers[bucket]) == 0 && st.topology.inheritedBefore[peer] != 0 {
				continue
			}
			existing, err := metadata.capture(ctx, peer, object)
			if err != nil {
				return err
			}
			if existing == nil {
				missing = append(missing, peer)
			} else {
				existing.close()
				if err := st.preserveExisting(ctx, peer, object); err != nil {
					return err
				}
			}
		}
		if len(missing) == 0 && (ownPresent || st.topology != nil && len(st.topology.readPeers[bucket]) == 0) {
			return nil
		}
	} else {
		missing = peers
	}
	if !ownPresent {
		own, err := g.resolve(ctx, store, bucket, object, map[volume.ID]bool{})
		if err != nil {
			return err
		}
		if own == nil {
			own = &cowSnapshot{Info: volume.Info{Deleted: true}}
		}
		err = store.materialize(ctx, bucket, object, own)
		own.close()
		if err != nil {
			return err
		}
	}
	// A leaf has no independent preservation target. Its own materialization
	// is enough; avoid opening another snapshot/transfer just to close it.
	if len(missing) == 0 {
		return nil
	}
	// A competing writer may have won the first materialization. Capture the
	// record actually stored here before preserving it for remaining peers.
	var own *cowSnapshot
	own, err = store.capture(ctx, bucket, object)
	if err != nil {
		return err
	}
	if own == nil {
		return errors.New("clone: materialization did not create a record")
	}
	defer own.close()
	for _, peer := range missing {
		if fast && !st.topology.inherits(peer, own.Info) {
			continue
		}
		if err := store.materialize(ctx, peer, object, own); err != nil {
			return err
		}
	}
	return nil
}

func (g cowGraph) component(start volume.ID) []volume.ID {
	seen := map[volume.ID]bool{}
	todo := []volume.ID{start}
	for len(todo) > 0 {
		id := todo[len(todo)-1]
		todo = todo[:len(todo)-1]
		if seen[id] {
			continue
		}
		seen[id] = true
		todo = append(todo, g[id]...)
	}
	out := make([]volume.ID, 0, len(seen))
	for id := range seen {
		out = append(out, id)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].String() < out[j].String() })
	return out
}

// The full graph remains the lifetime/proof graph. Directed stores restrict
// reads to parents and preservation to children. Legacy stores/edges retain
// symmetric semantics, including the independent in-memory format fixtures.
func (g cowGraph) readPeers(store cowObjects, bucket volume.ID, preserve bool) ([]volume.ID, error) {
	if directed, ok := store.(interface {
		cloneNeighbors(volume.ID, bool) ([]volume.ID, error)
	}); ok {
		return directed.cloneNeighbors(bucket, preserve)
	}
	return g[bucket], nil
}
