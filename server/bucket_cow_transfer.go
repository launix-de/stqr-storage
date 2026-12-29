// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"sort"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

const (
	peerCowCapture uint16 = 0x1090 + iota
	peerCowRead
	peerCowClose
	peerCowMaterialize
	peerCowInventory
	peerCowSync
)
const cowRestoreOpcode uint16 = 0xf001 // internal only; never a client opcode

func cowGraphDescriptions(descriptions []BucketDescription) (cowGraph, error) {
	g := cowGraph{}
	links := map[volume.ID]map[volume.ID]BucketClonePeer{}
	directions := map[volume.ID]map[volume.ID]string{}
	for _, d := range descriptions {
		if d.DeletionComplete {
			continue
		}
		id, err := bucketID(d.ID)
		if err != nil {
			return nil, err
		}
		for _, p := range d.ClonePeers {
			peer, err := bucketID(p.Bucket)
			if err != nil {
				return nil, err
			}
			g[id] = append(g[id], peer)
			if links[id] == nil {
				links[id] = map[volume.ID]BucketClonePeer{}
				directions[id] = map[volume.ID]string{}
			}
			links[id][peer] = p
			directions[id][peer] = p.Direction
		}
	}
	for id, peers := range g {
		for _, peer := range peers {
			forward, reverse := links[id][peer], links[peer][id]
			if reverse.Bucket == "" || forward.Link != reverse.Link || forward.Generation != reverse.Generation || !cowDirectionsMatch(forward.Direction, reverse.Direction) {
				return nil, fail(503, "clone graph publication is incomplete")
			}
		}
	}
	if err := cowValidateDirectedGraph(directions); err != nil {
		return nil, err
	}
	return g, nil
}
func (s *Server) cowLocal(node client.ID) bool {
	return node == (client.ID{}) || s.control != nil && node == s.control.ledger.node
}
func (s *Server) cowCall(ctx context.Context, node client.ID, op uint16, body []byte) ([]byte, error) {
	if s.cowLocal(node) {
		return s.cowPeerMessage(ctx, client.Message{Kind: client.Request, Opcode: op, Body: body})
	}
	if s.control == nil {
		return nil, fail(503, "clone peer transport unavailable")
	}
	return (peerControlParticipants{runtime: s.control}).call(ctx, node, op, body)
}
func (s *Server) cowCaptureLocal(ctx context.Context, bucket volume.ID, object volume.ObjectID, metadata bool, replicaRead ...bool) (out *cowSnapshot, err error) {
	b, err := s.Bucket(bucket)
	if err != nil {
		return nil, err
	}
	if s.controller != nil {
		patch, ok := s.objectPatch(bucket, object)
		if !ok || patch.Entries[0].State == 4 || patch.Entries[0].State == 5 {
			return nil, fail(503, "clone object placement unavailable")
		}
		if err := b.validateUsageOwners(patch.Entries); err != nil {
			return nil, err
		}
	}
	ctx = context.WithValue(ctx, objectBindingKey{}, struct{}{})
	key := volume.Key{Bucket: bucket, Object: object}
	var pin *volume.PinnedRead
	var v *volume.Volume
	for {
		admission, e := acquireObjectAdmission(ctx, b, principal{cowInternal: true}, object, volume.ID{}, false, nil)
		if e != nil {
			return nil, e
		}
		var snapshot *cowSnapshot
		err = func() error {
			defer admission.Close()
			// Acquire the object/identity cut first; range transition admission is
			// strictly nonblocking so it cannot invert the shared stripe order.
			if !metadata && s.scopes != nil {
				release, e := s.scopes.guardSnapshot(bucket, object)
				if e != nil {
					return e
				}
				defer release()
			}
			description := b.storageDescription()
			var info volume.Info
			if !metadata && len(replicaRead) > 0 && replicaRead[0] {
				v, pin, info, e = b.pinAdmittedRead(ctx, admission, description, 0, math.MaxUint64, nil)
				if !info.Deleted || !errors.Is(e, volume.ErrNotFound) {
					return e
				}
			} else {
				proof := b.membershipProof(description, key, volume.ID{})
				proof.bind(admission)
				proof.negativeRead = negativeReadTracker(ctx)
				var found bool
				v, info, found, e = b.selectVolumeProofTry(description, key, volume.ID{}, false, proof)
				if err := s.checkObjectBinding(ctx, bucket, object, replicaRead...); err != nil {
					return err
				}
				if e != nil {
					return e
				}
				if !found {
					return volume.ErrNotFound
				}
			}
			if info.Deleted || metadata {
				h, acquired, e := v.TryOpenGuarded(false, admission.guard)
				if e != nil {
					return e
				}
				if !acquired {
					return &metadataAdmissionWait{volume: v}
				}
				defer h.Close()
				generation, e := h.Generation()
				if e == nil {
					snapshot = &cowSnapshot{bucket: bucket, Info: info, store: v, generation: generation}
				}
				return e
			}
			pin, e = v.PinRead(key, 0, math.MaxUint64, admission.guard)
			return e
		}()
		var rangeWait *rangeSnapshotWait
		if errors.As(err, &rangeWait) {
			if err := rangeWait.wait(ctx); err != nil {
				return nil, err
			}
			continue // Reacquire the complete admission and revalidate every proof.
		}
		var wait *metadataAdmissionWait
		if errors.As(err, &wait) {
			ready, e := s.waitUserMetadata(ctx, wait.volume, bucket)
			if e != nil {
				return nil, e
			}
			ready.Close()
			continue
		}
		if errors.Is(err, volume.ErrNotFound) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if snapshot != nil {
			return snapshot, nil
		}
		break
	}
	// The immutable pin, not the admission locks, now owns the physical bytes.
	if err := ctx.Err(); err != nil {
		pin.Close()
		return nil, err
	}
	extents := pin.Extents()
	if ranges, ok := ctx.Value(cowCaptureRangesKey{}).([]volume.Extent); ok {
		extents = cowReadExtents(extents, ranges)
	} else {
		// COW wire extents describe allocated bytes only; that wire tuple has
		// no Zero bit. Omitting holes preserves sparse multi-terabyte objects
		// instead of asking the receiver to reserve/transfer their zero gaps.
		real := extents[:0]
		for _, extent := range extents {
			if !extent.Zero {
				real = append(real, extent)
			}
		}
		extents = real
	}
	// The snapshot owns physical/overlay lifetimes directly. Its logical
	// ReaderAt synthesizes sparse zeros, so neither packing nor a payload spool
	// is necessary, even for large inherited objects or remote preservation.
	return &cowSnapshot{bucket: bucket, Info: pin.Info(), Data: pin, Extents: extents, Close: pin.Close, store: v, generation: pin.Generation()}, nil
}
func writeCowInfo(e *client.Encoder, info volume.Info) {
	e.U64(info.Length)
	e.Bool(info.Deleted)
	e.U64(info.Generation)
}
func readCowInfo(d *client.Decoder) volume.Info {
	return volume.Info{Length: d.U64(), Deleted: d.Bool(), Generation: d.U64()}
}
func (s *Server) cowPeerMessage(ctx context.Context, m client.Message) ([]byte, error) {
	if m.Kind != client.Request {
		return nil, client.ErrProtocol
	}
	d := client.Decoder{B: m.Body}
	bucket := volume.ID(d.ID())
	var object volume.ObjectID
	copy(object[:], d.Take(32))
	return s.cowPeerInventory(ctx, m, bucket, object, &d)
}

// Extent streams contain only allocated bytes, independent of logical length.
// They let a clone preserve a multi-terabyte sparse object without transferring
// or allocating its holes, using the native replica decision machinery.
func cowExtentSource(src io.Reader) volume.ExtentSource {
	return func(yield func(uint64, io.Reader, uint64) error) error {
		for {
			var header [16]byte
			_, err := io.ReadFull(src, header[:])
			if err == io.EOF {
				return nil
			}
			if err != nil {
				return err
			}
			off, n := binary.LittleEndian.Uint64(header[:8]), binary.LittleEndian.Uint64(header[8:])
			if n == 0 || n > math.MaxInt64 {
				return volume.ErrRange
			}
			part := &io.LimitedReader{R: src, N: int64(n)}
			if err := yield(off, part, n); err != nil {
				return err
			}
			if part.N != 0 {
				return io.ErrUnexpectedEOF
			}
		}
	}
}

// cowReadExtents clips the snapshot to a read and its optional byte condition.
// Zero holes remain implicit; intersecting observations are copied only once.
func cowReadExtents(extents, ranges []volume.Extent) []volume.Extent {
	var out []volume.Extent
	for _, extent := range extents {
		if extent.Zero {
			continue
		}
		for _, r := range ranges {
			start := max(extent.Offset, r.Offset)
			if start < extent.Offset || start-extent.Offset >= extent.Length || start < r.Offset || start-r.Offset >= r.Length {
				continue
			}
			n := min(extent.Length-(start-extent.Offset), r.Length-(start-r.Offset))
			out = append(out, volume.Extent{Offset: start, Length: n})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Offset < out[j].Offset })
	merged := out[:0]
	for _, e := range out {
		if len(merged) > 0 {
			last := &merged[len(merged)-1]
			if e.Offset <= last.Offset+last.Length {
				last.Length = max(last.Length, e.Offset-last.Offset+e.Length)
				continue
			}
		}
		merged = append(merged, e)
	}
	return merged
}

func cowDirectionsMatch(a, b string) bool {
	return a == "" && b == "" || a == "parent" && b == "child" || a == "child" && b == "parent"
}

// Legacy symmetric components are valid, including their historical cycles.
// Directed parent links between those components must form a DAG: otherwise a
// missing record could be incorrectly resolved as absence after a read cycle.
func cowValidateDirectedGraph(edges map[volume.ID]map[volume.ID]string) error {
	directed := false
	for _, peers := range edges {
		for _, direction := range peers {
			if direction != "" {
				directed = true
				break
			}
		}
		if directed {
			break
		}
	}
	if !directed {
		return nil
	}
	parent := map[volume.ID]volume.ID{}
	find := func(id volume.ID) volume.ID {
		root := id
		for parent[root] != root {
			root = parent[root]
		}
		for parent[id] != id {
			next := parent[id]
			parent[id] = root
			id = next
		}
		return root
	}
	for id, peers := range edges {
		parent[id] = id
		for peer := range peers {
			parent[peer] = peer
		}
	}
	for id, peers := range edges {
		for peer, direction := range peers {
			if direction == "" {
				a, b := find(id), find(peer)
				parent[a] = b
			}
		}
	}
	indegree := map[volume.ID]int{}
	forward := map[volume.ID][]volume.ID{}
	for id, peers := range edges {
		parents := 0
		for peer, direction := range peers {
			if direction != "parent" {
				continue
			}
			parents++
			if parents > 1 {
				return fail(503, "clone namespace has multiple parents")
			}
			a, b := find(id), find(peer)
			if a == b {
				return fail(503, "clone inheritance cycle")
			}
			if _, ok := indegree[a]; !ok {
				indegree[a] = 0
			}
			indegree[b]++
			forward[a] = append(forward[a], b)
		}
	}
	var ready []volume.ID
	for id, n := range indegree {
		if n == 0 {
			ready = append(ready, id)
		}
	}
	visited := 0
	for len(ready) > 0 {
		id := ready[len(ready)-1]
		ready = ready[:len(ready)-1]
		visited++
		for _, peer := range forward[id] {
			indegree[peer]--
			if indegree[peer] == 0 {
				ready = append(ready, peer)
			}
		}
	}
	if visited != len(indegree) {
		return fail(503, "clone inheritance cycle")
	}
	return nil
}
