// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"math"
	"slices"
	"sort"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

type cowCaptureRangesKey struct{}
type cowProofKey struct{}
type cowRestoreKey struct{}
type cowAcceptedBucketKey struct{}
type cowRestore struct {
	info   volume.Info
	source volume.ID
	proof  [32]byte
}
type cowServerObjects struct {
	server      *Server
	metadata    bool
	readReplica bool
	topology    *cowTopologySnapshot
}

func (store cowServerObjects) capture(ctx context.Context, bucket volume.ID, object volume.ObjectID) (*cowSnapshot, error) {
	return store.server.cowCaptureLocal(ctx, bucket, object, store.metadata, store.readReplica)
}

// A seekable view of packed extent descriptors and their bytes. The replica
// protocol transfers the physical stream length, not the sparse logical length.
type cowStreamSpan struct {
	offset uint64
	extent volume.Extent
}
type cowStream struct {
	data             io.ReaderAt
	spans            []cowStreamSpan
	length, position int64
}

func newCowStream(snapshot *cowSnapshot) (*cowStream, error) {
	r := &cowStream{data: snapshot.Data}
	var offset, end uint64
	for _, e := range snapshot.Extents {
		if e.Zero {
			continue
		}
		if e.Length == 0 || e.Offset < end || e.Offset > snapshot.Info.Length || e.Length > snapshot.Info.Length-e.Offset || e.Length > math.MaxInt64-16-offset {
			return nil, volume.ErrRange
		}
		r.spans = append(r.spans, cowStreamSpan{offset, e})
		offset += 16 + e.Length
		end = e.Offset + e.Length
	}
	r.length = int64(offset)
	return r, nil
}
func (r *cowStream) Seek(offset int64, whence int) (int64, error) {
	base := int64(0)
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		base = r.position
	case io.SeekEnd:
		base = r.length
	default:
		return r.position, volume.ErrRange
	}
	if offset < -base || offset > math.MaxInt64-base {
		return r.position, volume.ErrRange
	}
	r.position = base + offset
	return r.position, nil
}
func (r *cowStream) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if r.position >= r.length {
		return 0, io.EOF
	}
	total := 0
	for len(p) > 0 && r.position < r.length {
		at := sort.Search(len(r.spans), func(i int) bool { return r.spans[i].offset+16+r.spans[i].extent.Length > uint64(r.position) })
		if at == len(r.spans) {
			return total, io.ErrUnexpectedEOF
		}
		s := r.spans[at]
		within := uint64(r.position) - s.offset
		if within < 16 {
			var h [16]byte
			binary.LittleEndian.PutUint64(h[:8], s.extent.Offset)
			binary.LittleEndian.PutUint64(h[8:], s.extent.Length)
			n := copy(p, h[within:])
			p = p[n:]
			total += n
			r.position += int64(n)
			continue
		}
		n := int(min(uint64(len(p)), s.extent.Length-(within-16)))
		got, err := r.data.ReadAt(p[:n], int64(s.extent.Offset+within-16))
		p = p[got:]
		total += got
		r.position += int64(got)
		if err != nil && err != io.EOF {
			return total, err
		}
		if got != n {
			return total, io.ErrUnexpectedEOF
		}
	}
	return total, nil
}
func (s *Server) cowPeerMutation(ctx context.Context, m client.Message, bucket volume.ID, object volume.ObjectID, d *client.Decoder) ([]byte, error) {
	if bucket == systemBucket {
		return nil, ErrBucketForbidden
	}
	if m.Opcode == peerCowInventory {
		hasAfter := d.Bool()
		limit := d.U32()
		if d.Done() != nil || limit == 0 || limit > 1000 {
			return nil, client.ErrProtocol
		}
		b, err := s.Bucket(bucket)
		if err != nil {
			return nil, err
		}
		if s.controller != nil {
			if err := b.validateUsageOwners(s.placement.Load().bucketEntries(client.ID(bucket))); err != nil {
				return nil, err
			}
		}
		var after *volume.ObjectID
		if hasAfter {
			after = &object
		}
		seen := map[volume.ObjectID]bool{}
		for _, v := range b.allVolumes() {
			// A fresh clone destination has no records, including tombstones.
			totals, known, err := v.QueryAccountingRange(volume.AccountingRange{Bucket: bucket})
			if err != nil {
				return nil, err
			}
			if known && totals.Ordinary.Records == 0 && totals.Imported.Records == 0 {
				continue
			}

			h, err := openUsageReadContext(ctx, v)
			if err != nil {
				return nil, err
			}
			page, err := h.ScanBucketObjectsContext(ctx, bucket, after, int(limit)+1)
			h.Close()
			if err != nil {
				return nil, err
			}
			for _, r := range page {
				seen[r.Key.Object] = true
			}
		}
		ids := make([]volume.ObjectID, 0, len(seen))
		for id := range seen {
			ids = append(ids, id)
		}
		sortCowIDs(ids)
		more := len(ids) > int(limit)
		if more {
			ids = ids[:limit]
		}
		e := client.Encoder{}
		e.Bool(more)
		e.V(uint64(len(ids)))
		for _, id := range ids {
			e.B = append(e.B, id[:]...)
		}
		return e.B, nil
	}
	return nil, client.ErrProtocol
}

func (s *Server) cowPrepareWrite(ctx context.Context, b *Bucket, id volume.ObjectID, p principal, accepted bool) ([32]byte, bool, error) {
	if p.cowInternal || len(b.storageDescription().ClonePeers) == 0 {
		return [32]byte{}, false, nil
	}
	// Protocol routing normally proves this first. Internal Bucket callers must
	// not materialize preimages on a follower before the later mutation fence.
	if s.controller != nil {
		if err := s.checkObjectOwner(b.ID(), id, false); err != nil {
			return [32]byte{}, false, err
		}
	}
	g, err := s.cowTopology()
	if err != nil {
		return [32]byte{}, false, err
	}
	proof, err := g.proof(b.ID())
	if err != nil {
		return proof, false, err
	}
	ctx = context.WithValue(ctx, cowProofKey{}, proof)
	if accepted {
		ctx = context.WithValue(ctx, cowAcceptedBucketKey{}, b.ID())
	}
	err = g.graph.prepareWrite(ctx, cowServerObjects{server: s, topology: g}, b.ID(), id)
	return proof, true, cowStorageError(err)
}
func (s *Server) cowValidateRestore(bucket volume.ID, restore cowRestore) error {
	g, err := s.cowTopology()
	if err != nil {
		return err
	}
	proof, err := g.proof(bucket)
	if err != nil {
		return err
	}
	if proof != restore.proof {
		return fail(503, "clone connections changed during materialization")
	}
	if restore.source == (volume.ID{}) && restore.info.Deleted {
		return nil
	}
	for _, peer := range g.graph.component(bucket) {
		if peer == restore.source {
			return nil
		}
	}
	return fail(403, "clone source is outside the connected namespaces")
}

// A retried preservation must resume its durable PREPARE, not create a second
// operation which blocks behind the first one. Terminal aborts advance to a
// fresh request ID; this is protocol retry identity, never an object revision.
func (b *Bucket) cowMaterializationRequest(object volume.ObjectID, proof [32]byte) (volume.ID, error) {
	e := client.Encoder{B: []byte("STQR COW materialization request v1\x00")}
	e.ID(client.ID(b.ID()))
	e.B = append(e.B, object[:]...)
	e.B = append(e.B, proof[:]...)
	digest := sha256.Sum256(e.B)
	id := volume.ID(digest[:16])
	for range 128 {
		aborted := false
		for _, v := range b.allVolumes() {
			h, err := v.Open(false)
			if err != nil {
				return volume.ID{}, err
			}
			record, found, err := h.ReplicaStatus(id)
			h.Close()
			if err != nil {
				return volume.ID{}, err
			}
			if found {
				if record.Request.Key != (volume.Key{Bucket: b.ID(), Object: object}) {
					return volume.ID{}, volume.ErrRequestID
				}
				if record.State != volume.ReplicaAborted {
					return id, nil
				}
				aborted = true
			}
		}
		if !aborted {
			return id, nil
		}
		next := sha256.Sum256(append([]byte("STQR COW retry after confirmed abort\x00"), id[:]...))
		id = volume.ID(next[:16])
	}
	return volume.ID{}, fail(503, "clone materialization has too many retained aborts")
}

func (store cowServerObjects) cloneNeighbors(bucket volume.ID, preserve bool) ([]volume.ID, error) {
	if store.topology != nil {
		if _, err := store.topology.proof(bucket); err != nil {
			return nil, fail(503, "clone namespace metadata is unavailable")
		}
		if preserve {
			return store.topology.writePeers[bucket], nil
		}
		return store.topology.readPeers[bucket], nil
	}
	b, err := store.server.Bucket(bucket)
	if err != nil {
		return nil, fail(503, "clone namespace metadata is unavailable")
	}
	d := b.storageDescription()
	var ids []volume.ID
	for _, edge := range d.ClonePeers {
		if preserve && edge.Direction == "parent" || !preserve && edge.Direction == "child" {
			continue
		}
		id, err := bucketID(edge.Bucket)
		if err != nil {
			return nil, fail(503, "clone neighbor metadata is invalid")
		}
		ids = append(ids, id)
	}
	return ids, nil
}

// An owner whose inheritance semantics cannot be used is unavailable, not
// empty or unsupported client storage. Keep peer/admin 426 diagnostics intact;
// storage-facing callers return retryable 503 without changing placement.
func cowStorageError(err error) error {
	if err != nil && statusOf(err) == 426 {
		return fail(503, "clone owner is temporarily unavailable due to incompatible semantics")
	}
	return err
}

// A linked pair shares a volume. Its checkpoint order already makes the
// preservation record durable before any later overwrite of the source.
func (store cowServerObjects) materialize(ctx context.Context, id volume.ID, object volume.ObjectID, src *cowSnapshot) error {
	proof, ok := ctx.Value(cowProofKey{}).([32]byte)
	if !ok {
		return errControlConflict
	}
	s := store.server
	b, err := s.Bucket(id)
	if err != nil {
		return err
	}
	restore := cowRestore{source: src.bucket, info: src.Info, proof: proof}
	if err = s.cowValidateRestore(id, restore); err != nil {
		return err
	}
	// A parent may preserve into a retiring middle bucket behind the
	// rebuild cursor. Protect its children before the parent's write.
	if d := b.storageDescription(); d.State == BucketDeleting || d.CloneDetach {
		if err := store.preserveChildren(ctx, id, object, src); err != nil {
			return err
		}
	}
	req, err := b.cowMaterializationRequest(object, proof)
	if err != nil {
		return err
	}
	stream, err := newCowStream(src)
	if err != nil {
		return err
	}
	key := volume.Key{Bucket: id, Object: object}
	ctx = context.WithValue(ctx, objectBindingKey{}, struct{}{})
	ctx = context.WithValue(ctx, cowRestoreKey{}, restore)
	reservation, opt, err := b.stageCOWImport(ctx, key, src, volume.Options{RequestID: req, Accepted: true})
	if err != nil {
		return err
	}
	defer reservation.Abort()
	if src.store != nil && opt.PayloadVolume() != src.store {
		return fail(503, "waiting for common clone volume")
	}
	stream.data = reservation
	_, err = b.mutate(ctx, principal{cowInternal: true}, object, cowRestoreOpcode, 0, uint64(stream.length), stream, nil, opt)
	return err
}

func (st cowServerObjects) preserveChildren(ctx context.Context, id volume.ID, key volume.ObjectID, src *cowSnapshot) error {
	if st.topology == nil {
		return errControlConflict
	}
	for _, child := range st.topology.writePeers[id] {
		if !st.topology.inherits(child, src.Info) {
			continue
		}
		existing, err := st.server.cowCaptureLocal(ctx, child, key, true)
		if err != nil {
			return err
		}
		if existing != nil {
			existing.close()
			continue
		}
		if err = st.materialize(ctx, child, key, src); err != nil {
			return err
		}
	}
	return nil
}

// Deletion visits the departing delta. A surviving detached bucket also needs
// inherited values from its ancestors. Each primary can repeat a page safely.
type cloneCursor struct {
	source volume.ID
	row    int
	after  *volume.ObjectID
	done   bool
}

func (c *pgRebuildCatalog) cloneProgress(id volume.ID) cloneCursor {
	value, _ := c.preserved.Load(id)
	cursor, _ := value.(cloneCursor)
	return cursor
}

func (r *rangeManager) preserveChildren(ctx context.Context, c *pgRebuildCatalog, view *systemView, d BucketDescription) error {
	id := newVolumeID(d.ID)
	if err := ctx.Err(); err != nil {
		return err
	}
	cursor := c.cloneProgress(id)
	if cursor.done {
		return nil
	}
	s := r.server
	g, err := s.cowTopology()
	if err != nil {
		return err
	}
	proof, err := g.proof(id)
	if err != nil {
		return err
	}
	ctx = context.WithValue(ctx, cowProofKey{}, proof)
	store := cowServerObjects{server: s, topology: g}
	source := cursor.source
	if source == (volume.ID{}) {
		source = id
	}
	rows := s.placement.Load().bucketEntries(client.ID(source))
	if len(rows) == 0 {
		return errControlConflict
	}
	for i := cursor.row; i < len(rows); i++ {
		row := rows[i]
		if row.State != 0 || len(row.Locations) == 0 {
			return errControlConflict
		}
		if row.Locations[0].Node != r.node {
			continue
		}
		s.mu.RLock()
		v := s.volumes[row.Locations[0].Volume.String()]
		s.mu.RUnlock()
		if v == nil {
			return errControlConflict
		}
		if view != s.currentSystem.Load() {
			return errControlConflict
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		h, err := v.store.Open(false)
		if err != nil {
			return err
		}
		page, err := (rangePlan{Before: client.MapPatch{Bucket: client.ID(source)}, Moving: row}).scanObjects(h, cursor.after, 64)
		h.Close()
		if err != nil {
			return err
		}
		for _, record := range page {
			key := record.Key.Object
			if source != id {
				src, err := g.graph.resolve(ctx, store, id, key, map[volume.ID]bool{})
				if err != nil {
					return err
				}
				if src == nil {
					continue
				}
				if src.bucket != id && !src.Info.Deleted {
					err = store.materialize(ctx, id, key, src)
				}
				src.close()
				if err != nil {
					return err
				}
				continue
			}
			src, err := store.capture(ctx, id, key)
			if err != nil {
				return err
			}
			if src == nil {
				return errControlConflict
			}
			err = store.preserveChildren(ctx, id, key, src)
			src.close()
			if err != nil {
				return err
			}
		}
		if len(page) == 64 {
			c.preserved.Store(id, cloneCursor{source: source, row: i, after: &page[63].Key.Object})
			return nil
		}
		cursor.after = nil
	}
	if d.CloneDetach && d.State != BucketDeleting {
		if parents := g.readPeers[source]; len(parents) > 0 {
			if len(parents) != 1 || g.inheritedBefore[source] == 0 {
				return errControlConflict
			}
			c.preserved.Store(id, cloneCursor{source: parents[0]})
			return nil
		}
		if err := s.checkpointCloneSource(id); err != nil {
			return err
		}
	}
	for _, child := range g.writePeers[id] {
		if err := s.checkpointCloneSource(child); err != nil {
			return err
		}
	}
	c.preserved.Store(id, cloneCursor{done: true})
	return nil
}

// Reattach each surviving child to the same ancestor at the original
// inheritance boundary. Only the deleted bucket's own delta was copied.
func (s *Server) unlinkClone(d BucketDescription) ([]BucketDescription, error) {
	var changes []BucketDescription
	parent := -1
	var boundary uint64
	for _, edge := range d.ClonePeers {
		if edge.Direction == "" {
			return nil, errControlConflict
		}
		b, err := s.Bucket(newVolumeID(edge.Bucket))
		if err != nil {
			return nil, err
		}
		other := b.Describe()
		n := len(other.ClonePeers)
		other.ClonePeers = slices.DeleteFunc(other.ClonePeers, func(e BucketClonePeer) bool {
			return e.Link == edge.Link && e.Bucket == d.ID && e.Generation == edge.Generation && cowDirectionsMatch(e.Direction, edge.Direction)
		})
		if len(other.ClonePeers) != n-1 {
			return nil, errControlConflict
		}
		if edge.Direction == "parent" {
			if parent >= 0 {
				return nil, errControlConflict
			}
			parent = len(changes)
			boundary = edge.Generation
		}
		changes = append(changes, other)
	}
	if parent >= 0 {
		for i, edge := range d.ClonePeers {
			if i == parent {
				continue
			}
			p, k := &changes[parent], &changes[i]
			p.ClonePeers = append(p.ClonePeers, BucketClonePeer{Direction: "child", Bucket: k.ID, Link: edge.Link, Generation: boundary})
			k.ClonePeers = append(k.ClonePeers, BucketClonePeer{Direction: "parent", Bucket: p.ID, Link: edge.Link, Generation: boundary})
		}
	}
	return changes, nil
}
