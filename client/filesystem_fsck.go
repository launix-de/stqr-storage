// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
)

// FSCheckResult counts live bucket objects, not volume tombstones or retry
// receipts. DeletedBytes is removed logical object payload, not OS file shrink.
type FSCheckResult struct {
	Scanned, Reachable, Deleted         uint64
	DeletedBytes                        uint64
	WhiteoutsRemoved, DirectoriesPruned uint64
}

// CheckFilesystem validates the complete root-reachable graph, then deletes
// unreachable live objects. The caller must close every mount of this bucket
// before invoking it; the server does not hold a cross-request filesystem lock.
// An interrupted run can be restarted from the beginning.
func (c *Client) CheckFilesystem(ctx context.Context, uppers ...*Client) (FSCheckResult, error) {
	stores := make([]FilesystemStore, len(uppers))
	for i, upper := range uppers {
		if upper == nil || upper.BucketID() == c.BucketID() {
			return FSCheckResult{}, ErrPrecondition
		}
		stores[i] = upper
	}
	return checkFilesystemWithUppers(ctx, c, stores, nil)
}

func (c *Client) beginMaintenance(ctx context.Context) error {
	return c.beginMaintenanceCommand(ctx, BucketMaintenance, false)
}

type fsCheckObject = ObjectEntry
type fsCheckStore interface {
	FilesystemStore
	Delete(context.Context, ObjectID, DeleteOptions) error
	scanFilesystemObjects(context.Context, *ObjectID, uint32) ([]fsCheckObject, *ObjectID, error)
}

func (c *Client) scanFilesystemObjects(ctx context.Context, after *ObjectID, limit uint32) ([]fsCheckObject, *ObjectID, error) {
	return c.ScanObjects(ctx, after, limit)
}

func checkFilesystem(ctx context.Context, store fsCheckStore, opaqueRoots ...ObjectID) (FSCheckResult, error) {
	return checkFilesystemWithUppers(ctx, store, nil, opaqueRoots)
}

func checkFilesystemWithUppers(ctx context.Context, store fsCheckStore, uppers []FilesystemStore, opaqueRoots []ObjectID) (FSCheckResult, error) {
	ctx = context.WithValue(ctx, fsOfflineRecoveryKey{}, true)
	var result FSCheckResult
	if raw, _, err := store.Get(ctx, FilesystemRootID()); err == nil && len(raw) >= 4 && string(raw[:4]) == "STOR" {
		return result, ErrOverlayNeedsLower
	}
	f := Filesystem{store: store, directoryMemoryLimit: 64 << 20}
	if err := f.recoverNamespace(ctx); err != nil {
		return result, fmt.Errorf("fsck namespace recovery; nothing deleted: %w", err)
	}
	inventory, err := filesystemInventory(ctx, store)
	if err != nil {
		return result, err
	}
	defer inventory.Close()
	result.Scanned = inventory.Len()
	mark := newFSCheckMarker(store, inventory)
	if err := mark.inode(ctx, FilesystemRootID(), true); err != nil {
		return result, fmt.Errorf("fsck validation; nothing deleted: %w", err)
	}
	if err := markExplicitUpperDependencies(ctx, store, uppers, inventory, mark); err != nil {
		return result, fmt.Errorf("fsck upper dependency validation; nothing deleted: %w", err)
	}
	if err := inventory.each(func(record fsCheckRecord) error {
		if record.role != fsCheckInode {
			return nil
		}
		refs := record.references
		if record.kind == fsDirectory {
			expected := uint64(1)
			if refs == 0 && record.dependency {
				expected = 0
			}
			if refs != expected {
				return fmt.Errorf("directory has multiple parents: %w", ErrFSFormat)
			}
		} else if refs != uint64(record.links) {
			return fmt.Errorf("inode %s link count does not match namespace; nothing deleted: %w", record.id, ErrFSFormat)
		}
		return nil
	}); err != nil {
		return result, err
	}
	for _, id := range opaqueRoots {
		if !inventory.has(id) {
			return result, fmt.Errorf("missing opaque root %s; nothing deleted: %w", id, ErrNotFound)
		}
		if record, _ := inventory.get(id); record.role != 0 && record.role != 4 {
			return result, ErrFSFormat
		}
		inventory.update(id, func(r *fsCheckRecord) { r.role = 4 })
	}
	return filesystemSweep(ctx, store, inventory)
}

// The caller supplies every offline overlay upper. Reachability is read from
// the upper filesystem format; the server does not track application references.
func markExplicitUpperDependencies(ctx context.Context, lower fsCheckStore, uppers []FilesystemStore, inventory *fsCheckInventory, mark *fsCheckMarker) error {
	var expected BucketID
	if c, ok := lower.(*Client); ok {
		expected = c.BucketID()
	}
	for _, upper := range uppers {
		raw, _, err := upper.Get(ctx, FilesystemRootID())
		if err != nil {
			return err
		}
		linked, _, err := decodeOverlayRoot(raw)
		if err != nil || expected != (BucketID{}) && linked != expected {
			return ErrOverlayNeedsLower
		}
		overlay, err := OpenOverlayFilesystem(ctx, lower, upper, OverlayOptions{LowerBucketID: linked, ReadOnly: true, RequireExisting: true})
		if err != nil {
			return err
		}
		state, _, _, err := overlay.state(ctx)
		if err != nil {
			return err
		}
		visits, err := newFSCheckVisits()
		if err != nil {
			return err
		}
		markTarget := func(id ObjectID) error {
			if id == (ObjectID{}) {
				return nil
			}
			record, ok := inventory.get(id)
			if !ok {
				return fmt.Errorf("upper references missing lower inode %s: %w", id, ErrNotFound)
			}
			if record.dependency {
				return nil
			}
			inventory.update(id, func(r *fsCheckRecord) { r.dependency = true })
			if err := mark.inode(ctx, id, false); err != nil {
				return err
			}
			inventory.update(id, func(r *fsCheckRecord) { r.references-- })
			return inventory.checked()
		}
		var walk func(ObjectID, int) error
		walk = func(id ObjectID, depth int) error {
			if depth > 1024 {
				return ErrFSFormat
			}
			seen, err := visits.has(id, 1)
			if err != nil {
				return err
			}
			if seen {
				return nil
			}
			if _, err = visits.add(id, 1); err != nil {
				return err
			}
			if dir := state.dirs[id]; dir != nil {
				if err = markTarget(dir.lower); err != nil {
					return err
				}
			}
			var node fsNode
			if id != FilesystemRootID() {
				node, _, err = overlay.upper.load(ctx, id)
			}
			if err == nil && id != FilesystemRootID() {
				if err = markTarget(node.blob.lowerOwner); err != nil {
					return err
				}
				if err = markTarget(node.blob.source); err != nil {
					return err
				}
				if node.blob.lower && node.blob.lowerOwner == (ObjectID{}) {
					if err = markTarget(id); err != nil {
						return err
					}
				}
			} else if !errors.Is(err, ErrNotFound) {
				return err
			}
			info, err := overlay.stat(ctx, state, string(state.rootRaw), id)
			if err != nil {
				return err
			}
			if !info.Directory {
				return nil
			}
			entries, err := overlay.entries(ctx, state, id)
			if err != nil {
				return err
			}
			for _, entry := range entries {
				if err = walk(entry.ID, depth+1); err != nil {
					return err
				}
			}
			return nil
		}
		err = walk(FilesystemRootID(), 0)
		visits.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

func filesystemInventory(ctx context.Context, store fsCheckStore) (*fsCheckInventory, error) {
	inventory, err := newFSCheckInventory()
	if err != nil {
		return nil, err
	}
	success := false
	defer func() {
		if !success {
			_ = inventory.Close()
		}
	}()
	var after *ObjectID
	var previous ObjectID
	first := true
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		page, next, err := store.scanFilesystemObjects(ctx, after, 512)
		if err != nil {
			return nil, fmt.Errorf("fsck inventory: %w", err)
		}
		for _, object := range page {
			if !first && compareObjectID(previous, object.ID) >= 0 {
				return nil, ErrProtocol
			}
			first = false
			previous = object.ID
			inventory.append(fsCheckRecord{id: object.ID, length: object.Info.Length})
			if err := inventory.checked(); err != nil {
				return nil, err
			}
		}
		if next == nil {
			break
		}
		if after != nil && bytes.Compare(next[:], after[:]) <= 0 {
			return nil, ErrProtocol
		}
		after = next
	}
	success = true
	return inventory, nil
}
func newFSCheckMarker(store fsCheckStore, inventory *fsCheckInventory) *fsCheckMarker {
	return &fsCheckMarker{store: store, inventory: inventory, visiting: map[ObjectID]bool{}}
}
func filesystemSweep(ctx context.Context, store fsCheckStore, inventory *fsCheckInventory) (FSCheckResult, error) {
	result := FSCheckResult{Scanned: inventory.Len()}
	if err := inventory.checked(); err != nil {
		return result, err
	}
	err := inventory.each(func(record fsCheckRecord) error {
		if record.role != 0 {
			result.Reachable++
			return nil
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := store.Delete(ctx, record.id, DeleteOptions{RequestID: NewRequestID()}); err != nil {
			return fmt.Errorf("fsck delete %s (rerun fsck to finish): %w", record.id, err)
		}
		result.Deleted++
		result.DeletedBytes += record.length
		return nil
	})
	return result, err
}

const (
	fsCheckInode     uint8 = 1
	fsCheckData      uint8 = 2
	fsCheckIndexRole uint8 = 3
)

type fsCheckIndex struct {
	length uint64
	depth  uint8
}
type fsCheckLinks struct {
	kind  uint8
	count uint32
}
type fsCheckMarker struct {
	store     fsCheckStore
	inventory *fsCheckInventory
	visiting  map[ObjectID]bool
	lower     *Filesystem
}

func (m *fsCheckMarker) object(ctx context.Context, id ObjectID, role uint8) ([]byte, error) {
	record, exists := m.inventory.get(id)
	if !exists {
		return nil, fmt.Errorf("missing referenced object %s: %w", id, ErrNotFound)
	}
	if old := record.role; old != 0 && old != role {
		return nil, ErrFSFormat
	}
	data, actual, err := m.store.Get(ctx, id)
	if err != nil {
		return nil, err
	}
	if actual.Length != record.length || uint64(len(data)) != record.length || len(data) > FSObjectSize {
		return nil, ErrFSFormat
	}
	m.inventory.update(id, func(r *fsCheckRecord) { r.role = role })
	if err := m.inventory.checked(); err != nil {
		return nil, err
	}
	return data, nil
}

func (m *fsCheckMarker) inode(ctx context.Context, id ObjectID, root bool) error {
	if !m.inventory.update(id, func(r *fsCheckRecord) { r.references++ }) {
		return fmt.Errorf("missing referenced inode %s: %w", id, ErrNotFound)
	}
	if err := m.inventory.checked(); err != nil {
		return err
	}
	if len(m.visiting) >= 1024 {
		return fmt.Errorf("directory nesting exceeds fsck limit: %w", ErrFSFormat)
	}
	if m.visiting[id] {
		return fmt.Errorf("directory cycle at %s: %w", id, ErrFSFormat)
	}
	if record, _ := m.inventory.get(id); record.role == fsCheckInode {
		return nil
	}
	data, err := m.object(ctx, id, fsCheckInode)
	if err != nil {
		return err
	}
	node, err := decodeFSNode(data)
	if err != nil {
		return err
	}
	m.inventory.update(id, func(r *fsCheckRecord) { r.kind, r.links = node.kind, fsLinks(node) })
	if err := m.inventory.checked(); err != nil {
		return err
	}
	if root && node.kind != fsDirectory {
		return ErrFSFormat
	}
	if node.blob.lowerOwner != (ObjectID{}) {
		f := Filesystem{lower: m.lower}
		if err := f.checkLowerAnchor(ctx, node.blob); err != nil {
			return err
		}
	}
	if node.blob.root != (ObjectID{}) {
		if err = m.segment(context.WithValue(ctx, fsSparsePageKey{}, node.blob.mutable), fsSegment{id: node.blob.root, length: node.blob.length, lower: node.blob.lower}, node.blob.depth); err != nil {
			return err
		}
		if err != nil {
			return err
		}
	}
	if node.kind == fsDirectory {
		m.visiting[id] = true
		defer delete(m.visiting, id)
		f := Filesystem{store: m.store, directoryMemoryLimit: 64 << 20}
		record, _ := m.inventory.get(id)
		if node.removed && record.dependency {
			node.removed = false
		}
		entries, err := f.directory(ctx, node)
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if err = m.inode(ctx, entry.ID, false); err != nil {
				return err
			}
		}
	}
	return nil
}

func (m *fsCheckMarker) segment(ctx context.Context, segment fsSegment, depth uint8) error {
	if segment.id == (ObjectID{}) {
		return nil
	} // sparse span
	if segment.lower {
		return m.lowerSource(ctx, segment.id, segment.offset, segment.length, depth)
	}
	if depth == 0 {
		if segment.lower {
			return m.lowerSource(ctx, segment.id, segment.offset, segment.length, 0)
		}
		record, ok := m.inventory.get(segment.id)
		sparse, _ := ctx.Value(fsSparsePageKey{}).(bool)
		if !ok || segment.offset > FSObjectSize || segment.length > FSObjectSize-segment.offset || (!sparse && (segment.offset > record.length || segment.length > record.length-segment.offset)) {
			return fmt.Errorf("invalid data span %s offset=%d length=%d stored=%d mutable=%t: %w", segment.id, segment.offset, segment.length, record.length, sparse, ErrFSFormat)
		}
		if record.role == fsCheckData {
			return nil
		}
		_, err := m.object(ctx, segment.id, fsCheckData)
		return err
	}
	shape := fsCheckIndex{segment.length, depth}
	if record, ok := m.inventory.get(segment.id); ok && record.role == fsCheckIndexRole {
		if record.indexLen != shape.length || record.indexDepth != shape.depth {
			return ErrFSFormat
		}
		return nil
	}
	data, err := m.object(ctx, segment.id, fsCheckIndexRole)
	if err != nil {
		return err
	}
	children, err := decodeFSIndex(data, segment.length, depth)
	if err != nil {
		return err
	}
	m.inventory.update(segment.id, func(r *fsCheckRecord) { r.indexLen, r.indexDepth = shape.length, shape.depth })
	if err := m.inventory.checked(); err != nil {
		return err
	}
	for _, child := range children {
		if err = m.segment(ctx, child, depth-1); err != nil {
			return err
		}
	}
	return nil
}

// BeginMaintenance remains available for explicit bucket administration and
// block-device exports. Filesystem fsck does not use this server-side lease.
func (c *Client) BeginMaintenance(ctx context.Context) error { return c.beginMaintenance(ctx) }

// CheckFilesystemWithOpaqueRoots retains application-owned opaque objects while
// checking the filesystem graph. All mounts must be closed. Missing roots abort.
func (c *Client) CheckFilesystemWithOpaqueRoots(ctx context.Context, roots []ObjectID) (FSCheckResult, error) {
	return checkFilesystem(ctx, c, roots...)
}
