// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"sort"
	"syscall"
	"time"
)

var filesystemLowerAnchorsID = ObjectID(sha256.Sum256([]byte("STQR filesystem lower anchors v1")))

type fsLowerAnchor struct {
	owner, target ObjectID
	token         ID
}

func encodeFSLowerAnchors(entries []fsLowerAnchor) []byte {
	e := Encoder{B: []byte("STLA")}
	e.U16(1)
	e.U32(uint32(len(entries)))
	for _, entry := range entries {
		e.B = append(e.B, entry.owner[:]...)
		e.B = append(e.B, entry.target[:]...)
		e.ID(entry.token)
	}
	return e.B
}
func compareFSLowerAnchor(a, b fsLowerAnchor) int {
	if c := bytes.Compare(a.owner[:], b.owner[:]); c != 0 {
		return c
	}
	return bytes.Compare(a.target[:], b.target[:])
}

func (f *Filesystem) lowerAnchorsSnapshot(ctx context.Context, create bool) (fsSnapshot, []fsLowerAnchor, error) {
	ctx = context.WithValue(ctx, fsFreshReadKey{}, true)
	for attempt := 0; attempt < 128; attempt++ {
		s, err := f.snapshot(ctx, filesystemLowerAnchorsID)
		if errors.Is(err, ErrNotFound) && create {
			body := encodeFSLowerAnchors(nil)
			node := fsNode{kind: fsFile, extended: true, links: 1, mode: 0600, blob: fsBlob{length: uint64(len(body)), inline: body, digest: sha256.Sum256(body)}}
			_, err = f.store.CAS(ctx, filesystemLowerAnchorsID, 0, nil, encodeFSNode(node), CASOptions{Scope: CASObject, MutationOptions: MutationOptions{RequestID: NewRequestID(), Absent: true}})
			if err == nil || errors.Is(err, ErrPrecondition) {
				continue
			}
		}
		if err != nil {
			return s, nil, err
		}
		if s.node.kind != fsFile || s.node.blob.length > f.directoryMemoryLimit || s.node.blob.length > uint64(int(^uint(0)>>1)) {
			return s, nil, ErrFSFormat
		}
		body := make([]byte, int(s.node.blob.length))
		if _, err = f.readBlob(ctx, s.node.blob, body, 0); err != nil {
			return s, nil, err
		}
		if err = f.checkNodeView(ctx, s.node); errors.Is(err, ErrPrecondition) {
			continue
		} else if err != nil {
			return s, nil, err
		}
		d := Decoder{B: body}
		if string(d.Take(4)) != "STLA" || d.U16() != 1 {
			return s, nil, ErrFSFormat
		}
		count := d.U32()
		if uint64(count)*80 != uint64(len(d.B)) {
			return s, nil, ErrFSFormat
		}
		entries := make([]fsLowerAnchor, count)
		for i := range entries {
			entry := &entries[i]
			copy(entry.owner[:], d.Take(32))
			copy(entry.target[:], d.Take(32))
			entry.token = d.ID()
			if entry.owner == (ObjectID{}) || entry.target == (ObjectID{}) || entry.token == (ID{}) || i > 0 && compareFSLowerAnchor(entries[i-1], *entry) >= 0 {
				return s, nil, ErrFSFormat
			}
		}
		return s, entries, d.Done()
	}
	return fsSnapshot{}, nil, ErrWouldBlock
}

func (f *Filesystem) saveLowerAnchors(ctx context.Context, s fsSnapshot, entries []fsLowerAnchor) (bool, error) {
	n := s.node
	body := encodeFSLowerAnchors(entries)
	if err := f.stableBody(ctx, &n, body); err != nil {
		return false, err
	}
	n.blob.digest = sha256.Sum256(body)
	n.mtime = uint64(time.Now().UnixNano())
	n.ctime = n.mtime
	return f.transact(ctx, []fsTxMember{fsMember(s, n)})
}

// Persist the token before acquiring the lower pin. An interrupted copy-up can
// then be reconciled by an offline collector even after its upper inode is gone.
func (f *Filesystem) reserveLowerAnchor(ctx context.Context, owner, target ObjectID) (ID, error) {
	for attempt := 0; attempt < 128; attempt++ {
		s, entries, err := f.lowerAnchorsSnapshot(ctx, true)
		if err != nil {
			return ID{}, err
		}
		for _, entry := range entries {
			if entry.owner == owner && entry.target == target {
				return entry.token, nil
			}
		}
		entry := fsLowerAnchor{owner: owner, target: target, token: NewRequestID()}
		entries = append(entries, entry)
		sort.Slice(entries, func(i, j int) bool { return compareFSLowerAnchor(entries[i], entries[j]) < 0 })
		committed, err := f.saveLowerAnchors(ctx, s, entries)
		if err != nil {
			return ID{}, err
		}
		if committed {
			return entry.token, nil
		}
	}
	return ID{}, ErrWouldBlock
}

func reconcileFSLowerAnchors(ctx context.Context, o *OverlayFilesystem, store fsCheckStore, mark *fsCheckMarker, dirs *fsCheckVisits) (bool, error) {
	s, entries, err := o.upper.lowerAnchorsSnapshot(ctx, false)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	state, _, _, err := o.state(ctx)
	if err != nil {
		return false, err
	}
	kept := make([]fsLowerAnchor, 0, len(entries))
	for _, entry := range entries {
		referenced := false
		reachable, visitErr := dirs.has(entry.owner, 2)
		if visitErr != nil {
			return false, visitErr
		}
		if dir := state.dirs[entry.owner]; dir != nil && reachable && !dir.node.removed && !dir.opaque && dir.lower == entry.target {
			referenced = true
		}
		if record, _ := mark.inventory.get(entry.owner); record.role == fsCheckInode {
			n, _, readErr := o.upper.load(ctx, entry.owner)
			if readErr != nil {
				return false, readErr
			}
			referenced = referenced || n.blob.lower || n.blob.lowerOwner != (ObjectID{}) || n.blob.source != (ObjectID{})
		}
		if referenced {
			kept = append(kept, entry)
			continue
		}
	}
	if len(kept) == len(entries) {
		return false, nil
	}
	committed, err := o.upper.saveLowerAnchors(ctx, s, kept)
	if err != nil {
		return false, err
	}
	if !committed {
		return false, ErrPrecondition
	}
	return true, nil
}

func markFSLowerAnchorLedger(ctx context.Context, mark *fsCheckMarker) error {
	if !mark.inventory.has(filesystemLowerAnchorsID) {
		return nil
	}
	return mark.inode(ctx, filesystemLowerAnchorsID, false)
}

func (m *fsCheckMarker) lowerSource(ctx context.Context, id ObjectID, offset, length uint64, depth uint8) error {
	if m.lower == nil {
		return ErrOverlayNeedsLower
	}
	data, _, err := m.lower.store.Get(ctx, id)
	if err != nil {
		return fmt.Errorf("referenced lower object %s is unavailable: %w", id, err)
	}
	if len(data) > FSObjectSize {
		return ErrFSFormat
	}
	if depth == 0 {
		if offset > uint64(len(data)) || length > uint64(len(data))-offset {
			return ErrFSFormat
		}
		return nil
	}
	if offset != 0 {
		return ErrFSFormat
	}
	entries, err := decodeFSIndex(data, length, depth)
	if err != nil {
		return err
	}
	for _, child := range entries {
		if child.lower {
			return ErrFSFormat
		}
		if child.id != (ObjectID{}) {
			if err = m.lowerSource(ctx, child.id, child.offset, child.length, depth-1); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *Client) CheckOverlayFilesystem(ctx context.Context, lower FilesystemStore, lowerID BucketID) (FSCheckResult, error) {
	o, err := OpenOverlayFilesystem(ctx, lower, c, OverlayOptions{LowerBucketID: lowerID})
	if err != nil {
		return FSCheckResult{}, err
	}
	return checkOverlayFilesystem(ctx, o, c)
}
func checkOverlayFilesystem(ctx context.Context, o *OverlayFilesystem, store fsCheckStore) (FSCheckResult, error) {
	s, _, blob, err := o.state(ctx)
	if err == nil {
		s = cloneOverlayState(s)
	}
	if err != nil {
		return FSCheckResult{}, err
	}
	inventory, err := filesystemInventory(ctx, store)
	if err != nil {
		return FSCheckResult{}, err
	}
	defer inventory.Close()
	mark, dirs, err := markOverlay(ctx, o, store, s, string(s.rootRaw), blob, inventory)
	if err != nil {
		return FSCheckResult{Scanned: inventory.Len()}, fmt.Errorf("overlay fsck validation; nothing deleted: %w", err)
	}
	defer dirs.Close()
	whiteouts, pruned, err := pruneOverlayMetadata(ctx, o, s, dirs)
	if err != nil {
		return FSCheckResult{Scanned: inventory.Len()}, fmt.Errorf("overlay fsck reconciliation; nothing deleted: %w", err)
	}
	confirmed := FSCheckResult{Scanned: inventory.Len()}
	if whiteouts != 0 || pruned != 0 {
		if err = o.publish(ctx, s); err != nil {
			return confirmed, err
		}
		confirmed.WhiteoutsRemoved, confirmed.DirectoriesPruned = whiteouts, pruned
		s, _, blob, err = o.state(ctx)
		if err != nil {
			return confirmed, err
		}
		inventory, err = filesystemInventory(ctx, store)
		if err != nil {
			return confirmed, err
		}
		defer inventory.Close()
		dirs.Close()
		mark, dirs, err = markOverlay(ctx, o, store, s, string(s.rootRaw), blob, inventory)
		if err != nil {
			return confirmed, err
		}
		defer dirs.Close()
	}
	anchorsChanged, err := reconcileFSLowerAnchors(ctx, o, store, mark, dirs)
	if err != nil {
		return confirmed, fmt.Errorf("overlay anchor reconciliation; nothing swept: %w", err)
	}
	if anchorsChanged {
		inventory, err = filesystemInventory(ctx, store)
		if err != nil {
			return confirmed, err
		}
		defer inventory.Close()
		dirs.Close()
		mark, dirs, err = markOverlay(ctx, o, store, s, string(s.rootRaw), blob, inventory)
		if err != nil {
			return confirmed, err
		}
		defer dirs.Close()
	}
	if err := markFSLowerAnchorLedger(ctx, mark); err != nil {
		return confirmed, err
	}
	result, err := filesystemSweep(ctx, store, inventory)
	result.WhiteoutsRemoved, result.DirectoriesPruned = confirmed.WhiteoutsRemoved, confirmed.DirectoriesPruned
	return result, err
}

// Lower maintenance must be quiescent during this reconciliation. A whiteout
// is redundant only when that name is currently absent in its lower directory.
// Removing it intentionally permits a later lower re-creation to become visible.
func pruneOverlayMetadata(ctx context.Context, o *OverlayFilesystem, s *overlayState, reachable *fsCheckVisits) (uint64, uint64, error) {
	// Ordinary upper operations mark removed directories explicitly. A live
	// record becoming unreachable instead signals changed lower ancestry (or
	// corruption). Its local children/attributes must never be swept as garbage.
	for id, dir := range s.dirs {
		live, err := reachable.has(id, 2)
		if err != nil {
			return 0, 0, err
		}
		if !live && !dir.node.removed {
			return 0, 0, fmt.Errorf("live upper directory %s became unreachable after lower namespace changes; local entries retained, manual reconciliation required: %w", id, syscall.ESTALE)
		}
	}
	var whiteouts, pruned uint64
	for id, dir := range s.dirs {
		live, err := reachable.has(id, 2)
		if err != nil {
			return 0, 0, err
		}
		if !live {
			delete(s.dirs, id)
			pruned++
			continue
		}
		lowerNames := map[string]bool{}
		needsLower := false
		for _, child := range dir.entries {
			if child == (ObjectID{}) {
				needsLower = true
				break
			}
		}
		if needsLower && !dir.opaque {
			entries, err := o.lower.ReadDir(ctx, dir.lower)
			if err != nil {
				return 0, 0, fmt.Errorf("cannot verify lower directory %s: %w", dir.lower, err)
			}
			for _, entry := range entries {
				lowerNames[entry.Name] = true
			}
		}
		for name, child := range dir.entries {
			if child == (ObjectID{}) && !lowerNames[name] {
				delete(dir.entries, name)
				whiteouts++
			}
		}
	}
	return whiteouts, pruned, nil
}
func markOverlay(ctx context.Context, o *OverlayFilesystem, store fsCheckStore, s *overlayState, rootKey string, blob fsBlob, inventory *fsCheckInventory) (*fsCheckMarker, *fsCheckVisits, error) {
	mark := newFSCheckMarker(store, inventory)
	mark.lower = o.lower
	dirs, err := newFSCheckVisits()
	if err != nil {
		return nil, nil, err
	}
	success := false
	defer func() {
		if !success {
			dirs.Close()
		}
	}()
	if _, err := mark.object(ctx, FilesystemRootID(), 4); err != nil {
		return nil, nil, err
	}
	if blob.root != (ObjectID{}) {
		if err := mark.segment(context.WithValue(ctx, fsSparsePageKey{}, blob.mutable), fsSegment{id: blob.root, length: blob.length}, blob.depth); err != nil {
			return nil, nil, err
		}
	}
	var walk func(ObjectID, int) error
	walk = func(id ObjectID, depth int) error {
		if depth > 1024 {
			return ErrFSFormat
		}
		info, err := o.stat(ctx, s, rootKey, id)
		if err != nil {
			return err
		}
		seen, err := dirs.has(id, 1)
		if err != nil {
			return err
		}
		if seen {
			if info.Directory {
				return ErrFSFormat
			}
			if inventory.has(id) {
				return ErrFSFormat
			}
			return nil
		}
		if _, err := dirs.add(id, 1); err != nil {
			return err
		}
		if info.Removed {
			return ErrFSFormat
		}
		if info.Directory {
			if s.dirs[id] != nil {
				if _, err := dirs.add(id, 2); err != nil {
					return err
				}
			}
			entries, err := o.entries(ctx, s, id)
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
		if inventory.has(id) {
			return mark.inode(ctx, id, false)
		}
		// A missing upper object is normal only for an untouched lower inode.
		if _, _, err = o.lower.load(ctx, id); err != nil {
			return err
		}
		return nil
	}
	if err := walk(FilesystemRootID(), 0); err != nil {
		return nil, nil, err
	}
	// Every explicit dentry must resolve in its recorded bucket. Otherwise a
	// missing upper-created inode could accidentally look like a lower fallback.
	for id := range s.dirs {
		live, err := dirs.has(id, 2)
		if err != nil {
			return nil, nil, err
		}
		if !live {
			continue
		}
		for _, child := range s.dirs[id].entries {
			if child == (ObjectID{}) {
				continue
			}
			if s.dirs[child] == nil {
				if !inventory.has(child) {
					return nil, nil, errors.New("overlay has a missing upper inode")
				}
			}
		}
	}
	success = true
	return mark, dirs, nil
}
