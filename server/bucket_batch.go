// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"errors"
	"math"
	"sort"

	"github.com/launix-de/stqr-storage/volume"
)

// saveBatch installs descriptions with one catalog CAS. PG fanout must
// not re-read/rewrite an entire thousand-bucket catalog for every bucket. Staged
// descriptions remain unreachable until the new catalog root is durable.
// Callers pass the expected revision in each input description.
func (c *BucketCatalog) saveBatch(changes []BucketDescription) error {
	return c.saveCatalog(changes, nil)
}

func (c *BucketCatalog) saveCatalog(changes []BucketDescription, saved *BucketDescription) error {
	if len(changes) == 0 {
		return nil
	}
	for attempt := 0; attempt < 64; attempt++ {
		hashes, current, before, err := c.load()
		if err != nil {
			return err
		}
		prior := append([]BucketDescription(nil), current...)
		indices := make(map[string]int, len(current))
		for i, d := range current {
			indices[d.ID] = i
		}
		replacements := make([]BucketDescription, len(changes))
		seen := make(map[string]bool, len(changes))
		for i, d := range changes {
			if d.Revision == math.MaxUint64 {
				return ErrBucketInvalid
			}
			expected := d.Revision
			d.Schema = bucketDescriptionSchema(d)
			d.Revision++
			d, err = normalizeBucketDescription(d)
			if err != nil {
				return err
			}
			index, ok := indices[d.ID]
			if seen[d.ID] {
				return ErrBucketConflict
			}
			seen[d.ID] = true
			if !ok {
				if saved == nil && (expected != 0 || len(d.ClonePeers) != 1 || d.ClonePeers[0].Direction != "parent") {
					return ErrBucketNotFound
				}
				if expected != 0 {
					return ErrBucketConflict
				}
				index = len(current)
				indices[d.ID] = index
				current = append(current, BucketDescription{})
				hashes = append(hashes, volume.ObjectID{})
			} else {
				old := current[index]
				if old.Revision != expected {
					return ErrBucketConflict
				}
				if err := validateBucketLineageEdit(old, d); err != nil {
					return err
				}
				if old.State == BucketDeleting && (d.State != BucketDeleting || d.Name != old.Name || old.DeletionComplete && !d.DeletionComplete) {
					return ErrBucketConflict
				}
				if old.State != BucketDeleting && d.State == BucketDeleting {
					d.Name = unusedDeletedBucketName(old.Name, current)
				}
				if old.Format != "" && old.Format != d.Format {
					return ErrBucketInvalid
				}
				if old.Encrypted != d.Encrypted && (saved != nil || old.Encrypted || len(d.ClonePeers) != 1 || d.ClonePeers[0].Direction != "parent") || old.Encrypted && len(old.Grants) > 0 && len(d.Grants) == 0 && d.State != BucketDeleting {
					return ErrBucketInvalid
				}
				if !c.upgrading && (d.Policy.Version < old.Policy.Version || d.Policy != old.Policy && d.Policy.Version == old.Policy.Version) {
					return ErrBucketInvalid
				}
			}
			current[index] = d
			replacements[i] = d
		}
		names := make(map[string]bool, len(current))
		for _, d := range current {
			if !d.DeletionComplete {
				if names[d.Name] {
					return ErrBucketConflict
				}
				names[d.Name] = true
			}
		}
		for _, d := range replacements {
			hash, err := c.persistDescription(d)
			if err != nil {
				return err
			}
			hashes[indices[d.ID]] = hash
		}
		sort.Slice(hashes, func(i, j int) bool { return bytes.Compare(hashes[i][:], hashes[j][:]) < 0 })
		if len(hashes) > volume.MaxBufferedRead/32 {
			return volume.ErrRange
		}
		list := make([]byte, 0, 32*len(hashes))
		for _, hash := range hashes {
			list = append(list, hash[:]...)
		}
		err = c.publishCandidates(replacements, prior, current, before, list)
		var published *volume.PublicationError
		if errors.Is(err, volume.ErrPrecondition) && !errors.As(err, &published) && !errors.Is(err, volume.ErrRecovery) {
			continue
		}
		if err != nil {
			return err
		}
		if saved != nil {
			*saved = replacements[0]
		}
		return nil
	}
	return ErrBucketConflict
}

// removeCompleted drops a deleted bucket's ID reservation after an external
// cleanup fence has proved that every member has purged its old object namespace.
// The catalog CAS is the point at which the ID can be reused. Callers must not
// invoke this for an ordinary deletion: its tombstone protects against stale
// replicas and delayed operations.
func (c *BucketCatalog) removeCompleted(id string, revision uint64) error {
	for attempt := 0; attempt < 64; attempt++ {
		hashes, descriptions, before, err := c.load()
		if err != nil {
			return err
		}
		index := -1
		var removed BucketDescription
		for i, d := range descriptions {
			if d.ID == id {
				index, removed = i, d
				break
			}
		}
		if index < 0 {
			return ErrBucketNotFound
		}
		if !removed.DeletionComplete || removed.State != BucketDeleting ||
			revision != 0 && removed.Revision != revision || len(removed.ClonePeers) != 0 {
			return ErrBucketConflict
		}
		hashes = append(hashes[:index], hashes[index+1:]...)
		sort.Slice(hashes, func(i, j int) bool { return bytes.Compare(hashes[i][:], hashes[j][:]) < 0 })
		list := make([]byte, 0, len(hashes)*32)
		for _, hash := range hashes {
			list = append(list, hash[:]...)
		}
		err = c.write(func(h *volume.Handle) error {
			_, err := h.CAS(BucketCatalogKey(), 0, before, list, volume.Options{WholeObject: true})
			return err
		})
		if errors.Is(err, volume.ErrPrecondition) {
			continue
		}
		if err != nil {
			return err
		}
		if c.onRemove != nil {
			c.onRemove(removed)
		}
		return nil
	}
	return ErrBucketConflict
}
