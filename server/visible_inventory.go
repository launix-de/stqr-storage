// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"slices"
	"sort"

	"github.com/launix-de/stqr-storage/client"
)

type recoveryGrant struct {
	BucketGrant
	Name   string `json:"name"`
	Public string `json:"public"`
}
type visibleBucket struct {
	ID         string          `json:"id"`
	Name       string          `json:"name"`
	Format     string          `json:"format"`
	Generation uint64          `json:"generation"`
	Encrypted  bool            `json:"encrypted"`
	Private    bool            `json:"private"`
	Grants     []recoveryGrant `json:"grants,omitempty"`
}

// Unbound account inventory. READ selects buckets. Only designated exporters
// may also read other recipients' envelopes. Never serialize an account row.
func (s *Server) visibleInventory(ctx context.Context, m client.Message, p principal) ([]byte, error) {
	if m.Kind != client.Request || p.isPeer() || p.connection != nil {
		return nil, ErrBucketForbidden
	}
	user, _, err := s.referenceAccountSnapshot(p)
	if err != nil {
		return nil, err
	}
	d := client.Decoder{B: m.Body}
	mode, key := d.U8(), d.Text()
	if d.Done() != nil || mode > 2 {
		return nil, client.ErrProtocol
	}
	accounts, err := s.accountIndex()
	if err != nil {
		return nil, err
	}
	if mode == 2 {
		if err := s.requireAdmin(p); err != nil {
			return nil, err
		}
		i, ok := accounts.byName[key]
		if !ok {
			return nil, ErrBucketNotFound
		}
		u := accounts.image.Users[i]
		return s.metadataJSON(ctx, recoveryGrant{BucketGrant: BucketGrant{UserID: u.ID}, Name: u.Name, Public: u.PublicKey})
	}
	s.mu.RLock()
	export := slices.Contains(s.cfg.BackupReaders, user.Name)
	s.mu.RUnlock()
	if mode == 1 && !export {
		return nil, ErrBucketForbidden
	}
	var entries []BucketDescription
	if mode == 1 {
		id, err := bucketID(key)
		if err != nil {
			return nil, client.ErrProtocol
		}
		b, err := s.Bucket(id)
		if err != nil {
			return nil, ErrBucketForbidden
		}
		entries = []BucketDescription{b.storageDescription()}
	} else {
		var release func()
		entries, release, err = s.metadataBucketSnapshots(ctx)
		if err != nil {
			return nil, err
		}
		defer release()
		sort.Slice(entries, func(i, j int) bool { return entries[i].ID < entries[j].ID })
	}
	rows := []visibleBucket{}
	for _, b := range entries {
		if b.ID == systemBucket.String() || b.State == BucketDeleting || b.DeletionComplete || mode == 0 && b.ID <= key || mode == 1 && b.ID != key {
			continue
		}
		var read bool
		for _, g := range b.Grants {
			if g.UserID == user.ID && g.Permissions.effective()&BucketRead != 0 {
				read = true
				break
			}
		}
		if !read {
			continue
		}
		item := visibleBucket{ID: b.ID, Name: b.Name, Format: b.Format, Generation: b.COWGeneration, Encrypted: b.Encrypted, Private: b.PrefixOwnerID == user.ID && len(b.Grants) == 1}
		if mode == 1 {
			for _, g := range b.Grants {
				i, ok := accounts.byID[g.UserID]
				if !ok {
					return nil, ErrBucketNotFound
				}
				u := accounts.image.Users[i]
				item.Grants = append(item.Grants, recoveryGrant{g, u.Name, u.PublicKey})
			}
		}
		rows = append(rows, item)
		if len(rows) == 256 {
			break
		}
	}
	return s.metadataJSON(ctx, rows)
}
