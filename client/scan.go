// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
)

type ObjectEntry struct {
	ID     ObjectID
	Length uint64
}

// ScanObjects inventories live native addresses in storage OID order, with READ or APPEND access.
// For encrypted buckets the clear IDs are decrypted before return; their order
// follows encrypted storage IDs and is therefore not sorted by clear ID.
// Pagination observes current state; it is not an exclusive maintenance session.
func (c *Client) ScanObjects(ctx context.Context, after *ObjectID, limit uint32) ([]ObjectEntry, *ObjectID, error) {
	if limit == 0 || limit > 1000 {
		return nil, nil, ErrRange
	}
	if err := c.ready(ctx); err != nil {
		return nil, nil, err
	}
	return c.scanObjectEntries(ctx, after, limit, BucketObjectList)
}

func (c *Client) scanObjectEntries(ctx context.Context, after *ObjectID, limit uint32, opcode uint16) ([]ObjectEntry, *ObjectID, error) {
	key, encrypted := c.encryptedKey()
	var wireAfter *ObjectID
	if after != nil {
		copyID := *after
		if encrypted {
			copyID = encryptObjectID(key, copyID)
		}
		wireAfter = &copyID
	}
	e := Encoder{}
	c.objectRef(&e, ObjectID{})
	e.Bool(wireAfter != nil)
	if wireAfter != nil {
		e.B = append(e.B, wireAfter[:]...)
	}
	e.U32(limit)
	r, err := c.do(ctx, opcode, e.B, NewRequestID(), false, nil)
	defer r.close()
	if err != nil {
		return nil, nil, err
	}
	d := Decoder{B: r.result}
	count := d.U32()
	if count > limit {
		return nil, nil, ErrProtocol
	}
	objects := make([]ObjectEntry, 0, count)
	previous := wireAfter
	for i := uint32(0); i < count; i++ {
		var id ObjectID
		copy(id[:], d.Take(32))
		length := d.U64()
		if d.Err != nil || previous != nil && bytes.Compare(id[:], previous[:]) <= 0 {
			return nil, nil, ErrProtocol
		}
		if encrypted {
			if length, err = encryptedPlainLength(length); err != nil {
				return nil, nil, err
			}
			objects = append(objects, ObjectEntry{ID: decryptObjectID(key, id), Length: length})
		} else {
			objects = append(objects, ObjectEntry{ID: id, Length: length})
		}
		copyID := id
		previous = &copyID
	}
	var next *ObjectID
	if d.Bool() {
		var id ObjectID
		copy(id[:], d.Take(32))
		next = &id
		if wireAfter != nil && bytes.Compare(id[:], wireAfter[:]) <= 0 || previous != nil && bytes.Compare(id[:], previous[:]) < 0 {
			return nil, nil, ErrProtocol
		}
		if encrypted {
			clearID := decryptObjectID(key, id)
			next = &clearID
		}
	}
	if err = d.Done(); err != nil {
		return nil, nil, err
	}
	return objects, next, nil
}
