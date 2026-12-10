// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
)

type bucketSecurity struct {
	permissions BucketPermissions
	encrypted   bool
	packedKey   string
	publicKey   string
}

type BucketPermissions uint32

const (
	BucketPermissionRead BucketPermissions = 1 << iota
	BucketPermissionWrite
	BucketPermissionAppend
	BucketPermissionDelete
)

// Bucket access levels are the grant presets offered by the protocol and the
// dashboard. They are encoded in the unchanged four permission bits. The server
// always treats WRITE as READ+WRITE; APPEND and DELETE remain independent, so
// append-only writers (e.g. log producers) never read existing objects.
const (
	BucketAccessNone       BucketPermissions = 0
	BucketAccessRead                         = BucketPermissionRead
	BucketAccessAppendOnly                   = BucketPermissionAppend
	BucketAccessReadAppend                   = BucketPermissionRead | BucketPermissionAppend
	BucketAccessReadWrite                    = BucketPermissionRead | BucketPermissionWrite | BucketPermissionAppend | BucketPermissionDelete
)

// BucketAccess returns the authenticated connection's effective permissions.
// Locked buckets already have their write permissions removed by the server.
// No object is created or changed to probe write access.
func (c *Client) BucketAccess(ctx context.Context) (BucketPermissions, error) {
	if err := c.ready(ctx); err != nil {
		return 0, err
	}
	selectors := []string{strings.TrimPrefix(c.bucketSelector, "name:")}
	if selectors[0] != c.bucket.String() {
		selectors = append(selectors, c.bucket.String())
	}
	for index, selector := range selectors {
		e := Encoder{}
		e.Text(selector)
		r, err := c.do(ctx, BucketInfoGet, e.B, RequestID{}, false, nil)
		if err != nil {
			var status *StatusError
			if index+1 < len(selectors) && errors.As(err, &status) && status.Status == 403 {
				continue
			}
			return 0, err
		}
		permissions, err := decodeBucketSecurity(r.result, c.bucket, r.source != nil && r.source.capabilities&CapabilityEncryptedBuckets != 0)
		r.close()
		return permissions.permissions, err
	}
	return 0, ErrProtocol
}

func decodeBucketAccess(raw []byte, bucket BucketID) (BucketPermissions, error) {
	security, err := decodeBucketSecurity(raw, bucket, false)
	return security.permissions, err
}

func decodeBucketSecurity(raw []byte, bucket BucketID, extended bool) (bucketSecurity, error) {
	d := Decoder{B: raw}
	id := d.ID()
	d.U64() // Policy version.
	d.Text()
	state := d.U8()
	d.U8() // Storage strategy.
	d.U8() // Placement mode.
	d.U8() // Redundancy mode.
	d.U16()
	d.U16()
	d.U16()
	d.Bool()
	d.U16()
	d.U64()
	d.U8() // Quota accounting.
	d.U64()
	d.Bool()
	d.U64()
	d.U32()
	permissions := BucketPermissions(d.U32())
	security := bucketSecurity{permissions: permissions}
	if extended {
		security.encrypted = d.Bool()
		security.packedKey = d.Text()
		security.publicKey = d.Text()
	}
	if d.Done() != nil || id != bucket || state > 2 || permissions&^BucketPermissions(15) != 0 || state != 0 && permissions&^BucketPermissionRead != 0 {
		return bucketSecurity{}, ErrProtocol
	}
	if security.encrypted {
		packed, err := hex.DecodeString(security.packedKey)
		if err != nil || len(packed) < 1+32+12+16 || security.publicKey == "" {
			return bucketSecurity{}, ErrProtocol
		}
	} else if security.packedKey != "" || security.publicKey != "" {
		return bucketSecurity{}, ErrProtocol
	}
	return security, nil
}
