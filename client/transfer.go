// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"errors"
)

const (
	BucketTransferStart  uint16 = 0x2043
	BucketTransferStatus uint16 = 0x2044
	BucketTransferCancel uint16 = 0x2045
)

// ObjectLeaseToken returns the capability for additional authenticated sessions
// of the SAME user and bucket. The owning Client must remain alive until all
// joined sessions have finished and explicitly synced. A negotiated resumable
// lease survives replacement of its transport. Closing a joined session
// does not release the lease. Never persist or log this bearer token.
func (c *Client) ObjectLeaseToken() (ID, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.maintenanceAcquiring || !c.distributedMaintenance || c.maintenanceToken == (ID{}) {
		return ID{}, errors.New("client: distributed object lease required")
	}
	return c.maintenanceToken, nil
}

// DialObjectLease joins an existing lease; it neither acquires nor releases it.
// The server validates both credentials and the bucket-scoped token. This lets
// independent source nodes upload directly to target placement owners.
func DialObjectLease(ctx context.Context, endpoint, username, password string, bucket BucketID, format string, token ID) (*Client, error) {
	if bucket == (ID{}) || token == (ID{}) {
		return nil, ErrProtocol
	}
	return dialBucket(ctx, endpoint, username, password, bucket, bucket.String(), format, token)
}

// EndObjectLease explicitly releases an owned distributed lease and reports
// failure. Unlike Close, administrative jobs must observe the release ACK before
// declaring the target usable. Joined clients cannot release another owner.
func (c *Client) EndObjectLease(ctx context.Context) error {
	c.mu.Lock()
	owner, distributed := c.maintenance, c.distributedMaintenance
	c.mu.Unlock()
	if owner == nil || !distributed {
		return errors.New("client: an owned distributed object lease is required")
	}
	if !transportAlive(owner) {
		var err error
		owner, err = c.connection(ctx)
		if err != nil {
			return err
		}
	}
	e := Encoder{}
	c.objectRef(&e, ObjectID{})
	r, err := owner.roundTrip(ctx, Message{Kind: Request, Opcode: BucketMaintenanceEnd, ID: NewRequestID(), Body: e.B}, false, nil)
	defer r.close()
	if err != nil {
		return err
	}
	c.mu.Lock()
	if c.maintenance == owner {
		c.maintenance = nil
		c.maintenanceToken = ID{}
		c.distributedMaintenance = false
		c.resumableMaintenance = false
	}
	c.mu.Unlock()
	return nil
}

// CheckObjectLease probes the original lease session without reconnecting or
// reading objects. It is for administrative worker lifetime, not a liveness
// decision about cluster membership. Revocation/disconnection aborts that job.
func (c *Client) CheckObjectLease(ctx context.Context) error {
	c.mu.Lock()
	t, joined, closed := c.transport, c.distributedMaintenance, c.closed
	c.mu.Unlock()
	if closed || !joined || t == nil {
		return ErrClosed
	}
	e := Encoder{}
	e.U64(0)
	r, err := t.roundTrip(ctx, Message{Kind: Request, Opcode: Ping, ID: NewRequestID(), Body: e.B}, false, nil)
	defer r.close()
	return err
}
