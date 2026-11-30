// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"errors"
	"time"
)

// CapabilityResumableLease keeps a generic object lease fenced across transport
// and server restarts. Offline maintenance deliberately does not opt in.
const CapabilityResumableLease uint64 = 1 << 24

// BeginObjectLease excludes other clients from this bucket. Its payload format
// remains opaque to the server; normal native operation grants still apply.
// Supporting clusters retain the grant across transport/server restart. A
// reconnect resumes its token; legacy clusters keep their pinned-session policy.
func (c *Client) BeginObjectLease(ctx context.Context, readonly bool) error {
	return c.beginMaintenanceCommand(ctx, BucketObjectLease, readonly)
}

// BeginBlockMaintenance is a compatibility alias for a generic object lease.
// Deprecated: use BeginObjectLease.
func (c *Client) BeginBlockMaintenance(ctx context.Context, readonly bool) error {
	return c.BeginObjectLease(ctx, readonly)
}

func (c *Client) beginMaintenanceCommand(ctx context.Context, opcode uint16, readonly bool) error {
	t, err := c.connection(ctx)
	if err != nil {
		return err
	}
	c.mu.Lock()
	if c.maintenance != nil {
		c.mu.Unlock()
		return errors.New("client: maintenance already started; use a dedicated connection")
	}
	c.maintenance = t
	c.mu.Unlock()
	token := NewRequestID()
	requestID := NewRequestID()
	e := Encoder{}
	c.objectRef(&e, ObjectID{})
	if opcode == BucketObjectLease {
		e.Bool(readonly)
		if t.capabilities&CapabilityResumableLease != 0 {
			e.Bool(true)
			e.ID(token)
		}
	}
	c.mu.Lock()
	c.maintenanceToken = token
	resumable := opcode == BucketObjectLease && t.capabilities&CapabilityResumableLease != 0
	if resumable {
		c.distributedMaintenance = true
		c.resumableMaintenance = true
		c.maintenanceAcquiring = true
	}
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		c.maintenanceAcquiring = false
		c.mu.Unlock()
	}()
	var r wireReply
	for {
		r, err = c.do(ctx, opcode, e.B, requestID, false, nil)
		var status *StatusError
		if !errors.As(err, &status) || status.Status != 503 {
			break
		}
		r.close()
		// A scoped handoff/control barrier must finish before acquiring a
		// lease. Keep the same original socket and logical request, rather
		// than making an otherwise healthy export fail during balancing.
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-c.done:
			timer.Stop()
			return ErrClosed
		case <-timer.C:
		}
	}
	defer r.close()
	if err == nil {
		if len(r.result) == 17 && r.result[0] == 1 {
			var granted ID
			copy(granted[:], r.result[1:])
			if granted == (ID{}) || (resumable && granted != token) {
				err = ErrProtocol
			} else {
				c.mu.Lock()
				c.maintenanceToken = granted
				c.distributedMaintenance = true
				c.resumableMaintenance = resumable
				c.mu.Unlock()
			}
		} else if len(r.result) != 0 || resumable {
			err = ErrProtocol
		}
	}
	if err != nil && resumable {
		// A missing grant reply is not proof of failure. Retain the private
		// token for an authenticated explicit release.
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = c.EndObjectLease(cleanup)
		cancel()
	}
	return err
}
