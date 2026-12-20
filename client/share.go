// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"sync"
	"time"

	"github.com/launix-de/stqr-storage/internal/transfer"
)

// NewShareStore uses shared read grants for filesystem metadata. Older
// transports continue to use ordinary subscribed snapshots.
func NewShareStore(c *Client, budget uint64) *SubscriptionStore {
	s := NewSubscriptionStore(c, budget)
	s.useShares = true
	return s
}

type ShareMode uint8

const (
	ShareRead ShareMode = iota
	ShareWrite
)

// ShareHandle holds a single whole object. Modified data is private until
// Release, recall or Sync. Call Release before closing the client.
type ShareHandle struct {
	mu            sync.Mutex
	sub           *Subscription
	dirty, closed bool
	data          []byte

	request Message
}

func (c *Client) Share(ctx context.Context, id ObjectID, mode ShareMode) (*ShareHandle, error) {
	if mode != ShareRead && mode != ShareWrite {
		return nil, ErrRange
	}
	sub, err := c.subscribe(ctx, id, SubscribeOptions{}, ObjectShare, mode == ShareWrite)
	if err != nil {
		return nil, err
	}
	h := &ShareHandle{sub: sub}
	if mode == ShareWrite {
		c.mu.Lock()
		if c.shares == nil {
			c.shares = make(map[*ShareHandle]struct{})
		}
		c.shares[h] = struct{}{}
		c.mu.Unlock()
		sub.SetObserver(func() {
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				// On failure the dirty bytes and immutable request remain on h.
				_ = h.Release(ctx)
			}()
		})
	}
	if !h.valid() {
		_ = h.Release(ctx)
		return nil, ErrSubscriptionResync
	}
	return h, nil
}

func (h *ShareHandle) Snapshot() ([]byte, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, ErrClosed
	}
	if h.dirty {
		if !h.valid() {
			return nil, ErrSubscriptionResync
		}
		return append([]byte(nil), h.data...), nil
	}
	data, _, _, err := h.sub.Snapshot()
	return data, err
}

func (h *ShareHandle) valid() bool {
	s := h.sub
	s.mu.RLock()
	defer s.mu.RUnlock()
	select {
	case <-s.source.done:
		return false
	default:
	}
	return s.valid && !s.closed && s.err == nil
}

// Replace does no transport I/O. It cannot modify a recalled grant or an
// uncertain writeback. An empty replacement differs from an unchanged grant.
func (h *ShareHandle) Replace(data []byte) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !h.sub.exclusive || h.closed || h.request.ID != (ID{}) {
		return ErrPrecondition
	}
	if len(data) > 1<<20 {
		return ErrRange
	}
	if !h.valid() {
		return ErrSubscriptionResync
	}

	h.data = append(h.data[:0], data...)
	h.dirty = true
	return nil
}

// Pending returns a recovery copy only, never a certified snapshot.
func (h *ShareHandle) Pending() ([]byte, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]byte(nil), h.data...), h.dirty
}

func (h *ShareHandle) Release(ctx context.Context) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil
	}
	s := h.sub
	if !s.exclusive {
		h.closed = true
		return s.Close(ctx)
	}
	if !h.dirty && !h.valid() {
		select {
		case <-s.source.done:
			h.retire()
			return nil
		default:
		}
	}
	if h.request.ID == (ID{}) {
		e := Encoder{}
		e.ID(s.id)
		e.U64(s.grant)
		e.Bool(h.dirty)
		if h.dirty {
			data := h.data
			if s.encrypted {
				var err error
				data, err = encryptObjectBytes(s.encryptionKey, s.objectID, data)
				if err != nil {
					return err
				}
			}
			sum := transfer.Sum(data, s.source.capabilities&CapabilityRawTransfer != 0)
			e.B = append(e.B, sum[:]...)
			e.Blob(data)
		}
		h.request = Message{Kind: Request, Opcode: ShareRelease, ID: NewRequestID(), Body: e.B}
	}
	r, err := s.source.roundTrip(ctx, h.request, h.dirty, nil)
	defer r.close()
	if err != nil {
		return err
	}
	if b := r.headers[DurabilityHeader]; len(b) > 0 {
		if err = s.client.observeDurability(s.source, b); err != nil {
			return err
		}
	}
	h.retire()
	return nil
}

func (h *ShareHandle) retire() {
	s := h.sub
	h.closed = true
	h.dirty = false
	h.data = nil
	h.request = Message{}
	s.SetObserver(nil)
	s.client.mu.Lock()
	delete(s.client.shares, h)
	s.client.mu.Unlock()
	s.discard()
}

// Reconnect acquires a new exclusive grant. Never send a replacement through
// an old transport or blindly replay a write after ownership changed. The
// caller supplies an authenticated connection to the same bucket. A content
// comparison detects divergence, not an intervening A -> B -> A transition.
func (h *ShareHandle) Reconnect(ctx context.Context, c *Client) (*ShareHandle, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	s := h.sub
	if h.closed || !s.exclusive || c == nil || s.client.BucketID() != c.BucketID() {
		return nil, ErrPrecondition
	}
	select {
	case <-s.source.done:
	default:
		return nil, ErrPrecondition
	}
	next, err := c.Share(ctx, s.objectID, ShareWrite)
	if err != nil {
		return nil, err
	}
	if h.dirty {
		if next.sub.preimage != s.preimage {
			_ = next.Release(ctx)
			return nil, ErrPrecondition
		}
		if err = next.Replace(h.data); err != nil {
			_ = next.Release(ctx)
			return nil, err
		}
	}
	h.retire()
	return next, nil
}
