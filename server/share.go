// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// The initial cursor is a grant nonce scoped to this WebSocket and SID.
// A replacement socket, including after a restart, never owns the old grant.
func shareGeneration() uint64 {
	id := client.NewRequestID()
	return binary.LittleEndian.Uint64(id[:8]) & ((1 << 62) - 1)
}

func (s *Server) shareExclusiveAllowed(b *Bucket) bool {
	if len(b.storageDescription().ClonePeers) != 0 {
		return false
	}
	if s.controller == nil {
		return true
	}
	members, err := s.clusterMembers()
	return err == nil && len(members) == 1
}

func (b *Bucket) recallWriter(ctx context.Context, p principal, id volume.ObjectID) error {
	if _, err := b.authorize(p, BucketRead); err != nil {
		return err
	}
	return b.server.objectSubscriptions.recallShares(ctx, volume.Key{Bucket: b.ID(), Object: id}, false, false)
}

type shareWritebackKey struct{}

// Registration checks mutations under this same mutex, closing the gap
// between a successful recall and publication under the native write handle.
func (r *objectSubscriptionRegistry) endMutation(k volume.Key) {
	r.mu.Lock()
	r.mutations[k]--
	if r.mutations[k] == 0 {
		delete(r.mutations, k)
	}
	r.mu.Unlock()
}

func (r *objectSubscriptionRegistry) recallShares(ctx context.Context, k volume.Key, write, mutation bool) error {
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		r.mu.Lock()
		var waits []chan struct{}
		for sub := range r.objects[k] {
			if !sub.share || (!write && !sub.exclusive) {
				continue
			}
			if sub.recall == nil {
				sub.recall = make(chan struct{})
				sub.cursor++
				// Reuse the ordered push stream. Readers retire with ACK, writers
				// must return their grant (and possibly a replacement) explicitly.
				u := client.ObjectUpdate{Subscription: sub.id, Cursor: sub.cursor, Parts: 1, Change: client.UpdateResyncRequired}
				body, err := u.MarshalBinary()
				if err != nil || !sub.ws.tryQueueMessage(client.Message{Kind: client.Push, Opcode: client.ObjectUpdateMessage, ID: client.NewRequestID(), Body: body}) {
					sub.ws.close()
				}
			}
			waits = append(waits, sub.recall)
		}
		if len(waits) == 0 && mutation {
			if r.mutations == nil {
				r.mutations = make(map[volume.Key]int)
			}
			r.mutations[k]++
		}
		r.mu.Unlock()
		if len(waits) == 0 {
			return nil
		}
		if timer == nil {
			timer = time.NewTimer(3 * time.Second)
		}
		for _, wait := range waits {
			select {
			case <-wait:
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
				return fail(503, "waiting for SHARE recall")
			}
		}
	}
}

// Dirty handback is an accepted whole-object PUT. Keep the grant until
// publication, including on failure. No registry lock spans storage I/O.
func (s *Server) releaseShare(m client.Message, ws *wsSession, p principal) error {
	if ws == nil || ws.authorization == nil || ws.authorization.bucket == nil || m.Kind != client.Request || m.ID == (client.ID{}) {
		return fail(400, "invalid SHARE release")
	}
	d := client.Decoder{B: m.Body}
	id, generation, dirty := d.ID(), d.U64(), d.Bool()
	var data []byte
	if dirty {
		digest := d.Take(32)
		data = d.Blob()
		hash := sha256.Sum256(data)
		if len(data) > 2<<20 || !bytes.Equal(digest, hash[:]) {
			return fail(400, "invalid SHARE replacement")
		}
	}
	if d.Done() != nil {
		return fail(400, "invalid SHARE release body")
	}
	b := ws.authorization.bucket
	if _, err := b.authorize(p, BucketWrite); err != nil {
		return err
	}
	if _, err := b.authorize(p, BucketRead); err != nil {
		return err
	}
	if dirty && !s.shareExclusiveAllowed(b) {
		return volume.ErrPrecondition
	}
	r := &s.objectSubscriptions
	r.mu.Lock()
	sub := r.sessions[ws][id]
	if sub == nil || !sub.exclusive || sub.releasing || sub.grant != generation {
		r.mu.Unlock()
		return volume.ErrPrecondition
	}
	if !dirty {
		r.removeLocked(sub)
		r.mu.Unlock()
		return nil
	}
	sub.releasing = true
	if r.mutations == nil {
		r.mutations = make(map[volume.Key]int)
	}
	r.mutations[sub.key]++
	r.mu.Unlock()
	defer r.endMutation(sub.key)
	ctx := context.WithValue(ws.objectContext(m.ID), shareWritebackKey{}, sub.key)
	_, err := b.Put(ctx, p, sub.key.Object, data, volume.Options{RequestID: volume.ID(m.ID), Accepted: true})
	r.mu.Lock()
	sub.releasing = false
	if err == nil {
		r.removeLocked(sub)
	}
	r.mu.Unlock()
	return err
}
