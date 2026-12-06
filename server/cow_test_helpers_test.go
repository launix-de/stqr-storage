// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"testing"

	"github.com/launix-de/stqr-storage/client"
)

func referenceAdminClone(t *testing.T, s *Server, source, target *Bucket) error {
	t.Helper()
	e := client.Encoder{}
	e.ID(client.ID(source.ID()))
	e.ID(client.ID(target.ID()))
	_, err := s.executeBucketCopy(context.Background(), client.Message{Kind: client.Request, Opcode: client.BucketClone, ID: client.NewRequestID(), Body: e.B}, userPrincipal(t, s))
	return err
}

func quiesceProofFixture(s *Server) {
	s.cancel()
	s.workers.Wait()
	s.ctx, s.cancel = context.WithCancel(context.Background())
}

func referenceAdmissionLink(b, peer *Bucket) func() {
	b.mu.Lock()
	old := b.description
	linked := old
	linked.ClonePeers = []BucketClonePeer{{Bucket: peer.ID().String()}}
	b.setDescription(linked)
	b.mu.Unlock()
	return func() { b.mu.Lock(); b.setDescription(old); b.mu.Unlock() }
}
