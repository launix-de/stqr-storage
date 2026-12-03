// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Lease status deliberately omits the private token. Epoch and sequence are
// sufficient for an administrator's compare-and-revoke request.
type bucketLeaseAdminStatus struct {
	Active    bool   `json:"active"`
	Bucket    string `json:"bucket"`
	Epoch     uint64 `json:"epoch,omitempty"`
	Sequence  uint64 `json:"sequence,omitempty"`
	Owner     string `json:"owner_node,omitempty"`
	Username  string `json:"username,omitempty"`
	Resumable bool   `json:"resumable,omitempty"`
	Releasing bool   `json:"releasing,omitempty"`
}

func (s *Server) executeLeaseAdmin(m client.Message, p principal) ([]byte, error) {
	if err := s.requireAdmin(p); err != nil {
		return nil, err
	}
	if m.Kind != client.Request {
		return nil, fail(400, "bucket lease administration requires a request")
	}
	d := client.Decoder{B: m.Body}
	id := volume.ID(d.ID())
	if id == (volume.ID{}) || id == systemBucket {
		return nil, fail(400, "a non-system bucket ID is required")
	}
	var epoch, sequence uint64
	if m.Opcode == client.BucketLeaseRevoke {
		epoch, sequence = d.U64(), d.U64()
		if epoch == 0 || sequence == 0 {
			return nil, fail(400, "lease epoch and sequence are required")
		}
	}
	if d.Done() != nil {
		return nil, fail(400, "invalid bucket lease request")
	}
	b, err := s.Bucket(id)
	if err != nil {
		return nil, err
	}
	l := s.leaseRecord(b)
	if m.Opcode == client.BucketLeaseStatus {
		status := bucketLeaseAdminStatus{Bucket: id.String()}
		if l != nil && !l.Released {
			status.Active = true
			status.Epoch = l.Epoch
			status.Sequence = l.Sequence
			status.Owner = l.Owner.String()
			status.Username = l.Username
			status.Resumable = l.Resumable
			status.Releasing = l.Releasing
		}
		return jsonText(status), nil
	}
	if l == nil {
		return nil, fail(404, "bucket has no lease record")
	}
	if l.Epoch != epoch || l.Sequence != sequence {
		return nil, fail(409, "bucket lease changed; read its current status")
	}
	if l.Released {
		return nil, nil // Idempotent retry of this exact revocation.
	}
	if s.control == nil || l.Owner != s.control.ledger.node {
		return nil, fail(409, "submit lease revocation to owner node "+l.Owner.String())
	}
	ids, _, err := s.leaseMembers(b)
	if err != nil {
		return nil, err
	}
	if l.Group != (client.ID{}) && len(l.Members) > 0 {
		ids = l.Members
	}
	if len(ids) == 0 {
		return nil, fail(503, "lease member set unavailable")
	}
	// The coordinator's existing release path durably records the intent,
	// fences every participant, then releases the coordinator last. A failed
	// attempt remains retryable by this same epoch/sequence.
	ctx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()
	if _, err = s.callLease(ctx, ids[0], 2, *l); err != nil {
		return nil, err
	}
	current := s.leaseRecord(b)
	if current == nil || current.Epoch != epoch || current.Sequence != sequence {
		return nil, fail(409, "bucket lease changed during revocation")
	}
	if !current.Released {
		return nil, fail(503, "lease release is still pending")
	}
	return nil, nil
}
