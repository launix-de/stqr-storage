// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

const peerBucketCopy uint16 = 0x1089

// Route copy receipts through one admitted node. Their global catalog commit
// makes replay protection survive restart and later coordinator/member changes.
func (s *Server) clusterBucketCopy(ctx context.Context, m client.Message, p principal) (out []byte, err error) {
	if m.Opcode == client.BucketClone {
		return s.cloneCow(ctx, m, p)
	}
	ids, err := s.clusterMembers()
	if err != nil {
		return nil, err
	}
	if ids[0] != s.control.ledger.node {
		actor, e := parseID(p.User.ID)
		if e != nil {
			return nil, e
		}
		envelope := client.Encoder{}
		envelope.ID(client.ID(actor))
		envelope.Text(p.User.Name)
		envelope.ID(m.ID)
		envelope.U16(m.Opcode)
		envelope.Blob(m.Body)
		return (peerControlParticipants{runtime: s.control}).call(ctx, ids[0], peerBucketCopy, envelope.B)
	}
	defer func() {
		var native *client.StatusError
		if errors.As(err, &native) {
			err = fail(native.Status, err.Error())
		}
	}()
	s.opMu.Lock()
	receipt, previous, e := s.bucketReceipt(p, m)
	s.opMu.Unlock()
	if e != nil {
		return nil, e
	}
	encode := func(n uint64) []byte { e := client.Encoder{}; e.U64(n); return e.B }
	if previous != nil {
		if receipt.Running || receipt.Status != 200 {
			return nil, fail(409, "previous clear was interrupted; inspect the bucket before retry")
		}
		return encode(receipt.Objects), nil
	}
	d := client.Decoder{B: m.Body}
	id := volume.ID(d.ID())
	if d.Done() != nil || id == systemBucket {
		return nil, fail(400, "invalid clear bucket")
	}
	if _, e = s.Bucket(id); e != nil {
		return nil, e
	}
	receipt.Running = true
	if e = s.saveClusterCopyReceipt(ctx, id, receipt, m, p); e != nil {
		return nil, e
	}
	count := uint64(0)
	defer func() {
		receipt.Running = false
		receipt.Objects = count
		if err != nil {
			receipt.Status = 500
		}
		err = errors.Join(err, s.saveClusterCopyReceipt(ctx, id, receipt, m, p))
	}()
	actor := p
	actor.frontendPermission = BucketDelete
	owner, err := s.openFrontend(ctx, id, actor)
	if err != nil {
		return nil, err
	}
	defer owner.Close()
	var after *client.ObjectID
	for {
		page, next, e := owner.ScanObjects(ctx, after, 100)
		if e != nil {
			return nil, e
		}
		for _, record := range page {
			if e = owner.Delete(ctx, record.ID, client.DeleteOptions{RequestID: client.NewRequestID()}); e != nil {
				return nil, e
			}
			count++
		}
		if next == nil {
			break
		}
		after = next
	}
	if err = owner.Sync(ctx); err != nil {
		return nil, err
	}
	return encode(count), nil
}
func (s *Server) receiveBucketCopy(ctx context.Context, body []byte, actor client.ID) ([]byte, error) {
	d := client.Decoder{B: body}
	request := client.PeerAdmin{Actor: d.ID(), Username: d.Text(), Operation: d.ID(), Opcode: d.U16(), Body: d.Blob()}
	if d.Err != nil || request.Actor == (client.ID{}) || request.Operation == (client.ID{}) || request.Username == "" || len(request.Username) > 128 || request.Opcode != client.BucketClear && request.Opcode != client.BucketClone {
		return nil, client.ErrProtocol
	}
	ids, e := s.clusterMembers()
	if e != nil || !hasControlNode(ids, actor) {
		return nil, ErrBucketForbidden
	}
	user, e := s.findAccount(request.Username)
	if e != nil || user.ID != request.Actor.String() || (user.Role != "ADMIN" && (user.Role != "USER" || request.Opcode != client.BucketClone)) || user.Disabled {
		return nil, ErrBucketForbidden
	}
	var revision [32]byte
	if user.Role == "USER" {
		copy(revision[:], d.Take(len(revision)))
		if d.Err != nil || revision != frontendAccountRevision(user) {
			return nil, ErrBucketForbidden
		}
	}
	if d.Done() != nil {
		return nil, client.ErrProtocol
	}
	identity := principal{User: user}
	if user.Role == "USER" {
		// Keep the admitted revision bound through the publication draft, whose
		// account checks must not silently adopt a later account update.
		identity.connection = &connectionAuthorization{accountID: user.ID, accountRevision: revision}
	}
	return s.executeBucketCopy(ctx, client.Message{Kind: client.Request, Opcode: request.Opcode, ID: request.Operation, Body: request.Body}, identity)
}
func (s *Server) saveClusterCopyReceipt(ctx context.Context, destination volume.ID, receipt BucketReceipt, m client.Message, p principal) error {
	c := s.controller
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, e := c.resume(ctx); e != nil {
		return e
	}
	_, _, e := c.change(ctx, nil, func() (*adminDraft, error) {
		s.opMu.Lock()
		preview, e := s.newAdminPreview()
		s.opMu.Unlock()
		if e != nil {
			return nil, e
		}
		draft := &adminDraft{server: preview, status: 200}
		// Compare against the actual predecessor of this control image.
		// Two CLEAR requests can both miss the initial receipt lookup, but
		// only the first may publish a running receipt and start deleting.
		prior, previous, e := preview.bucketReceipt(p, m)
		if e != nil {
			draft.close()
			return nil, e
		}
		if receipt.Running && previous != nil || !receipt.Running && (previous == nil || !prior.Running || previous.ID() != destination) {
			draft.close()
			return nil, fail(409, "clear receipt changed")
		}
		b, e := preview.Bucket(destination)
		if e != nil {
			draft.close()
			return nil, e
		}
		desc := b.Describe()
		if receipt.Running {
			desc.Receipts = append(desc.Receipts, receipt)
		} else {
			for i := range desc.Receipts {
				if desc.Receipts[i].ID == receipt.ID {
					desc.Receipts[i] = receipt
					break
				}
			}
		}
		if _, e = preview.buckets.Save(desc, desc.Revision); e != nil {
			draft.close()
			return nil, e
		}
		return draft, nil
	})
	return e
}
