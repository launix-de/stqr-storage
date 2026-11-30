// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"errors"
	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Receipts contain neither credentials nor lease tokens. They prevent an old
// request from starting another transfer after its RAM status was evicted or the
// coordinator restarted. Interrupted attempts are inspectable failed/partial,
// never automatically replayed against a potentially changed source.
type transferReceipt struct {
	Status transferStatus `json:"status"`
	Actor  string         `json:"actor"`
	Digest [32]byte       `json:"digest"`
}

func transferReceiptName(id client.ID) string { return "object-transfer/" + id.String() }
func (s *Server) saveTransferReceipt(j *transferJob) error {
	return s.saveTransferReceiptStatus(j, j.snapshot())
}
func (s *Server) saveTransferReceiptStatus(j *transferJob, status transferStatus) error {
	return s.writeBlob(transferReceiptName(parseTransferJobID(status.ID)), transferReceipt{Status: status, Actor: j.actor, Digest: j.digest})
}

func parseTransferJobID(raw string) client.ID { id, _ := parseID(raw); return client.ID(id) }
func (s *Server) loadTransferReceipt(id client.ID) (*transferJob, error) {
	var receipt transferReceipt
	if err := s.readBlob(transferReceiptName(id), &receipt); err != nil {
		if errors.Is(err, volume.ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	if receipt.Status.ID != id.String() || receipt.Actor == "" || receipt.Status.Source == "" {
		return nil, volume.ErrCorrupt
	}
	if receipt.Status.State == "running" {
		receipt.Status.State = "failed"
		receipt.Status.Error = "coordinator restarted; inspect the partial destination before a new transfer"
	}
	if receipt.Status.State != "fulfilled" && receipt.Status.State != "failed" {
		return nil, volume.ErrCorrupt
	}
	return &transferJob{status: receipt.Status, actor: receipt.Actor, digest: receipt.Digest, cancel: func() {}}, nil
}

func (s *Server) transferWorkerClosed(id client.ID) (bool, error) {
	var closed bool
	err := s.readBlob("object-transfer-worker/"+id.String(), &closed)
	if errors.Is(err, volume.ErrNotFound) {
		return false, nil
	}
	return closed, err
}
func (s *Server) retireTransferWorker(id client.ID, w *transferWorker) error {
	closeErr := w.close()
	s.transfers.mu.Lock()
	defer s.transfers.mu.Unlock()
	closed, err := s.transferWorkerClosed(id)
	if err == nil && !closed {
		err = s.writeBlob("object-transfer-worker/"+id.String(), true)
	}
	if err == nil && s.transfers.workers[id] == w {
		delete(s.transfers.workers, id)
	}
	// If persistence fails, retain the secret-free RAM tombstone. An OPEN must
	// never overtake a successful CLOSE just because its marker could not persist.
	return errors.Join(closeErr, err)
}
