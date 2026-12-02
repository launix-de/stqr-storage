// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Caller holds q.mu. Only compatibility assertions whose fixture has exactly
// one live ticket on this volume use this; production resolves by tag only.
func onlyQuotaTicketForVolume(q *parallelQuotaState, device volume.ID) *mutationQuotaTicket {
	var found *mutationQuotaTicket
	for _, ticket := range q.slots {
		if ticket.volume == device {
			if found != nil {
				return nil
			}
			found = ticket
		}
	}
	return found
}

func TestQuotaTagSameVolumeNativeCallbacksSelectExactOperation(t *testing.T) {
	s, b, _, v, _ := parallelAdmissionFixture(t, true, "physical", 16<<20)
	a, err := s.reservePhysicalQuotaTicket(v.Identity().VolumeID)
	if err != nil {
		t.Fatal(err)
	}
	c, err := s.reservePhysicalQuotaTicket(v.Identity().VolumeID)
	if err != nil {
		t.Fatal(err)
	}
	if a.tag == 0 || c.tag == 0 || a.tag == c.tag {
		t.Fatal("ticket identity")
	}
	actual := s.quotaAdmission(v, client.ID(v.Identity().VolumeID))
	seen := map[uint64]int{}
	if err = v.SetAdmission(func(change volume.StorageChange) (uint64, error) {
		reserve, e := actual(change)
		if e != nil {
			return reserve, e
		}
		if change.AdmissionTag != 0 {
			seen[change.AdmissionTag]++
			s.parallelQuota.mu.Lock()
			selected := s.parallelQuota.slots[change.AdmissionTag]
			if selected == nil || selected.volume != v.Identity().VolumeID || len(selected.physical) == 0 {
				t.Error("native callback did not reserve exact ticket", change.AdmissionTag)
			}
			if change.AdmissionTag == c.tag && len(a.physical) != 0 {
				t.Error("second callback stole idle first ticket")
			}
			s.parallelQuota.mu.Unlock()
		}
		return reserve, nil
	}, func(snapshot volume.StorageSnapshot) { s.publishQuotaUsageSnapshot(v.Identity().VolumeID, snapshot) }); err != nil {
		t.Fatal(err)
	}
	// The first write handle stays idle while another operation commits on the
	// same volume. Handle lifetime is deliberately not mutual exclusion.
	ha, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	defer ha.Close()
	hb, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	defer hb.Close()
	if _, err = hb.Put(volume.Key{Bucket: b.ID(), Object: volume.ObjectID{3}}, bytes.Repeat([]byte{3}, 4096), volume.Options{Accepted: true, AdmissionTag: c.tag}); err != nil {
		t.Fatal(err)
	}
	s.parallelQuota.mu.Lock()
	if s.parallelQuota.slots[a.tag] != a || len(c.physical) != 0 || len(a.physical) != 0 {
		t.Error("observer settled wrong ticket")
	}
	s.parallelQuota.mu.Unlock()
	s.finishPhysicalQuotaTicket(c, nil)
	if _, err = ha.Put(volume.Key{Bucket: b.ID(), Object: volume.ObjectID{4}}, bytes.Repeat([]byte{4}, 4096), volume.Options{Accepted: true, AdmissionTag: a.tag}); err != nil {
		t.Fatal(err)
	}
	s.finishPhysicalQuotaTicket(a, nil)
	if seen[a.tag] != 1 || seen[c.tag] != 1 {
		t.Fatal("real callbacks missing independent tags", seen)
	}
	s.parallelQuota.mu.Lock()
	defer s.parallelQuota.mu.Unlock()
	if len(s.parallelQuota.slots) != 0 || len(s.parallelQuota.physical) != 0 {
		t.Fatal("ticket leak")
	}
}

func TestQuotaTagUntaggedNativeObserverPreservesActiveAndQuarantine(t *testing.T) {
	s, b, _, v, _ := parallelAdmissionFixture(t, true, "physical", 16<<20)
	actual := s.quotaAdmission(v, client.ID(v.Identity().VolumeID))
	injected := errors.New("uncertain publication transport outcome")
	if err := v.SetAdmission(func(change volume.StorageChange) (uint64, error) {
		reserve, err := actual(change)
		if err == nil && change.AdmissionTag != 0 {
			return reserve, injected
		}
		return reserve, err
	}, func(snapshot volume.StorageSnapshot) { s.publishQuotaUsageSnapshot(v.Identity().VolumeID, snapshot) }); err != nil {
		t.Fatal(err)
	}
	writeFail := func(id byte) (*mutationQuotaTicket, uint64) {
		ticket, err := s.reservePhysicalQuotaTicket(v.Identity().VolumeID)
		if err != nil {
			t.Fatal(err)
		}
		h, err := v.Open(true)
		if err != nil {
			t.Fatal(err)
		}
		_, err = h.Put(volume.Key{Bucket: b.ID(), Object: volume.ObjectID{id}}, bytes.Repeat([]byte{id}, 4096), volume.Options{Accepted: true, AdmissionTag: ticket.tag})
		h.Close()
		if !errors.Is(err, injected) {
			t.Fatal("injected native failure missing", err)
		}
		s.parallelQuota.mu.Lock()
		held := ticket.physical[b.ID()]
		s.parallelQuota.mu.Unlock()
		if held == 0 {
			t.Fatal("native admission did not reserve physical growth")
		}
		return ticket, held
	}
	first, firstBytes := writeFail(5)
	s.finishPhysicalQuotaTicket(first, injected)
	second, secondBytes := writeFail(6)
	s.finishPhysicalQuotaTicket(second, injected)
	s.parallelQuota.mu.Lock()
	if s.parallelQuota.physical[b.ID()] != firstBytes+secondBytes || s.parallelQuota.quarantine[v.Identity().VolumeID][b.ID()] != firstBytes+secondBytes {
		t.Error("same-volume quarantine replaced another operation")
	}
	s.parallelQuota.mu.Unlock()
	// Keep a third failed operation active while a zero-tag exact snapshot
	// resolves both older terminal operations on this volume.
	second, secondBytes = writeFail(8)
	// Installing an observer publishes a real exact current snapshot with tag0.
	// It refunds the older terminal quarantine, but must not settle active second.
	if err := v.SetAdmission(actual, func(snapshot volume.StorageSnapshot) { s.publishQuotaUsageSnapshot(v.Identity().VolumeID, snapshot) }); err != nil {
		t.Fatal(err)
	}
	s.parallelQuota.mu.Lock()
	if second.physical[b.ID()] != secondBytes || s.parallelQuota.physical[b.ID()] != secondBytes || s.parallelQuota.slots[second.tag] != second {
		t.Error("zero-tag observation stole active reservation")
	}
	s.parallelQuota.mu.Unlock()
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = h.Put(volume.Key{Bucket: b.ID(), Object: volume.ObjectID{7}}, []byte("untagged"), volume.Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	h.Close()
	s.parallelQuota.mu.Lock()
	if second.physical[b.ID()] != secondBytes {
		t.Error("untagged native commit stole active ticket")
	}
	s.parallelQuota.mu.Unlock()
	s.finishPhysicalQuotaTicket(second, injected)
	if err = v.SetAdmission(actual, func(snapshot volume.StorageSnapshot) { s.publishQuotaUsageSnapshot(v.Identity().VolumeID, snapshot) }); err != nil {
		t.Fatal(err)
	}
	s.parallelQuota.mu.Lock()
	defer s.parallelQuota.mu.Unlock()
	if len(s.parallelQuota.slots) != 0 || len(s.parallelQuota.physical) != 0 || len(s.parallelQuota.quarantine) != 0 {
		t.Fatal("verified snapshot did not settle terminal quarantine")
	}
}

func TestQuotaTagWrongVolumeUnknownAndJSONRejected(t *testing.T) {
	s, b, _, a, v := parallelAdmissionFixture(t, true, "physical", 16<<20)
	ticket, err := s.reservePhysicalQuotaTicket(a.Identity().VolumeID)
	if err != nil {
		t.Fatal(err)
	}
	defer s.finishPhysicalQuotaTicket(ticket, nil)
	h, err := v.Open(true)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close()
	for _, tag := range []uint64{ticket.tag, math.MaxUint64} {
		if _, err = h.Put(volume.Key{Bucket: b.ID(), Object: volume.ObjectID{130}}, []byte("wrong"), volume.Options{Accepted: true, AdmissionTag: tag}); !errors.Is(err, volume.ErrPrecondition) {
			t.Fatal("unknown/wrong-volume tag admitted", tag, err)
		}
	}
	wire, err := json.Marshal(volume.Options{AdmissionTag: ticket.tag})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(wire, []byte("AdmissionTag")) {
		t.Fatal("local tag escaped to wire", string(wire))
	}
	s.parallelQuota.mu.Lock()
	s.parallelQuota.nextTag = math.MaxUint64
	s.parallelQuota.mu.Unlock()
	if _, err = s.reservePhysicalQuotaTicket(a.Identity().VolumeID); !errors.Is(err, volume.ErrRange) {
		t.Fatal("tag counter wrapped", err)
	}
}

func TestQuotaTagPublicationOutcomeDominatesRetryableCause(t *testing.T) {
	for _, cause := range []error{volume.ErrBusy, volume.ErrPrecondition, volume.ErrFull, volume.ErrRange, volume.ErrNotFound} {
		if mutationQuotaAmbiguous(cause) {
			t.Errorf("prepublication outcome quarantined: %v", cause)
		}
		if !mutationQuotaAmbiguous(&volume.PublicationError{Cause: cause}) {
			t.Errorf("postpublication outcome refunded: %v", cause)
		}
		if !mutationQuotaAmbiguous(errors.Join(volume.ErrRecovery, cause)) {
			t.Errorf("recovery outcome refunded: %v", cause)
		}
	}
}
