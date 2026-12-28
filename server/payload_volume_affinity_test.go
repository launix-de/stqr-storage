// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestPayloadReservationVolumeKeepsFundedEligibleAllocation(t *testing.T) {
	s := storageTestServer(t)
	owner := addReplicaDataVolume(t, s, "reserved-owner", "hdd", 8<<20)
	b, _ := createProtocolBucket(t, s, "reserved-affinity")
	other := addReplicaDataVolume(t, s, "other-owner", "hdd", 8<<20)
	// Adding the second volume can leave an authority checkpoint in flight.
	// Finish setup before measuring Sync calls caused by the accepted PUT.
	if err := s.ensureVolumeAuthority(); err != nil {
		t.Fatal(err)
	}
	key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{0xda}}
	data := bytes.Repeat([]byte{0x73}, 1<<20)
	opts := volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID()), DeferPayloadPreconditions: true}
	reservation, err := owner.BeginPayload(key, volume.PayloadPut, 0, uint64(len(data)), opts, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer reservation.Abort()
	if _, err = reservation.WriteAt(data, 0); err != nil {
		t.Fatal(err)
	}
	if err = reservation.Seal(); err != nil {
		t.Fatal(err)
	}
	// This is the real capacity inversion: the allocation itself makes the
	// other volume rank higher. Re-ranking must not discard a funded owner.
	if other.Stats().AdmissionFreePhysical <= owner.Stats().AdmissionFreePhysical {
		t.Fatal("reservation did not invert free capacity")
	}
	ranked, _, _, err := b.selectVolume(b.storageDescription(), key, opts.RequestID, true)
	if err != nil || ranked != owner {
		t.Fatal("creation ignored solver pin after capacity inversion", ranked, err)
	}
	beforeOwner, beforeOther := owner.IOStats(), other.IOStats()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	source := &reservedObjectSource{io.NewSectionReader(reservation, 0, int64(len(data)))}
	_, err = b.mutateUnmetered(ctx, quotaPrincipal(t, s), key.Object, 0x0102, 0, uint64(len(data)), source, nil, opts.WithPayloadReservation(reservation))
	if err != nil {
		t.Fatal("funded allocation lost its eligible owner", err)
	}
	h, err := owner.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := h.Get(key)
	h.Close()
	if err != nil || !bytes.Equal(got, data) {
		t.Fatal("reserved owner did not publish exact payload", len(got), err)
	}
	h, err = other.Open(false)
	if err != nil {
		t.Fatal(err)
	}
	_, err = h.RecordInfo(key)
	h.Close()
	if !errors.Is(err, volume.ErrNotFound) {
		t.Fatal("capacity winner received a duplicate object", err)
	}
	if owner.IOStats().SyncOps != beforeOwner.SyncOps || other.IOStats().SyncOps != beforeOther.SyncOps {
		t.Fatal("reservation affinity introduced Sync")
	}
}

func TestPayloadReservationVolumeCannotOverrideCurrentAuthority(t *testing.T) {
	for _, mode := range []string{"cohort", "class", "inactive", "replaced-instance", "existing-other", "receipt-other"} {
		t.Run(mode, func(t *testing.T) {
			s := testServer(t)
			owner := addReplicaDataVolume(t, s, "staged", "hdd", 8<<20)
			otherClass := "hdd"
			if mode == "class" {
				otherClass = "ssd"
			}
			other := addReplicaDataVolume(t, s, "current", otherClass, 8<<20)
			b, _ := createProtocolBucket(t, s, "reservation-revalidate")
			key := volume.Key{Bucket: b.ID(), Object: volume.ObjectID{0xdb}}
			data := bytes.Repeat([]byte{0x45}, 1<<20)
			opts := volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID()), DeferPayloadPreconditions: true}
			reservation, err := owner.BeginPayload(key, volume.PayloadPut, 0, uint64(len(data)), opts, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer reservation.Abort()
			if _, err = reservation.WriteAt(data, 0); err != nil {
				t.Fatal(err)
			}
			if err = reservation.Seal(); err != nil {
				t.Fatal(err)
			}
			switch mode {
			case "cohort", "class":
				description := b.Describe()
				if mode == "cohort" {
					description.LocalVolumes = []string{other.Identity().VolumeID.String()}
				} else {
					description.Policy.StorageStrategy = "ssd"
					description.Policy.Version++
				}
				if _, err = s.buckets.Save(description, description.Revision); err != nil {
					t.Fatal(err)
				}
			case "inactive":
				if err = owner.SetState(volume.Draining); err != nil {
					t.Fatal(err)
				}
			case "replaced-instance":
				memory, err := volume.NewMemory(8 << 20)
				if err != nil {
					t.Fatal(err)
				}
				identity := owner.Identity()
				replacement, err := volume.Format(memory, volume.FormatOptions{Class: identity.Class, ClusterID: identity.ClusterID, NodeID: identity.NodeID, VolumeID: identity.VolumeID})
				if err != nil {
					t.Fatal(err)
				}
				s.mu.Lock()
				managed := s.volumes[identity.VolumeID.String()]
				managed.store = replacement
				s.mu.Unlock()
				defer func() {
					s.mu.Lock()
					managed.store = owner
					s.mu.Unlock()
					replacement.Close()
				}()
			case "existing-other", "receipt-other":
				h, err := other.Open(true)
				if err != nil {
					t.Fatal(err)
				}
				storedKey, request := key, volume.ID(client.NewRequestID())
				if mode == "receipt-other" {
					storedKey.Object = volume.ObjectID{0xdc}
					request = opts.RequestID
				}
				_, err = h.Put(storedKey, []byte("authoritative"), volume.Options{Accepted: true, RequestID: request})
				if err == nil && mode == "receipt-other" {
					_, err = h.Append(storedKey, nil, volume.Options{Accepted: true, RequestID: request})
				}
				h.Close()
				if err != nil {
					t.Fatal(err)
				}
			}
			beforeOwner, beforeOther := owner.IOStats(), other.IOStats()
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			source := &reservedObjectSource{io.NewSectionReader(reservation, 0, int64(len(data)))}
			_, err = b.mutateUnmetered(ctx, quotaPrincipal(t, s), key.Object, 0x0102, 0, uint64(len(data)), source, nil, opts.WithPayloadReservation(reservation))
			if statusOf(err) != 503 || errors.Is(err, context.DeadlineExceeded) {
				t.Fatal("reservation bypassed current authority", err)
			}
			h, err := owner.Open(false)
			if err != nil {
				t.Fatal(err)
			}
			_, err = h.RecordInfo(key)
			h.Close()
			if !errors.Is(err, volume.ErrNotFound) {
				t.Fatal("stale reservation published", err)
			}
			h, err = other.Open(false)
			if err != nil {
				t.Fatal(err)
			}
			got, _, err := h.Get(key)
			h.Close()
			if mode == "existing-other" {
				if err != nil || string(got) != "authoritative" {
					t.Fatal("reservation overrode existing contents", string(got), err)
				}
			} else if !errors.Is(err, volume.ErrNotFound) {
				t.Fatal("reservation spilled into another volume", err)
			}
			if owner.IOStats().SyncOps != beforeOwner.SyncOps || other.IOStats().SyncOps != beforeOther.SyncOps {
				t.Fatal("rejected reservation forced Sync")
			}
		})
	}
}
