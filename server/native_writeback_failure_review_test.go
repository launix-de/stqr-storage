// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/volume"
)

type reviewCloseReadFailure struct {
	volume.VolumeIO
	armed    atomic.Bool
	failures atomic.Uint32
}

func (d *reviewCloseReadFailure) ReadAt(p []byte, off int64) (int, error) {
	if off < 2*volume.PageSize && d.armed.Load() {
		d.failures.Add(1)
		return 0, io.ErrUnexpectedEOF
	}
	return d.VolumeIO.ReadAt(p, off)
}

func TestReviewFailedOptionalDaemonCloseKeepsCanonicalStartupAvailable(t *testing.T) {
	path, bucket, object, _, _ := warmupFixture(t)
	var backend *reviewCloseReadFailure
	s, err := Open(Options{ConfigPath: path, manualRanges: true, wrapDataVolumeIO: func(d volume.VolumeIO) volume.VolumeIO {
		backend = &reviewCloseReadFailure{VolumeIO: d}
		return backend
	}})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err = s.WaitStorageReady(ctx); err != nil {
		s.Close()
		t.Fatal(err)
	}
	stores := s.quotaVolumes()
	if len(stores) != 1 || backend == nil {
		s.Close()
		t.Fatal("fixture volume")
	}
	v := stores[0]
	key := volume.Key{Bucket: volume.ID(bucket), Object: volume.ObjectID(object)}
	h, err := v.Open(true)
	if err != nil {
		s.Close()
		t.Fatal(err)
	}
	_, err = h.Put(key, []byte("unconfirmed replacement"), volume.Options{Accepted: true})
	h.Close()
	if err != nil {
		s.Close()
		t.Fatal(err)
	}
	syncs := v.IOStats().SyncOps
	backend.armed.Store(true)
	err = s.Close()
	if !errors.Is(err, io.ErrUnexpectedEOF) || backend.failures.Load() < 2 {
		t.Fatal("Close fault was not reached or returned", err)
	}
	if v.IOStats().SyncOps != syncs {
		t.Fatal("failed Close added a durability fence")
	}
	s, err = Open(Options{ConfigPath: path, manualRanges: true})
	if err != nil {
		t.Fatal("failed optional Close blocked canonical daemon startup", err)
	}
	defer s.Close()
	if err = s.WaitStorageReady(ctx); err != nil {
		t.Fatal(err)
	}
	stores = s.quotaVolumes()
	if len(stores) != 1 {
		t.Fatal("missing canonical volume")
	}
	h, err = stores[0].Open(false)
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := h.Get(key)
	h.Close()
	if err != nil || string(got) != "persistent warmup payload" {
		t.Fatal("canonical confirmed content changed", string(got), err)
	}
}
