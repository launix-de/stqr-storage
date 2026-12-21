// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"errors"
	"github.com/launix-de/stqr-storage/volume"
)

type blockingCOWRead struct {
	entered, release chan struct{}
	once             sync.Once
}

func (r *blockingCOWRead) ReadAt(b []byte, off int64) (int, error) {
	r.once.Do(func() { close(r.entered) })
	<-r.release
	return bytes.NewReader([]byte("a")).ReadAt(b, off)
}

func TestCOWTransferReadsRunIndependentlyAndCloseWaitsForUses(t *testing.T) {
	blocked := &blockingCOWRead{entered: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(blocked.release) }) }
	defer unblock()
	var closed atomic.Int32
	read := func(src *cowSnapshot) error {
		defer src.close()
		stream, err := newCowStream(src)
		if err != nil {
			return err
		}
		data, err := io.ReadAll(stream)
		if err == nil && (len(data) != 17 || data[16] != 'a') {
			return errors.New("wrong packed payload")
		}
		return err
	}
	snapshot := func(r io.ReaderAt) *cowSnapshot {
		return &cowSnapshot{Info: volume.Info{Length: 1}, Extents: []volume.Extent{{Length: 1}}, Data: r}
	}
	first := snapshot(blocked)
	first.Close = func() error { closed.Add(1); return nil }
	firstDone := make(chan error, 1)
	go func() { firstDone <- read(first) }()
	select {
	case <-blocked.entered:
	case <-time.After(3 * time.Second):
		t.Fatal("read blocked before payload")
	}
	secondDone := make(chan error, 1)
	go func() { secondDone <- read(snapshot(bytes.NewReader([]byte("a")))) }()
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("unrelated read blocked")
	}
	if closed.Load() != 0 {
		t.Fatal("closed during read")
	}
	unblock()
	select {
	case err := <-firstDone:
		if err != nil || closed.Load() != 1 {
			t.Fatal(err, closed.Load())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("reader failed to release snapshot")
	}
}
