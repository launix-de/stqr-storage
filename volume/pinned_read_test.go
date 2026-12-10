// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"io"
	"testing"
	"time"
)

func TestPinnedReadDoesNotHoldMetadataOrChangeWithAcceptedWrite(t *testing.T) {
	v, _ := memoryVolume(t, 8<<20)
	key := testKey(1)
	before := bytes.Repeat([]byte("before"), PageSize)
	if _, err := testPut(v, key, before, Options{}); err != nil {
		t.Fatal(err)
	}
	pin, err := v.PinRead(key, 0, ^uint64(0), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close()
	done := make(chan error, 1)
	go func() { _, err := testPutRange(v, key, 7, []byte("AFTER"), Options{Accepted: true}); done <- err }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("pinned consumer retained volume metadata lock")
	}
	got := make([]byte, len(before))
	n, err := pin.ReadAt(got, 0)
	if err != nil || n != len(got) || !bytes.Equal(got, before) {
		t.Fatalf("pinned bytes changed: %d %v", n, err)
	}
	next := bytes.Clone(before)
	copy(next[7:], "AFTER")
	mustGet(t, v, key, next)
	if err := pin.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := pin.ReadAt(got, 0); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}
func TestPinnedReadFenceWaitsOutsideMetadataLock(t *testing.T) {
	v, _ := memoryVolume(t, 8<<20)
	key := testKey(2)
	old := bytes.Repeat([]byte("old"), 16)
	if _, err := testPut(v, key, old, Options{}); err != nil {
		t.Fatal(err)
	}
	pin, err := v.PinRead(key, 0, uint64(len(old)), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := testPutRange(v, key, 0, []byte("new"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	syncing := make(chan error, 1)
	go func() { syncing <- v.Sync() }()
	metadata := make(chan struct{})
	go func() { v.WaitForMetadata(); close(metadata) }()
	select {
	case <-metadata:
	case <-time.After(time.Second):
		t.Fatal("fence waits under metadata lock")
	}
	select {
	case err := <-syncing:
		t.Fatalf("fence invalidated live borrowed bytes: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	var got bytes.Buffer
	if _, err := pin.WriteTo(&got); err != nil || !bytes.Equal(got.Bytes(), old) {
		t.Fatal(got.String(), err)
	}
	pin.Close()
	select {
	case err := <-syncing:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("pin release did not wake checkpoint")
	}
}
func TestPinnedReadGuardAndRangeContract(t *testing.T) {
	v, _ := memoryVolume(t, 4<<20)
	key := testKey(3)
	if _, err := testPut(v, key, []byte("abcdef"), Options{}); err != nil {
		t.Fatal(err)
	}
	guard := stripelock.RLock(stripelock.Object(key.Bucket, key.Object))
	defer guard.Close()
	pin, err := v.PinRead(key, 2, 3, guard)
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close()
	if pin.Info().Length != 6 || pin.Length() != 3 {
		t.Fatal("incorrect range metadata")
	}
	data := make([]byte, 4)
	n, err := pin.ReadAt(data, 0)
	if n != 3 || !errors.Is(err, io.EOF) || string(data[:n]) != "cde" {
		t.Fatal(n, err, string(data))
	}
	if _, err := v.PinRead(testKey(99), 0, 1, guard); !errors.Is(err, ErrPrecondition) {
		t.Fatal("unguarded key admitted", err)
	}
}

func TestPinnedSameVolumeCopyDoesNotWaitForItsSource(t *testing.T) {
	v, _ := memoryVolume(t, 8<<20)
	source, target := testKey(101), testKey(102)
	if _, err := testPut(v, source, []byte("copy-source"), Options{}); err != nil {
		t.Fatal(err)
	}
	if _, err := testPut(v, target, []byte("replace-me"), Options{}); err != nil {
		t.Fatal(err)
	}
	pin, err := v.PinRead(source, 0, ^uint64(0), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer pin.Close()
	done := make(chan error, 1)
	go func() {
		h, err := v.Open(true)
		if err != nil {
			done <- err
			return
		}
		defer h.Close()
		done <- h.RestoreSeekable(target, pin.Info(), func(yield func(uint64, io.Reader, uint64) error) error {
			return yield(0, io.NewSectionReader(pin, 0, int64(pin.Length())), pin.Length())
		}, Options{})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		pin.Close()
		<-done
		t.Fatal("copy checkpoint waits for source pin owned by caller")
	}
	mustGet(t, v, target, []byte("copy-source"))
}

func TestPinnedDescriptorLookupDoesNotTakeVolumeMutex(t *testing.T) {
	v, _ := memoryVolume(t, 4<<20)
	key := testKey(910)
	if _, err := testPut(v, key, []byte("published"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	v.mu.Lock()
	done := make(chan error, 1)
	go func() {
		pin, err := v.PinRead(key, 0, 9, nil)
		if err == nil {
			var out [9]byte
			_, err = pin.ReadAt(out[:], 0)
			if string(out[:]) != "published" {
				err = ErrCorrupt
			}
			pin.Close()
		}
		done <- err
	}()
	select {
	case err := <-done:
		v.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		v.mu.Unlock()
		t.Fatal("descriptor lookup queued for metadata mutex")
	}
}
