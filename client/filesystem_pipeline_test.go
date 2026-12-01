// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"sync"
	"testing"
	"time"
)

type pipelineFilesystemStore struct {
	*MemoryFilesystemStore
	blocks    map[ObjectID]bool
	submitted chan ObjectID
	ack       chan struct{}
}

func (*pipelineFilesystemStore) ConcurrentObjectRequests() bool { return true }
func (s *pipelineFilesystemStore) CAS(ctx context.Context, id ObjectID, off uint64, before, after []byte, opt CASOptions) (ObjectInfo, error) {
	if s.blocks[id] {
		s.submitted <- id
		select {
		case <-s.ack:
		case <-ctx.Done():
			return ObjectInfo{}, ctx.Err()
		}
	}
	return s.MemoryFilesystemStore.CAS(ctx, id, off, before, after, opt)
}
func TestFilesystemBufferedBlocksSubmitBeforeFirstACK(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s := &pipelineFilesystemStore{MemoryFilesystemStore: NewMemoryFilesystemStore(), blocks: map[ObjectID]bool{}, submitted: make(chan ObjectID, 8), ack: make(chan struct{})}
	var once sync.Once
	release := func() { once.Do(func() { close(s.ack) }) }
	defer release()
	f, err := OpenFilesystem(ctx, s, FSOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	file, err := f.Create(ctx, FilesystemRootID(), "pipeline", 0600, 0, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 8; i++ {
		s.blocks[fsStableID(file.ID, 0, 0, uint64(i))] = true
	}
	buffer := NewFileWriteBuffer(f.WriteAt)
	staged := make(chan error, 1)
	go func() {
		for i := 0; i < 8; i++ {
			p := bytes.Repeat([]byte{byte(i + 1)}, FSObjectSize)
			if _, err := buffer.Write(ctx, file.ID, p, int64(i*FSObjectSize)); err != nil {
				staged <- err
				return
			}
			p[0] = 255
		}
		staged <- nil
	}()
	select {
	case err := <-staged:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("staging the next block waited for the previous block ACK")
	}
	done := make(chan error, 1)
	go func() { done <- buffer.Flush(ctx, file.ID) }()
	seen := map[ObjectID]bool{}
	for len(seen) < 8 {
		select {
		case id := <-s.submitted:
			seen[id] = true
		case err := <-done:
			t.Fatal("flush completed before all payloads", err)
		case <-ctx.Done():
			t.Fatal("independent payloads waited for earlier ACK", len(seen))
		}
	}
	select {
	case err := <-done:
		t.Fatal("inode published before payload completion", err)
	default:
	}
	release()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 8*FSObjectSize)
	if _, err := f.ReadAt(ctx, file.ID, got, 0); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 8; i++ {
		if !bytes.Equal(got[i*FSObjectSize:(i+1)*FSObjectSize], bytes.Repeat([]byte{byte(i + 1)}, FSObjectSize)) {
			t.Fatal("buffer ownership or file content changed", i)
		}
	}
}
