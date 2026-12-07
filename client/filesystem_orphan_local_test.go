// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"errors"
	"syscall"
	"testing"
)

type failOnceOrphanStore struct {
	*fsckMemory
	failed bool
}

type failAfterInodeDeleteStore struct {
	*fsckMemory
	deletes int
}

func (s *failAfterInodeDeleteStore) Delete(ctx context.Context, id ObjectID, opt DeleteOptions) error {
	s.deletes++
	if s.deletes == 2 {
		return syscall.EIO
	}
	return s.fsckMemory.Delete(ctx, id, opt)
}

func (s *failOnceOrphanStore) Delete(ctx context.Context, id ObjectID, opt DeleteOptions) error {
	if !s.failed {
		s.failed = true
		return syscall.EIO
	}
	return s.fsckMemory.Delete(ctx, id, opt)
}

func TestLocalLastCloseAcceptsAlreadyDeletedPayload(t *testing.T) {
	ctx := context.Background()
	store := &fsckMemory{MemoryFilesystemStore: NewMemoryFilesystemStore()}
	f, err := OpenFilesystem(ctx, store, FSOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	file := createTestFile(t, f, "held")
	if _, err := f.WriteAt(ctx, file.ID, bytes.Repeat([]byte("x"), 8192), 0); err != nil {
		t.Fatal(err)
	}
	n, _, err := f.load(ctx, file.ID)
	if err != nil {
		t.Fatal(err)
	}
	blocks, err := f.ownedBlockIDs(ctx, file.ID, n.blob)
	if err != nil || len(blocks) == 0 {
		t.Fatalf("owned blocks: %v, %d", err, len(blocks))
	}
	token, err := f.Retain(ctx, file.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Unlink(ctx, FilesystemRootID(), "held"); err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(ctx, blocks[0], DeleteOptions{RequestID: NewRequestID()}); err != nil {
		t.Fatal(err)
	}
	if err := f.Release(ctx, file.ID, token); err != nil {
		t.Fatal("an already absent payload object satisfies DELETE", err)
	}
	if _, _, err := store.Get(ctx, file.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("inode survived last close: %v", err)
	}
}

func TestLocalLastCloseAcceptsAlreadyDeletedInode(t *testing.T) {
	ctx := context.Background()
	store := &fsckMemory{MemoryFilesystemStore: NewMemoryFilesystemStore()}
	f, err := OpenFilesystem(ctx, store, FSOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	file := createTestFile(t, f, "held")
	token, err := f.Retain(ctx, file.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Unlink(ctx, FilesystemRootID(), "held"); err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(ctx, file.ID, DeleteOptions{RequestID: NewRequestID()}); err != nil {
		t.Fatal(err)
	}
	if err := f.Release(ctx, file.ID, token); err != nil {
		t.Fatal("an already absent inode satisfies DELETE", err)
	}
}

func TestLocalLastCloseReportsDeleteFailureAndCanRetry(t *testing.T) {
	ctx := context.Background()
	store := &failOnceOrphanStore{fsckMemory: &fsckMemory{MemoryFilesystemStore: NewMemoryFilesystemStore()}}
	f, err := OpenFilesystem(ctx, store, FSOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	file := createTestFile(t, f, "held")
	token, err := f.Retain(ctx, file.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Unlink(ctx, FilesystemRootID(), "held"); err != nil {
		t.Fatal(err)
	}
	if err := f.Release(ctx, file.ID, token); !errors.Is(err, syscall.EIO) {
		t.Fatalf("DELETE failure was hidden: %v", err)
	}
	if _, _, err := store.Get(ctx, file.ID); err != nil {
		t.Fatalf("failed DELETE removed inode: %v", err)
	}
	if err := f.CollectOrphans(ctx); err != nil {
		t.Fatal("cleanup retry", err)
	}
	if _, _, err := store.Get(ctx, file.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("retry did not remove inode: %v", err)
	}
}

func TestLocalLastCloseRetriesPayloadAfterInodeWasDeleted(t *testing.T) {
	ctx := context.Background()
	store := &failAfterInodeDeleteStore{fsckMemory: &fsckMemory{MemoryFilesystemStore: NewMemoryFilesystemStore()}}
	f, err := OpenFilesystem(ctx, store, FSOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	file := createTestFile(t, f, "held")
	if _, err := f.WriteAt(ctx, file.ID, bytes.Repeat([]byte("x"), 8192), 0); err != nil {
		t.Fatal(err)
	}
	n, _, err := f.load(ctx, file.ID)
	if err != nil {
		t.Fatal(err)
	}
	blocks, err := f.ownedBlockIDs(ctx, file.ID, n.blob)
	if err != nil || len(blocks) == 0 {
		t.Fatalf("owned blocks: %v, %d", err, len(blocks))
	}
	token, err := f.Retain(ctx, file.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Unlink(ctx, FilesystemRootID(), "held"); err != nil {
		t.Fatal(err)
	}
	if err := f.Release(ctx, file.ID, token); !errors.Is(err, syscall.EIO) {
		t.Fatalf("payload DELETE failure was hidden: %v", err)
	}
	if _, _, err := store.Get(ctx, file.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("inode should already be deleted: %v", err)
	}
	if _, _, err := store.Get(ctx, blocks[0]); err != nil {
		t.Fatalf("payload should still be available for retry: %v", err)
	}
	if err := f.CollectOrphans(ctx); err != nil {
		t.Fatal("payload cleanup retry", err)
	}
	if _, _, err := store.Get(ctx, blocks[0]); !errors.Is(err, ErrNotFound) {
		t.Fatalf("payload survived retry: %v", err)
	}
}

func TestForeignCloseBeforeUnlinkerLastCloseNeedsNoCoordination(t *testing.T) {
	ctx := context.Background()
	store := &fsckMemory{MemoryFilesystemStore: NewMemoryFilesystemStore()}
	owner, err := OpenFilesystem(ctx, store, FSOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	other, err := OpenFilesystem(ctx, store, FSOptions{})
	if err != nil {
		t.Fatal(err)
	}
	file := createTestFile(t, owner, "held")
	first, err := owner.Retain(ctx, file.ID)
	if err != nil {
		t.Fatal(err)
	}
	second, err := other.Retain(ctx, file.ID)
	if err != nil {
		t.Fatal(err)
	}
	if err := owner.Unlink(ctx, FilesystemRootID(), "held"); err != nil {
		t.Fatal(err)
	}
	if err := other.Release(ctx, file.ID, second); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Get(ctx, file.ID); err != nil {
		t.Fatalf("unlinker still holds its own open handle: %v", err)
	}
	if err := owner.Release(ctx, file.ID, first); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Get(ctx, file.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unlinker did not retire inode: %v", err)
	}
}
