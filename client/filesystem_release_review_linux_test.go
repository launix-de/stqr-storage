// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package client

import (
	"context"
	"errors"
	"syscall"
	"testing"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

func TestReviewFUSEOneShotReleaseRetiresPinAfterRecoveredPublication(t *testing.T) {
	ctx := context.Background()
	filesystem, store := newTestFS(t)
	view := &fuseBufferedTestView{Filesystem: filesystem}
	root := newCallbackFUSERoot(t, view)
	fusefs.NewNodeFS(root, &fusefs.Options{NullPermissions: true})
	var entry fuse.EntryOut
	inode, h, _, errno := root.Create(ctx, "one-shot", syscall.O_RDWR, 0600, &entry)
	if errno != 0 {
		t.Fatal(errno)
	}
	node := inode.Operations().(*FSNode)
	if _, errno = node.Write(ctx, h, []byte("retained"), 0); errno != 0 {
		t.Fatal(errno)
	}
	if errno = root.Unlink(ctx, "one-shot"); errno != 0 {
		t.Fatal(errno)
	}
	view.fail = true
	if errno = h.(*fsOpenFile).Release(ctx); errno != 0 {
		t.Fatal("fault not reached", errno)
	}
	// The real go-fuse bridge drops the file entry and ignores Release's errno.
	h = nil
	if err := root.Publish(ctx); !errors.Is(err, syscall.EIO) {
		t.Fatal("queued failure not reached", err)
	}
	view.fail = false
	if err := root.numbers.buffer.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Get(ctx, node.id); !errors.Is(err, ErrNotFound) {
		t.Fatal("recovered publication left the one-shot closed inode pinned", err)
	}
}
