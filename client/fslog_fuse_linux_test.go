// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package client

import (
	"context"
	"os"
	"syscall"
	"testing"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

func TestFSLogFUSEAppendOnlyCallbacksAndExplicitFence(t *testing.T) {
	ctx := context.Background()
	store := newFSLogTestStore(BucketAccessAppendOnly)
	filesystem := fslogOpenTest(t, store)
	root := NewFSLogRoot(filesystem)
	fusefs.NewNodeFS(root, &fusefs.Options{})
	child, fh, flags, errno := root.Create(ctx, "events", syscall.O_RDWR|syscall.O_TRUNC, 0600, &fuse.EntryOut{})
	if errno != 0 || flags&fuse.FOPEN_DIRECT_IO == 0 {
		t.Fatal(errno, flags)
	}
	node := child.Operations().(*FSLogNode)
	if n, e := node.Write(ctx, fh, []byte("abc"), 0); e != 0 || n != 3 {
		t.Fatal(n, e)
	}
	if _, e := node.Read(ctx, fh, make([]byte, 3), 0); e != syscall.EACCES {
		t.Fatal("append-only read permitted", e)
	}
	if _, e := node.Write(ctx, fh, []byte("x"), 0); e == 0 {
		t.Fatal("interior write permitted")
	}
	if _, _, e := node.Open(ctx, syscall.O_RDWR|syscall.O_TRUNC); e == 0 {
		t.Fatal("nonempty truncate permitted")
	}
	var attr fuse.AttrOut
	if e := node.Getattr(ctx, fh, &attr); e != 0 || attr.Size != 3 {
		t.Fatal(attr, e)
	}
	stream, e := root.Readdir(ctx)
	if e != 0 || !stream.HasNext() {
		t.Fatal(e)
	}
	entry, e := stream.Next()
	stream.Close()
	if e != 0 || entry.Name != "events" {
		t.Fatal(entry, e)
	}
	if _, e := root.Mkdir(ctx, "subdir", 0755, &fuse.EntryOut{}); e != syscall.EOPNOTSUPP {
		t.Fatal(e)
	}
	if e := root.Rename(ctx, "events", root, "renamed", 0); e != syscall.EOPNOTSUPP {
		t.Fatal(e)
	}
	if e := root.Unlink(ctx, "events"); e != syscall.EACCES {
		t.Fatal(e)
	}
	if e := node.Flush(ctx, fh); e != 0 {
		t.Fatal(e)
	}
	if store.calls["sync"] != 0 {
		t.Fatal("ordinary writes/Flush implied Sync")
	}
	if e := node.Fsync(ctx, fh, 0); e != 0 || store.calls["sync"] != 1 {
		t.Fatal(e, store.calls)
	}
	if e := fh.(*FSLogFile).Release(ctx); e != 0 {
		t.Fatal(e)
	}
	if _, e := node.Write(ctx, fh, nil, 3); e != syscall.EBADF {
		t.Fatal(e)
	}
	if store.calls["sync"] != 1 || store.calls["put"] != 0 || store.calls["trunc"] != 0 {
		t.Fatal(store.calls)
	}
}
func TestFSLogFUSEFullPermissionsAndReadOnlyMount(t *testing.T) {
	ctx := context.Background()
	s := newFSLogTestStore(BucketAccessReadWrite)
	f := fslogOpenTest(t, s)
	root := NewFSLogRoot(f)
	fusefs.NewNodeFS(root, &fusefs.Options{})
	child, fh, _, e := root.Create(ctx, "file", uint32(os.O_RDWR), 0644, &fuse.EntryOut{})
	if e != 0 {
		t.Fatal(e)
	}
	node := child.Operations().(*FSLogNode)
	if _, e = node.Write(ctx, fh, []byte("abc"), 0); e != 0 {
		t.Fatal(e)
	}
	data, e := node.Read(ctx, fh, make([]byte, 3), 0)
	if e != 0 {
		t.Fatal(e)
	}
	raw, status := data.Bytes(nil)
	if status != fuse.OK || string(raw) != "abc" {
		t.Fatal(string(raw), status)
	}
	data.Done()
	in := fuse.SetAttrIn{}
	in.Valid = fuse.FATTR_SIZE
	in.Size = 1
	var out fuse.AttrOut
	if e = node.Setattr(ctx, fh, &in, &out); e != 0 || out.Size != 1 {
		t.Fatal(out, e)
	}
	fh.(*FSLogFile).Close()
	readonly, err := OpenFSLog(ctx, s, FSLogOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	readroot := NewFSLogRoot(readonly)
	fusefs.NewNodeFS(readroot, &fusefs.Options{})
	if _, _, _, e = readroot.Create(ctx, "new", uint32(os.O_RDWR), 0644, &fuse.EntryOut{}); e != syscall.EROFS {
		t.Fatal(e)
	}
	if e = readroot.Unlink(ctx, "file"); e != syscall.EROFS {
		t.Fatal(e)
	}
	if e = root.Unlink(ctx, "file"); e != 0 {
		t.Fatal(e)
	}
	if s.calls["sync"] != 0 {
		t.Fatal("metadata operation implicitly synced")
	}
}
