// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package client

import (
	"context"
	"syscall"
	"time"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

// FSLogNode deliberately does not implement FilesystemView: fs-log has neither
// a root object nor the normal fs format's inodes, slices, or directory records.
type FSLogNode struct {
	fusefs.Inode
	filesystem *FSLog
	name       string
}

func NewFSLogRoot(filesystem *FSLog) *FSLogNode { return &FSLogNode{filesystem: filesystem} }
func (n *FSLogNode) attr(out *fuse.Attr, info ObjectInfo) {
	out.Mode = syscall.S_IFREG | 0666
	out.Nlink = 1
	out.Size = info.Length
	if n.name == "" {
		out.Mode = syscall.S_IFDIR | 0777
		out.Nlink = 2
		out.Size = 0
	}
	out.Owner = fuse.Owner{Uid: n.filesystem.options.UID, Gid: n.filesystem.options.GID}
	out.Blksize = 4096
	out.Blocks = (info.Length + 511) / 512
}
func (n *FSLogNode) Getattr(ctx context.Context, fh fusefs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	if n.name == "" {
		n.attr(&out.Attr, ObjectInfo{})
		return 0
	}
	info, err := n.filesystem.Stat(ctx, n.name)
	if err != nil {
		return fsErrno(err)
	}
	n.attr(&out.Attr, info.ObjectInfo)
	return 0
}
func (n *FSLogNode) child(ctx context.Context, name string, info ObjectInfo, out *fuse.EntryOut) *fusefs.Inode {
	node := &FSLogNode{filesystem: n.filesystem, name: name}
	node.attr(&out.Attr, info)
	return n.NewInode(ctx, node, fusefs.StableAttr{Mode: syscall.S_IFREG})
}
func (n *FSLogNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	if n.name != "" {
		return nil, syscall.ENOTDIR
	}
	info, err := n.filesystem.Stat(ctx, name)
	if err != nil {
		return nil, fsErrno(err)
	}
	return n.child(ctx, name, info.ObjectInfo, out), 0
}
func (n *FSLogNode) Readdir(ctx context.Context) (fusefs.DirStream, syscall.Errno) {
	if n.name != "" {
		return nil, syscall.ENOTDIR
	}
	rows, err := n.filesystem.ReadDir(ctx)
	if err != nil {
		return nil, fsErrno(err)
	}
	entries := make([]fuse.DirEntry, 0, len(rows))
	for _, row := range rows {
		entries = append(entries, fuse.DirEntry{Name: row.Name, Mode: syscall.S_IFREG})
	}
	return fusefs.NewListDirStream(entries), 0
}
func (n *FSLogNode) Create(ctx context.Context, name string, flags, mode uint32, out *fuse.EntryOut) (*fusefs.Inode, fusefs.FileHandle, uint32, syscall.Errno) {
	if n.name != "" {
		return nil, nil, 0, syscall.ENOTDIR
	}
	h, err := n.filesystem.Open(ctx, name, int(flags)|syscall.O_CREAT)
	if err != nil {
		return nil, nil, 0, fsErrno(err)
	}
	info, err := h.Stat(ctx)
	if err != nil {
		h.Close()
		return nil, nil, 0, fsErrno(err)
	}
	return n.child(ctx, name, info.ObjectInfo, out), h, fuse.FOPEN_DIRECT_IO, 0
}
func (n *FSLogNode) Open(ctx context.Context, flags uint32) (fusefs.FileHandle, uint32, syscall.Errno) {
	if n.name == "" {
		return nil, 0, syscall.EISDIR
	}
	h, err := n.filesystem.Open(ctx, n.name, int(flags))
	if err != nil {
		return nil, 0, fsErrno(err)
	}
	// Remote objects may be changed by other mounts. No local page cache or
	// implicit writeback is used; every read/write is its generic bucket command.
	return h, fuse.FOPEN_DIRECT_IO, 0
}
func (n *FSLogNode) Read(ctx context.Context, fh fusefs.FileHandle, dst []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	h, ok := fh.(*FSLogFile)
	if !ok {
		return nil, syscall.EBADF
	}
	count, err := h.ReadAt(ctx, dst, off)
	if err != nil {
		return nil, fsErrno(err)
	}
	return fuse.ReadResultData(dst[:count]), 0
}
func (n *FSLogNode) Write(ctx context.Context, fh fusefs.FileHandle, data []byte, off int64) (uint32, syscall.Errno) {
	h, ok := fh.(*FSLogFile)
	if !ok {
		return 0, syscall.EBADF
	}
	count, err := h.WriteAt(ctx, data, off)
	return uint32(count), fsErrno(err)
}
func (n *FSLogNode) Fsync(ctx context.Context, fh fusefs.FileHandle, flags uint32) syscall.Errno {
	return fsErrno(n.filesystem.Sync(ctx))
}

// Flush and Release never imply persistence. Only explicit fsync/O_SYNC asks
// the server to fence the connection's accepted writes.
func (n *FSLogNode) Flush(ctx context.Context, fh fusefs.FileHandle) syscall.Errno { return 0 }
func (h *FSLogFile) Release(ctx context.Context) syscall.Errno                     { return fsErrno(h.Close()) }
func (n *FSLogNode) Unlink(ctx context.Context, name string) syscall.Errno {
	if n.name != "" {
		return syscall.ENOTDIR
	}
	return fsErrno(n.filesystem.Remove(ctx, name))
}
func (n *FSLogNode) Setattr(ctx context.Context, fh fusefs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	if n.name == "" {
		return syscall.EISDIR
	}
	size, ok := in.GetSize()
	if !ok {
		return syscall.EOPNOTSUPP
	}
	h, opened := fh.(*FSLogFile)
	if !opened {
		var err error
		h, err = n.filesystem.Open(ctx, n.name, syscall.O_WRONLY)
		if err != nil {
			return fsErrno(err)
		}
		defer h.Close()
	}
	info, err := h.Truncate(ctx, size)
	if err != nil {
		return fsErrno(err)
	}
	n.attr(&out.Attr, info)
	return 0
}
func (n *FSLogNode) Mkdir(context.Context, string, uint32, *fuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	return nil, syscall.EOPNOTSUPP
}
func (n *FSLogNode) Rmdir(context.Context, string) syscall.Errno { return syscall.ENOTDIR }
func (n *FSLogNode) Rename(context.Context, string, fusefs.InodeEmbedder, string, uint32) syscall.Errno {
	return syscall.EOPNOTSUPP
}
func (n *FSLogNode) Statfs(ctx context.Context, out *fuse.StatfsOut) syscall.Errno {
	store, ok := n.filesystem.store.(interface {
		Space(context.Context) (BucketSpace, error)
	})
	if !ok {
		return syscall.ENOTSUP
	}
	space, err := store.Space(ctx)
	if err != nil {
		return fsErrno(err)
	}
	*out = fuse.StatfsOut{Bsize: 4096, Frsize: 4096, NameLen: FSLogNameMax, Blocks: space.Total / 4096, Bfree: space.Free / 4096, Bavail: space.Available / 4096}
	return 0
}
func MountFSLog(filesystem *FSLog, mountpoint string, opt FSMountOptions) (*fuse.Server, error) {
	zero := time.Duration(0)
	options := []string{"noatime"}
	if opt.ReadOnly || filesystem.options.ReadOnly {
		options = append(options, "ro")
	}
	// The bucket ACL controls access, including O_RDWR on append-only mounts.
	// Synthetic per-file modes cannot describe that capability, so do not ask
	// the kernel's default_permissions check to replace the object-level checks.
	return fusefs.Mount(mountpoint, NewFSLogRoot(filesystem), &fusefs.Options{MountOptions: fuse.MountOptions{FsName: "stqr-fs-log", Name: "stqr-fs-log", Debug: opt.Debug, AllowOther: opt.AllowOther, Options: options, MaxWrite: 1 << 20, MaxReadAhead: 1 << 20}, EntryTimeout: &zero, AttrTimeout: &zero, NegativeTimeout: &zero, NullPermissions: true})
}
