// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package client

import (
	"context"
	"errors"
	"io"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"weak"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
)

// FSNode is the Linux FUSE adapter. It also allows direct callback tests without
// /dev/fuse. A mount-local table assigns stable inode numbers to complete OIDs;
// OIDs are never truncated to 64 bits to synthesize kernel inode numbers.
type FSNode struct {
	fusefs.Inode
	filesystem  FilesystemView
	numbers     *fsInodeNumbers
	identity    *fsInodeIdentity
	coherent    *atomic.Bool
	openedProof atomic.Pointer[SnapshotProof]
	id          ObjectID
	localMu     sync.RWMutex
	ioOnce      sync.Once
	localIO     *fsInodeNumbers
}

func (n *FSNode) Statfs(ctx context.Context, out *fuse.StatfsOut) syscall.Errno {
	s, ok := n.filesystem.(interface {
		Space(context.Context) (BucketSpace, error)
	})
	if !ok {
		return syscall.ENOTSUP
	}
	space, err := s.Space(ctx)
	if err != nil {
		return fsErrno(err)
	}
	*out = fuse.StatfsOut{Bsize: 4096, Frsize: 4096, NameLen: 255,
		Blocks: space.Total / 4096, Bfree: space.Free / 4096, Bavail: space.Available / 4096}
	return 0
}

type fsInodeNumbers struct {
	buffer *FileWriteBuffer
	mu     sync.Mutex
	next   uint64
	ids    map[ObjectID]weak.Pointer[fsInodeIdentity]
	nodes  map[ObjectID]weak.Pointer[FSNode]
}
type fsInodeIdentity struct {
	// All hard links and handles for this inode share publication ordering.
	ioMu  sync.RWMutex
	ino   uint64
	table *fsInodeNumbers
}
type fsIdentityCleanup struct {
	table *fsInodeNumbers
	id    ObjectID
	ino   uint64
}

func (s *fsInodeNumbers) acquire(id ObjectID) *fsInodeIdentity {
	s.mu.Lock()
	defer s.mu.Unlock()
	if entry, ok := s.ids[id]; ok {
		if identity := entry.Value(); identity != nil {
			return identity
		}
	}
	if s.next%256 == 0 {
		for key, entry := range s.ids {
			if entry.Value() == nil {
				delete(s.ids, key)
			}
		}
	}
	identity := &fsInodeIdentity{ino: s.next, table: s}
	s.next++
	s.ids[id] = weak.Make(identity)
	runtime.AddCleanup(identity, func(arg fsIdentityCleanup) {
		arg.table.mu.Lock()
		defer arg.table.mu.Unlock()
		if entry, ok := arg.table.ids[arg.id]; ok {
			current := entry.Value()
			if current == nil || current.ino == arg.ino {
				delete(arg.table.ids, arg.id)
				if arg.table.nodes[arg.id].Value() == nil {
					delete(arg.table.nodes, arg.id)
				}
			}
		}
	}, fsIdentityCleanup{s, id, identity.ino})
	return identity
}
func (f *Filesystem) FUSERoot() *FSNode {
	return NewFUSERoot(f)
}
func NewFUSERoot(view FilesystemView) *FSNode {
	numbers := &fsInodeNumbers{buffer: NewFileWriteBuffer(view.WriteAt), next: 1, ids: map[ObjectID]weak.Pointer[fsInodeIdentity]{}, nodes: map[ObjectID]weak.Pointer[FSNode]{}}
	root := &FSNode{coherent: &atomic.Bool{}, filesystem: view, id: FilesystemRootID(), numbers: numbers, identity: numbers.acquire(FilesystemRootID())}
	numbers.buffer.StartBackground(context.Background())
	numbers.nodes[root.id] = weak.Make(root)
	return root
}

type fsOpenFile struct {
	mu     sync.RWMutex
	closed bool
	token  RequestID
	view   interface {
		Release(context.Context, ObjectID, RequestID) error
	}
	id       ObjectID
	sync     bool
	writable bool
	append   bool
	identity *fsInodeIdentity
	buffer   *FileWriteBuffer
}

func (h *fsOpenFile) Release(ctx context.Context) syscall.Errno {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return 0
	}
	if h.buffer != nil && h.view != nil {
		view, id, token := h.view, h.id, h.token
		h.buffer.DeferRelease(id, token, func(ctx context.Context) error { return view.Release(ctx, id, token) })
		h.closed = true
		return 0
	}
	if h.view != nil {
		if err := h.view.Release(context.WithoutCancel(ctx), h.id, h.token); err != nil {
			return fsErrno(err)
		}
	}
	h.closed = true
	return 0
}

func fsOpenOperation(fh fusefs.FileHandle) (func(), syscall.Errno) {
	if dir, ok := fh.(*fsOpenDirectory); ok {
		return fsOpenOperation(dir.fsOpenFile)
	}
	h, ok := fh.(*fsOpenFile)
	if !ok {
		return func() {}, 0
	}
	h.mu.RLock()
	if h.closed {
		h.mu.RUnlock()
		return func() {}, syscall.EBADF
	}
	return h.mu.RUnlock, 0
}

func fsRetainOpen(ctx context.Context, view FilesystemView, id ObjectID, h *fsOpenFile) error {
	if refs, ok := view.(interface {
		Retain(context.Context, ObjectID) (RequestID, error)
		Release(context.Context, ObjectID, RequestID) error
	}); ok {
		token, err := refs.Retain(ctx, id)
		if err != nil {
			return err
		}
		h.token, h.view, h.id = token, refs, id
	}
	return nil
}

type fsOpenDirectory struct {
	*fsOpenFile
	mu         sync.Mutex
	entries    []fuse.DirEntry
	position   uint64
	filesystem FilesystemView
}

func (h *fsOpenDirectory) Readdirent(ctx context.Context) (*fuse.DirEntry, syscall.Errno) {
	release, errno := fsOpenOperation(h.fsOpenFile)
	if errno != 0 {
		return nil, errno
	}
	defer release()
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.position >= uint64(len(h.entries)) {
		return nil, 0
	}
	entry := h.entries[h.position]
	h.position++
	return &entry, 0
}
func (h *fsOpenDirectory) Seekdir(ctx context.Context, off uint64) syscall.Errno {
	release, errno := fsOpenOperation(h.fsOpenFile)
	if errno != 0 {
		return errno
	}
	defer release()
	h.mu.Lock()
	defer h.mu.Unlock()
	if off > uint64(len(h.entries)) {
		return syscall.EINVAL
	}
	h.position = off
	return 0
}
func (h *fsOpenDirectory) Releasedir(ctx context.Context, flags uint32) {
	_ = h.fsOpenFile.Release(ctx)
}
func (h *fsOpenDirectory) Fsyncdir(ctx context.Context, flags uint32) syscall.Errno {
	release, errno := fsOpenOperation(h.fsOpenFile)
	if errno != 0 {
		return errno
	}
	defer release()
	return fsErrno(h.filesystem.Sync(ctx, h.id))
}

func (n *FSNode) OpendirHandle(ctx context.Context, flags uint32) (fusefs.FileHandle, uint32, syscall.Errno) {
	h := &fsOpenFile{identity: n.identity}
	if err := fsRetainOpen(ctx, n.filesystem, n.id, h); err != nil {
		return nil, 0, fsErrno(err)
	}
	n.prepareHandle(h)
	stream, errno := n.Readdir(ctx)
	if errno != 0 {
		_ = h.Release(ctx)
		return nil, 0, errno
	}
	defer stream.Close()
	var entries []fuse.DirEntry
	for stream.HasNext() {
		entry, errno := stream.Next()
		if errno != 0 {
			_ = h.Release(ctx)
			return nil, 0, errno
		}
		entry.Off = uint64(len(entries) + 1)
		entries = append(entries, entry)
	}
	return &fsOpenDirectory{fsOpenFile: h, entries: entries, filesystem: n.filesystem}, 0, 0
}

// Mount serves this filesystem through go-fuse. No daemon/CLI is started.
// The dry memory backend loses all data when its process ends. Other backends
// must honor FilesystemStore's commit contract and expose Sync when ACKs defer durability.
func (f *Filesystem) Mount(mountpoint string, debug bool) (*fuse.Server, error) {
	return MountFilesystem(f, mountpoint, FSMountOptions{Debug: debug, ReadOnly: f.readOnly})
}

type FSMountOptions struct {
	Debug, ReadOnly, AllowOther bool
	// Optional owner-supplied buffer allows an executable to drain pending
	// accepted writes before shutting down its bucket connections.
	WriteBuffer *FileWriteBuffer
	// Context owns background publication; shutdown drains with a live context.
	Context context.Context
}

func MountFilesystem(view FilesystemView, mountpoint string, opt FSMountOptions) (*fuse.Server, error) {
	zero := time.Duration(0)
	options := []string{"default_permissions", "noatime"}
	if opt.ReadOnly {
		options = append(options, "ro")
	}
	root := NewFUSERoot(view)
	if opt.WriteBuffer != nil {
		root.numbers.buffer.StopBackground()
		root.numbers.buffer = opt.WriteBuffer
		root.numbers.buffer.StartBackground(context.Background())
	}
	if opt.Context != nil {
		root.numbers.buffer.StartBackground(opt.Context)
	}
	mounted, err := fusefs.Mount(mountpoint, root, &fusefs.Options{
		MountOptions: fuse.MountOptions{FsName: "stqr", Name: "stqr", Debug: opt.Debug, AllowOther: opt.AllowOther, Options: options, MaxWrite: 1 << 20, MaxReadAhead: 1 << 20},
		EntryTimeout: &zero, AttrTimeout: &zero, NegativeTimeout: &zero, NullPermissions: true,
	})
	if err != nil {
		root.numbers.buffer.StopBackground()
		return nil, err
	}
	root.startInvalidations(mounted)
	return mounted, nil
}
func fsErrno(err error) syscall.Errno {
	if err == nil {
		return 0
	}
	var errno syscall.Errno
	if errors.As(err, &errno) {
		return errno
	}
	switch {
	case errors.Is(err, ErrNotFound):
		return syscall.ENOENT
	case errors.Is(err, ErrPrecondition):
		return syscall.EAGAIN
	case errors.Is(err, ErrFull):
		return syscall.ENOSPC
	case errors.Is(err, ErrWouldBlock):
		return syscall.EAGAIN
	case errors.Is(err, ErrUnauthorized):
		return syscall.EACCES
	case errors.Is(err, ErrRange):
		return syscall.EINVAL
	case errors.Is(err, ErrNotImplemented):
		return syscall.ENOSYS
	case errors.Is(err, context.Canceled):
		return syscall.EINTR
	case errors.Is(err, context.DeadlineExceeded):
		return syscall.ETIMEDOUT
	}
	return syscall.EIO
}
func fsMode(info FSInfo) uint32 {
	if info.Directory {
		return syscall.S_IFDIR | info.Mode
	}
	kind := uint32(syscall.S_IFREG)
	switch info.Kind {
	case FSSymlink:
		kind = syscall.S_IFLNK
	case FSFIFO:
		kind = syscall.S_IFIFO
	case FSSocket:
		kind = syscall.S_IFSOCK
	}
	return kind | info.Mode
}
func fillFSAttr(out *fuse.Attr, info FSInfo) {
	out.Mode = fsMode(info)
	out.Size = info.Size
	out.Owner = fuse.Owner{Uid: info.UID, Gid: info.GID}
	out.Mtime = info.MtimeNS / 1e9
	out.Mtimensec = uint32(info.MtimeNS % 1e9)
	out.Ctime = out.Mtime
	out.Ctimensec = out.Mtimensec
	out.Atime = info.AtimeNS / 1e9
	out.Atimensec = uint32(info.AtimeNS % 1e9)
	out.Ctime = info.CtimeNS / 1e9
	out.Ctimensec = uint32(info.CtimeNS % 1e9)
	out.Nlink = info.Nlink
	if out.Nlink == 0 && info.Kind == 0 && !info.Removed {
		out.Nlink = 1
	}
	out.Blksize = 4096
}
func (n *FSNode) child(ctx context.Context, info FSInfo, out *fuse.EntryOut) *fusefs.Inode {
	fillFSAttr(&out.Attr, info)
	identity := n.numbers.acquire(info.ID)
	child := n.NewInode(ctx, &FSNode{filesystem: n.filesystem, id: info.ID, numbers: n.numbers, identity: identity, coherent: n.coherent}, fusefs.StableAttr{Mode: fsMode(info) & syscall.S_IFMT, Ino: identity.ino})
	node := child.Operations().(*FSNode)
	n.numbers.mu.Lock()
	n.numbers.nodes[info.ID] = weak.Make(node)
	n.numbers.mu.Unlock()
	return child
}

// Callback-only users may construct a node without the mount's inode table.
func (n *FSNode) ioLock() *sync.RWMutex {
	if n.identity != nil {
		return &n.identity.ioMu
	}
	return &n.localMu
}

func (n *FSNode) ioState() *fsInodeNumbers {
	if n.numbers != nil {
		return n.numbers
	}
	n.ioOnce.Do(func() { n.localIO = &fsInodeNumbers{buffer: NewFileWriteBuffer(n.filesystem.WriteAt)} })
	return n.localIO
}

// The inode read lock excludes new buffered writes. Readers and pressure on
// other files can still publish existing bytes, so sample them before Stat.
func (n *FSNode) statWithPending(ctx context.Context, id ObjectID) (FSInfo, error) {
	end, stamp, pending := n.ioState().buffer.Pending(id)
	info, err := n.filesystem.Stat(ctx, id)
	if pending && err == nil {
		info.Size = max(info.Size, end)
		info.MtimeNS, info.CtimeNS = stamp, stamp
	}
	return info, err
}

func (n *FSNode) lookupInfo(ctx context.Context, name string) (FSInfo, error) {
	buffer := n.ioState().buffer
	before := buffer.published.Load()
	info, err := n.filesystem.Lookup(ctx, n.id, name)
	if err != nil || info.Directory {
		return info, err
	}
	end, stamp, pending := buffer.Pending(info.ID)
	if before != buffer.published.Load() {
		// The lookup may predate a flush that removed our buffered metadata.
		// The child is known now, so one ordered snapshot is sufficient.
		child := n.numbers.acquire(info.ID)
		child.ioMu.RLock()
		defer child.ioMu.RUnlock()
		info, err = n.statWithPending(ctx, info.ID)
		if err == nil && info.Removed {
			err = syscall.ENOENT
		}
		return info, err
	}
	if pending {
		info.Size = max(info.Size, end)
		info.MtimeNS, info.CtimeNS = stamp, stamp
	}
	return info, nil
}

func (n *FSNode) publish(ctx context.Context) error {
	n.ioLock().Lock()
	defer n.ioLock().Unlock()
	return n.ioState().buffer.Flush(ctx, n.id)
}
func (n *FSNode) prepareHandle(h *fsOpenFile) {
	h.mu.RLock()
	prepared := h.closed || h.buffer != nil
	h.mu.RUnlock()
	if prepared {
		return
	}
	h.mu.Lock()
	if !h.closed && h.buffer == nil {
		h.buffer = n.ioState().buffer
	}
	h.mu.Unlock()
}

func (n *FSNode) Getattr(ctx context.Context, fh fusefs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	if h, ok := fh.(*fsOpenFile); ok {
		n.prepareHandle(h)
	}
	release, errno := fsOpenOperation(fh)
	if errno != 0 {
		return errno
	}
	defer release()
	n.ioLock().RLock()
	defer n.ioLock().RUnlock()
	info, err := n.statWithPending(ctx, n.id)
	if err != nil {
		return fsErrno(err)
	}
	fillFSAttr(&out.Attr, info)
	return 0
}
func (n *FSNode) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	n.ioLock().RLock()
	defer n.ioLock().RUnlock()
	info, err := n.lookupInfo(ctx, name)
	if err != nil {
		return nil, fsErrno(err)
	}
	return n.child(ctx, info, out), 0
}
func (n *FSNode) Readdir(ctx context.Context) (fusefs.DirStream, syscall.Errno) {
	entries, err := n.filesystem.ReadDir(ctx, n.id)
	if err != nil {
		return nil, fsErrno(err)
	}
	list := make([]fuse.DirEntry, 0, len(entries))
	for _, entry := range entries {
		if entry.Kind >= FSRegular && entry.Kind <= FSSocket {
			list = append(list, fuse.DirEntry{Name: entry.Name, Mode: fsMode(FSInfo{Kind: entry.Kind, Directory: entry.Kind == FSDirectory})})
			continue
		}
		info, err := n.filesystem.Stat(ctx, entry.ID)
		if errors.Is(err, ErrNotFound) || errors.Is(err, syscall.ENOENT) {
			continue
		}
		if err != nil {
			return nil, fsErrno(err)
		}
		list = append(list, fuse.DirEntry{Name: entry.Name, Mode: fsMode(info)})
	}
	return fusefs.NewListDirStream(list), 0
}
func fsCaller(ctx context.Context) (uint32, uint32) {
	if c, ok := fuse.FromContext(ctx); ok {
		return c.Uid, c.Gid
	}
	return uint32(os.Getuid()), uint32(os.Getgid())
}

// Match VFS creation semantics, including group inheritance from setgid parents.
func (n *FSNode) creationOwner(ctx context.Context, mode uint32, directory bool) (uint32, uint32, uint32, error) {
	uid, gid := fsCaller(ctx)
	parent, err := n.filesystem.Stat(ctx, n.id)
	if err != nil {
		return 0, 0, 0, err
	}
	if parent.Mode&syscall.S_ISGID != 0 {
		gid = parent.GID
		if directory {
			mode |= syscall.S_ISGID
		}
	}
	return uid, gid, mode, nil
}
func (n *FSNode) Mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	uid, gid, mode, err := n.creationOwner(ctx, mode, true)
	if err != nil {
		return nil, fsErrno(err)
	}
	info, err := n.filesystem.Create(ctx, n.id, name, mode, uid, gid, true)
	if err != nil {
		return nil, fsErrno(err)
	}
	return n.child(ctx, info, out), 0
}
func (n *FSNode) Create(ctx context.Context, name string, flags, mode uint32, out *fuse.EntryOut) (*fusefs.Inode, fusefs.FileHandle, uint32, syscall.Errno) {
	uid, gid, mode, err := n.creationOwner(ctx, mode, false)
	if err != nil {
		return nil, nil, 0, fsErrno(err)
	}
	info, err := n.filesystem.Create(ctx, n.id, name, mode, uid, gid, false)
	if errors.Is(err, syscall.EEXIST) && flags&syscall.O_EXCL == 0 {
		info, err = n.lookupInfo(ctx, name)
		if err == nil && info.Directory {
			return nil, nil, 0, syscall.EISDIR
		}
		if err == nil && flags&syscall.O_TRUNC != 0 {
			child := n.numbers.acquire(info.ID)
			child.ioMu.Lock()
			err = n.ioState().buffer.Flush(ctx, info.ID)
			if err == nil {
				info, err = n.filesystem.Truncate(ctx, info.ID, 0)
			}
			child.ioMu.Unlock()
		}
	}
	if err != nil {
		return nil, nil, 0, fsErrno(err)
	}
	child := n.child(ctx, info, out)
	h := &fsOpenFile{sync: flags&(syscall.O_SYNC|syscall.O_DSYNC) != 0, writable: true, append: flags&syscall.O_APPEND != 0, identity: child.Operations().(*FSNode).identity}
	if err := fsRetainOpen(ctx, n.filesystem, info.ID, h); err != nil {
		return nil, nil, 0, fsErrno(err)
	}
	child.Operations().(*FSNode).prepareHandle(h)
	return child, h, fuse.FOPEN_DIRECT_IO, 0
}
func (n *FSNode) Open(ctx context.Context, flags uint32) (fusefs.FileHandle, uint32, syscall.Errno) {
	h := &fsOpenFile{sync: flags&(syscall.O_SYNC|syscall.O_DSYNC) != 0, writable: flags&(syscall.O_WRONLY|syscall.O_RDWR) != 0, append: flags&syscall.O_APPEND != 0, identity: n.identity}
	var info FSInfo
	var err error
	if f, ok := n.filesystem.(*Filesystem); ok {
		// Reuse the snapshot checked under the open/unlink interlock.
		h.token, info, err = f.retainInfo(ctx, n.id)
		h.id, h.view = n.id, f
	} else {
		info, err = n.filesystem.Stat(ctx, n.id)
		if err == nil && !info.Directory {
			err = fsRetainOpen(ctx, n.filesystem, n.id, h)
		}
	}
	if err != nil {
		return nil, 0, fsErrno(err)
	}
	opened := false
	defer func() {
		if !opened {
			_ = h.Release(ctx)
		}
	}()
	if info.Directory {
		return nil, 0, syscall.EISDIR
	}
	if flags&(syscall.O_WRONLY|syscall.O_RDWR|syscall.O_TRUNC) != 0 {
		if err = n.filesystem.PrepareWrite(ctx, n.id); err != nil {
			return nil, 0, fsErrno(err)
		}
	}
	if flags&syscall.O_TRUNC != 0 {
		n.ioLock().Lock()
		err = n.ioState().buffer.Flush(ctx, n.id)
		if err == nil {
			_, err = n.filesystem.Truncate(ctx, n.id, 0)
		}
		n.ioLock().Unlock()
		if err != nil {
			return nil, 0, fsErrno(err)
		}
	}
	openFlags := uint32(0) // normal readonly opens allow mmap (e.g. PHP streams)
	if flags&(syscall.O_WRONLY|syscall.O_RDWR) != 0 {
		openFlags = fuse.FOPEN_DIRECT_IO
	}
	if openFlags == 0 && n.coherent != nil && n.coherent.Load() {
		if source, ok := n.filesystem.(interface {
			subscribed(ObjectID, SnapshotProof) bool
		}); ok && source.subscribed(n.id, info.Proof) {
			proof := info.Proof
			previous := n.openedProof.Swap(&proof)
			if previous != nil && *previous == proof {
				openFlags = fuse.FOPEN_KEEP_CACHE
			}
		}
	}
	n.prepareHandle(h)
	opened = true
	return h, openFlags, 0
}
func (n *FSNode) Read(ctx context.Context, fh fusefs.FileHandle, dst []byte, offset int64) (fuse.ReadResult, syscall.Errno) {
	if h, ok := fh.(*fsOpenFile); ok {
		n.prepareHandle(h)
	}
	release, errno := fsOpenOperation(fh)
	if errno != 0 {
		return nil, errno
	}
	defer release()
	n.ioLock().RLock()
	defer n.ioLock().RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, fsErrno(err)
	}
	if n.ioState().buffer.ReadLocal(n.id, dst, offset) {
		return fuse.ReadResultData(dst), 0
	}
	if err := n.ioState().buffer.Flush(ctx, n.id); err != nil {
		return nil, fsErrno(err)
	}
	count, err := n.filesystem.ReadAt(ctx, n.id, dst, offset)
	if errors.Is(err, io.EOF) {
		err = nil
	}
	if err != nil {
		return nil, fsErrno(err)
	}
	return fuse.ReadResultData(dst[:count]), 0
}
func (n *FSNode) Write(ctx context.Context, fh fusefs.FileHandle, data []byte, offset int64) (uint32, syscall.Errno) {
	if h, ok := fh.(*fsOpenFile); ok {
		n.prepareHandle(h)
	}
	release, errno := fsOpenOperation(fh)
	if errno != 0 {
		return 0, errno
	}
	defer release()
	n.ioLock().Lock()
	if err := n.filesystem.CheckWrite(ctx, n.id); err != nil {
		n.ioLock().Unlock()
		return 0, fsErrno(err)
	}
	var count int
	var err error
	h, _ := fh.(*fsOpenFile)
	if h != nil && h.append {
		err = n.ioState().buffer.Flush(ctx, n.id)
		if err == nil {
			count, err = n.filesystem.Append(ctx, n.id, data)
		}
	} else {
		count, err = n.ioState().buffer.Write(ctx, n.id, data, offset)
		if count > 0 && err != nil && (h == nil || !h.sync) {
			// The prefix remains owned by the buffer even if publication at
			// the capacity boundary failed. Report it as a short write.
			n.ioLock().Unlock()
			return uint32(count), 0
		}
	}
	if err == nil && h != nil && h.sync {
		err = n.ioState().buffer.Flush(ctx, n.id)
	}
	n.ioLock().Unlock()
	if err == nil && h != nil && h.sync {
		err = n.filesystem.Sync(ctx, n.id)
	}
	return uint32(count), fsErrno(err)
}
func (n *FSNode) Fsync(ctx context.Context, fh fusefs.FileHandle, flags uint32) syscall.Errno {
	if h, ok := fh.(*fsOpenFile); ok {
		n.prepareHandle(h)
	}
	release, errno := fsOpenOperation(fh)
	if errno != 0 {
		return errno
	}
	defer release()
	if err := n.publish(ctx); err != nil {
		return fsErrno(err)
	}
	return fsErrno(n.filesystem.Sync(ctx, n.id))
}

// FUSE FLUSH also runs on ordinary close; it is not a durability barrier.
func (n *FSNode) Flush(ctx context.Context, fh fusefs.FileHandle) syscall.Errno {
	if h, ok := fh.(*fsOpenFile); ok {
		n.prepareHandle(h)
	}
	release, errno := fsOpenOperation(fh)
	if errno != 0 {
		return errno
	}
	defer release()
	return fsErrno(n.ioState().buffer.TakeError(n.id))
}
func (n *FSNode) Unlink(ctx context.Context, name string) syscall.Errno {
	return fsErrno(n.filesystem.Unlink(ctx, n.id, name))
}
func (n *FSNode) Rmdir(ctx context.Context, name string) syscall.Errno {
	return fsErrno(n.filesystem.Rmdir(ctx, n.id, name))
}
func (n *FSNode) Rename(ctx context.Context, name string, newParent fusefs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	other, ok := newParent.(*FSNode)
	if !ok || other.numbers != n.numbers {
		return syscall.EXDEV
	}
	return fsErrno(n.filesystem.RenameWithFlags(ctx, n.id, name, other.id, newName, flags))
}
func (n *FSNode) Setattr(ctx context.Context, fh fusefs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	if h, ok := fh.(*fsOpenFile); ok {
		n.prepareHandle(h)
	}
	release, errno := fsOpenOperation(fh)
	if errno != 0 {
		return errno
	}
	defer release()
	n.ioLock().Lock()
	defer n.ioLock().Unlock()
	if err := n.ioState().buffer.Flush(ctx, n.id); err != nil {
		return fsErrno(err)
	}
	a := FSAttributes{}
	if x, ok := in.GetATime(); ok {
		if x.UnixNano() < 0 {
			return syscall.EINVAL
		}
		v := uint64(x.UnixNano())
		a.AtimeNS = &v
	}
	if x, ok := in.GetSize(); ok {
		a.Size = &x
	}
	if x, ok := in.GetMode(); ok {
		a.Mode = &x
	}
	if x, ok := in.GetUID(); ok {
		a.UID = &x
	}
	if x, ok := in.GetGID(); ok {
		a.GID = &x
	}
	if x, ok := in.GetMTime(); ok {
		if x.UnixNano() < 0 {
			return syscall.EINVAL
		}
		v := uint64(x.UnixNano())
		a.MtimeNS = &v
	}
	info, err := n.filesystem.SetAttributes(ctx, n.id, a)
	if err != nil {
		return fsErrno(err)
	}
	fillFSAttr(&out.Attr, info)
	return 0
}

var (
	_ fusefs.NodeLookuper  = (*FSNode)(nil)
	_ fusefs.NodeReaddirer = (*FSNode)(nil)
	_ fusefs.NodeGetattrer = (*FSNode)(nil)
	_ fusefs.NodeSetattrer = (*FSNode)(nil)
	_ fusefs.NodeCreater   = (*FSNode)(nil)
	_ fusefs.NodeMkdirer   = (*FSNode)(nil)
	_ fusefs.NodeOpener    = (*FSNode)(nil)
	_ fusefs.NodeReader    = (*FSNode)(nil)
	_ fusefs.NodeWriter    = (*FSNode)(nil)
	_ fusefs.NodeFsyncer   = (*FSNode)(nil)
	_ fusefs.NodeRenamer   = (*FSNode)(nil)
	_ fusefs.NodeUnlinker  = (*FSNode)(nil)
	_ fusefs.NodeRmdirer   = (*FSNode)(nil)
)

// Invalidation must not block the WebSocket reader: kernel notification can
// wait for a page currently being read by another FUSE request. Coalesce bursts
// in a bounded queue and conservatively invalidate all live nodes on overflow.
func (n *FSNode) startInvalidations(server *fuse.Server) {
	source, ok := n.filesystem.(interface {
		watchChanges(func(ObjectID)) (func(), bool)
	})
	if !ok {
		return
	}
	changes := make(chan ObjectID, 128)
	wake := make(chan struct{}, 1)
	done := make(chan struct{})
	var all atomic.Bool
	stop, enabled := source.watchChanges(func(id ObjectID) {
		select {
		case changes <- id:
		default:
			all.Store(true)
		}
		select {
		case wake <- struct{}{}:
		default:
		}
	})
	if !enabled {
		stop()
		return
	}
	n.coherent.Store(true)
	table := n.numbers
	go func() { server.Wait(); stop(); close(done) }()
	go func() {
		for {
			select {
			case <-done:
				return
			case <-wake:
			}
			ids := map[ObjectID]bool{}
		drain:
			for {
				select {
				case id := <-changes:
					ids[id] = true
				default:
					break drain
				}
			}
			invalidateAll := all.Swap(false) || ids[FilesystemRootID()]
			var nodes []*FSNode
			table.mu.Lock()
			for id, p := range table.nodes {
				node := p.Value()
				if node == nil {
					delete(table.nodes, id)
				} else if invalidateAll || ids[id] {
					nodes = append(nodes, node)
				}
			}
			table.mu.Unlock()
			for _, node := range nodes {
				node.openedProof.Store(nil)
				node.NotifyContent(0, 0)
				for name := range node.Children() {
					node.NotifyEntry(name)
				}
			}
		}
	}()
}

// Publish drains the mount's accepted local writes and deferred inode releases.
// Shutdown callers stop scheduling first and provide a live drain context, then
// perform their connection's durability fence before closing the connection.
func (n *FSNode) Publish(ctx context.Context) error { return n.ioState().buffer.FlushAll(ctx) }

func (n *FSNode) StopWriteback() { n.ioState().buffer.StopBackground() }
