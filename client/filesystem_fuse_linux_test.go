// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"
	"golang.org/x/sys/unix"
)

// Opt in on a host with /dev/fuse and fusermount. Unlike the callback tests,
// this exercises kernel path lookup, file descriptors and syscall dispatch.
func TestFilesystemKernelMount(t *testing.T) {
	if os.Getenv("STQR_TEST_FUSE") != "1" {
		t.Skip("set STQR_TEST_FUSE=1 to exercise a real kernel mount")
	}
	filesystem, err := OpenFilesystem(context.Background(), NewMemoryFilesystemStore(), FSOptions{Create: true, UID: uint32(os.Getuid()), GID: uint32(os.Getgid())})
	if err != nil {
		t.Fatal(err)
	}
	mountpoint := t.TempDir()
	mounted, err := filesystem.Mount(mountpoint, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mounted.Unmount(); err != nil {
			t.Error(err)
			return
		}
		mounted.Wait()
	})
	path := filepath.Join(mountpoint, "hello")
	fh, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { fh.Close() })
	if _, err = fh.Write([]byte("hello")); err != nil {
		t.Fatal(err)
	}
	if err = fh.Sync(); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "hello" {
		t.Fatalf("read: %q, %v", got, err)
	}
	renamed := filepath.Join(mountpoint, "renamed")
	if err = os.Rename(path, renamed); err != nil {
		t.Fatal(err)
	}
	if err = os.Remove(renamed); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 5)
	if _, err = fh.ReadAt(buf, 0); err != nil || string(buf) != "hello" {
		t.Fatalf("unlinked descriptor: %q, %v", buf, err)
	}
	if _, err = os.Stat(renamed); !os.IsNotExist(err) {
		t.Fatalf("removed name still accessible: %v", err)
	}
	a, b := filepath.Join(mountpoint, "a"), filepath.Join(mountpoint, "b")
	for _, dir := range []string{a, b} {
		if err = os.Mkdir(dir, 0755); err != nil {
			t.Fatal(err)
		}
	}
	source, target := filepath.Join(a, "new"), filepath.Join(b, "existing")
	if err = os.WriteFile(source, []byte("new-data"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(target, []byte("old-data"), 0600); err != nil {
		t.Fatal(err)
	}
	old, err := os.Open(target)
	if err != nil {
		t.Fatal(err)
	}
	defer old.Close()
	if err = unix.Renameat2(unix.AT_FDCWD, source, unix.AT_FDCWD, target, unix.RENAME_NOREPLACE); err != unix.EEXIST {
		t.Fatal("NOREPLACE", err)
	}
	if err = os.Rename(source, target); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(target); err != nil || string(got) != "new-data" {
		t.Fatal(string(got), err)
	}
	buf = make([]byte, 8)
	if _, err = old.ReadAt(buf, 0); err != nil || string(buf) != "old-data" {
		t.Fatal("open replaced file", string(buf), err)
	}
	if err = os.WriteFile(source, []byte("exchange"), 0600); err != nil {
		t.Fatal(err)
	}
	if err = unix.Renameat2(unix.AT_FDCWD, source, unix.AT_FDCWD, target, unix.RENAME_EXCHANGE); err != nil {
		t.Fatal("EXCHANGE", err)
	}
	if got, err := os.ReadFile(source); err != nil || string(got) != "new-data" {
		t.Fatal(string(got), err)
	}
	if got, err := os.ReadFile(target); err != nil || string(got) != "exchange" {
		t.Fatal(string(got), err)
	}
	moved := filepath.Join(a, "moved")
	if err = os.Rename(b, moved); err != nil {
		t.Fatal("move directory", err)
	}
	if err = os.Remove(moved); !errors.Is(err, syscall.ENOTEMPTY) {
		t.Fatal("nonempty rmdir", err)
	}
	if err = os.RemoveAll(a); err != nil {
		t.Fatal("recursive remove", err)
	}
	if _, err = os.Stat(a); !os.IsNotExist(err) {
		t.Fatal(err)
	}
}

func TestFilesystemInodeIdentityCleanup(t *testing.T) {
	f, _ := newTestFS(t)
	root := f.FUSERoot()
	table := root.numbers
	liveID := ObjectID{1}
	live := table.acquire(liveID)
	for i := 0; i < 1000; i++ {
		id := ObjectID{2, byte(i), byte(i >> 8)}
		table.acquire(id)
	}
	runtime.GC()
	deadline := time.Now().Add(3 * time.Second)
	for {
		table.mu.Lock()
		for id, entry := range table.ids {
			if entry.Value() == nil {
				delete(table.ids, id)
			}
		}
		count := len(table.ids)
		table.mu.Unlock()
		if count <= 2 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("dead identities retained: %d", count)
		}
		runtime.GC()
		runtime.Gosched()
	}
	if again := table.acquire(liveID); again != live {
		t.Fatal("live inode identity changed")
	}
	runtime.KeepAlive(live)
	runtime.KeepAlive(root)
}

func TestOverlayReadonlyAppendFlagDoesNotCopyUp(t *testing.T) {
	ctx := context.Background()
	_, o, guard, upper, _, _ := overlayFixture(t, nil)
	root := newCallbackFUSERoot(t, o)
	fusefs.NewNodeFS(root, &fusefs.Options{NullPermissions: true})
	var entry fuse.EntryOut
	child, errno := root.Lookup(ctx, "conf.json", &entry)
	if errno != 0 {
		t.Fatal(errno)
	}
	before := len(upper.objects)
	if _, _, errno = child.Operations().(*FSNode).Open(ctx, syscall.O_RDONLY|syscall.O_APPEND); errno != 0 {
		t.Fatal(errno)
	}
	if len(upper.objects) != before || guard.writes != 0 {
		t.Fatal("readonly open caused copy-up")
	}
}

// Exercise the real FUSE callbacks/bridge without mounting or requiring root,
// fusermount, or /dev/fuse. Core tests separately cover independent mounts.
func TestFilesystemFUSECallbacks(t *testing.T) {
	ctx := context.Background()
	filesystem, _ := newTestFS(t)
	root := filesystem.FUSERoot()
	fusefs.NewNodeFS(root, &fusefs.Options{NullPermissions: true})
	var entry fuse.EntryOut
	child, handle, flags, errno := root.Create(ctx, "hello", syscall.O_RDWR, 0644, &entry)
	if errno != 0 || flags&fuse.FOPEN_DIRECT_IO == 0 || entry.Mode&syscall.S_IFMT != syscall.S_IFREG {
		t.Fatalf("create %v %d %+v", errno, flags, entry)
	}
	node := child.Operations().(*FSNode)
	if n, errno := node.Write(ctx, handle, []byte("hello"), 0); errno != 0 || n != 5 {
		t.Fatalf("write %d %v", n, errno)
	}
	appendHandle, _, errno := node.Open(ctx, syscall.O_WRONLY|syscall.O_APPEND)
	if errno != 0 {
		t.Fatal(errno)
	}
	if n, errno := node.Write(ctx, appendHandle, []byte("!"), 0); errno != 0 || n != 1 {
		t.Fatalf("append %d %v", n, errno)
	}
	result, errno := node.Read(ctx, handle, make([]byte, 32), 0)
	if errno != 0 {
		t.Fatal(errno)
	}
	data, status := result.Bytes(make([]byte, 32))
	if status != fuse.OK || !bytes.Equal(data, []byte("hello!")) {
		t.Fatalf("read %q %v", data, status)
	}
	result.Done()
	again, errno := root.Lookup(ctx, "hello", &entry)
	if errno != 0 || again.StableAttr() != child.StableAttr() {
		t.Fatalf("lookup changed inode identity %v", errno)
	}
	stream, errno := root.Readdir(ctx)
	if errno != 0 {
		t.Fatal(errno)
	}
	if !stream.HasNext() {
		t.Fatal("empty readdir")
	}
	dirent, errno := stream.Next()
	stream.Close()
	if errno != 0 || dirent.Name != "hello" {
		t.Fatal(dirent, errno)
	}
	in := fuse.SetAttrIn{}
	in.Valid = fuse.FATTR_SIZE | fuse.FATTR_MODE
	in.Size = 2
	in.Mode = 0600
	var attr fuse.AttrOut
	if errno = node.Setattr(ctx, handle, &in, &attr); errno != 0 || attr.Size != 2 || attr.Mode&0777 != 0600 {
		t.Fatal(attr, errno)
	}
	if errno = node.Fsync(ctx, handle, 0); errno != 0 {
		t.Fatal(errno)
	}
	if errno = root.Rename(ctx, "hello", root, "renamed", 0); errno != 0 {
		t.Fatal(errno)
	}
	if errno = root.Unlink(ctx, "renamed"); errno != 0 {
		t.Fatal(errno)
	}
	if errno = node.Getattr(ctx, handle, &attr); errno != 0 || attr.Size != 2 {
		t.Fatalf("unlinked open handle %v", errno)
	}
	if _, errno = root.Mkdir(ctx, "dir", 0755, &entry); errno != 0 {
		t.Fatal(errno)
	}
	if errno = root.Unlink(ctx, "dir"); errno != syscall.EISDIR {
		t.Fatal(errno)
	}
	if errno = root.Rmdir(ctx, "dir"); errno != 0 {
		t.Fatal(errno)
	}
	if _, errno = root.Lookup(ctx, "dir", &entry); errno != syscall.ENOENT {
		t.Fatal(errno)
	}
	if _, errno = root.Lookup(ctx, "missing", &entry); errno != syscall.ENOENT {
		t.Fatal(errno)
	}
}

func TestTicket32FUSEReleaseReclaimsOnlyAfterLastHandle(t *testing.T) {
	ctx := context.Background()
	filesystem, store := newTestFS(t)
	root := filesystem.FUSERoot()
	fusefs.NewNodeFS(root, &fusefs.Options{NullPermissions: true})
	var out fuse.EntryOut
	inode, handle, _, errno := root.Create(ctx, "held", syscall.O_RDWR, 0600, &out)
	if errno != 0 {
		t.Fatal(errno)
	}
	node := inode.Operations().(*FSNode)
	if _, errno = node.Write(ctx, handle, []byte("open data"), 0); errno != 0 {
		t.Fatal(errno)
	}
	if errno = root.Unlink(ctx, "held"); errno != 0 {
		t.Fatal(errno)
	}
	if _, errno = node.Read(ctx, handle, make([]byte, 9), 0); errno != 0 {
		t.Fatal(errno)
	}
	if errno = handle.(fusefs.FileReleaser).Release(ctx); errno != 0 {
		t.Fatal(errno)
	}
	if err := root.Publish(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Get(ctx, node.id); !errors.Is(err, ErrNotFound) {
		t.Fatal("published FUSE last close retained inode", err)
	}
	if _, errno = node.Read(ctx, handle, make([]byte, 1), 0); errno != syscall.EBADF {
		t.Fatal("released handle still readable", errno)
	}
	dirInfo := testDirectory(t, filesystem, FilesystemRootID(), "directory")
	dirInode, errno := root.Lookup(ctx, "directory", &out)
	if errno != 0 {
		t.Fatal(errno)
	}
	dir := dirInode.Operations().(*FSNode)
	dirHandle, _, errno := dir.OpendirHandle(ctx, 0)
	if errno != 0 {
		t.Fatal(errno)
	}
	if errno = root.Rmdir(ctx, "directory"); errno != 0 {
		t.Fatal(errno)
	}
	if _, _, err := store.Get(ctx, dirInfo.ID); err != nil {
		t.Fatal("open directory reclaimed", err)
	}
	dirHandle.(fusefs.FileReleasedirer).Releasedir(ctx, 0)
	if err := root.Publish(ctx); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Get(ctx, dirInfo.ID); !errors.Is(err, ErrNotFound) {
		t.Fatal("directory release retained inode", err)
	}
}

// Exercise cached readonly descriptors and mmap alongside a staged direct-I/O
// writer. Kernel invalidation must force these readers through Read, which
// publishes the exact pending byte range before fetching its contents.
func TestFilesystemFUSEBufferedKernelReads(t *testing.T) {
	if os.Getenv("STQR_TEST_FUSE") != "1" {
		t.Skip("set STQR_TEST_FUSE=1 to exercise a real kernel mount")
	}
	// go-fuse documents that faults in self-served mmap memory can deadlock
	// the Go runtime. Keep the cached fd and mapping in a separate process.
	// Start it before mounting/opening FUSE files: fork/exec fd remapping can
	// otherwise implicitly close a FUSE fd and deadlock on its FLUSH request.
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	readerProcess := exec.Command(executable, "-test.run=^TestFilesystemFUSEBufferedReaderProcess$")
	readerProcess.Env = append(os.Environ(), "STQR_FUSE_BUFFERED_READER=1")
	readerProcess.Stderr = os.Stderr
	requests, err := readerProcess.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer requests.Close()
	responses, err := readerProcess.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	defer responses.Close()
	if err := readerProcess.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if readerProcess.ProcessState == nil {
			readerProcess.Process.Kill()
			readerProcess.Wait()
		}
	}()
	encoder, decoder := json.NewEncoder(requests), json.NewDecoder(responses)
	checkReader := func(request fuseBufferedReaderRequest) {
		t.Helper()
		if err := encoder.Encode(request); err != nil {
			t.Fatal("reader request", err)
		}
		var result string
		if err := decoder.Decode(&result); err != nil {
			t.Fatal("reader response", err)
		}
		if result != "ok" {
			t.Fatal(result)
		}
	}
	ctx := context.Background()
	filesystem, err := OpenFilesystem(ctx, NewMemoryFilesystemStore(), FSOptions{Create: true, UID: uint32(os.Getuid()), GID: uint32(os.Getgid())})
	if err != nil {
		t.Fatal(err)
	}
	mountpoint := t.TempDir()
	mounted, err := filesystem.Mount(mountpoint, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := mounted.Unmount(); err != nil {
			t.Error(err)
		}
		mounted.Wait()
	})
	path := filepath.Join(mountpoint, "buffered-read")
	writer, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if _, err = writer.Write(bytes.Repeat([]byte("a"), 4096)); err != nil {
		t.Fatal(err)
	}
	if err = writer.Sync(); err != nil {
		t.Fatal(err)
	}
	checkReader(fuseBufferedReaderRequest{Path: path, View: "open", Want: "aaaaaaaa"})
	if _, err = writer.WriteAt([]byte("buffered"), 0); err != nil {
		t.Fatal(err)
	}
	checkReader(fuseBufferedReaderRequest{View: "fd", Want: "buffered"})
	if _, err = writer.WriteAt([]byte("mapped!!"), 0); err != nil {
		t.Fatal(err)
	}
	checkReader(fuseBufferedReaderRequest{View: "mmap", Want: "mapped!!"})
	// Leave the final write pending: ordinary close must publish without fsync.
	if _, err = writer.WriteAt([]byte("close!!!"), 0); err != nil {
		t.Fatal(err)
	}
	if err = writer.Close(); err != nil {
		t.Fatal(err)
	}
	checkReader(fuseBufferedReaderRequest{View: "fd", Want: "close!!!"})
	checkReader(fuseBufferedReaderRequest{View: "close"})
	if err := readerProcess.Wait(); err != nil {
		t.Fatal("reader process", err)
	}
}

// The helper retains the same readonly descriptor and shared mapping across all
// parent writes. No filesystem operation is served by this process.
type fuseBufferedReaderRequest struct {
	Path, View, Want string
}

func TestFilesystemFUSEBufferedReaderProcess(t *testing.T) {
	if os.Getenv("STQR_FUSE_BUFFERED_READER") != "1" {
		return
	}
	decoder, encoder := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	var reader *os.File
	var mapping []byte
	defer func() {
		if mapping != nil {
			unix.Munmap(mapping)
		}
		if reader != nil {
			reader.Close()
		}
	}()
	for {
		var request fuseBufferedReaderRequest
		if err := decoder.Decode(&request); err != nil {
			t.Fatal(err)
		}
		if request.View == "close" {
			if err := unix.Munmap(mapping); err != nil {
				t.Fatal(err)
			}
			mapping = nil
			if err := reader.Close(); err != nil {
				t.Fatal(err)
			}
			reader = nil
			if err := encoder.Encode("ok"); err != nil {
				t.Fatal(err)
			}
			return
		}
		if request.View == "open" {
			var err error
			reader, err = os.Open(request.Path)
			if err != nil {
				t.Fatal(err)
			}
			mapping, err = unix.Mmap(int(reader.Fd()), 0, 4096, unix.PROT_READ, unix.MAP_SHARED)
			if err != nil {
				t.Fatal(err)
			}
		}
		if request.View == "open" || request.View == "fd" {
			buf := make([]byte, len(request.Want))
			if _, err := reader.ReadAt(buf, 0); err != nil || string(buf) != request.Want {
				t.Fatalf("cached descriptor: got %q, want %q, error %v", buf, request.Want, err)
			}
		}
		if request.View == "open" || request.View == "mmap" {
			if got := string(mapping[:len(request.Want)]); got != request.Want {
				t.Fatalf("cached mapping: got %q, want %q", got, request.Want)
			}
		}
		if err := encoder.Encode("ok"); err != nil {
			t.Fatal(err)
		}
	}
}

type fuseBufferedTestView struct {
	*Filesystem
	writes, syncs, releases int
	fail                    bool
}

func (v *fuseBufferedTestView) WriteAt(ctx context.Context, id ObjectID, p []byte, off int64) (int, error) {
	v.writes++
	if v.fail {
		return 0, syscall.EIO
	}
	return v.Filesystem.WriteAt(ctx, id, p, off)
}
func (v *fuseBufferedTestView) Sync(ctx context.Context, id ObjectID) error {
	v.syncs++
	return v.Filesystem.Sync(ctx, id)
}
func (v *fuseBufferedTestView) Release(ctx context.Context, id ObjectID, token RequestID) error {
	v.releases++
	return v.Filesystem.Release(ctx, id, token)
}
func TestFilesystemFUSEBufferedWritesAndFailedClose(t *testing.T) {
	ctx := context.Background()
	filesystem, store := newTestFS(t)
	view := &fuseBufferedTestView{Filesystem: filesystem}
	root := newCallbackFUSERoot(t, view)
	fusefs.NewNodeFS(root, &fusefs.Options{NullPermissions: true})
	var entry fuse.EntryOut
	inode, h, _, errno := root.Create(ctx, "buffered", syscall.O_RDWR, 0600, &entry)
	if errno != 0 {
		t.Fatal(errno)
	}
	node := inode.Operations().(*FSNode)
	for i := 0; i < 16; i++ {
		if n, errno := node.Write(ctx, h, []byte("data"), int64(i*4)); n != 4 || errno != 0 {
			t.Fatal(n, errno)
		}
	}
	var attr fuse.AttrOut
	if errno = node.Getattr(ctx, h, &attr); errno != 0 || attr.Size != 64 {
		t.Fatal(attr, errno)
	}
	if _, errno = root.Lookup(ctx, "buffered", &entry); errno != 0 || entry.Size != 64 {
		t.Fatal(entry, errno)
	}
	if view.writes != 0 || view.syncs != 0 {
		t.Fatal("write or getattr published eagerly", view.writes, view.syncs)
	}
	if info, err := filesystem.Stat(ctx, node.id); err != nil || info.Size != 0 {
		t.Fatal("underlying inode changed before publication", info, err)
	}
	// A direct close callback must retain both the retry bytes and open pin on
	// publication failure, even if unlink has already removed its namespace.
	if errno = root.Unlink(ctx, "buffered"); errno != 0 {
		t.Fatal(errno)
	}
	view.fail = true
	if errno = h.(*fsOpenFile).Release(ctx); errno != 0 {
		t.Fatal(errno)
	}
	if view.releases != 0 || !h.(*fsOpenFile).closed {
		t.Fatal("failed close dropped its pin")
	}
	if _, _, err := store.Get(ctx, node.id); err != nil {
		t.Fatal("failed close reclaimed inode", err)
	}
	if end, _, ok := root.numbers.buffer.Pending(node.id); !ok || end != 64 {
		t.Fatal(end, ok)
	}
	if err := root.numbers.buffer.FlushAll(ctx); !errors.Is(err, syscall.EIO) {
		t.Fatal("queued close failure was hidden", err)
	}
	view.fail = false
	if err := root.numbers.buffer.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	if view.releases != 1 || view.syncs != 0 {
		t.Fatal("ordinary close durability/reference contract", view.releases, view.syncs)
	}
	if _, _, err := store.Get(ctx, node.id); !errors.Is(err, ErrNotFound) {
		t.Fatal("last successful release did not reclaim", err)
	}
	if _, _, ok := root.numbers.buffer.Pending(node.id); ok {
		t.Fatal("successful close retained bytes")
	}
}
func TestFilesystemFUSEBufferedMetadataAppendAndFsync(t *testing.T) {
	ctx := context.Background()
	filesystem, _ := newTestFS(t)
	view := &fuseBufferedTestView{Filesystem: filesystem}
	root := newCallbackFUSERoot(t, view)
	fusefs.NewNodeFS(root, &fusefs.Options{NullPermissions: true})
	var entry fuse.EntryOut
	inode, h, _, errno := root.Create(ctx, "ordered", syscall.O_RDWR, 0600, &entry)
	if errno != 0 {
		t.Fatal(errno)
	}
	node := inode.Operations().(*FSNode)
	defer h.(*fsOpenFile).Release(ctx)
	if _, errno = node.Write(ctx, h, []byte("hello"), 0); errno != 0 {
		t.Fatal(errno)
	}
	appendHandle, _, errno := node.Open(ctx, syscall.O_WRONLY|syscall.O_APPEND)
	if errno != 0 {
		t.Fatal(errno)
	}
	defer appendHandle.(*fsOpenFile).Release(ctx)
	if _, errno = node.Write(ctx, appendHandle, []byte("!"), 0); errno != 0 {
		t.Fatal(errno)
	}
	data := make([]byte, 6)
	if n, err := filesystem.ReadAt(ctx, node.id, data, 0); n != 6 || err != nil || string(data) != "hello!" {
		t.Fatal(n, string(data), err)
	}
	if _, errno = node.Write(ctx, h, []byte("timestamp"), 0); errno != 0 {
		t.Fatal(errno)
	}
	in := fuse.SetAttrIn{}
	in.Valid = fuse.FATTR_MTIME
	in.Mtime = 1234567890
	var attr fuse.AttrOut
	if errno = node.Setattr(ctx, h, &in, &attr); errno != 0 || attr.Mtime != 1234567890 {
		t.Fatal(attr, errno)
	}
	if view.syncs != 0 {
		t.Fatal("metadata introduced durability fence", view.syncs)
	}
	if _, errno = node.Write(ctx, h, []byte("new"), 0); errno != 0 {
		t.Fatal(errno)
	}
	view.fail = true
	if errno = node.Fsync(ctx, h, 0); errno != syscall.EIO || view.syncs != 0 {
		t.Fatal("failed publication incorrectly synced", errno, view.syncs)
	}
	view.fail = false
	if errno = node.Fsync(ctx, h, 0); errno != 0 || view.syncs != 1 {
		t.Fatal(errno, view.syncs)
	}
}

func TestFilesystemFUSEOSyncCapacityFailure(t *testing.T) {
	ctx := context.Background()
	filesystem, _ := newTestFS(t)
	view := &fuseBufferedTestView{Filesystem: filesystem}
	root := newCallbackFUSERoot(t, view)
	fusefs.NewNodeFS(root, &fusefs.Options{NullPermissions: true})
	var entry fuse.EntryOut
	inode, h, _, errno := root.Create(ctx, "sync-capacity", syscall.O_RDWR|syscall.O_SYNC, 0600, &entry)
	if errno != 0 {
		t.Fatal(errno)
	}
	node := inode.Operations().(*FSNode)
	view.fail = true
	count, errno := node.Write(ctx, h, make([]byte, fileWriteBufferLimit+1), 0)
	if errno != syscall.EIO || count != fileWriteBufferLimit || view.syncs != 0 {
		t.Fatal("O_SYNC must report failed acceptance, not a successful staged prefix", count, errno, view.syncs)
	}
	if end, _, ok := root.numbers.buffer.Pending(node.id); !ok || end != fileWriteBufferLimit {
		t.Fatal(end, ok)
	}
	view.fail = false
	if errno = node.Fsync(ctx, h, 0); errno != 0 || view.syncs != 1 {
		t.Fatal(errno, view.syncs)
	}
	if errno = h.(*fsOpenFile).Release(ctx); errno != 0 {
		t.Fatal(errno)
	}
}

func TestFilesystemFUSEBuffersSeveralBlocksBeforePublication(t *testing.T) {
	ctx := context.Background()
	filesystem, _ := newTestFS(t)
	view := &fuseBufferedTestView{Filesystem: filesystem}
	root := newCallbackFUSERoot(t, view)
	fusefs.NewNodeFS(root, &fusefs.Options{NullPermissions: true})
	var entry fuse.EntryOut
	inode, h, _, errno := root.Create(ctx, "pipeline", syscall.O_RDWR, 0600, &entry)
	if errno != 0 {
		t.Fatal(errno)
	}
	node := inode.Operations().(*FSNode)
	for i := 0; i < 2; i++ {
		if n, e := node.Write(ctx, h, bytes.Repeat([]byte{byte(i + 1)}, FSObjectSize), int64(i*FSObjectSize)); e != 0 || n != FSObjectSize {
			t.Fatal(n, e)
		}
	}
	if view.writes != 0 || view.syncs != 0 {
		t.Fatal("FUSE waited for a prior block publication", view.writes, view.syncs)
	}
	if errno = node.Flush(ctx, h); errno != 0 {
		t.Fatal(errno)
	}
	if view.writes != 0 || view.syncs != 0 {
		t.Fatal("ordinary flush waited for publication", view.writes, view.syncs)
	}
	if err := root.numbers.buffer.FlushAll(ctx); err != nil {
		t.Fatal(err)
	}
	if view.writes != 1 || view.syncs != 0 {
		t.Fatal("publication did not coalesce blocks", view.writes, view.syncs)
	}
	if errno = h.(*fsOpenFile).Release(ctx); errno != 0 {
		t.Fatal(errno)
	}
}

type countingDirectoryView struct {
	FilesystemView
	entries []FSEntry
	calls   int
}

func (v *countingDirectoryView) Stat(ctx context.Context, id ObjectID) (FSInfo, error) {
	v.calls++
	return v.FilesystemView.Stat(ctx, id)
}
func (v *countingDirectoryView) ReadDir(context.Context, ObjectID) ([]FSEntry, error) {
	return v.entries, nil
}

func TestDirectoryTypeHints(t *testing.T) {
	ctx := context.Background()
	f, _ := newTestFS(t)
	root := FilesystemRootID()
	file, err := f.Create(ctx, root, "file", 0600, 0, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = f.Create(ctx, root, "dir", 0700, 0, 0, true); err != nil {
		t.Fatal(err)
	}
	if _, err = f.Link(ctx, root, "alias", file.ID); err != nil {
		t.Fatal(err)
	}
	if _, err = f.Symlink(ctx, root, "link", "file", 0, 0); err != nil {
		t.Fatal(err)
	}
	if err = f.Rename(ctx, root, "alias", root, "renamed"); err != nil {
		t.Fatal(err)
	}
	entries, err := f.ReadDir(ctx, root)
	if err != nil || len(entries) != 4 {
		t.Fatal(entries, err)
	}
	want := map[string]uint32{"dir": syscall.S_IFDIR, "file": syscall.S_IFREG, "renamed": syscall.S_IFREG, "link": syscall.S_IFLNK}
	for _, tc := range []struct {
		name  string
		calls int
	}{{"v2", 0}, {"unknown", 1}, {"v1", 4}} {
		fixture := append([]FSEntry(nil), entries...)
		if tc.name == "v1" {
			for i := range fixture {
				fixture[i].Kind = 0
			}
		}
		raw, err := encodeFSDirectory(fixture)
		if err != nil {
			t.Fatal(err)
		}
		if tc.name == "unknown" {
			raw[len(raw)-1] = 255
		}
		decoded, err := decodeFSDirectory(raw)
		if err != nil {
			t.Fatal(err)
		}
		v := &countingDirectoryView{FilesystemView: f, entries: decoded}
		stream, errno := newCallbackFUSERoot(t, v).Readdir(ctx)
		if errno != 0 {
			t.Fatal(errno)
		}
		seen := map[string]uint32{}
		for stream.HasNext() {
			e, code := stream.Next()
			if code != 0 {
				t.Fatal(code)
			}
			seen[e.Name] = e.Mode & syscall.S_IFMT
		}
		stream.Close()
		if !maps.Equal(seen, want) || v.calls != tc.calls {
			t.Fatalf("%s types=%v calls=%d want %d", tc.name, seen, v.calls, tc.calls)
		}
		v.calls = 0
		for _, e := range decoded {
			info, err := v.Stat(ctx, e.ID)
			if err != nil || fsMode(info)&syscall.S_IFMT != want[e.Name] {
				t.Fatal(e, info, err)
			}
		}
		if v.calls != 4 {
			t.Fatal("full stat", v.calls)
		}
	}
	if err = f.Unlink(ctx, root, "file"); err != nil {
		t.Fatal(err)
	}
	rest, err := f.ReadDir(ctx, root)
	if err != nil || len(rest) != 3 {
		t.Fatal(rest, err)
	}
	for _, e := range rest {
		if e.Kind == 0 || e.Name == "file" {
			t.Fatal(e)
		}
	}
}

func TestFUSEOverlayXattrs(t *testing.T) {
	ctx := context.Background()
	lower, o, _, _, file, _ := overlayFixture(t, nil)
	if _, err := lower.Link(ctx, FilesystemRootID(), "alias", file.ID); err != nil {
		t.Fatal(err)
	}
	n := &FSNode{filesystem: o, id: file.ID}
	if e := n.Setxattr(ctx, "user.test", []byte("upper"), 1); e != 0 {
		t.Fatal(e)
	}
	data := make([]byte, 5)
	if size, e := n.Getxattr(ctx, "user.test", data); e != 0 || size != 5 || string(data) != "upper" {
		t.Fatal(size, e, string(data))
	}
	if e := n.Removexattr(ctx, "user.test"); e != 0 {
		t.Fatal(e)
	}
}

type stalledInodeView struct {
	*Filesystem
	id              ObjectID
	op              string
	entered, resume chan struct{}
}

func (v *stalledInodeView) pause(id ObjectID, op string) {
	if id == v.id && v.op == op {
		close(v.entered)
		<-v.resume
	}
}
func (v *stalledInodeView) ReadAt(ctx context.Context, id ObjectID, p []byte, off int64) (int, error) {
	v.pause(id, "read")
	return v.Filesystem.ReadAt(ctx, id, p, off)
}
func (v *stalledInodeView) WriteAt(ctx context.Context, id ObjectID, p []byte, off int64) (int, error) {
	v.pause(id, "publish")
	return v.Filesystem.WriteAt(ctx, id, p, off)
}
func (v *stalledInodeView) Sync(ctx context.Context, id ObjectID) error {
	v.pause(id, "sync")
	return v.Filesystem.Sync(ctx, id)
}
func (v *stalledInodeView) Stat(ctx context.Context, id ObjectID) (FSInfo, error) {
	info, err := v.Filesystem.Stat(ctx, id)
	v.pause(id, "stat")
	return info, err
}
func (v *stalledInodeView) Lookup(ctx context.Context, parent ObjectID, name string) (FSInfo, error) {
	info, err := v.Filesystem.Lookup(ctx, parent, name)
	v.pause(info.ID, "lookup")
	return info, err
}

// Freeze the metadata result before the pending bytes leave the buffer.
// A completed write must remain visible even if a reader or another file
// publishes it before the attribute reply is assembled.
func TestFUSEBufferedAttributesDuringPublication(t *testing.T) {
	for _, op := range []string{"stat", "lookup"} {
		for _, cause := range []string{"read", "pressure"} {
			t.Run(op+"/"+cause, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
				defer cancel()
				f, _ := newTestFS(t)
				v := &stalledInodeView{Filesystem: f, op: op, entered: make(chan struct{}), resume: make(chan struct{})}
				root := newCallbackFUSERoot(t, v)
				fusefs.NewNodeFS(root, &fusefs.Options{NullPermissions: true})
				create := func(name string) (*FSNode, fusefs.FileHandle) {
					node, h, _, err := root.Create(ctx, name, syscall.O_RDWR, 0600, &fuse.EntryOut{})
					if err != 0 {
						t.Fatal(err)
					}
					return node.Operations().(*FSNode), h
				}
				a, ha := create("a")
				b, hb := create("b")
				size := 1
				if cause == "pressure" {
					size = fileWriteBufferLimit
				}
				if n, err := a.Write(ctx, ha, make([]byte, size), 0); err != 0 || int(n) != size {
					t.Fatal(n, err)
				}
				v.id = a.id
				result := make(chan uint64, 1)
				go func() {
					if op == "stat" {
						var out fuse.AttrOut
						if err := a.Getattr(ctx, ha, &out); err != 0 {
							t.Error(err)
						}
						result <- out.Size
					} else {
						var out fuse.EntryOut
						if _, err := root.Lookup(ctx, "a", &out); err != 0 {
							t.Error(err)
						}
						result <- out.Size
					}
				}()
				select {
				case <-v.entered:
				case <-ctx.Done():
					close(v.resume)
					t.Fatal(ctx.Err())
				}
				if cause == "pressure" {
					if _, err := b.Write(ctx, hb, []byte("b"), 0); err != 0 {
						t.Error(err)
					}
				} else {
					if _, err := a.Read(ctx, ha, make([]byte, 2), 0); err != 0 {
						t.Error(err)
					}
				}
				close(v.resume)
				if got := <-result; got != uint64(size) {
					t.Fatalf("size after buffered write = %d, want %d", got, size)
				}
			})
		}
	}
}

func TestFUSEIndependentInodeIO(t *testing.T) {
	for _, op := range []string{"read", "publish", "sync", "O_SYNC"} {
		t.Run(op, func(t *testing.T) {
			ctx := context.Background()
			f, _ := newTestFS(t)
			v := &stalledInodeView{Filesystem: f, op: op, entered: make(chan struct{}), resume: make(chan struct{})}
			root := newCallbackFUSERoot(t, v)
			fusefs.NewNodeFS(root, &fusefs.Options{NullPermissions: true})
			create := func(name string, flags uint32) (*FSNode, fusefs.FileHandle) {
				inode, h, _, err := root.Create(ctx, name, flags, 0600, &fuse.EntryOut{})
				if err != 0 {
					t.Fatal(err)
				}
				return inode.Operations().(*FSNode), h
			}
			flags := uint32(syscall.O_RDWR)
			if op == "O_SYNC" {
				flags |= syscall.O_SYNC
				v.op = "sync"
			}
			a, ha := create("a", flags)
			b, hb := create("b", syscall.O_RDWR)
			v.id = a.id
			if op != "O_SYNC" {
				if _, err := a.Write(ctx, ha, []byte("a"), 0); err != 0 {
					t.Fatal(err)
				}
			}
			blocked := make(chan syscall.Errno, 1)
			go func() {
				switch op {
				case "read":
					_, err := a.Read(ctx, ha, make([]byte, 2), 0)
					blocked <- err
				case "O_SYNC":
					_, err := a.Write(ctx, ha, []byte("a"), 0)
					blocked <- err
				default:
					blocked <- a.Fsync(ctx, ha, 0)
				}
			}()
			select {
			case <-v.entered:
			case <-time.After(5 * time.Second):
				close(v.resume)
				t.Fatal("did not reach gate")
			}
			completed := make(chan syscall.Errno, 1)
			go func() {
				if _, err := b.Write(ctx, hb, []byte("b"), 0); err != 0 {
					completed <- err
					return
				}
				buf := make([]byte, 1)
				_, err := b.Read(ctx, hb, buf, 0)
				if err == 0 && buf[0] != 'b' {
					err = syscall.EIO
				}
				if err == 0 && v.op == "sync" {
					_, err = a.Read(ctx, ha, make([]byte, 2), 0)
				}
				completed <- err
			}()
			select {
			case err := <-completed:
				if err != 0 {
					t.Error(err)
				}
			case <-time.After(5 * time.Second):
				t.Error("unrelated I/O waited for stalled operation")
			}
			close(v.resume)
			if err := <-blocked; err != 0 {
				t.Fatal(err)
			}
		})
	}
}

func TestFUSEOpenAndSyncMetadataReads(t *testing.T) {
	ctx := context.Background()
	f, m := newTestFS(t)
	file := createTestFile(t, f, "reopen")
	reads := 0
	store := &parallelReadStore{MemoryFilesystemStore: m, before: func(_ context.Context, id ObjectID) error {
		if id == file.ID {
			reads++
		}
		return nil
	}}
	f.store = store
	n := &FSNode{filesystem: f, id: file.ID}
	fh, _, err := n.Open(ctx, syscall.O_RDONLY)
	if err != 0 {
		t.Fatal(err)
	}
	defer fh.(*fsOpenFile).Release(ctx)
	if reads != 1 {
		t.Fatalf("open fetched inode %d times", reads)
	}
	if err = n.Fsync(ctx, fh, 0); err != 0 || reads != 1 || store.syncs.Load() != 1 {
		t.Fatalf("sync returned %v, total inode reads %d, fences %d", err, reads, store.syncs.Load())
	}
}

// These callback tests drive publication explicitly. Mount and asynchronous
// callback tests exercise the production background scheduler separately.
func newCallbackFUSERoot(t *testing.T, view FilesystemView) *FSNode {
	t.Helper()
	root := NewFUSERoot(view)
	root.numbers.buffer.StopBackground()
	return root
}
