// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"syscall"
	"testing"
)

type directoryChildReads struct {
	*MemoryFilesystemStore
	mu        sync.Mutex
	forbidden map[ObjectID]bool
	reads     int
}

func (s *directoryChildReads) Get(ctx context.Context, id ObjectID) ([]byte, ObjectInfo, error) {
	s.mu.Lock()
	if s.forbidden[id] {
		s.reads++
	}
	s.mu.Unlock()
	return s.MemoryFilesystemStore.Get(ctx, id)
}
func (s *directoryChildReads) takeReads() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := s.reads
	s.reads = 0
	return n
}
func (s *directoryChildReads) forbid(id ObjectID, on bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.forbidden[id] = on
}

// SQLite quota cleanup removes thousands of journal files in one directory.
// Parent payload rewrites remain necessary in this format, but discovering
// every unaffected child's kind again must not accompany each namespace edit.
func TestFilesystemDirectoryLinksDoNotReadUnchangedChildren(t *testing.T) {
	ctx := context.Background()
	s := &directoryChildReads{MemoryFilesystemStore: NewMemoryFilesystemStore(), forbidden: map[ObjectID]bool{}}
	f, err := OpenFilesystem(ctx, s, FSOptions{Create: true})
	if err != nil {
		t.Fatal(err)
	}
	root := FilesystemRootID()
	entries := make([]FSEntry, 1575)
	for i := range entries {
		id, e := f.putImmutable(ctx, encodeFSNode(fsNode{kind: fsFile, mode: 0600}))
		if e != nil {
			t.Fatal(e)
		}
		entries[i] = FSEntry{Name: fmt.Sprintf("journal-%04d", i), ID: id}
	}
	if err = f.editDirectory(ctx, root, 0, func([]FSEntry) ([]FSEntry, error) { return entries, nil }); err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		s.forbid(e.ID, true)
	}
	_, err = f.Create(ctx, root, "new-file", 0600, 0, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if n := s.takeReads(); n != 0 {
		t.Fatalf("create fetched %d unaffected child inodes", n)
	}
	if err = f.Unlink(ctx, root, "new-file"); err != nil {
		t.Fatal(err)
	}
	if n := s.takeReads(); n != 0 {
		t.Fatalf("unlink fetched %d unaffected child inodes", n)
	}
	for _, e := range entries {
		s.forbid(e.ID, false)
		if err = f.Unlink(ctx, root, e.Name); err != nil {
			t.Fatalf("unlink %s: %v", e.Name, err)
		}
		if n := s.takeReads(); n != 0 {
			t.Fatalf("unlink %s fetched %d unaffected child inodes", e.Name, n)
		}
	}
	other, err := OpenFilesystem(ctx, s, FSOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if info, e := other.Stat(ctx, root); e != nil || info.Nlink != 2 {
		t.Fatal(info, e)
	}
}

func TestFilesystemDirectoryLinkDeltasAcrossClients(t *testing.T) {
	ctx := context.Background()
	f, s := newTestFS(t)
	other, err := OpenFilesystem(ctx, s, FSOptions{})
	if err != nil {
		t.Fatal(err)
	}
	root := FilesystemRootID()
	check := func(id ObjectID, want uint32) {
		t.Helper()
		n, e := other.Stat(ctx, id)
		if e != nil || n.Nlink != want {
			t.Fatalf("nlink=%d want %d: %v", n.Nlink, want, e)
		}
	}
	a := testDirectory(t, f, root, "a")
	b := testDirectory(t, other, root, "b")
	check(root, 4)
	file, err := f.Create(ctx, a.ID, "file", 0600, 0, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = other.Link(ctx, a.ID, "link", file.ID); err != nil {
		t.Fatal(err)
	}
	check(a.ID, 2)
	if err = f.Unlink(ctx, a.ID, "link"); err != nil {
		t.Fatal(err)
	}
	check(a.ID, 2)
	testDirectory(t, f, a.ID, "dir")
	check(a.ID, 3)
	if err = f.RenameWithFlags(ctx, a.ID, "dir", b.ID, "dir", 0); err != nil {
		t.Fatal(err)
	}
	check(a.ID, 2)
	check(b.ID, 3)
	// Mixed file/directory exchange changes both parent counts, not their sum.
	if err = other.RenameWithFlags(ctx, a.ID, "file", b.ID, "dir", FSRenameExchange); err != nil {
		t.Fatal(err)
	}
	check(a.ID, 3)
	check(b.ID, 2)
	// Same-parent exchange leaves the parent's count unchanged.
	if _, err = f.Create(ctx, a.ID, "another-file", 0600, 0, 0, false); err != nil {
		t.Fatal(err)
	}
	if err = f.RenameWithFlags(ctx, a.ID, "file", a.ID, "another-file", FSRenameExchange); err != nil {
		t.Fatal(err)
	}
	check(a.ID, 3)
	testDirectory(t, f, a.ID, "empty")
	check(a.ID, 4)
	if err = other.Rename(ctx, a.ID, "another-file", a.ID, "empty"); err != nil {
		t.Fatal(err)
	}
	check(a.ID, 3)
	if err = f.Rmdir(ctx, a.ID, "empty"); err != nil {
		t.Fatal(err)
	}
	check(a.ID, 2)
	// A cross-parent replacement removes only the destination's replaced dir.
	testDirectory(t, f, a.ID, "source")
	testDirectory(t, f, b.ID, "target")
	if err = f.Rename(ctx, a.ID, "source", b.ID, "target"); err != nil {
		t.Fatal(err)
	}
	check(a.ID, 2)
	check(b.ID, 3)
}

func TestFilesystemDirectoryLinkLegacyBootstrapOnce(t *testing.T) {
	for _, extended := range []bool{false, true} {
		t.Run(fmt.Sprint(extended), func(t *testing.T) {
			ctx := context.Background()
			base := NewMemoryFilesystemStore()
			s := &directoryChildReads{MemoryFilesystemStore: base, forbidden: map[ObjectID]bool{}}
			f, err := OpenFilesystem(ctx, s, FSOptions{Create: true})
			if err != nil {
				t.Fatal(err)
			}
			root := FilesystemRootID()
			d := testDirectory(t, f, root, "dir")
			n, _, err := f.load(ctx, root)
			if err != nil {
				t.Fatal(err)
			}
			n.extended = extended
			n.links = 1
			// Old v4 has no authoritative count. A metadata rewrite emits v7
			// with links=1, which must retain exactly the same bootstrap behavior.
			raw := encodeFSNode(n)
			if !extended {
				e := Encoder{B: []byte("STFS")}
				e.U16(4)
				e.U8(n.kind)
				e.U32(n.mode)
				e.U32(n.uid)
				e.U32(n.gid)
				e.U64(n.mtime)
				e.U64(n.blob.length)
				if n.blob.root == (ObjectID{}) {
					e.U8(0)
					e.Blob(n.blob.inline)
				} else {
					e.U8(1)
					e.U8(n.blob.depth)
					e.B = append(e.B, n.blob.root[:]...)
				}
				e.Bool(false)
				e.Text("")
				e.U64(n.atime)
				e.U64(n.ctime)
				raw = e.B
			}
			base.mu.Lock()
			base.objects[root] = fsMemoryObject{data: raw}
			base.mu.Unlock()
			s.forbid(d.ID, true)
			if _, err = f.Create(ctx, root, "file", 0600, 0, 0, false); err != nil {
				t.Fatal(err)
			}
			if got := s.takeReads(); got != 1 {
				t.Fatalf("bootstrap child GETs=%d want1", got)
			}
			if info, e := f.Stat(ctx, root); e != nil || info.Nlink != 3 {
				t.Fatal(info, e)
			}
			if _, err = f.Create(ctx, root, "file2", 0600, 0, 0, false); err != nil {
				t.Fatal(err)
			}
			if got := s.takeReads(); got != 0 {
				t.Fatalf("repeated bootstrap child GETs=%d", got)
			}
			n.extended = false
			n.links = 0
			if err = f.adjustDirectoryLinks(ctx, &n, []FSEntry{{Name: "dir", ID: d.ID}}, -999); err != nil || n.links != 3 {
				t.Fatal(n.links, err)
			}
		})
	}
}

func TestFilesystemDirectoryLinkDeltaBounds(t *testing.T) {
	ctx := context.Background()
	f, _ := newTestFS(t)
	for _, tc := range []struct {
		links uint32
		delta int64
		err   error
	}{
		{0, 0, ErrFSFormat}, {2, -1, ErrFSFormat}, {2, math.MinInt64, ErrFSFormat}, {math.MaxUint32, 1, syscall.EMLINK}, {2, math.MaxInt64, syscall.EMLINK},
	} {
		n := fsNode{kind: fsDirectory, extended: true, links: tc.links}
		if err := f.adjustDirectoryLinks(ctx, &n, nil, tc.delta); !errors.Is(err, tc.err) || n.links != tc.links {
			t.Fatalf("%+v: links=%d err=%v", tc, n.links, err)
		}
	}
	root := FilesystemRootID()
	n, _, err := f.load(ctx, root)
	if err != nil {
		t.Fatal(err)
	}
	n.links = math.MaxUint32
	base := f.store.(*MemoryFilesystemStore)
	base.mu.Lock()
	base.objects[root] = fsMemoryObject{data: encodeFSNode(n)}
	base.mu.Unlock()
	if _, err = f.Create(ctx, root, "overflow", 0755, 0, 0, true); !errors.Is(err, syscall.EMLINK) {
		t.Fatal(err)
	}
	if _, err = f.Lookup(ctx, root, "overflow"); !errors.Is(err, syscall.ENOENT) {
		t.Fatal(err)
	}
}

func TestFilesystemDirectoryLinkConcurrentCAS(t *testing.T) {
	ctx := context.Background()
	f, s := newTestFS(t)
	other, err := OpenFilesystem(ctx, s, FSOptions{})
	if err != nil {
		t.Fatal(err)
	}
	root := FilesystemRootID()
	for _, remove := range []bool{false, true} {
		var wg sync.WaitGroup
		errs := make(chan error, 8)
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				writer := f
				if i%2 != 0 {
					writer = other
				}
				name := fmt.Sprintf("concurrent-%d", i)
				if remove {
					if e := writer.Rmdir(ctx, root, name); e != nil {
						errs <- fmt.Errorf("rmdir %s: %w", name, e)
					}
				} else {
					_, e := writer.Create(ctx, root, name, 0755, 0, 0, true)
					if e != nil {
						errs <- fmt.Errorf("create %s: %w", name, e)
					}
				}
			}(i)
		}
		wg.Wait()
		close(errs)
		for e := range errs {
			if e != nil {
				t.Fatal(e)
			}
		}
		want := uint32(10)
		if remove {
			want = 2
		}
		if n, e := other.Stat(ctx, root); e != nil || n.Nlink != want {
			t.Fatal(n, e)
		}
	}
}

// The format sees an ordinary object store for bucket-level COW. This fixture
// inherits all source objects and copies each object only before its first CAS.
// It deliberately does not exercise the separate STOM OverlayFilesystem format.
type directoryLinkCOWStore struct {
	mu          sync.Mutex
	base, local *MemoryFilesystemStore
}

func (s *directoryLinkCOWStore) Get(ctx context.Context, id ObjectID) ([]byte, ObjectInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, info, err := s.local.Get(ctx, id)
	if errors.Is(err, ErrNotFound) {
		return s.base.Get(ctx, id)
	}
	return raw, info, err
}
func (s *directoryLinkCOWStore) CAS(ctx context.Context, id ObjectID, off uint64, old, next []byte, opt CASOptions) (ObjectInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, _, err := s.local.Get(ctx, id); errors.Is(err, ErrNotFound) {
		if raw, _, e := s.base.Get(ctx, id); e == nil {
			s.local.mu.Lock()
			s.local.objects[id] = fsMemoryObject{data: raw}
			s.local.mu.Unlock()
		} else if !errors.Is(e, ErrNotFound) {
			return ObjectInfo{}, e
		}
	} else if err != nil {
		return ObjectInfo{}, err
	}
	return s.local.CAS(ctx, id, off, old, next, opt)
}
func TestFilesystemDirectoryLinkBucketCOW(t *testing.T) {
	ctx := context.Background()
	source, base := newTestFS(t)
	root := FilesystemRootID()
	testDirectory(t, source, root, "a")
	testDirectory(t, source, root, "b")
	clone, err := OpenFilesystem(ctx, &directoryLinkCOWStore{base: base, local: NewMemoryFilesystemStore()}, FSOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err = clone.Rmdir(ctx, root, "a"); err != nil {
		t.Fatal(err)
	}
	if n, e := clone.Stat(ctx, root); e != nil || n.Nlink != 3 {
		t.Fatal(n, e)
	}
	if n, e := source.Stat(ctx, root); e != nil || n.Nlink != 4 {
		t.Fatal(n, e)
	}
	if _, err = clone.Create(ctx, root, "c", 0755, 0, 0, true); err != nil {
		t.Fatal(err)
	}
	if n, e := clone.Stat(ctx, root); e != nil || n.Nlink != 4 {
		t.Fatal(n, e)
	}
	if _, err = source.Lookup(ctx, root, "a"); err != nil {
		t.Fatal(err)
	}
	if _, err = source.Lookup(ctx, root, "c"); !errors.Is(err, syscall.ENOENT) {
		t.Fatal(err)
	}
}
