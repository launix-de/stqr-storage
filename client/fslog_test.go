// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"errors"
	"maps"
	"os"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
)

type fslogTestStore struct {
	mu          sync.Mutex
	permissions BucketPermissions
	objects     map[ObjectID][]byte
	calls       map[string]int
	accepted    bool
}

func newFSLogTestStore(p BucketPermissions) *fslogTestStore {
	return &fslogTestStore{permissions: p, objects: map[ObjectID][]byte{}, calls: map[string]int{}, accepted: true}
}
func (s *fslogTestStore) BucketAccess(context.Context) (BucketPermissions, error) {
	return s.permissions, nil
}
func (s *fslogTestStore) Stat(ctx context.Context, id ObjectID) (ObjectInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls["stat"]++
	b, ok := s.objects[id]
	if !ok {
		return ObjectInfo{}, ErrNotFound
	}
	return ObjectInfo{Length: uint64(len(b))}, ctx.Err()
}
func (s *fslogTestStore) ScanObjects(ctx context.Context, after *ObjectID, limit uint32) ([]ObjectEntry, *ObjectID, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls["list"]++
	var ids []ObjectID
	for id := range s.objects {
		if after == nil || bytes.Compare(id[:], after[:]) > 0 {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return bytes.Compare(ids[i][:], ids[j][:]) < 0 })
	var next *ObjectID
	if len(ids) > int(limit) {
		id := ids[limit-1]
		next = &id
		ids = ids[:limit]
	}
	rows := make([]ObjectEntry, 0, len(ids))
	for _, id := range ids {
		rows = append(rows, ObjectEntry{ID: id, Info: ObjectInfo{Length: uint64(len(s.objects[id]))}})
	}
	return rows, next, ctx.Err()
}
func (s *fslogTestStore) GetRange(ctx context.Context, id ObjectID, off, length uint64) ([]byte, ObjectInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls["get"]++
	b, ok := s.objects[id]
	if !ok {
		return nil, ObjectInfo{}, ErrNotFound
	}
	info := ObjectInfo{Length: uint64(len(b))}
	off = min(off, uint64(len(b)))
	length = min(length, uint64(len(b))-off)
	return bytes.Clone(b[off : off+length]), info, ctx.Err()
}
func (s *fslogTestStore) check(id ObjectID, opt MutationOptions) error {
	s.accepted = s.accepted && opt.Accepted && opt.RequestID != (RequestID{})
	b, ok := s.objects[id]
	if opt.Absent && ok {
		return ErrPrecondition
	}
	if opt.ExpectedLength != nil && *opt.ExpectedLength != uint64(len(b)) {
		return ErrPrecondition
	}
	return nil
}
func (s *fslogTestStore) Append(ctx context.Context, id ObjectID, data []byte, opt AppendOptions) (AppendResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls["append"]++
	if s.permissions&BucketPermissionAppend == 0 {
		return AppendResult{}, ErrUnauthorized
	}
	if err := s.check(id, opt); err != nil {
		return AppendResult{}, err
	}
	start := len(s.objects[id])
	s.objects[id] = append(s.objects[id], data...)
	return AppendResult{ObjectInfo: ObjectInfo{Length: uint64(len(s.objects[id]))}, StartOffset: uint64(start)}, ctx.Err()
}
func (s *fslogTestStore) PutRange(ctx context.Context, id ObjectID, off uint64, data []byte, opt PutOptions) (ObjectInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls["put"]++
	if s.permissions&BucketPermissionWrite == 0 {
		return ObjectInfo{}, ErrUnauthorized
	}
	if err := s.check(id, opt); err != nil {
		return ObjectInfo{}, err
	}
	b := s.objects[id]
	if end := int(off) + len(data); end > len(b) {
		b = append(b, make([]byte, end-len(b))...)
	}
	copy(b[off:], data)
	s.objects[id] = b
	return ObjectInfo{Length: uint64(len(b))}, ctx.Err()
}
func (s *fslogTestStore) Trunc(ctx context.Context, id ObjectID, length uint64, opt TruncOptions) (ObjectInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls["trunc"]++
	if s.permissions&BucketPermissionWrite == 0 {
		return ObjectInfo{}, ErrUnauthorized
	}
	if err := s.check(id, opt); err != nil {
		return ObjectInfo{}, err
	}
	b := s.objects[id]
	if length > uint64(len(b)) {
		b = append(b, make([]byte, length-uint64(len(b)))...)
	} else {
		b = b[:length]
	}
	s.objects[id] = b
	return ObjectInfo{Length: length}, ctx.Err()
}
func (s *fslogTestStore) Delete(ctx context.Context, id ObjectID, opt DeleteOptions) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls["delete"]++
	if err := s.check(id, opt); err != nil {
		return err
	}
	delete(s.objects, id)
	return ctx.Err()
}
func (s *fslogTestStore) Sync(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls["sync"]++
	return ctx.Err()
}
func fslogOpenTest(t *testing.T, s *fslogTestStore) *FSLog {
	t.Helper()
	f, err := OpenFSLog(context.Background(), s, FSLogOptions{UID: 1000, GID: 1000})
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func TestFSLogFilenameCodec(t *testing.T) {
	for _, name := range []string{"a", ".hidden", "file.log", strings.Repeat("x", 32), strings.Repeat("é", 16), "\xff\xfe"} {
		id, err := FSLogObjectID(name)
		if err != nil {
			t.Fatal(name, err)
		}
		got, err := FSLogFilename(id)
		if err != nil || got != name {
			t.Fatal(name, got, err)
		}
		if !bytes.Equal(id[:len(name)], []byte(name)) {
			t.Fatal("name was transformed", id)
		}
	}
	for _, name := range []string{"", ".", "..", "a/b", "x\x00y"} {
		if _, err := FSLogObjectID(name); !errors.Is(err, syscall.EINVAL) {
			t.Fatal(name, err)
		}
	}
	if _, err := FSLogObjectID(strings.Repeat("é", 17)); !errors.Is(err, syscall.ENAMETOOLONG) {
		t.Fatal(err)
	}
	bad := ObjectID{'a', 0, 'b'}
	if _, err := FSLogFilename(bad); err == nil {
		t.Fatal("noncanonical padding accepted")
	}
	if _, err := FSLogFilename(ObjectID{}); err == nil {
		t.Fatal("empty filename accepted")
	}
}
func TestFSLogNoMetadataAndAppendOnlyContract(t *testing.T) {
	ctx := context.Background()
	s := newFSLogTestStore(BucketAccessAppendOnly)
	f := fslogOpenTest(t, s)
	if len(s.objects) != 0 {
		t.Fatal("open initialized metadata")
	}
	h, err := f.Open(ctx, "app.log", os.O_CREATE|os.O_RDWR|os.O_TRUNC)
	if err != nil {
		t.Fatal(err)
	}
	if len(s.objects) != 1 {
		t.Fatal("creation added non-payload objects", len(s.objects))
	}
	if n, err := h.WriteAt(ctx, []byte("abc"), 0); err != nil || n != 3 {
		t.Fatal(n, err)
	}
	if _, err := h.ReadAt(ctx, make([]byte, 3), 0); !errors.Is(err, syscall.EACCES) {
		t.Fatal("append-only read", err)
	}
	if _, err := h.WriteAt(ctx, []byte("X"), 0); !errors.Is(err, ErrPrecondition) {
		t.Fatal("interior write", err)
	}
	if _, err := f.Open(ctx, "app.log", os.O_WRONLY|os.O_TRUNC); !errors.Is(err, ErrPrecondition) {
		t.Fatal("nonempty truncate", err)
	}
	info, err := f.Stat(ctx, "app.log")
	if err != nil || info.Length != 3 {
		t.Fatal(info, err)
	}
	rows, err := f.ReadDir(ctx)
	if err != nil || len(rows) != 1 || rows[0].Name != "app.log" {
		t.Fatal(rows, err)
	}
	if err = f.Remove(ctx, "app.log"); !errors.Is(err, syscall.EACCES) {
		t.Fatal(err)
	}
	if err = h.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err = h.WriteAt(ctx, nil, 3); !errors.Is(err, syscall.EBADF) {
		t.Fatal(err)
	}
	if s.calls["put"] != 0 || s.calls["trunc"] != 0 || s.calls["get"] != 0 || s.calls["sync"] != 0 || !s.accepted {
		t.Fatal("unexpected operation or durability", s.calls, s.accepted)
	}
	id, _ := FSLogObjectID("app.log")
	if string(s.objects[id]) != "abc" {
		t.Fatal("log was overwritten")
	}
}
func TestFSLogConcurrentAppendAndStaleEOF(t *testing.T) {
	ctx := context.Background()
	s := newFSLogTestStore(BucketAccessAppendOnly)
	f := fslogOpenTest(t, s)
	a, err := f.Open(ctx, "race", os.O_CREATE|os.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	b, err := f.Open(ctx, "race", os.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 2)
	for _, h := range []*FSLogFile{a, b} {
		go func(h *FSLogFile) { _, err := h.WriteAt(ctx, []byte("x"), 0); done <- err }(h)
	}
	success, stale := 0, 0
	for range 2 {
		err := <-done
		if err == nil {
			success++
		} else if errors.Is(err, ErrPrecondition) {
			stale++
		} else {
			t.Fatal(err)
		}
	}
	if success != 1 || stale != 1 {
		t.Fatal("EOF guard lost", success, stale)
	}
	appendHandle, err := f.Open(ctx, "race", os.O_WRONLY|os.O_APPEND)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for range 32 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := appendHandle.WriteAt(ctx, []byte("abc"), 0); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	info, err := f.Stat(ctx, "race")
	if err != nil || info.Length != 97 {
		t.Fatal(info, err)
	}
	if s.calls["sync"] != 0 || s.calls["put"] != 0 {
		t.Fatal(s.calls)
	}
}
func TestFSLogReadWriteSparseAndExplicitSync(t *testing.T) {
	ctx := context.Background()
	s := newFSLogTestStore(BucketAccessReadWrite)
	f := fslogOpenTest(t, s)
	h, err := f.Open(ctx, strings.Repeat("x", 32), os.O_CREATE|os.O_RDWR)
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("p"), 2<<20)
	if _, err = h.WriteAt(ctx, payload, 3); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, 7)
	if n, err := h.ReadAt(ctx, got, 0); err != nil || n != 7 || !bytes.Equal(got, []byte{0, 0, 0, 'p', 'p', 'p', 'p'}) {
		t.Fatal(got, n, err)
	}
	if _, err = h.Truncate(ctx, 2); err != nil {
		t.Fatal(err)
	}
	h.Close()
	if s.calls["sync"] != 0 {
		t.Fatal("close implicitly synced")
	}
	if err = f.Sync(ctx); err != nil || s.calls["sync"] != 1 {
		t.Fatal(err, s.calls)
	}
	syncHandle, err := f.Open(ctx, strings.Repeat("x", 32), os.O_WRONLY|os.O_SYNC)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = syncHandle.WriteAt(ctx, []byte("q"), 0); err != nil || s.calls["sync"] != 2 {
		t.Fatal(err, s.calls)
	}
	if err = f.Remove(ctx, strings.Repeat("x", 32)); err != nil {
		t.Fatal(err)
	}
	if len(s.objects) != 0 {
		t.Fatal("metadata survived last file deletion")
	}
}
func TestFSLogWriteWithoutAppendDoesNotInventPermission(t *testing.T) {
	ctx := context.Background()
	s := newFSLogTestStore(BucketPermissionRead | BucketPermissionWrite)
	id, _ := FSLogObjectID("existing")
	s.objects[id] = []byte("old")
	f := fslogOpenTest(t, s)
	h, err := f.Open(ctx, "existing", os.O_CREATE|os.O_RDWR|os.O_TRUNC)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = h.WriteAt(ctx, []byte("new"), 0); err != nil {
		t.Fatal(err)
	}
	h, err = f.Open(ctx, "existing", os.O_WRONLY|os.O_APPEND)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = h.WriteAt(ctx, []byte("bad"), 3); !errors.Is(err, syscall.EACCES) {
		t.Fatal(err)
	}
	if _, err = f.Open(ctx, "new", os.O_CREATE|os.O_WRONLY); !errors.Is(err, syscall.EACCES) {
		t.Fatal(err)
	}
	if s.calls["append"] != 0 {
		t.Fatal("issued unauthorized APPEND")
	}
}
func TestFSLogListRejectsForeignObjectAddress(t *testing.T) {
	s := newFSLogTestStore(BucketAccessRead)
	s.objects[ObjectID{'x', 0, 'y'}] = nil
	f := fslogOpenTest(t, s)
	if _, err := f.ReadDir(context.Background()); !errors.Is(err, ErrProtocol) {
		t.Fatal(err)
	}
}

func TestFSLogZeroByteIOHasNoStorageEffects(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name        string
		permissions BucketPermissions
		flags       int
	}{
		{"positioned", BucketAccessReadWrite, os.O_RDWR | os.O_SYNC},
		{"append", BucketAccessReadWrite, os.O_RDWR | os.O_APPEND | os.O_SYNC},
		{"append-only-positioned", BucketAccessAppendOnly, os.O_RDWR | os.O_SYNC},
		{"append-only-append", BucketAccessAppendOnly, os.O_RDWR | os.O_APPEND | os.O_SYNC},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newFSLogTestStore(tc.permissions)
			id, _ := FSLogObjectID("log")
			s.objects[id] = []byte("abc")
			f := fslogOpenTest(t, s)
			h, err := f.Open(ctx, "log", tc.flags)
			if err != nil {
				t.Fatal(err)
			}
			before := maps.Clone(s.calls)
			if n, err := h.WriteAt(ctx, nil, 1<<40); n != 0 || err != nil {
				t.Fatal(n, err)
			}
			n, err := h.ReadAt(ctx, nil, 1<<40)
			if tc.permissions&BucketPermissionRead != 0 {
				if n != 0 || err != nil {
					t.Fatal(n, err)
				}
			} else if !errors.Is(err, syscall.EACCES) {
				t.Fatal("zero read bypassed capability", err)
			}
			if _, err := h.ReadAt(ctx, nil, -1); !errors.Is(err, syscall.EINVAL) {
				t.Fatal(err)
			}
			if _, err := h.WriteAt(ctx, nil, -1); !errors.Is(err, syscall.EINVAL) {
				t.Fatal(err)
			}
			h.Close()
			if _, err := h.ReadAt(ctx, nil, 0); !errors.Is(err, syscall.EBADF) {
				t.Fatal(err)
			}
			if _, err := h.WriteAt(ctx, nil, 0); !errors.Is(err, syscall.EBADF) {
				t.Fatal(err)
			}
			if string(s.objects[id]) != "abc" || len(s.objects) != 1 || !maps.Equal(before, s.calls) {
				t.Fatal("zero I/O changed payload, created objects, or sent an RPC", s.calls, before)
			}
		})
	}
}
