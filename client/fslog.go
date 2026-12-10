// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"errors"
	"os"
	"strings"
	"sync"
	"syscall"
)

const FSLogFormat = "fs-log"
const FSLogNameMax = 32

// FSLogObjectID is the format's entire namespace: raw filename bytes followed
// by zero padding. Names are bytes, not Unicode code points. No root, directory,
// inode, ownership, or timestamp objects are created.
func FSLogObjectID(name string) (ObjectID, error) {
	var id ObjectID
	if len(name) > FSLogNameMax {
		return id, syscall.ENAMETOOLONG
	}
	if len(name) == 0 || name == "." || name == ".." || strings.ContainsAny(name, "/\x00") {
		return id, syscall.EINVAL
	}
	copy(id[:], name)
	return id, nil
}

// FSLogFilename rejects noncanonical padding, so two object IDs can never
// represent the same filename. A full 32-byte filename needs no terminator.
func FSLogFilename(id ObjectID) (string, error) {
	end := bytes.IndexByte(id[:], 0)
	if end < 0 {
		end = len(id)
	}
	for _, b := range id[end:] {
		if b != 0 {
			return "", syscall.EINVAL
		}
	}
	name := string(id[:end])
	if _, err := FSLogObjectID(name); err != nil {
		return "", err
	}
	return name, nil
}

// FSLogStore contains only generic bucket operations. The server never parses
// fs-log filenames or filesystem metadata. Implementations retain their ordinary
// request-ID retry rules; no filesystem operation implicitly requests Sync.
type FSLogStore interface {
	BucketAccess(context.Context) (BucketPermissions, error)
	Stat(context.Context, ObjectID) (ObjectInfo, error)
	ScanObjects(context.Context, *ObjectID, uint32) ([]ObjectEntry, *ObjectID, error)
	GetRange(context.Context, ObjectID, uint64, uint64) ([]byte, ObjectInfo, error)
	PutRange(context.Context, ObjectID, uint64, []byte, PutOptions) (ObjectInfo, error)
	Append(context.Context, ObjectID, []byte, AppendOptions) (AppendResult, error)
	Trunc(context.Context, ObjectID, uint64, TruncOptions) (ObjectInfo, error)
	Delete(context.Context, ObjectID, DeleteOptions) error
	Sync(context.Context) error
}

type FSLogOptions struct {
	ReadOnly bool
	UID, GID uint32
}
type FSLogInfo struct {
	Name string
	ID   ObjectID
	ObjectInfo
}
type FSLog struct {
	store       FSLogStore
	permissions BucketPermissions
	options     FSLogOptions
}

// OpenFSLog inspects connection capabilities only. Empty buckets are already a
// valid filesystem; opening one never invents or initializes a metadata object.
func OpenFSLog(ctx context.Context, store FSLogStore, opt FSLogOptions) (*FSLog, error) {
	if store == nil {
		return nil, syscall.EINVAL
	}
	permissions, err := store.BucketAccess(ctx)
	if err != nil {
		return nil, err
	}
	if permissions&(BucketPermissionRead|BucketPermissionWrite|BucketPermissionAppend) == 0 {
		return nil, syscall.EACCES
	}
	return &FSLog{store: store, permissions: permissions, options: opt}, nil
}
func (f *FSLog) canWrite() error {
	if f.options.ReadOnly {
		return syscall.EROFS
	}
	if f.permissions&(BucketPermissionWrite|BucketPermissionAppend) == 0 {
		return syscall.EACCES
	}
	return nil
}
func (f *FSLog) Stat(ctx context.Context, name string) (FSLogInfo, error) {
	id, err := FSLogObjectID(name)
	if err != nil {
		return FSLogInfo{}, err
	}
	info, err := f.store.Stat(ctx, id)
	return FSLogInfo{Name: name, ID: id, ObjectInfo: info}, err
}
func (f *FSLog) ReadDir(ctx context.Context) ([]FSLogInfo, error) {
	var result []FSLogInfo
	var after *ObjectID
	for {
		rows, next, err := f.store.ScanObjects(ctx, after, 256)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			name, err := FSLogFilename(row.ID)
			if err != nil {
				return nil, ErrProtocol
			}
			result = append(result, FSLogInfo{Name: name, ID: row.ID, ObjectInfo: ObjectInfo{Length: row.Length}})
		}
		if next == nil {
			return result, nil
		}
		if after != nil && bytes.Compare(next[:], after[:]) <= 0 {
			return nil, ErrProtocol
		}
		after = next
	}
}

// FSLogFile is a local open descriptor, not a second on-server inode. Atomic
// APPEND and expected-length guards arbitrate between mounts/processes. The
// local mutex protects descriptor closure, not the bucket's write ordering.
type FSLogFile struct {
	fs     *FSLog
	name   string
	id     ObjectID
	flags  int
	mu     sync.RWMutex
	closed bool
}

func (f *FSLog) Open(ctx context.Context, name string, flags int) (*FSLogFile, error) {
	id, err := FSLogObjectID(name)
	if err != nil {
		return nil, err
	}
	writable := flags&(os.O_WRONLY|os.O_RDWR) != 0
	if writable || flags&(os.O_CREATE|os.O_TRUNC) != 0 {
		if err = f.canWrite(); err != nil {
			return nil, err
		}
	}
	if flags&os.O_TRUNC != 0 && !writable {
		return nil, syscall.EINVAL
	}
	if flags&os.O_CREATE != 0 && f.permissions&BucketPermissionAppend != 0 {
		// Empty APPEND creates without PUT permission or overwriting an existing log.
		_, err = f.store.Append(ctx, id, nil, AppendOptions{Accepted: true, Absent: true, RequestID: NewRequestID()})
		if errors.Is(err, ErrPrecondition) {
			if flags&os.O_EXCL != 0 {
				return nil, syscall.EEXIST
			}
			_, err = f.store.Stat(ctx, id)
		}
	} else {
		// O_CREAT on an existing file does not create anything. A WRITE-only
		// grant may still open/truncate that file, but cannot create via APPEND.
		_, err = f.store.Stat(ctx, id)
		if flags&os.O_CREATE != 0 {
			if errors.Is(err, ErrNotFound) {
				return nil, syscall.EACCES
			}
			if err == nil && flags&os.O_EXCL != 0 {
				return nil, syscall.EEXIST
			}
		}
	}
	if err != nil {
		return nil, err
	}
	h := &FSLogFile{fs: f, name: name, id: id, flags: flags}
	if flags&os.O_TRUNC != 0 {
		if _, err = h.truncate(ctx, 0); err != nil {
			return nil, err
		}
	}
	return h, nil
}
func (h *FSLogFile) Close() error { h.mu.Lock(); defer h.mu.Unlock(); h.closed = true; return nil }
func (h *FSLogFile) Stat(ctx context.Context) (FSLogInfo, error) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.closed {
		return FSLogInfo{}, syscall.EBADF
	}
	return h.fs.Stat(ctx, h.name)
}
func (h *FSLogFile) ReadAt(ctx context.Context, dst []byte, off int64) (int, error) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.closed || h.flags&os.O_WRONLY != 0 {
		return 0, syscall.EBADF
	}
	if off < 0 {
		return 0, syscall.EINVAL
	}
	if h.fs.permissions&BucketPermissionRead == 0 {
		return 0, syscall.EACCES
	}
	if len(dst) == 0 {
		return 0, nil
	}
	data, _, err := h.fs.store.GetRange(ctx, h.id, uint64(off), uint64(len(dst)))
	if err != nil {
		return 0, err
	}
	return copy(dst, data), nil
}
func (h *FSLogFile) WriteAt(ctx context.Context, data []byte, off int64) (int, error) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.closed || h.flags&(os.O_WRONLY|os.O_RDWR) == 0 {
		return 0, syscall.EBADF
	}
	if off < 0 {
		return 0, syscall.EINVAL
	}
	if err := h.fs.canWrite(); err != nil {
		return 0, err
	}
	if h.flags&os.O_APPEND != 0 && h.fs.permissions&BucketPermissionAppend == 0 {
		return 0, syscall.EACCES
	}
	// A zero-byte write neither extends EOF nor issues an append/persistence
	// operation, even when its offset is beyond EOF or O_SYNC was requested.
	if len(data) == 0 {
		return 0, nil
	}
	opt := MutationOptions{Accepted: true, RequestID: NewRequestID()}
	var err error
	if h.flags&os.O_APPEND != 0 {
		_, err = h.fs.store.Append(ctx, h.id, data, opt)
	} else if h.fs.permissions&BucketPermissionWrite != 0 {
		_, err = h.fs.store.PutRange(ctx, h.id, uint64(off), data, opt)
	} else {
		// Never authorize an append with a preceding Stat: another writer could
		// change EOF between RPCs. The server compares EOF inside atomic APPEND.
		expected := uint64(off)
		opt.ExpectedLength = &expected
		_, err = h.fs.store.Append(ctx, h.id, data, opt)
	}
	if err != nil {
		return 0, err
	}
	if h.flags&os.O_SYNC != 0 {
		if err = h.fs.store.Sync(ctx); err != nil {
			return len(data), err
		}
	}
	return len(data), nil
}
func (h *FSLogFile) truncate(ctx context.Context, size uint64) (ObjectInfo, error) {
	if err := h.fs.canWrite(); err != nil {
		return ObjectInfo{}, err
	}
	opt := MutationOptions{Accepted: true, RequestID: NewRequestID()}
	if h.fs.permissions&BucketPermissionWrite == 0 {
		if size != 0 {
			return ObjectInfo{}, syscall.EACCES
		}
		zero := uint64(0)
		opt.ExpectedLength = &zero
		result, err := h.fs.store.Append(ctx, h.id, nil, opt)
		return result.ObjectInfo, err
	}
	return h.fs.store.Trunc(ctx, h.id, size, opt)
}
func (h *FSLogFile) Truncate(ctx context.Context, size uint64) (ObjectInfo, error) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if h.closed || h.flags&(os.O_WRONLY|os.O_RDWR) == 0 {
		return ObjectInfo{}, syscall.EBADF
	}
	return h.truncate(ctx, size)
}
func (f *FSLog) Remove(ctx context.Context, name string) error {
	if f.options.ReadOnly {
		return syscall.EROFS
	}
	if f.permissions&BucketPermissionDelete == 0 {
		return syscall.EACCES
	}
	id, err := FSLogObjectID(name)
	if err != nil {
		return err
	}
	return f.store.Delete(ctx, id, DeleteOptions{Accepted: true, RequestID: NewRequestID()})
}
func (f *FSLog) Sync(ctx context.Context) error { return f.store.Sync(ctx) }
