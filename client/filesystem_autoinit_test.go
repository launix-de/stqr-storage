// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
)

type autoInitProbe struct {
	FilesystemStore
	rootError  error
	strict     bool
	writes     atomic.Int64
	winners    atomic.Int64
	reads      atomic.Int64
	contenders int64
	barrier    chan struct{}
}

func (p *autoInitProbe) Get(ctx context.Context, id ObjectID) ([]byte, ObjectInfo, error) {
	if id == FilesystemRootID() && p.rootError != nil {
		return nil, ObjectInfo{}, p.rootError
	}
	b, i, e := p.FilesystemStore.Get(ctx, id)
	if id == FilesystemRootID() && p.barrier != nil {
		n := p.reads.Add(1)
		if n <= p.contenders {
			if n == p.contenders {
				close(p.barrier)
			}
			select {
			case <-p.barrier:
			case <-ctx.Done():
				return nil, ObjectInfo{}, ctx.Err()
			}
		}
	}
	return b, i, e
}
func (p *autoInitProbe) CAS(ctx context.Context, id ObjectID, off uint64, a, b []byte, opt CASOptions) (ObjectInfo, error) {
	p.writes.Add(1)
	if p.strict && id == FilesystemRootID() && (!opt.Absent || opt.Scope != CASObject || off != 0) {
		return ObjectInfo{}, errors.New("initial publication must compare absence")
	}
	i, e := p.FilesystemStore.CAS(ctx, id, off, a, b, opt)
	if e == nil && id == FilesystemRootID() {
		p.winners.Add(1)
	}
	return i, e
}
func TestFilesystemAutomaticInitialization(t *testing.T) {
	ctx := context.Background()
	memory := NewMemoryFilesystemStore()
	p := &autoInitProbe{FilesystemStore: memory}
	f, e := OpenFilesystem(ctx, p, FSOptions{UID: 42, GID: 43})
	if e != nil {
		t.Fatal(e)
	}
	info, e := f.Stat(ctx, FilesystemRootID())
	if e != nil || !info.Directory || info.Nlink != 2 || info.UID != 42 || info.GID != 43 {
		t.Fatal(info, e)
	}
	if p.winners.Load() != 1 {
		t.Fatal("missing root was not initialized once")
	}
	child, e := f.Create(ctx, FilesystemRootID(), "keep", 0600, 42, 43, false)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = f.WriteAt(ctx, child.ID, []byte("preserved"), 0); e != nil {
		t.Fatal(e)
	}
	before, _, _ := memory.Get(ctx, FilesystemRootID())
	for _, opt := range []FSOptions{{}, {Create: true}, {ReadOnly: true}, {RequireExisting: true}} {
		view, e := OpenFilesystem(ctx, memory, opt)
		if e != nil {
			t.Fatal(e)
		}
		found, e := view.Lookup(ctx, FilesystemRootID(), "keep")
		if e != nil || found.ID != child.ID {
			t.Fatal(found, e)
		}
	}
	after, _, _ := memory.Get(ctx, FilesystemRootID())
	if !bytes.Equal(before, after) {
		t.Fatal("opening existing nonempty root changed it")
	}
}
func TestFilesystemAutomaticInitializationConcurrent(t *testing.T) {
	const n = 16
	p := &autoInitProbe{FilesystemStore: NewMemoryFilesystemStore(), strict: true, contenders: n, barrier: make(chan struct{})}
	var wg sync.WaitGroup
	errs := make(chan error, n)
	uids := make(chan uint32, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			f, e := OpenFilesystem(context.Background(), p, FSOptions{UID: uint32(i + 1)})
			if e != nil {
				errs <- e
				return
			}
			info, e := f.Stat(context.Background(), FilesystemRootID())
			if e != nil {
				errs <- e
				return
			}
			uids <- info.UID
		}(i)
	}
	wg.Wait()
	close(errs)
	close(uids)
	for e := range errs {
		t.Error(e)
	}
	var winner uint32
	for uid := range uids {
		if winner == 0 {
			winner = uid
		}
		if uid != winner {
			t.Fatal("loser failed to reopen winner", winner, uid)
		}
	}
	if p.winners.Load() != 1 || p.writes.Load() != n {
		t.Fatal("not a single absence-CAS winner", p.winners.Load(), p.writes.Load())
	}
}
func TestFilesystemAutomaticInitializationRefusesFalseAbsence(t *testing.T) {
	ctx := context.Background()
	for _, cause := range []error{ErrUnauthorized, syscall.EACCES, syscall.EIO, context.Canceled, errors.New("offline")} {
		t.Run(cause.Error(), func(t *testing.T) {
			p := &autoInitProbe{FilesystemStore: NewMemoryFilesystemStore(), rootError: cause}
			if _, e := OpenFilesystem(ctx, p, FSOptions{}); !errors.Is(e, cause) {
				t.Fatal(e)
			}
			if p.writes.Load() != 0 {
				t.Fatal("error triggered initialization")
			}
		})
	}
	for _, opt := range []FSOptions{{ReadOnly: true}, {RequireExisting: true}} {
		p := &autoInitProbe{FilesystemStore: NewMemoryFilesystemStore()}
		if _, e := OpenFilesystem(ctx, p, opt); !errors.Is(e, ErrNotFound) {
			t.Fatal(e)
		}
		if p.writes.Load() != 0 {
			t.Fatal("noncreating open wrote")
		}
	}
	for _, raw := range [][]byte{[]byte("broken root"), {}, fsLock(ObjectID{31: 1})} {
		memory := NewMemoryFilesystemStore()
		if _, e := memory.CAS(ctx, FilesystemRootID(), 0, nil, raw, CASOptions{Scope: CASObject, MutationOptions: MutationOptions{Absent: true}}); e != nil {
			t.Fatal(e)
		}
		p := &autoInitProbe{FilesystemStore: memory}
		if _, e := OpenFilesystem(ctx, p, FSOptions{}); e == nil {
			t.Fatal("bad root accepted")
		}
		if p.writes.Load() != 0 {
			t.Fatal("indirect absence/corruption triggered root publication")
		}
		got, _, _ := memory.Get(ctx, FilesystemRootID())
		if !bytes.Equal(got, raw) {
			t.Fatal("bad root overwritten")
		}
	}
}
func TestOverlayAutomaticInitialization(t *testing.T) {
	ctx := context.Background()
	lowerStore := NewMemoryFilesystemStore()
	lower, e := OpenFilesystem(ctx, lowerStore, FSOptions{})
	if e != nil {
		t.Fatal(e)
	}
	child, e := lower.Create(ctx, FilesystemRootID(), "inherited", 0600, 1, 2, false)
	if e != nil {
		t.Fatal(e)
	}
	upper := NewMemoryFilesystemStore()
	p := &autoInitProbe{FilesystemStore: upper}
	opt := OverlayOptions{LowerBucketID: BucketID{1}}
	view, e := OpenOverlayFilesystem(ctx, lowerStore, p, opt)
	if e != nil {
		t.Fatal(e)
	}
	if found, e := view.Lookup(ctx, FilesystemRootID(), "inherited"); e != nil || found.ID != child.ID {
		t.Fatal(found, e)
	}
	before, _, _ := upper.Get(ctx, FilesystemRootID())
	if _, e = OpenOverlayFilesystem(ctx, lowerStore, p, opt); e != nil {
		t.Fatal(e)
	}
	after, _, _ := upper.Get(ctx, FilesystemRootID())
	if !bytes.Equal(before, after) || p.winners.Load() != 1 {
		t.Fatal("existing overlay overwritten")
	}
	for _, opt := range []OverlayOptions{{ReadOnly: true, LowerBucketID: BucketID{1}}, {RequireExisting: true, LowerBucketID: BucketID{1}}} {
		p := &autoInitProbe{FilesystemStore: NewMemoryFilesystemStore()}
		if _, e := OpenOverlayFilesystem(ctx, lowerStore, p, opt); !errors.Is(e, ErrNotFound) {
			t.Fatal(e)
		}
		if p.writes.Load() != 0 {
			t.Fatal("read-only/existing-only overlay initialized")
		}
	}
	for _, cause := range []error{ErrUnauthorized, syscall.EIO, context.Canceled} {
		p := &autoInitProbe{FilesystemStore: NewMemoryFilesystemStore(), rootError: cause}
		if _, e := OpenOverlayFilesystem(ctx, lowerStore, p, opt); !errors.Is(e, cause) {
			t.Fatal(e)
		}
		if p.writes.Load() != 0 {
			t.Fatal("overlay error triggered writes")
		}
	}
}

func TestOverlayAutomaticInitializationConcurrentAndCorrupt(t *testing.T) {
	ctx := context.Background()
	lower := NewMemoryFilesystemStore()
	if _, e := OpenFilesystem(ctx, lower, FSOptions{}); e != nil {
		t.Fatal(e)
	}
	const n = 8
	upper := &autoInitProbe{FilesystemStore: NewMemoryFilesystemStore(), strict: true, contenders: n, barrier: make(chan struct{})}
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, e := OpenOverlayFilesystem(ctx, lower, upper, OverlayOptions{LowerBucketID: BucketID{1}})
			errs <- e
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		if e != nil {
			t.Error(e)
		}
	}
	if upper.winners.Load() != 1 {
		t.Fatal("overlay initialized multiple times", upper.winners.Load())
	}
	for _, raw := range [][]byte{[]byte("broken overlay"), {}, fsLock(ObjectID{31: 2})} {
		memory := NewMemoryFilesystemStore()
		if _, e := memory.CAS(ctx, FilesystemRootID(), 0, nil, raw, CASOptions{Scope: CASObject, MutationOptions: MutationOptions{Absent: true}}); e != nil {
			t.Fatal(e)
		}
		p := &autoInitProbe{FilesystemStore: memory}
		if _, e := OpenOverlayFilesystem(ctx, lower, p, OverlayOptions{LowerBucketID: BucketID{1}}); e == nil {
			t.Fatal("corrupt upper accepted")
		}
		if p.writes.Load() != 0 {
			t.Fatal("existing upper triggered initialization")
		}
		got, _, _ := memory.Get(ctx, FilesystemRootID())
		if !bytes.Equal(got, raw) {
			t.Fatal("corrupt upper overwritten")
		}
	}
	emptyLower := &autoInitProbe{FilesystemStore: NewMemoryFilesystemStore()}
	freshUpper := &autoInitProbe{FilesystemStore: NewMemoryFilesystemStore()}
	if _, e := OpenOverlayFilesystem(ctx, emptyLower, freshUpper, OverlayOptions{LowerBucketID: BucketID{1}}); !errors.Is(e, ErrNotFound) {
		t.Fatal(e)
	}
	if emptyLower.writes.Load() != 0 || freshUpper.writes.Load() != 0 {
		t.Fatal("missing lower initialized during overlay open")
	}
}
