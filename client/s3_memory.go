// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"math"
	"sync"

	"github.com/launix-de/stqr-storage/internal/memorybudget"
)

type metadataMemoryKey struct{}
type MetadataMemoryReservation func(context.Context, uint64) (func(), error)

// WithMetadataMemory lets an embedding request own returned format metadata.
// The reservation must be cumulative, made before allocation, and reclaimed at
// request completion even when a caller does not release an individual result.
// It does not replace WithMemoryBudget's independent transport accounting.
// This pre-v1 API uses explicit ownership: retain S3Object/S3Upload/S3Part until
// every extracted field alias is done, then ReleaseMetadata. Full archive APIs
// require an enclosing MetadataMemoryScope. There is deliberately no GC cleanup:
// an extracted map/header can outlive the result struct. Without a scope or an
// explicit release, its finite SDK working credit remains reserved.
func WithMetadataMemory(ctx context.Context, reserve MetadataMemoryReservation) context.Context {
	return context.WithValue(ctx, metadataMemoryKey{}, reserve)
}

var s3MetadataMemory = memorybudget.New(64 << 20)

type s3MetadataRelease struct {
	once    sync.Once
	release func()
}

func (r *s3MetadataRelease) Release() {
	if r != nil {
		r.once.Do(r.release)
	}
}

type s3MetadataLease struct{ state *s3MetadataRelease }

func newS3MetadataLease(release func()) *s3MetadataLease {
	return &s3MetadataLease{state: &s3MetadataRelease{release: release}}
}
func (m *s3MetadataLease) Release() {
	if m != nil {
		m.state.Release()
	}
}

func reserveS3Metadata(ctx context.Context, n uint64) (*s3MetadataLease, error) {
	if n > math.MaxUint64-128 {
		return nil, ErrWouldBlock
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if reserve, _ := ctx.Value(metadataMemoryKey{}).(MetadataMemoryReservation); reserve != nil {
		release, err := reserve(ctx, n+128)
		if err != nil {
			return nil, err
		}
		return newS3MetadataLease(release), nil
	}
	credit, err := reserveSDKMemory(ctx, s3MetadataMemory, n+128, false)
	if err != nil {
		return nil, err
	}
	return newS3MetadataLease(credit.Release), nil
}

// ReleaseMetadata ends this result's ownership of decoded maps/parts/header.
// Copies share ownership: call only after the final consumer of all copies.
func (o *S3Object) ReleaseMetadata() {
	if o != nil {
		o.memory.Release()
	}
}
func (u *S3Upload) ReleaseMetadata() {
	if u != nil {
		u.memory.Release()
	}
}
func s3MetadataGet(ctx context.Context, store S3Store, id ObjectID, off, n uint64) ([]byte, ObjectInfo, *s3MetadataLease, error) {
	scoped, finish := MetadataMemoryScope(ctx)
	credit, err := reserveS3Metadata(scoped, n)
	if err != nil {
		finish()
		return nil, ObjectInfo{}, nil, err
	}
	raw, info, err := store.GetRange(scoped, id, off, n)
	if err != nil {
		credit.Release()
		finish()
		return nil, info, nil, err
	}
	return raw, info, newS3MetadataLease(finish), nil
}

// The first pass examines counts and lengths without allocating decoded strings,
// maps or slices. Its bound is charged before the real format decoder runs.
func s3MapMetadataCost(d *Decoder) (uint64, error) {
	n := d.Count(4096)
	if d.Err != nil || n > len(d.B)/3 {
		return 0, ErrS3Format
	}
	cost := uint64(128 + n*96)
	for i := 0; i < n; i++ {
		key, value := d.Blob(), d.Blob()
		if d.Err != nil || len(key) == 0 {
			return 0, ErrS3Format
		}
		cost += uint64(len(key) + len(value))
	}
	return cost, nil
}
func s3ObjectMetadataCost(raw []byte) (uint64, error) {
	if len(raw) < S3HeaderSize {
		return 0, ErrS3Format
	}
	d := Decoder{B: raw[S3HeaderSize:]}
	key := d.Blob()
	if d.Err != nil || len(key) == 0 || len(key) > 1024 {
		return 0, ErrS3Format
	}
	cost := uint64(512 + 3*len(raw))
	for i := 0; i < 2; i++ {
		n, err := s3MapMetadataCost(&d)
		if err != nil {
			return 0, err
		}
		cost += n
	}
	if d.Done() != nil {
		return 0, ErrS3Format
	}
	return cost, nil
}
func s3UploadMetadataCost(raw []byte) (uint64, error) {
	if len(raw) < s3UploadHeader {
		return 0, ErrS3Format
	}
	d := Decoder{B: raw[s3UploadHeader:]}
	cost := uint64(1024 + 3*len(raw))
	for i := 0; i < 3; i++ {
		d.Blob()
	}
	for i := 0; i < 2; i++ {
		n, err := s3MapMetadataCost(&d)
		if err != nil {
			return 0, err
		}
		cost += n
	}
	d.Blob()
	d.Blob()
	parts := d.Count(10000)
	if d.Err != nil || parts > len(d.B)/54 {
		return 0, ErrS3Format
	}
	cost += uint64(parts) * 256
	for i := 0; i < parts; i++ {
		d.Take(12)
		d.Blob()
		d.Take(8)
		n, err := s3MapMetadataCost(&d)
		if err != nil {
			return 0, err
		}
		cost += n
	}
	selected := d.Count(10000)
	if d.Err != nil || selected > len(d.B)/4 {
		return 0, ErrS3Format
	}
	cost += uint64(selected) * 8
	d.Take(selected * 4)
	d.Take(32 + 16)
	d.Bool()
	if d.Bool() {
		d.Take(8)
	}
	if d.Bool() {
		d.Take(8)
		d.Blob()
	}
	d.Take(8)
	n, err := s3MapMetadataCost(&d)
	if err != nil {
		return 0, err
	}
	cost += n
	d.Blob()
	d.Take(8)
	n, err = s3MapMetadataCost(&d)
	if err != nil {
		return 0, err
	}
	cost += n
	if d.Done() != nil {
		return 0, ErrS3Format
	}
	return cost, nil
}

// ReserveMetadataMemory is also usable by embedding object adapters: returned
// buffers remain owned by the real format consumer rather than a stack frame.
func ReserveMetadataMemory(ctx context.Context, n uint64) (func(), error) {
	credit, err := reserveS3Metadata(ctx, n)
	if err != nil {
		return nil, err
	}
	return credit.Release, nil
}

// MetadataMemoryScope gives a bounded enumeration/probe its own early-release
// lifetime while preserving the SAME cumulative embedding request/node budget.
func MetadataMemoryScope(ctx context.Context) (context.Context, func()) {
	parent, _ := ctx.Value(metadataMemoryKey{}).(MetadataMemoryReservation)
	var mu sync.Mutex
	var live map[*s3MetadataRelease]struct{}
	closed := false
	reserve := func(call context.Context, n uint64) (func(), error) {
		if n > math.MaxUint64-128 {
			return nil, ErrWouldBlock
		}
		var release func()
		if parent != nil {
			var err error
			release, err = parent(call, n+128)
			if err != nil {
				return nil, err
			}
		} else {
			credit, err := reserveSDKMemory(call, s3MetadataMemory, n+128, false)
			if err != nil {
				return nil, err
			}
			release = credit.Release
		}
		// Index live states so explicit release removes bookkeeping immediately.
		var state *s3MetadataRelease
		lease := newS3MetadataLease(func() { mu.Lock(); delete(live, state); mu.Unlock(); release() })
		state = lease.state
		mu.Lock()
		if closed {
			mu.Unlock()
			lease.Release()
			return nil, ErrWouldBlock
		}
		if live == nil {
			live = make(map[*s3MetadataRelease]struct{})
		}
		live[state] = struct{}{}
		mu.Unlock()
		return lease.Release, nil
	}
	finish := func() {
		mu.Lock()
		if closed {
			mu.Unlock()
			return
		}
		closed = true
		owned := live
		live = nil
		mu.Unlock()
		for state := range owned {
			state.Release()
		}
	}
	return WithMetadataMemory(ctx, reserve), finish
}

func s3MapEncodeCost(m map[string]string) (uint64, error) {
	if len(m) > 4096 {
		return 0, ErrRange
	}
	n := uint64(128 + len(m)*128)
	for key, value := range m {
		n += uint64(len(key)+len(value))*4 + 16
	}
	return n, nil
}
func s3PutMetadataCost(key string, opt S3PutOptions) (uint64, error) {
	cost := uint64(4096 + len(key)*4)
	for _, m := range []map[string]string{opt.Headers, opt.Metadata, opt.Checksums} {
		n, err := s3MapEncodeCost(m)
		if err != nil {
			return 0, err
		}
		cost += n
	}
	return cost, nil
}
func s3UploadEncodeCost(u S3Upload) (uint64, error) {
	if len(u.Parts) > 10000 || len(u.Selected) > 10000 {
		return 0, ErrRange
	}
	cost := uint64(4096+4*(len(u.ID)+len(u.Key)+len(u.Owner)+len(u.Publication.Compare)+len(u.ResultETag))) + uint64(len(u.Parts))*512 + uint64(len(u.Selected))*16
	for _, m := range []map[string]string{u.Headers, u.Metadata, u.FinalChecksums, u.ResultHeaders} {
		n, err := s3MapEncodeCost(m)
		if err != nil {
			return 0, err
		}
		cost += n
	}
	for _, part := range u.Parts {
		n, err := s3MapEncodeCost(part.Checksums)
		if err != nil {
			return 0, err
		}
		cost += n + uint64(len(part.ETag))*4
	}
	return cost, nil
}

func retainS3Object(ctx context.Context, o S3Object) (S3Object, error) {
	cost, err := s3PutMetadataCost(o.Key, S3PutOptions{Headers: o.Headers, Metadata: o.Metadata})
	if err != nil {
		return S3Object{}, err
	}
	credit, err := reserveS3Metadata(ctx, cost+uint64(len(o.header)))
	if err != nil {
		return S3Object{}, err
	}
	o.memory = credit
	return o, nil
}
func retainS3Part(ctx context.Context, p S3Part) (S3Part, error) {
	cost, err := s3MapEncodeCost(p.Checksums)
	if err != nil {
		return S3Part{}, err
	}
	credit, err := reserveS3Metadata(ctx, cost+uint64(len(p.ETag))+256)
	if err != nil {
		return S3Part{}, err
	}
	p.memory = credit
	return p, nil
}
func (p *S3Part) ReleaseMetadata() {
	if p != nil {
		p.memory.Release()
	}
}
