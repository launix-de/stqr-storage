// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"errors"
	"io"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

// Request-scoped adapter. The HTTP operation authorizes the user's grant first;
// the frontend's private operation grant permits internal reads/CAS needed even
// by write-only/delete-only users. It is never exposed as a native connection.
type s3Store struct {
	b *Bucket
	p principal
}

// All S3 operations, including copy and background multipart recovery, use
// bucket-object routing. The cleanup bounds private credentials to this caller.
func (s *Server) openS3(ctx context.Context, b *Bucket, p principal) (*client.S3, func(), error) {
	if err := s.openBucketFormat(ctx, b.ID().String(), "s3", p); err != nil {
		return nil, nil, err
	}
	if view := s.currentSystem.Load(); s.controller != nil && view != nil && len(view.manifest.Membership.Members) > 1 {
		connection, err := s.openFrontend(ctx, b.ID(), p, "s3")
		if err != nil {
			return nil, nil, err
		}
		return client.NewS3(s3HybridStore{S3Store: connection, native: s3Store{b: b, p: p}}), func() { _ = connection.Close() }, nil
	}
	return client.NewS3(s3Store{b: b, p: p}), func() {}, nil
}

func s3NativeError(err error) error {
	switch {
	case errors.Is(err, volume.ErrNotFound):
		return client.ErrNotFound
	case errors.Is(err, volume.ErrPrecondition):
		return client.ErrPrecondition
	case errors.Is(err, volume.ErrFull):
		return client.ErrFull
	case err != nil && objectStatus(err) == 507:
		return client.ErrFull
	case errors.Is(err, volume.ErrRange):
		return client.ErrRange
	}
	return err
}
func s3Info(i volume.Info) client.ObjectInfo {
	return client.ObjectInfo{Length: i.Length}
}
func (s s3Store) Get(ctx context.Context, id client.ObjectID) ([]byte, client.ObjectInfo, error) {
	buffer := &s3MetadataBuffer{ctx: ctx}
	i, _, e := s.b.CopyTo(ctx, s.p, volume.ObjectID(id), 0, ^uint64(0), buffer)
	if e != nil {
		buffer.Close()
		return nil, s3Info(i), s3NativeError(e)
	}
	return buffer.data, s3Info(i), nil
}
func (s s3Store) GetRange(ctx context.Context, id client.ObjectID, off, n uint64) ([]byte, client.ObjectInfo, error) {
	buffer := &s3MetadataBuffer{ctx: ctx}
	i, _, e := s.b.CopyTo(ctx, s.p, volume.ObjectID(id), off, n, buffer)
	if e != nil {
		buffer.Close()
		return nil, s3Info(i), s3NativeError(e)
	}
	return buffer.data, s3Info(i), nil
}
func (s s3Store) CAS(ctx context.Context, id client.ObjectID, off uint64, expected, replacement []byte, opt client.CASOptions) (client.ObjectInfo, error) {
	i, e := s.b.CAS(ctx, s.p, volume.ObjectID(id), off, expected, replacement, volume.Options{RequestID: volume.ID(opt.RequestID), Accepted: opt.Accepted, ExpectedLength: opt.ExpectedLength, CompareOffset: opt.CompareOffset, Compare: opt.Compare, CreateOnly: opt.Absent, WholeObject: opt.Scope == client.CASObject})
	return s3Info(i), s3NativeError(e)
}
func (s s3Store) PutFrom(ctx context.Context, id client.ObjectID, src io.Reader, n uint64, opt client.PutOptions) (client.ObjectInfo, error) {
	i, e := s.b.PutReader(ctx, s.p, volume.ObjectID(id), src, n, volume.Options{RequestID: volume.ID(opt.RequestID), Accepted: opt.Accepted, CreateOnly: opt.Absent, ExpectedLength: opt.ExpectedLength, CompareOffset: opt.CompareOffset, Compare: opt.Compare})
	return s3Info(i), s3NativeError(e)
}
func (s s3Store) GetRangeTo(ctx context.Context, id client.ObjectID, off, n uint64, dst io.Writer) (client.ObjectInfo, error) {
	i, _, e := s.b.CopyTo(ctx, s.p, volume.ObjectID(id), off, n, dst)
	return s3Info(i), s3NativeError(e)
}

func (s s3Store) GetRangeToMatching(ctx context.Context, id client.ObjectID, off, n uint64, condition client.ReadCondition, dst io.Writer) (client.ObjectInfo, error) {
	i, _, e := s.b.copyToChecked(ctx, s.p, volume.ObjectID(id), off, n, dst, &volume.Options{ExpectedLength: condition.Length, CompareOffset: condition.Offset, Compare: condition.Bytes})
	return s3Info(i), s3NativeError(e)
}
func (s s3Store) Delete(ctx context.Context, id client.ObjectID, opt client.DeleteOptions) error {
	return s3NativeError(s.b.Delete(ctx, s.p, volume.ObjectID(id), volume.Options{RequestID: volume.ID(opt.RequestID), Accepted: opt.Accepted, ExpectedLength: opt.ExpectedLength, CompareOffset: opt.CompareOffset, Compare: opt.Compare}))
}
func (s s3Store) ScanObjects(ctx context.Context, after *client.ObjectID, limit uint32) ([]client.ObjectEntry, *client.ObjectID, error) {
	release, e := client.ReserveMetadataMemory(ctx, uint64(limit)*256+512)
	if e != nil {
		return nil, nil, e
	}
	d, e := s.b.authorize(s.p, BucketRead)
	if e != nil {
		release()
		return nil, nil, e
	}
	var cursor *volume.ObjectID
	if after != nil {
		id := volume.ObjectID(*after)
		cursor = &id
	}
	records, next, more, e := s.b.scanCluster(ctx, d, s.p, cursor, int(limit))
	if e != nil {
		release()
		return nil, nil, e
	}
	out := make([]client.ObjectEntry, 0, len(records))
	for _, r := range records {
		out = append(out, client.ObjectEntry{ID: client.ObjectID(r.Key.Object), Length: r.Info.Length})
	}
	if !more {
		return out, nil, nil
	}
	id := client.ObjectID(next)
	return out, &id, nil
}

// Sync is requested explicitly by the S3 adapter before publishing its durable
// HTTP acknowledgement. Ordinary storage operations do not issue this fence.
func (s s3Store) Sync(ctx context.Context) error {
	if _, err := s.b.authorize(s.p, BucketRead); err != nil {
		return s3NativeError(err)
	}
	server := s.b.server
	mark, pending := server.acceptedMark(s.b.ID())
	if !pending {
		return nil
	}
	e := client.Encoder{}
	e.ID(client.BucketID(s.b.ID()))
	e.ID(mark.Boot)
	e.U64(mark.Sequence)
	_, _, err := server.executeSync(ctx, client.Message{Opcode: client.BucketSync, Body: e.B}, nil, s.p)
	return s3NativeError(err)
}
