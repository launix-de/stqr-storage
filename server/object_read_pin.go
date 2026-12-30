// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"io"

	"github.com/launix-de/stqr-storage/volume"
)

type bucketReadPin struct {
	info         volume.Info
	length       uint64
	reader       *io.SectionReader
	mapped       *volume.PinnedRead
	mappedOffset uint64
	release      func()
}

func (p *bucketReadPin) Close() {
	if p != nil && p.release != nil {
		p.release()
	}
}
func (p *bucketReadPin) WriteTo(dst io.Writer) (int64, error) {
	if p.mapped != nil {
		var written int64
		for offset := uint64(0); offset < p.length; {
			n := min(p.length-offset, uint64(volume.MaxBufferedRead))
			err := p.mapped.WithRangeView(p.mappedOffset+offset, n, func(view volume.ReadView) error {
				count, err := view.WriteTo(dst)
				written += count
				return err
			})
			if err != nil {
				return written, err
			}
			offset += n
		}
		return written, nil
	}
	return io.Copy(dst, io.NewSectionReader(p.reader, 0, int64(p.length)))
}

func localBucketRead(pin *volume.PinnedRead) *bucketReadPin {
	return &bucketReadPin{info: pin.Info(), length: pin.Length(), reader: io.NewSectionReader(pin, 0, int64(pin.Length())), mapped: pin, release: func() { _ = pin.Close() }}
}

// A read-through COW snapshot owns the same generic object bytes as a local
// read. No client format is interpreted and no intermediate payload is staged.
func (b *Bucket) pinRead(ctx context.Context, p principal, id volume.ObjectID, offset, length uint64, condition *volume.Options) (*bucketReadPin, error) {
	if _, err := b.authorize(p, BucketRead); err != nil {
		return nil, err
	}
	pin, description, prior, err := b.pinLocalRead(ctx, p, id, offset, length, condition)
	if err == nil {
		return localBucketRead(pin), nil
	}
	if !errors.Is(err, volume.ErrNotFound) || prior.Deleted || len(description.ClonePeers) == 0 {
		return nil, b.absenceError(id, prior, err)
	}
	return b.pinInheritedRead(ctx, id, offset, length, condition)
}

func (b *Bucket) pinInheritedRead(ctx context.Context, id volume.ObjectID, offset, length uint64, condition *volume.Options) (*bucketReadPin, error) {
	snapshot, err := b.server.cowLogicalSnapshot(ctx, b.ID(), id, false)
	if err != nil {
		return nil, err
	}
	if snapshot == nil || snapshot.Info.Deleted {
		snapshot.close()
		return nil, volume.ErrNotFound
	}
	failed := true
	defer func() {
		if failed {
			snapshot.close()
		}
	}()
	info := snapshot.Info
	if condition != nil {
		if condition.ExpectedLength != nil && *condition.ExpectedLength != info.Length {
			return nil, volume.ErrPrecondition
		}
		if condition.Compare != nil {
			start, n := condition.CompareOffset, uint64(len(condition.Compare))
			if start > info.Length || n > info.Length-start {
				return nil, volume.ErrPrecondition
			}
			credit, ok := b.server.reserveOperationMemory(ctx, min(n, 64<<10))
			if !ok {
				return nil, fail(503, "comparison memory budget busy; retry")
			}
			defer credit.Release()
			actual := make([]byte, int(min(n, 64<<10)))
			for at := uint64(0); at < n; {
				count := min(uint64(len(actual)), n-at)
				got, readErr := snapshot.Data.ReadAt(actual[:int(count)], int64(start+at))
				if readErr != nil && readErr != io.EOF {
					return nil, readErr
				}
				if uint64(got) != count {
					return nil, io.ErrUnexpectedEOF
				}
				if !bytes.Equal(actual[:got], condition.Compare[at:at+count]) {
					return nil, volume.ErrPrecondition
				}
				at += count
			}
		}
	}
	// Match native conditional reads: validate the captured object's predicates
	// before range bounds, while the inherited snapshot still owns its bytes.
	if offset > info.Length {
		return nil, volume.ErrRange
	}
	length = min(length, info.Length-offset)
	if snapshot.store != nil {
		touchConnectionVolume(ctx, snapshot.store, snapshot.generation)
	}
	read := &bucketReadPin{info: info, length: length, reader: io.NewSectionReader(snapshot.Data, int64(offset), int64(length)), release: snapshot.close}
	if mapped, ok := snapshot.Data.(*volume.PinnedRead); ok {
		mapped.MarkForeground()
		read.mapped = mapped
		read.mappedOffset = offset
	}
	failed = false
	return read, nil
}

// A concrete placement already identifies the store. Only legacy cohorts
// and mutations tracking negative reads need a separate selection proof.
func (b *Bucket) pinAdmittedRead(ctx context.Context, admission *objectAdmission, description BucketDescription, offset, length uint64, condition *volume.Options) (*volume.Volume, *volume.PinnedRead, volume.Info, error) {
	key := admission.key
	v, err := b.server.objectOwnerVolume(key.Bucket, key.Object, true)
	if err != nil {
		return nil, nil, volume.Info{}, err
	}
	if err = b.server.checkObjectBinding(ctx, key.Bucket, key.Object, true); err != nil {
		return nil, nil, volume.Info{}, err
	}
	if track := negativeReadTracker(ctx); v == nil || track != nil {
		cohort := b.membershipProof(description, key, volume.ID{})
		cohort.bind(admission)
		cohort.negativeRead = track
		var info volume.Info
		v, info, _, err = b.selectVolumeProofTry(description, key, volume.ID{}, false, cohort)
		if err != nil {
			return nil, nil, info, err
		}
		if info.Deleted {
			return v, nil, info, volume.ErrNotFound
		}
	}
	var opts volume.Options
	if condition != nil {
		opts = *condition
	}
	pin, info, err := v.PinReadRecord(key, offset, length, opts, admission.guard)
	return v, pin, info, err
}

// Authorization, exact cohort selection and immutable native capture share one
// complete read mask. Only the resulting byte pin survives its release; native
// metadata contention unwinds the mask before the caller waits and reselects.
func (b *Bucket) pinLocalRead(ctx context.Context, p principal, id volume.ObjectID, offset, length uint64, condition *volume.Options) (*volume.PinnedRead, BucketDescription, volume.Info, error) {
	return b.pinLocalReadPermission(ctx, p, id, offset, length, condition, BucketRead)
}

// APPEND-only callers may inspect metadata but never bytes or predicates.
func (b *Bucket) pinLocalReadPermission(ctx context.Context, p principal, id volume.ObjectID, offset, length uint64, condition *volume.Options, permission BucketPermissions) (*volume.PinnedRead, BucketDescription, volume.Info, error) {
	if permission != BucketRead && (length != 0 || condition != nil) {
		return nil, BucketDescription{}, volume.Info{}, ErrBucketForbidden
	}
	if err := b.admitRestartedCopy(ctx, p, permission, volume.Key{Bucket: b.ID(), Object: id}); err != nil {
		return nil, BucketDescription{}, volume.Info{}, err
	}
	for {
		admission, err := acquireObjectAdmission(ctx, b, p, id, volume.ID{}, false, nil)
		if err != nil {
			return nil, BucketDescription{}, volume.Info{}, err
		}
		image := b.server.placement.Load()
		pin, d, prior, err := func() (*volume.PinnedRead, BucketDescription, volume.Info, error) {
			defer admission.Close()
			description, e := b.authorize(p, permission)
			if e != nil {
				return nil, description, volume.Info{}, e
			}
			v, pin, prior, e := b.pinAdmittedRead(ctx, admission, description, offset, length, condition)
			if e != nil {
				return nil, description, prior, e
			}
			pin.MarkForeground()
			touchConnectionVolume(ctx, v, pin.Generation())
			return pin, description, pin.Info(), nil
		}()
		var rangeWait *rangeSnapshotWait
		if errors.As(err, &rangeWait) {
			if e := rangeWait.wait(ctx); e != nil {
				return nil, d, prior, e
			}
			continue // Reacquire the complete mask and recheck owner/ACL.
		}
		var wait *metadataAdmissionWait
		if !errors.As(err, &wait) {
			if check := b.verifyReadCopy(ctx, id, image); check != nil {
				if pin != nil {
					pin.Close()
				}
				return nil, d, volume.Info{}, check
			}
			return pin, d, prior, err
		}
		ready, e := b.server.waitUserMetadata(ctx, wait.volume, b.ID())
		if e != nil {
			return nil, d, prior, e
		}
		ready.Close()
	}
}
