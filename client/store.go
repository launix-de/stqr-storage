// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"io"

	"github.com/launix-de/stqr-storage/internal/transfer"
)

// ObjectStore is already bound to one bucket by Dial. Object IDs are supplied
// directly; no operation accepts another bucket or a server-side filename.
// Frontends (FUSE/S3/blockdevice) keep their metadata in ordinary objects.
type ObjectStore interface {
	Get(context.Context, ObjectID) ([]byte, ObjectInfo, error)
	GetRange(context.Context, ObjectID, uint64, uint64) ([]byte, ObjectInfo, error)
	Put(context.Context, ObjectID, []byte, PutOptions) (ObjectInfo, error)
	PutRange(context.Context, ObjectID, uint64, []byte, PutOptions) (ObjectInfo, error)
	Append(context.Context, ObjectID, []byte, AppendOptions) (AppendResult, error)
	Trunc(context.Context, ObjectID, uint64, TruncOptions) (ObjectInfo, error)
	Delete(context.Context, ObjectID, DeleteOptions) error
	Stat(context.Context, ObjectID) (ObjectInfo, error)
	CAS(context.Context, ObjectID, uint64, []byte, []byte, CASOptions) (ObjectInfo, error)
}

type StreamingObjectStore interface {
	GetTo(context.Context, ObjectID, io.Writer) (ObjectInfo, error)
	GetRangeTo(context.Context, ObjectID, uint64, uint64, io.Writer) (ObjectInfo, error)
	PutFrom(context.Context, ObjectID, io.Reader, uint64, PutOptions) (ObjectInfo, error)
	PutRangeFrom(context.Context, ObjectID, uint64, io.Reader, uint64, PutOptions) (ObjectInfo, error)
	AppendFrom(context.Context, ObjectID, io.Reader, uint64, AppendOptions) (AppendResult, error)
}

var _ ObjectStore = (*Client)(nil)
var _ StreamingObjectStore = (*Client)(nil)

const maxBufferedObject = 16 << 20
const objectGet uint16 = 0x0100
const objectGetRange uint16 = 0x0101
const objectPut uint16 = 0x0102
const objectPutRange uint16 = 0x0103
const objectAppend uint16 = 0x0104
const objectTrunc uint16 = 0x0105
const objectDelete uint16 = 0x0106
const objectStat uint16 = 0x0107
const objectCAS uint16 = 0x0108

func (c *Client) objectRef(e *Encoder, id ObjectID) {
	e.ID(c.bucket)
	if key, encrypted := c.encryptedKey(); encrypted {
		id = encryptObjectID(key, id)
	}
	e.B = append(e.B, id[:]...)
	e.U64(0)
	e.U64(0)
	c.mu.Lock()
	runtime := c.runtime
	if c.clusterRouting {
		runtime = ID{}
	}
	c.mu.Unlock()
	e.ID(runtime) // TODO(multinode): map revision/epoch and per-range runtime.
}
func encodePrecondition(e *Encoder, o MutationOptions) error {
	e.Bool(o.ExpectedLength != nil)
	if o.ExpectedLength != nil {
		e.U64(*o.ExpectedLength)
	}
	e.Bool(o.Absent)
	e.Bool(o.Compare != nil)
	if o.Compare != nil {
		e.U64(o.CompareOffset)
		e.Blob(o.Compare)
	}
	return nil
}
func readObjectInfo(d *Decoder) ObjectInfo {
	o := ObjectInfo{Length: d.U64()}
	if d.Bool() {
		var hash [32]byte
		copy(hash[:], d.Take(32))
		o.PayloadDigest = &hash
	}
	o.Flags = d.U32()
	o.RuntimeID = d.ID()
	o.LayoutVersion = d.U16()
	return o
}
func (c *Client) Get(ctx context.Context, id ObjectID) ([]byte, ObjectInfo, error) {
	if key, encrypted := c.encryptedKey(); encrypted {
		return c.encryptedGet(ctx, key, id, 0, 0, false)
	}
	return c.getBuffered(ctx, id, 0, 0, false)
}
func (c *Client) GetRange(ctx context.Context, id ObjectID, offset, length uint64) ([]byte, ObjectInfo, error) {
	if key, encrypted := c.encryptedKey(); encrypted {
		return c.encryptedGet(ctx, key, id, offset, length, true)
	}
	return c.getBuffered(ctx, id, offset, length, true)
}

type objectBuffer struct{ bytes.Buffer }

func (b *objectBuffer) Write(p []byte) (int, error) {
	if len(p) > maxBufferedObject-b.Len() {
		return 0, ErrTooLarge
	}
	return b.Buffer.Write(p)
}
func (c *Client) getBuffered(ctx context.Context, id ObjectID, off, length uint64, ranged bool) ([]byte, ObjectInfo, error) {
	var b objectBuffer
	info, e := c.getTo(ctx, id, off, length, ranged, &b)
	if e != nil {
		return nil, info, e
	}
	return b.Bytes(), info, nil
}

// GetTo sends tentative validated chunks directly to dst; an END digest must
// still succeed before the operation is complete. On error discard the partial
// output: it is never automatically replayed into the same sink. Slow sinks
// exceeding the bounded per-request mailbox receive ErrWouldBlock. Prefer
// bounded GetRangeTo chunks for large slow destinations (with application read
// conditions if consistency across separate requests is required).
func (c *Client) GetTo(ctx context.Context, id ObjectID, dst io.Writer) (ObjectInfo, error) {
	if key, encrypted := c.encryptedKey(); encrypted {
		return c.encryptedGetTo(ctx, key, id, 0, 0, false, nil, dst)
	}
	return c.getTo(ctx, id, 0, 0, false, dst)
}
func (c *Client) GetRangeTo(ctx context.Context, id ObjectID, off, length uint64, dst io.Writer) (ObjectInfo, error) {
	if key, encrypted := c.encryptedKey(); encrypted {
		return c.encryptedGetTo(ctx, key, id, off, length, true, nil, dst)
	}
	return c.getTo(ctx, id, off, length, true, dst)
}

// GetRangeToMatching checks application bytes/length before copying a range.
func (c *Client) GetRangeToMatching(ctx context.Context, id ObjectID, off, length uint64, condition ReadCondition, dst io.Writer) (ObjectInfo, error) {
	if key, encrypted := c.encryptedKey(); encrypted {
		return c.encryptedGetTo(ctx, key, id, off, length, true, &condition, dst)
	}
	return c.getToChecked(ctx, id, off, length, true, dst, &condition)
}
func (c *Client) getTo(ctx context.Context, id ObjectID, off, length uint64, ranged bool, dst io.Writer) (ObjectInfo, error) {
	return c.getToChecked(ctx, id, off, length, ranged, dst, nil)
}
func (c *Client) getToChecked(ctx context.Context, id ObjectID, off, length uint64, ranged bool, dst io.Writer, condition *ReadCondition) (ObjectInfo, error) {
	ctx = c.memoryContext(ctx)
	if e := c.ready(ctx); e != nil {
		return ObjectInfo{}, e
	}
	if dst == nil || ranged && length > ^uint64(0)-off {
		return ObjectInfo{}, ErrRange
	}
	e := Encoder{}
	c.objectRef(&e, id)
	op := objectGet
	if ranged {
		op = objectGetRange
		e.U64(off)
		e.U64(length)
	}
	e.Bool(condition != nil)
	if condition != nil {
		e.Bool(condition.Length != nil)
		if condition.Length != nil {
			e.U64(*condition.Length)
		}
		e.U64(condition.Offset)
		e.Blob(condition.Bytes)
	}
	r, err := c.do(context.WithValue(ctx, incomingSinkKey{}, &observedSink{ctx: ctx, dst: dst}), op, e.B, ID{}, false, nil)
	if err != nil {
		return ObjectInfo{}, err
	}
	defer r.close()
	d := Decoder{B: r.result}
	info := readObjectInfo(&d)
	var rangeLength uint64
	if ranged {
		d.U64()
		rangeLength = d.U64()
		total := d.U64()
		if total != info.Length {
			d.Err = ErrProtocol
		}
	}
	mode, total, digest, data := decodeTransfer(&d)
	if d.Done() != nil {
		return ObjectInfo{}, ErrProtocol
	}
	if !ranged && total != info.Length || ranged && total != rangeLength {
		return ObjectInfo{}, ErrProtocol
	}
	if mode == 0 {
		if r.transfer != nil {
			return info, ErrProtocol
		}
		if uint64(len(data)) != total || transfer.Sum(data, r.source != nil && r.source.capabilities&CapabilityRawTransfer != 0) != digest {
			return info, ErrProtocol
		}
		if err := c.acceptObjectInfo(info); err != nil {
			return info, err
		}
		if len(data) == 0 {
			return info, nil
		}
		n, err := dst.Write(data)
		if err == nil && n != len(data) {
			err = io.ErrShortWrite
		}
		return info, err
	}
	if (mode != 1 && mode != 2) || len(data) != 0 || r.transfer == nil || !r.transfer.ended || r.transfer.length != total || (mode == 1 && r.transfer.digest != digest) || mode == 2 && (r.source == nil || r.source.capabilities&CapabilityDigestTrailer == 0) {
		return info, ErrProtocol
	}
	if err := c.acceptObjectInfo(info); err != nil {
		return info, err
	}
	return info, nil // the request worker delivered bounded chunks before END validation
}
func decodeTransfer(d *Decoder) (mode uint8, total uint64, digest [32]byte, inline []byte) {
	mode = d.U8()
	total = d.U64()
	if mode != 2 {
		copy(digest[:], d.Take(32))
	}
	inline = d.Blob()
	if mode > 2 {
		d.Err = ErrProtocol
	}
	return
}
func (c *Client) Stat(ctx context.Context, id ObjectID) (ObjectInfo, error) {
	if key, encrypted := c.encryptedKey(); encrypted {
		return c.encryptedStat(ctx, key, id)
	}
	return c.rawStat(ctx, id)
}
func (c *Client) rawStat(ctx context.Context, id ObjectID) (ObjectInfo, error) {
	if e := c.ready(ctx); e != nil {
		return ObjectInfo{}, e
	}
	e := Encoder{}
	c.objectRef(&e, id)
	r, err := c.do(ctx, objectStat, e.B, ID{}, false, nil)
	if err != nil {
		return ObjectInfo{}, err
	}
	defer r.close()
	d := Decoder{B: r.result}
	info := readObjectInfo(&d)
	if d.Done() != nil {
		return ObjectInfo{}, ErrProtocol
	}
	if err := c.acceptObjectInfo(info); err != nil {
		return info, err
	}
	return info, nil
}
func (c *Client) Put(ctx context.Context, id ObjectID, data []byte, opt PutOptions) (ObjectInfo, error) {
	if key, encrypted := c.encryptedKey(); encrypted {
		return c.encryptedPut(ctx, key, id, data, opt)
	}
	r, e := c.writePayload(ctx, objectPut, id, 0, bytes.NewReader(data), uint64(len(data)), opt)
	return r.ObjectInfo, e
}
func (c *Client) PutRange(ctx context.Context, id ObjectID, off uint64, data []byte, opt PutOptions) (ObjectInfo, error) {
	if key, encrypted := c.encryptedKey(); encrypted {
		return c.encryptedPutRange(ctx, key, id, off, data, opt)
	}
	r, e := c.writePayload(ctx, objectPutRange, id, off, bytes.NewReader(data), uint64(len(data)), opt)
	return r.ObjectInfo, e
}
func (c *Client) Append(ctx context.Context, id ObjectID, data []byte, opt AppendOptions) (AppendResult, error) {
	if key, encrypted := c.encryptedKey(); encrypted {
		return c.encryptedAppend(ctx, key, id, data, opt)
	}
	return c.writePayload(ctx, objectAppend, id, 0, bytes.NewReader(data), uint64(len(data)), opt)
}

// PutFrom consumes exactly length bytes. Sources above16MiB must implement
// io.ReadSeeker and remain immutable until return; one-shot sources use finite
// shared compatibility RAM and never spill to a temporary file. Retries reuse
// the same request ID and regenerate wire mode for the selected owner's caps.
func (c *Client) PutFrom(ctx context.Context, id ObjectID, src io.Reader, length uint64, opt PutOptions) (ObjectInfo, error) {
	if key, encrypted := c.encryptedKey(); encrypted {
		return c.encryptedPutFrom(ctx, key, id, src, length, opt)
	}
	r, e := c.writePayload(ctx, objectPut, id, 0, src, length, opt)
	return r.ObjectInfo, e
}
func (c *Client) PutRangeFrom(ctx context.Context, id ObjectID, off uint64, src io.Reader, length uint64, opt PutOptions) (ObjectInfo, error) {
	if key, encrypted := c.encryptedKey(); encrypted {
		return c.encryptedPutRangeFrom(ctx, key, id, off, src, length, opt)
	}
	r, e := c.writePayload(ctx, objectPutRange, id, off, src, length, opt)
	return r.ObjectInfo, e
}
func (c *Client) AppendFrom(ctx context.Context, id ObjectID, src io.Reader, length uint64, opt AppendOptions) (AppendResult, error) {
	if key, encrypted := c.encryptedKey(); encrypted {
		return c.encryptedAppendFrom(ctx, key, id, src, length, opt)
	}
	return c.writePayload(ctx, objectAppend, id, 0, src, length, opt)
}
func (c *Client) Trunc(ctx context.Context, id ObjectID, length uint64, opt TruncOptions) (ObjectInfo, error) {
	if key, encrypted := c.encryptedKey(); encrypted {
		return c.encryptedTrunc(ctx, key, id, length, opt)
	}
	return c.rawTrunc(ctx, id, length, opt)
}
func (c *Client) rawTrunc(ctx context.Context, id ObjectID, length uint64, opt TruncOptions) (ObjectInfo, error) {
	if e := c.ready(ctx); e != nil {
		return ObjectInfo{}, e
	}
	e := Encoder{}
	c.objectRef(&e, id)
	e.U64(length)
	if err := encodePrecondition(&e, opt); err != nil {
		return ObjectInfo{}, err
	}
	r, err := c.do(withAccepted(ctx, opt.Accepted), objectTrunc, e.B, opt.RequestID, true, nil)
	if err != nil {
		return ObjectInfo{}, err
	}
	defer r.close()
	d := Decoder{B: r.result}
	info := readObjectInfo(&d)
	if d.Done() != nil {
		return ObjectInfo{}, ErrProtocol
	}
	if err := c.acceptObjectInfo(info); err != nil {
		return info, err
	}
	return info, nil
}
func (c *Client) Delete(ctx context.Context, id ObjectID, opt DeleteOptions) error {
	if key, encrypted := c.encryptedKey(); encrypted {
		return c.encryptedDelete(ctx, key, id, opt)
	}
	return c.rawDelete(ctx, id, opt)
}
func (c *Client) rawDelete(ctx context.Context, id ObjectID, opt DeleteOptions) error {
	if e := c.ready(ctx); e != nil {
		return e
	}
	e := Encoder{}
	c.objectRef(&e, id)
	if err := encodePrecondition(&e, opt); err != nil {
		return err
	}
	r, err := c.do(withAccepted(ctx, opt.Accepted), objectDelete, e.B, opt.RequestID, true, nil)
	defer r.close()
	if err == nil && len(r.result) != 0 {
		return ErrProtocol
	}
	return err
}

// CAS in range scope compares missing bytes beyond EOF as zero and grows the object on
// success. A mismatch leaves the object unchanged; CASObject compares exact length.
func (c *Client) CAS(ctx context.Context, id ObjectID, off uint64, expected, replacement []byte, opt CASOptions) (ObjectInfo, error) {
	if key, encrypted := c.encryptedKey(); encrypted {
		return c.encryptedCAS(ctx, key, id, off, expected, replacement, opt)
	}
	return c.rawCAS(ctx, id, off, expected, replacement, opt)
}
func (c *Client) rawCAS(ctx context.Context, id ObjectID, off uint64, expected, replacement []byte, opt CASOptions) (ObjectInfo, error) {
	if e := c.ready(ctx); e != nil {
		return ObjectInfo{}, e
	}
	if opt.Scope > CASObject || opt.Scope == CASRange && len(expected) != len(replacement) || opt.Scope == CASObject && off != 0 || uint64(len(replacement)) > ^uint64(0)-off {
		return ObjectInfo{}, ErrRange
	}
	if uint64(len(expected))+uint64(len(replacement)) > MaxMessage-20 {
		return ObjectInfo{}, ErrTooLarge
	}
	e := Encoder{}
	c.objectRef(&e, id)
	e.U8(uint8(opt.Scope))
	e.U64(off)
	if err := encodePrecondition(&e, opt.MutationOptions); err != nil {
		return ObjectInfo{}, err
	}
	e.Blob(expected)
	e.Blob(replacement)
	if len(e.B) > MaxMessage-20 {
		return ObjectInfo{}, ErrTooLarge
	}
	r, err := c.do(withAccepted(ctx, opt.Accepted), objectCAS, e.B, opt.RequestID, true, nil)
	if err != nil {
		return ObjectInfo{}, err
	}
	defer r.close()
	d := Decoder{B: r.result}
	info := readObjectInfo(&d)
	if d.Done() != nil {
		return ObjectInfo{}, ErrProtocol
	}
	if err := c.acceptObjectInfo(info); err != nil {
		return info, err
	}
	return info, nil
}
