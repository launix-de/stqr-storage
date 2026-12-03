// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"bytes"
	"errors"
	"io"
	"sort"

	"github.com/launix-de/stqr-storage/internal/stripelock"
)

// Truncation retains complete checksum blocks at their existing addresses.
// Only the clipped final block needs fresh bytes/CRC. All payload validation,
// decoding and encoding happen before entering the metadata publication phase.
func (v *Volume) prepareTrunc(k Key, length uint64, opts Options, guard *stripelock.Guard) (*preparedPatch, error) {
	pin, err := v.PinRead(k, 0, ^uint64(0), guard)
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer pin.Close()
	scope := v.newMetadataLease()
	defer scope.close()
	pin.shadow.metadataLease = scope
	spans, err := pin.shadow.retainSpans(pin.object, length, 0, 0)
	if err != nil {
		return nil, err
	}
	token := v.readPins.add(nil)
	p := &preparedPatch{pins: v.readPins, token: token, valid: v.readPins.bind(token, k)}
	success := false
	defer func() {
		if !success {
			p.close()
		}
	}()
	p.credit, err = v.reserveControl(uint64(len(spans))*480 + 1024)
	if err != nil {
		return nil, err
	}
	if length >= pin.info.Length {
		// Growing creates only a logical zero gap; existing physical aliases and
		// append arenas require no payload reads, copying, or CRC changes.
		p.object = cloneObject(pin.object)
		p.hash = fingerprint(opTrunc, k, 0, length, opts, nil)
		if !pin.Valid() {
			return nil, ErrBusy
		}
		success = true
		return p, nil
	}
	// References of one RAW allocation can be split by earlier ranged writes.
	// Compute its retained physical prefix once, preserving shared references.
	type rawIdentity struct{ location, stored, checksums uint64 }
	ends := make(map[rawIdentity]uint64)
	for _, s := range spans {
		if s.Codec == Raw && !s.Direct {
			id := rawIdentity{s.Location, s.Stored, s.Checksums}
			ends[id] = max(ends[id], s.Skip+s.Length)
		}
	}
	type clippedRaw struct {
		prefix dataSpan
		tail   dataSpan
		start  uint64
	}
	clipped := make(map[rawIdentity]clippedRaw)
	var out []dataSpan
	stage := func(logical uint64, data []byte, codec Compression) (dataSpan, error) {
		stageOpts := opts
		stageOpts.RequestID = ID{}
		stageOpts.Compression = Codec(codec)
		stageOpts.DeferPayloadPreconditions = true
		stageOpts.forcePayloadAllocation = true
		r, e := v.BeginPayload(k, PayloadPut, 0, uint64(len(data)), stageOpts, nil, guard)
		if e != nil {
			return dataSpan{}, e
		}
		p.parts = append(p.parts, r)
		if e = r.WriteFrom(bytes.NewReader(data)); e == nil {
			e = r.Seal()
		}
		if e == nil {
			e = r.prepareTail(guard)
		}
		if e != nil {
			return dataSpan{}, e
		}
		if len(r.spans) != 1 {
			return dataSpan{}, ErrCorrupt
		}
		s := r.spans[0]
		s.Offset = logical
		return s, nil
	}
	for _, s := range spans {
		if s.Codec != Raw && !s.Direct {
			out = append(out, s)
			continue
		}
		if s.Codec != Raw || s.Direct {
			decoded := s.Stored
			if s.Direct {
				decoded = s.Checksums >> 32
			}
			if s.Skip == 0 && s.Length == decoded {
				out = append(out, s)
				continue
			}
			credit, e := v.reserveControl(s.Length)
			if e != nil {
				return nil, e
			}
			buf := make([]byte, s.Length)
			_, e = pin.ReadAt(buf, int64(s.Offset))
			if e == io.EOF {
				e = nil
			}
			var next dataSpan
			if e == nil {
				next, e = stage(s.Offset, buf, s.Codec)
			}
			if credit != nil {
				credit.Release()
			}
			if e != nil {
				return nil, e
			}
			out = append(out, next)
			continue
		}
		id := rawIdentity{s.Location, s.Stored, s.Checksums}
		end := ends[id]
		if end >= s.Stored {
			s.Capacity = s.Stored
			out = append(out, s)
			continue
		}
		cut, ok := clipped[id]
		if !ok {
			full := end / BlockSize * BlockSize
			cut.prefix = s
			cut.prefix.Stored = full
			cut.prefix.Capacity = full
			cut.prefix.Skip = 0
			cut.start = full
			if full == BlockSize {
				if s.Checksums == 0 {
					return nil, ErrCorrupt
				}
				var crc [4]byte
				if err = pin.shadow.readBytes(crc[:], s.Checksums); err != nil {
					return nil, err
				}
				cut.prefix.CRC = diskOrder.Uint32(crc[:])
				cut.prefix.Checksums = 0
			}
			if end > full {
				// Use an original logical reference to verify and decode the physical
				// boundary block; aliases may expose only disjoint pieces of that block.
				credit, e := v.reserveControl(end - full)
				if e != nil {
					return nil, e
				}
				buf := make([]byte, end-full)
				source := s
				source.Offset = 0
				source.Skip = full
				source.Length = end - full
				boundary := &object{Info: Info{Length: end - full}, Spans: []dataSpan{source}}
				viewCredit, e := pin.shadow.reserveReadView(boundary, 0, end-full)
				if e != nil {
					if credit != nil {
						credit.Release()
					}
					return nil, e
				}
				view, e := pin.shadow.objectReadView(boundary, 0, end-full)
				err = e
				if err == nil {
					at := 0
					for _, part := range view.Segments {
						if part.Data != nil {
							copy(buf[at:], part.Data)
						}
						at += int(part.Length)
					}
				}
				if viewCredit != nil {
					viewCredit.Release()
				}
				// objectReadView verifies the original checksum block, including bytes
				// outside the retained logical slice, before returning its clipped data.
				if err == nil {
					cut.tail, err = stage(0, buf, Raw)
				}
				if credit != nil {
					credit.Release()
				}
				if err != nil {
					return nil, err
				}
			}
			clipped[id] = cut
		}
		from, to := s.Skip, s.Skip+s.Length
		if from < cut.prefix.Stored {
			n := min(to, cut.prefix.Stored) - from
			a := cut.prefix
			a.Offset = s.Offset
			a.Skip = from
			a.Length = n
			out = append(out, a)
		}
		if to > cut.start {
			a := cut.tail
			start := max(from, cut.start)
			a.Offset = s.Offset + start - from
			a.Skip = start - cut.start
			a.Length = to - start
			out = append(out, a)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Offset < out[j].Offset })
	p.object = cloneObject(pin.object)
	p.object.Spans = out
	p.object.Segmented = len(out) > 1
	p.object.ListBlocks = nil
	p.object.ListHead = 0
	p.object.ListTail = 0
	p.hash = fingerprint(opTrunc, k, 0, length, opts, nil)
	if !pin.Valid() {
		return nil, ErrBusy
	}
	success = true
	return p, nil
}
