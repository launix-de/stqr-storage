// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"io"
)

// A compressed ranged edit owns fresh final bytes for the affected codec
// chunks only. Adjacent untouched chunks keep their addresses. Decode, patch,
// encode and checksum work all precede the metadata publication phase.
func (v *Volume) prepareCompressedRange(k Key, op uint8, offset uint64, data, expected []byte, opts Options, guard *stripelock.Guard) (*PayloadReservation, error) {
	if op != opPutRange && op != opCAS || opts.WholeObject || len(data) == 0 {
		return nil, nil
	}
	pin, err := v.PinRead(k, 0, ^uint64(0), guard)
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer pin.Close()
	if pin.info.Compression == Raw {
		return nil, nil
	}
	start, end := offset, offset+uint64(len(data))
	if end < offset {
		return nil, ErrRange
	}
	for _, original := range pin.object.Spans {
		if original.Offset >= end || original.Offset+original.Length <= offset {
			continue
		}
		spans := []dataSpan{original}
		var metadataCredit *memorybudget.Credit
		if original.Codec != Raw && !original.Direct {
			var header [8]byte
			if err = pin.shadow.readBytes(header[:], original.Location); err != nil {
				return nil, err
			}
			count := diskOrder.Uint64(header[:])
			if count > (original.Stored-8)/32 {
				return nil, ErrCorrupt
			}
			credit, e := v.reserveControl(count*160 + 512)
			if e != nil {
				return nil, e
			}
			metadataCredit = credit
			spans, err = pin.shadow.packedChunkReferences(original)
			if err != nil {
				if metadataCredit != nil {
					metadataCredit.Release()
				}
				return nil, err
			}
		}
		for _, span := range spans {
			a, b := max(offset, span.Offset), min(offset+uint64(len(data)), span.Offset+span.Length)
			if a >= b {
				continue
			}
			if span.Direct {
				start = min(start, span.Offset)
				end = max(end, span.Offset+span.Length)
			} else {
				first := span.Offset + (a-span.Offset)/BlockSize*BlockSize
				last := min(span.Offset+span.Length, span.Offset+((b-span.Offset+BlockSize-1)/BlockSize)*BlockSize)
				start = min(start, first)
				end = max(end, last)
			}
		}
		if metadataCredit != nil {
			metadataCredit.Release()
		}
	}
	stageOpts := opts
	stageOpts.DeferPayloadPreconditions = true
	stageOpts.Compression = Codec(Raw)
	stage, err := v.BeginPayload(k, PayloadPut, 0, end-start, stageOpts, nil, guard)
	if err != nil {
		return nil, err
	}
	success := false
	defer func() {
		if !success {
			stage.Abort()
		}
	}()
	scratch, err := v.reserveControl(min(end-start, uint64(BlockSize)))
	if err != nil {
		return nil, err
	}
	if scratch != nil {
		defer scratch.Release()
	}
	buffer := make([]byte, min(end-start, uint64(BlockSize)))
	var spans []dataSpan
	var stored uint64
	for at := start; at < end; {
		n := min(uint64(len(buffer)), end-at)
		raw := buffer[:n]
		clear(raw)
		if at < pin.info.Length {
			present := min(n, pin.info.Length-at)
			if _, err = pin.ReadAt(raw[:present], int64(at)); err != nil && err != io.EOF {
				return nil, err
			}
		}
		from, to := max(at, offset), min(at+n, offset+uint64(len(data)))
		if from < to {
			copy(raw[from-at:to-at], data[from-offset:to-offset])
		}
		workspace, e := v.reserveControl(n*4 + (1 << 20))
		if e != nil {
			return nil, e
		}
		encoded, e := compressBlock(pin.info.Compression, raw)
		actual := pin.info.Compression
		if len(encoded) >= len(raw) {
			encoded = raw
			actual = Raw
		}
		if e == nil {
			stage.mu.Lock()
			e = stage.writePhysical(encoded, stage.rawStart()+stored)
			stage.mu.Unlock()
		}
		encodedCRC := checksum(encoded)
		if workspace != nil {
			workspace.Release()
		}
		if e != nil {
			return nil, e
		}
		// Fingerprints describe only the incoming operation. Chunk CRCs and
		// framing describe the replacement's decoded/stored data separately.
		span := dataSpan{Offset: at, Length: n, Location: stage.rawStart() + stored, Stored: uint64(len(encoded)), Capacity: uint64(len(encoded)), Codec: actual, CRC: checksum(raw), Direct: true, Checksums: n<<32 | uint64(encodedCRC)}
		spans = append(spans, span)
		stored += uint64(len(encoded))
		at += n
	}
	stage.mu.Lock()
	stage.spans = spans
	stage.sealed = true
	stage.dropUnusedTail()
	stage.absoluteSpans = true
	stage.replaceStart, stage.replaceEnd = start, end
	stage.inputLogicalOffset = offset
	stage.outputLength = end
	stage.op, stage.offset, stage.length = PayloadOperation(op), offset, uint64(len(data))
	stage.opts = opts
	stage.expected = expected
	stage.prefix = fingerprintCurrent(op, k, offset, uint64(len(data)), opts, expected).Sum(nil)
	stage.hash = fingerprint(op, k, offset, uint64(len(data)), opts, expected)
	stage.hash.Write(data)
	stage.mu.Unlock()
	success = true
	return stage, nil
}
