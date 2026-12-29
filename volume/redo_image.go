// SPDX-License-Identifier: GPL-3.0-only
package volume

import "crypto/sha256"

func redoBytes(pages uint64) uint64  { return PageSize + 8 + pages*(PageSize+8) }
func redoFrames(pages uint64) uint64 { return (redoBytes(pages) + PageSize - 17) / (PageSize - 16) }

type checkpointImage struct {
	pages   uint64
	address func(uint64) uint64 // physical offset for each WAL frame
	spans   int
	span    func(int) (uint64, []byte, error) // immutable protected bytes
}

// Both checkpoint paths publish WAL, anchor, protected extents and superblock
// in that order. Only the on-disk WAL records need individual page addresses.
func (v *Volume) writeCheckpoint(sb *Superblock, header []byte, image checkpointImage) error {
	frames := redoFrames(image.pages)
	// One page is already reserved by the caller. Batching is optional, so
	// memory pressure cannot prevent a checkpoint that fits a single frame.
	batch := min(frames, 16)
	if batch > 1 {
		if credit, err := v.reserveControl((batch - 1) * PageSize); err != nil {
			batch = 1
		} else if credit != nil {
			defer credit.Release()
		}
	}
	buf := make([]byte, batch*PageSize)
	digest := sha256.New()
	left := redoBytes(image.pages)
	var start, index uint64
	used, pos := 0, 16
	emit := func(src []byte) error {
		for len(src) > 0 {
			page := buf[used : used+PageSize]
			n := copy(page[pos:], src)
			src = src[n:]
			pos += n
			left -= uint64(n)
			if pos != PageSize && left != 0 {
				continue
			}
			off := image.address(index)
			if used == 0 {
				start = off
			}
			index++
			var next uint64
			if index < frames {
				next = image.address(index)
			}
			clear(page[pos:])
			digest.Write(page[16:pos])
			diskOrder.PutUint64(page, next)
			diskOrder.PutUint32(page[8:], uint32(pos-16))
			diskOrder.PutUint32(page[12:], checksum(page[16:]))
			pos = 16
			used += PageSize
			if used == len(buf) || next != off+PageSize {
				if err := v.rawWrite(buf[:used], start); err != nil {
					return err
				}
				used = 0
			}
		}
		return nil
	}
	if err := emit(header); err != nil {
		return err
	}
	var raw [8]byte
	diskOrder.PutUint64(raw[:], image.pages)
	if err := emit(raw[:]); err != nil {
		return err
	}
	for i := 0; i < image.spans; i++ {
		off, data, err := image.span(i)
		if err != nil {
			return err
		}
		if len(data) == 0 || len(data)%PageSize != 0 || uint64(len(data)/PageSize) > left/(PageSize+8) || off >= sb.Identity.Size || uint64(len(data)-PageSize) >= sb.Identity.Size-off {
			return ErrCorrupt
		}
		for len(data) > 0 {
			diskOrder.PutUint64(raw[:], off)
			if err := emit(raw[:]); err != nil {
				return err
			}
			if err := emit(data[:PageSize]); err != nil {
				return err
			}
			data = data[PageSize:]
			off += PageSize
		}
	}
	if left != 0 {
		return ErrCorrupt
	}
	if err := v.rawSync(); err != nil {
		return err
	}
	anchor := buf[:PageSize]
	clear(anchor)
	copy(anchor, "STQRCMT2")
	diskOrder.PutUint64(anchor[8:], sb.Generation)
	diskOrder.PutUint64(anchor[16:], image.address(0))
	diskOrder.PutUint64(anchor[24:], redoBytes(image.pages))
	copy(anchor[32:64], digest.Sum(anchor[32:32]))
	copy(anchor[64:80], sb.Identity.VolumeID[:])
	diskOrder.PutUint32(anchor[PageSize-4:], checksum(anchor[:PageSize-4]))
	if err := v.rawWrite(anchor, (2+sb.Generation%2)*PageSize); err != nil {
		return err
	}
	if err := v.rawSync(); err != nil {
		return err
	}
	for i := 0; i < image.spans; i++ {
		off, data, err := image.span(i)
		if err != nil {
			return err
		}
		if err := v.rawWrite(data[:min(uint64(len(data)), sb.Identity.Size-off)], off); err != nil {
			return err
		}
	}
	if err := v.rawSync(); err != nil {
		return err
	}
	if err := v.rawWrite(header, sb.Generation%2*PageSize); err != nil {
		return err
	}
	if err := v.rawSync(); err != nil {
		return err
	}
	v.durableGeneration = sb.Generation
	return nil
}
