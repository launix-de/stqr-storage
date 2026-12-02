// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"io"
	"math"
	"sync"
)

// replaySource retains no OS spool. Rewindable sources have constant memory;
// one-shot sources use the same explicit 16-MiB compatibility bound as Get.
// A caller requiring larger writes must supply an immutable ReadSeeker.
// Source contents must remain unchanged until the operation returns.
type replaySource struct {
	credit   *sdkCredit
	mu       sync.Mutex
	source   io.ReadSeeker
	base     int64
	length   uint64
	position int64
}

func newReplaySource(ctx context.Context, src io.Reader, length uint64) (*replaySource, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if length > math.MaxInt64 || length > 0 && src == nil {
		return nil, ErrRange
	}
	if length == 0 {
		src = bytes.NewReader(nil)
	}
	seeker, ok := src.(io.ReadSeeker)
	if !ok {
		if length > maxBufferedObject {
			return nil, ErrTooLarge
		}
		credit, err := reserveSDKMemory(ctx, compatibilityMemory, length, true)
		if err != nil {
			return nil, err
		}
		data := make([]byte, int(length))
		if _, err = io.ReadFull(contextReader{ctx, src}, data); err != nil {
			credit.Release()
			return nil, err
		}
		return &replaySource{source: bytes.NewReader(data), length: length, credit: credit}, nil
	}
	base, err := seeker.Seek(0, io.SeekCurrent)
	if err != nil {
		return nil, err
	}
	if base < 0 || length > uint64(math.MaxInt64-base) {
		return nil, ErrRange
	}
	return &replaySource{source: seeker, base: base, length: length}, nil
}
func (s *replaySource) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, ErrRange
	}
	if len(p) == 0 {
		return 0, nil
	}
	if uint64(off) >= s.length {
		return 0, io.EOF
	}
	n := min(uint64(len(p)), s.length-uint64(off))
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.source.Seek(s.base+off, io.SeekStart); err != nil {
		return 0, err
	}
	read := 0
	for uint64(read) < n {
		count := min(uint64(transferChunk), n-uint64(read))
		got, err := io.ReadFull(s.source, p[read:read+int(count)])
		read += got
		if err != nil {
			if err == io.ErrUnexpectedEOF {
				err = io.EOF
			}
			return read, err
		}
	}
	if n < uint64(len(p)) {
		return read, io.EOF
	}
	return read, nil
}
func (s *replaySource) Read(p []byte) (int, error) {
	n, e := s.ReadAt(p, s.position)
	s.position += int64(n)
	return n, e
}
func (s *replaySource) Seek(off int64, whence int) (int64, error) {
	var pos int64
	switch whence {
	case io.SeekStart:
		pos = off
	case io.SeekCurrent:
		pos = s.position + off
	case io.SeekEnd:
		pos = int64(s.length) + off
	default:
		return 0, ErrRange
	}
	if pos < 0 {
		return 0, ErrRange
	}
	s.position = pos
	return pos, nil
}
func (s *replaySource) Close() error {
	if s.credit != nil {
		s.credit.Release()
		s.credit = nil
		s.source = nil
	}
	return nil
} // the caller retains ownership

// chainedSource composes immutable header/part ranges without a whole-object
// buffer. Every component remains rewindable for guarded conflict retries.
type chainedSource struct {
	closers  []io.Closer
	readers  []io.ReaderAt
	lengths  []uint64
	total    uint64
	position int64
}

func chainSources(readers ...*io.SectionReader) *chainedSource {
	s := &chainedSource{}
	for _, r := range readers {
		s.readers = append(s.readers, r)
		s.lengths = append(s.lengths, uint64(r.Size()))
		s.total += uint64(r.Size())
	}
	return s
}
func (s *chainedSource) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, ErrRange
	}
	if len(p) == 0 {
		return 0, nil
	}
	n := 0
	for i, r := range s.readers {
		if uint64(off) >= s.lengths[i] {
			off -= int64(s.lengths[i])
			continue
		}
		count := min(len(p)-n, int(s.lengths[i]-uint64(off)))
		got, e := r.ReadAt(p[n:n+count], off)
		n += got
		if e != nil && e != io.EOF {
			return n, e
		}
		if got != count {
			return n, io.ErrUnexpectedEOF
		}
		off = 0
		if n == len(p) {
			return n, nil
		}
	}
	return n, io.EOF
}
func (s *chainedSource) Read(p []byte) (int, error) {
	n, e := s.ReadAt(p, s.position)
	s.position += int64(n)
	return n, e
}
func (s *chainedSource) Seek(off int64, whence int) (int64, error) {
	pos := off
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		pos += s.position
	case io.SeekEnd:
		pos += int64(s.total)
	default:
		return 0, ErrRange
	}
	if pos < 0 {
		return 0, ErrRange
	}
	s.position = pos
	return pos, nil
}

func (s *chainedSource) Close() error {
	for _, c := range s.closers {
		_ = c.Close()
	}
	s.closers = nil
	return nil
}
