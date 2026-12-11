// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"math"
	"sync"
)

// probeBucketSecurity runs before a newly connected transport is published.
// It pins an encrypted bucket's key across reconnects and routed nodes, so a
// stale or hostile member cannot silently switch the client into raw mode.
func (c *Client) probeBucketSecurity(ctx context.Context, t *objectTransport) error {
	if t.capabilities&CapabilityEncryptedBuckets == 0 {
		c.mu.Lock()
		defer c.mu.Unlock()
		if c.securityKnown && c.encrypted {
			return errors.New("client: encrypted bucket capability disappeared")
		}
		c.securityKnown = true
		return nil
	}
	e := Encoder{}
	e.Text(c.bucket.String())
	r, err := t.roundTrip(ctx, Message{Kind: Request, Opcode: BucketInfoGet, ID: NewRequestID(), Body: e.B}, false, nil)
	if err != nil {
		return err
	}
	defer r.close()
	security, err := decodeBucketSecurity(r.result, c.bucket, true)
	if err != nil {
		return err
	}
	var key [32]byte
	if security.encrypted {
		if c.password == "" {
			return errors.New("client: encrypted bucket requires a user private credential")
		}
		credential, err := ParsePublicCredential(security.publicKey)
		if err != nil {
			return err
		}
		_, expected, err := DeriveCredential(c.password, credential.Salt)
		if err != nil || expected != security.publicKey {
			return errors.New("client: bucket public credential does not match local password")
		}
		packed, err := hex.DecodeString(security.packedKey)
		if err != nil {
			return ErrProtocol
		}
		clear, err := OpenCredential(c.password, security.publicKey, packed)
		if err != nil || len(clear) != len(key) {
			return errors.New("client: cannot open encrypted bucket key")
		}
		copy(key[:], clear)
		clearBytes(clear)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.securityKnown && (c.encrypted != security.encrypted || c.encrypted && c.encryptionKey != key) {
		return errors.New("client: bucket encryption changed during connection")
	}
	c.encrypted = security.encrypted
	c.encryptionKey = key
	c.securityKnown = true
	return nil
}

func clearBytes(data []byte) { clear(data) }

func (c *Client) encryptedKey() ([32]byte, bool) {
	if c == nil {
		return [32]byte{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.encryptionKey, c.encrypted
}

func encryptedInfo(info ObjectInfo, cleartext []byte) ObjectInfo {
	info.Length = uint64(len(cleartext))
	digest := sha256.Sum256(cleartext)
	info.PayloadDigest = &digest
	return info
}

func (c *Client) readEncrypted(ctx context.Context, key [32]byte, id ObjectID) ([]byte, []byte, ObjectInfo, error) {
	var ciphertext bytes.Buffer
	info, err := c.getTo(ctx, id, 0, 0, false, &ciphertext)
	if err != nil {
		return nil, nil, info, err
	}
	cleartext, err := decryptObjectBytes(key, id, ciphertext.Bytes())
	if err != nil {
		return nil, nil, ObjectInfo{}, err
	}
	return cleartext, ciphertext.Bytes(), encryptedInfo(info, cleartext), nil
}

func (c *Client) encryptedGet(ctx context.Context, key [32]byte, id ObjectID, off, length uint64, ranged bool) ([]byte, ObjectInfo, error) {
	var result objectBuffer
	info, err := c.encryptedGetTo(ctx, key, id, off, length, ranged, nil, &result)
	if err != nil {
		return nil, info, err
	}
	return result.Bytes(), info, nil
}

func (c *Client) encryptedGetTo(ctx context.Context, key [32]byte, id ObjectID, off, length uint64, ranged bool, condition *ReadCondition, dst io.Writer) (ObjectInfo, error) {
	if dst == nil {
		return ObjectInfo{}, ErrRange
	}
	if condition == nil {
		return c.streamEncryptedRange(ctx, key, id, off, length, ranged, dst)
	}
	return c.streamEncryptedMatching(ctx, key, id, off, length, *condition, dst)
}

func (c *Client) streamEncryptedMatching(ctx context.Context, key [32]byte, id ObjectID, off, length uint64, condition ReadCondition, dst io.Writer) (ObjectInfo, error) {
	if length > ^uint64(0)-off {
		return ObjectInfo{}, ErrRange
	}
	info, err := c.rawStat(ctx, id)
	if err != nil {
		return info, err
	}
	cipherLength := info.Length
	plainLength, err := encryptedPlainLength(cipherLength)
	if err != nil {
		return ObjectInfo{}, err
	}
	if condition.Length != nil && *condition.Length != plainLength || condition.Offset > plainLength || uint64(len(condition.Bytes)) > plainLength-condition.Offset {
		return ObjectInfo{}, ErrPrecondition
	}
	serverCondition := ReadCondition{Length: &cipherLength}
	if len(condition.Bytes) > 0 {
		first := condition.Offset / encryptedBlockSize
		last := (condition.Offset + uint64(len(condition.Bytes)) - 1) / encryptedBlockSize
		cipherOff := first * encryptedFullFrameSize
		cipherEnd := min(cipherLength, (last+1)*encryptedFullFrameSize)
		if cipherEnd-cipherOff > maxBufferedObject {
			return ObjectInfo{}, ErrTooLarge
		}
		span, observed, err := c.getBuffered(ctx, id, cipherOff, cipherEnd-cipherOff, true)
		if err != nil {
			return ObjectInfo{}, err
		}
		if observed.Length != cipherLength || uint64(len(span)) != cipherEnd-cipherOff {
			return ObjectInfo{}, ErrPrecondition
		}
		var clearSpan []byte
		for index, at := first, uint64(0); index <= last; index++ {
			frameLen := min(uint64(encryptedFullFrameSize), cipherLength-index*encryptedFullFrameSize)
			block, err := decryptObjectBlock(key, id, index, span[at:at+frameLen])
			if err != nil {
				return ObjectInfo{}, err
			}
			clearSpan = append(clearSpan, block...)
			at += frameLen
		}
		within := condition.Offset - first*encryptedBlockSize
		if !bytes.Equal(clearSpan[within:within+uint64(len(condition.Bytes))], condition.Bytes) {
			return ObjectInfo{}, ErrPrecondition
		}
		serverCondition.Offset, serverCondition.Bytes = cipherOff, span
	}
	start := min(off, plainLength)
	end := min(off+length, plainLength)
	if end == start {
		var observed ObjectInfo
		if plainLength == 0 {
			writer := &encryptedRangeWriter{key: key, id: id, dst: io.Discard, cipherLength: cipherLength, index: 0}
			observed, err = c.getToChecked(ctx, id, 0, cipherLength, true, writer, &serverCondition)
			if err == nil && (writer.index != 1 || len(writer.frame) != 0) {
				err = errInvalidEncryptedObject
			}
		} else {
			observed, err = c.getToChecked(ctx, id, 0, 0, true, io.Discard, &serverCondition)
		}
		if err != nil {
			return ObjectInfo{}, err
		}
		if observed.Length != cipherLength {
			return ObjectInfo{}, ErrPrecondition
		}
		observed.Length, observed.PayloadDigest = plainLength, nil
		return observed, nil
	}
	first := start / encryptedBlockSize
	last := (end - 1) / encryptedBlockSize
	cipherOff := first * encryptedFullFrameSize
	cipherEnd := min(cipherLength, (last+1)*encryptedFullFrameSize)
	writer := &encryptedRangeWriter{key: key, id: id, dst: dst, cipherLength: cipherLength, index: first, start: start, end: end}
	observed, err := c.getToChecked(ctx, id, cipherOff, cipherEnd-cipherOff, true, writer, &serverCondition)
	if err != nil {
		return ObjectInfo{}, err
	}
	if observed.Length != cipherLength || writer.index != last+1 || len(writer.frame) != 0 {
		return ObjectInfo{}, ErrPrecondition
	}
	observed.Length, observed.PayloadDigest = plainLength, nil
	return observed, nil
}

type encryptedRangeWriter struct {
	key          [32]byte
	id           ObjectID
	dst          io.Writer
	cipherLength uint64
	index        uint64
	start        uint64
	end          uint64
	frame        []byte
}

func (w *encryptedRangeWriter) Write(data []byte) (int, error) {
	total := len(data)
	for len(data) > 0 {
		frameOff := w.index * encryptedFullFrameSize
		if frameOff >= w.cipherLength {
			return total - len(data), errInvalidEncryptedObject
		}
		need := int(min(uint64(encryptedFullFrameSize), w.cipherLength-frameOff))
		n := min(len(data), need-len(w.frame))
		w.frame = append(w.frame, data[:n]...)
		data = data[n:]
		if len(w.frame) != need {
			continue
		}
		block, err := decryptObjectBlock(w.key, w.id, w.index, w.frame)
		if err != nil {
			return total - len(data), err
		}
		blockStart := w.index * encryptedBlockSize
		from := max(w.start, blockStart) - blockStart
		to := min(w.end, blockStart+uint64(len(block))) - blockStart
		if to < from {
			return total - len(data), errInvalidEncryptedObject
		}
		if to > from {
			part := block[from:to]
			written, err := w.dst.Write(part)
			if err != nil {
				return total - len(data), err
			}
			if written != len(part) {
				return total - len(data), io.ErrShortWrite
			}
		}
		w.frame = w.frame[:0]
		w.index++
	}
	return total, nil
}

func (c *Client) streamEncryptedRange(ctx context.Context, key [32]byte, id ObjectID, off, length uint64, ranged bool, dst io.Writer) (ObjectInfo, error) {
	if ranged && length > ^uint64(0)-off {
		return ObjectInfo{}, ErrRange
	}
	info, err := c.rawStat(ctx, id)
	if err != nil {
		return info, err
	}
	cipherLength := info.Length
	plainLength, err := encryptedPlainLength(cipherLength)
	if err != nil {
		return ObjectInfo{}, err
	}
	info.Length, info.PayloadDigest = plainLength, nil
	start, end := uint64(0), plainLength
	if ranged {
		start = min(off, plainLength)
		end = min(off+length, plainLength)
	}
	first, last := start/encryptedBlockSize, uint64(0)
	if end > start {
		last = (end - 1) / encryptedBlockSize
	} else if plainLength == 0 {
		last = 0 // authenticate the empty object's one required frame
	} else {
		return info, nil
	}
	for index := first; index <= last; index++ {
		cipherOff := index * encryptedFullFrameSize
		frameLen := min(uint64(encryptedFullFrameSize), cipherLength-cipherOff)
		frame, observed, err := c.getBuffered(ctx, id, cipherOff, frameLen, true)
		if err != nil {
			return ObjectInfo{}, err
		}
		if observed.Length != cipherLength || uint64(len(frame)) != frameLen {
			return ObjectInfo{}, ErrPrecondition
		}
		cleartext, err := decryptObjectBlock(key, id, index, frame)
		if err != nil || frameLen == encryptedFullFrameSize && len(cleartext) != encryptedBlockSize {
			return ObjectInfo{}, errInvalidEncryptedObject
		}
		blockStart := index * encryptedBlockSize
		copyStart := max(start, blockStart) - blockStart
		copyEnd := min(end, blockStart+uint64(len(cleartext))) - blockStart
		if copyEnd < copyStart {
			return ObjectInfo{}, errInvalidEncryptedObject
		}
		if copyEnd > copyStart {
			part := cleartext[copyStart:copyEnd]
			n, err := dst.Write(part)
			if err != nil {
				return ObjectInfo{}, err
			}
			if n != len(part) {
				return ObjectInfo{}, io.ErrShortWrite
			}
		}
	}
	return info, nil
}

func (c *Client) encryptedStat(ctx context.Context, _ [32]byte, id ObjectID) (ObjectInfo, error) {
	info, err := c.rawStat(ctx, id)
	if err != nil {
		return info, err
	}
	info.Length, err = encryptedPlainLength(info.Length)
	info.PayloadDigest = nil // The server's digest covers ciphertext.
	return info, err
}

func encryptedPrecondition(opt MutationOptions) (MutationOptions, error) {
	if opt.ExpectedLength != nil {
		n, err := encryptedCipherLength(*opt.ExpectedLength)
		if err != nil {
			return opt, err
		}
		opt.ExpectedLength = &n
	}
	if opt.Compare != nil {
		return opt, ErrRange // caller must compare plaintext before encoding
	}
	return opt, nil
}

func (c *Client) encryptedPut(ctx context.Context, key [32]byte, id ObjectID, data []byte, opt PutOptions) (ObjectInfo, error) {
	return c.encryptedPutFrom(ctx, key, id, bytes.NewReader(data), uint64(len(data)), opt)
}

func readExact(src io.Reader, length uint64) ([]byte, error) {
	if length > maxBufferedObject || length > uint64(^uint(0)>>1) || length > 0 && src == nil {
		return nil, ErrTooLarge
	}
	data := make([]byte, int(length))
	_, err := io.ReadFull(src, data)
	return data, err
}

// encryptedReadSeeker makes large immutable sources rewindable without staging
// plaintext or ciphertext on disk. A per-operation random seed fixes the frame
// nonces for retries of the same request ID; a new write receives a new seed.
type encryptedReadSeeker struct {
	source       io.ReadSeeker
	base         int64
	plainLength  uint64
	cipherLength uint64
	key          [32]byte
	id           ObjectID
	nonceSeed    [32]byte
	position     int64
	frameIndex   uint64
	frameBase    uint64
	frame        []byte
	frameCached  bool
}

func newEncryptedReadSeeker(src io.Reader, length uint64, key [32]byte, id ObjectID) (*encryptedReadSeeker, error) {
	if src == nil {
		if length != 0 {
			return nil, ErrRange
		}
		src = bytes.NewReader(nil)
	}
	seeker, ok := src.(io.ReadSeeker)
	if !ok {
		data, err := readExact(src, length)
		if err != nil {
			return nil, err
		}
		seeker = bytes.NewReader(data)
	}
	base, err := seeker.Seek(0, io.SeekCurrent)
	if err != nil || base < 0 || length > math.MaxInt64-uint64(base) {
		return nil, ErrRange
	}
	cipherLength, err := encryptedCipherLength(length)
	if err != nil || cipherLength > math.MaxInt64 {
		return nil, ErrRange
	}
	r := &encryptedReadSeeker{source: seeker, base: base, plainLength: length, cipherLength: cipherLength, key: key, id: id}
	if _, err := rand.Read(r.nonceSeed[:]); err != nil {
		return nil, err
	}
	return r, nil
}

func (r *encryptedReadSeeker) loadFrame(index uint64) error {
	if r.frameCached && r.frameIndex == index {
		return nil
	}
	clearOffset := index * encryptedBlockSize
	if clearOffset > r.plainLength {
		return io.EOF
	}
	n := min(uint64(encryptedBlockSize), r.plainLength-clearOffset)
	cleartext := make([]byte, int(n))
	if _, err := r.source.Seek(r.base+int64(clearOffset), io.SeekStart); err != nil {
		return err
	}
	if _, err := io.ReadFull(r.source, cleartext); err != nil {
		return err
	}
	mac := hmac.New(sha256.New, r.nonceSeed[:])
	var indexBytes [8]byte
	binary.LittleEndian.PutUint64(indexBytes[:], index)
	mac.Write(indexBytes[:])
	var nonce [12]byte
	copy(nonce[:], mac.Sum(nil))
	frame, err := encryptObjectBlockWithNonce(r.key, r.id, r.frameBase+index, cleartext, nonce)
	clear(cleartext)
	if err != nil {
		return err
	}
	r.frame, r.frameIndex, r.frameCached = frame, index, true
	return nil
}

func (r *encryptedReadSeeker) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if uint64(r.position) >= r.cipherLength {
		return 0, io.EOF
	}
	read := 0
	for read < len(p) && uint64(r.position) < r.cipherLength {
		index := uint64(r.position) / encryptedFullFrameSize
		if err := r.loadFrame(index); err != nil {
			return read, err
		}
		at := uint64(r.position) % encryptedFullFrameSize
		n := copy(p[read:], r.frame[at:])
		read += n
		r.position += int64(n)
	}
	return read, nil
}

func (r *encryptedReadSeeker) Seek(offset int64, whence int) (int64, error) {
	var pos int64
	switch whence {
	case io.SeekStart:
		pos = offset
	case io.SeekCurrent:
		pos = r.position + offset
	case io.SeekEnd:
		pos = int64(r.cipherLength) + offset
	default:
		return 0, ErrRange
	}
	if pos < 0 || uint64(pos) > r.cipherLength {
		return 0, ErrRange
	}
	r.position = pos
	return pos, nil
}

func (c *Client) encryptedPutFrom(ctx context.Context, key [32]byte, id ObjectID, src io.Reader, length uint64, opt PutOptions) (ObjectInfo, error) {
	reader, err := newEncryptedReadSeeker(src, length, key, id)
	if err != nil {
		return ObjectInfo{}, err
	}
	if opt.Compare != nil {
		old, oldCipher, exists, err := c.readEncryptedMaybeAbsent(ctx, key, id)
		if err != nil {
			return ObjectInfo{}, err
		}
		if !preconditionMatches(old, exists, opt) {
			return ObjectInfo{}, ErrPrecondition
		}
		if exists {
			if len(opt.Compare) == 0 {
				oldLength := uint64(len(oldCipher))
				opt.ExpectedLength = &oldLength
				opt.Compare = nil
			} else {
				first := opt.CompareOffset / encryptedBlockSize
				last := (opt.CompareOffset + uint64(len(opt.Compare)) - 1) / encryptedBlockSize
				start := first * encryptedFullFrameSize
				end := min(uint64(len(oldCipher)), (last+1)*encryptedFullFrameSize)
				opt.CompareOffset, opt.Compare = start, oldCipher[start:end]
			}
		} else {
			opt.Absent, opt.Compare, opt.ExpectedLength = true, nil, nil
		}
		if opt.ExpectedLength != nil && len(opt.Compare) != 0 {
			converted, err := encryptedCipherLength(*opt.ExpectedLength)
			if err != nil {
				return ObjectInfo{}, err
			}
			opt.ExpectedLength = &converted
		}
	} else {
		if opt.ExpectedLength != nil && *opt.ExpectedLength == 0 {
			if opt.Absent {
				opt.ExpectedLength = nil
			} else {
				_, statErr := c.rawStat(ctx, id)
				if errors.Is(statErr, ErrNotFound) {
					opt.Absent, opt.ExpectedLength = true, nil
				} else if statErr != nil {
					return ObjectInfo{}, statErr
				}
			}
		}
		opt, err = encryptedPrecondition(opt)
		if err != nil {
			return ObjectInfo{}, err
		}
	}
	result, err := c.writePayload(ctx, objectPut, id, 0, reader, reader.cipherLength, opt)
	if err != nil {
		return ObjectInfo{}, err
	}
	result.Length, result.PayloadDigest = length, nil
	return result.ObjectInfo, nil
}

func (c *Client) encryptedPutRangeFrom(ctx context.Context, key [32]byte, id ObjectID, off uint64, src io.Reader, length uint64, opt PutOptions) (ObjectInfo, error) {
	if length > ^uint64(0)-off || src == nil && length != 0 {
		return ObjectInfo{}, ErrRange
	}
	if length == 0 {
		return c.encryptedPutRange(ctx, key, id, off, nil, opt)
	}
	var info ObjectInfo
	for at := uint64(0); at < length; {
		n := min(uint64(1<<20), length-at)
		data, err := readExact(src, n)
		if err != nil {
			return ObjectInfo{}, err
		}
		info, err = c.encryptedPutRange(ctx, key, id, off+at, data, opt)
		if err != nil {
			return ObjectInfo{}, err
		}
		at += n
		opt.ExpectedLength, opt.Compare, opt.Absent = nil, nil, false
		opt.RequestID = NewRequestID()
	}
	return info, nil
}

func (c *Client) encryptedAppendFrom(ctx context.Context, key [32]byte, id ObjectID, src io.Reader, length uint64, opt AppendOptions) (AppendResult, error) {
	if length > maxBufferedObject {
		return c.encryptedAppendStream(ctx, key, id, src, length, opt)
	}
	data, err := readExact(src, length)
	if err != nil {
		return AppendResult{}, err
	}
	return c.encryptedAppend(ctx, key, id, data, opt)
}

func preconditionMatches(cleartext []byte, exists bool, opt MutationOptions) bool {
	if opt.Absent && exists || opt.ExpectedLength != nil && *opt.ExpectedLength != uint64(len(cleartext)) {
		return false
	}
	if opt.Compare != nil {
		if opt.CompareOffset > uint64(len(cleartext)) || uint64(len(opt.Compare)) > uint64(len(cleartext))-opt.CompareOffset {
			return false
		}
		if !bytes.Equal(cleartext[opt.CompareOffset:opt.CompareOffset+uint64(len(opt.Compare))], opt.Compare) {
			return false
		}
	}
	return true
}

func (c *Client) readEncryptedMaybeAbsent(ctx context.Context, key [32]byte, id ObjectID) ([]byte, []byte, bool, error) {
	cleartext, ciphertext, _, err := c.readEncrypted(ctx, key, id)
	if errors.Is(err, ErrNotFound) {
		return nil, nil, false, nil
	}
	return cleartext, ciphertext, err == nil, err
}

func (c *Client) commitEncryptedReplacement(ctx context.Context, key [32]byte, id ObjectID, oldCipher []byte, exists bool, cleartext []byte, opt MutationOptions) (ObjectInfo, error) {
	next, err := encryptObjectBytes(key, id, cleartext)
	if err != nil {
		return ObjectInfo{}, err
	}
	opt.ExpectedLength, opt.Compare = nil, nil
	opt.CompareOffset = 0
	opt.Absent = !exists
	info, err := c.rawCAS(ctx, id, 0, oldCipher, next, CASOptions{Scope: CASObject, MutationOptions: opt})
	if err != nil {
		return ObjectInfo{}, err
	}
	return encryptedInfo(info, cleartext), nil
}

func (c *Client) encryptedPutRange(ctx context.Context, key [32]byte, id ObjectID, off uint64, data []byte, opt PutOptions) (ObjectInfo, error) {
	if uint64(len(data)) > ^uint64(0)-off || off+uint64(len(data)) > uint64(^uint(0)>>1) {
		return ObjectInfo{}, ErrRange
	}
	if len(data) == 0 {
		return c.encryptedStat(ctx, key, id)
	}
	var info ObjectInfo
	for at := 0; at < len(data); {
		n := min(1<<20, len(data)-at)
		for {
			var err error
			info, err = c.encryptedCASRange(ctx, key, id, off+uint64(at), nil, data[at:at+n], CASOptions{MutationOptions: opt, Scope: CASRange}, false)
			if !errors.Is(err, ErrPrecondition) || opt.ExpectedLength != nil || opt.Compare != nil || opt.Absent {
				if err != nil {
					return ObjectInfo{}, err
				}
				break
			}
			opt.RequestID = NewRequestID()
		}
		at += n
		opt.ExpectedLength, opt.Compare, opt.Absent = nil, nil, false
		opt.RequestID = NewRequestID()
	}
	return info, nil
}

type encryptedAppendAttempt struct {
	object       ObjectID
	digest       [32]byte
	cas          bool
	old          []byte
	opcode       uint16
	offset       uint64
	payload      []byte
	streamMu     *sync.Mutex
	streamLength uint64
	streamPrefix []byte
	streamIndex  uint64
	streamSeed   [32]byte
	appendBytes  uint64
	options      MutationOptions
	start        uint64
	length       uint64
	complete     bool
	result       AppendResult
}

func (c *Client) rememberAppendAttempt(id RequestID, attempt encryptedAppendAttempt) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	if c.appendAttempts == nil {
		c.appendAttempts = make(map[RequestID]encryptedAppendAttempt)
	}
	c.appendAttempts[id] = attempt
}

func (c *Client) replayAppendAttempt(ctx context.Context, id RequestID, attempt encryptedAppendAttempt, src io.Reader) (AppendResult, error) {
	if attempt.complete {
		return attempt.result, nil
	}
	if attempt.streamMu != nil {
		attempt.streamMu.Lock()
		defer attempt.streamMu.Unlock()
		c.mu.Lock()
		current := c.appendAttempts[id]
		c.mu.Unlock()
		if current.complete {
			return current.result, nil
		}
	}
	if attempt.cas {
		info, err := c.rawCAS(ctx, attempt.object, 0, attempt.old, attempt.payload, CASOptions{Scope: CASObject, MutationOptions: attempt.options})
		if err != nil {
			return AppendResult{}, err
		}
		info.Length, info.PayloadDigest = attempt.length, nil
		result := AppendResult{ObjectInfo: info, StartOffset: attempt.start}
		c.rememberAppendAttempt(id, encryptedAppendAttempt{object: attempt.object, digest: attempt.digest, complete: true, result: result})
		return result, nil
	}
	attempt.options.RequestID = id
	var source io.Reader = bytes.NewReader(attempt.payload)
	length := uint64(len(attempt.payload))
	if attempt.streamMu != nil {
		key, encrypted := c.encryptedKey()
		if !encrypted {
			return AppendResult{}, ErrPrecondition
		}
		reader, digest, err := newEncryptedAppendReader(key, attempt.object, attempt.streamIndex, attempt.streamPrefix, src, attempt.appendBytes)
		if err != nil {
			return AppendResult{}, err
		}
		if digest != attempt.digest || reader.cipherLength != attempt.streamLength {
			return AppendResult{}, ErrPrecondition
		}
		reader.nonceSeed = attempt.streamSeed
		source, length = reader, attempt.streamLength
	}
	result, err := c.writePayload(ctx, attempt.opcode, attempt.object, attempt.offset, source, length, attempt.options)
	if err != nil {
		return AppendResult{}, err
	}
	result.Length, result.PayloadDigest = attempt.length, nil
	out := AppendResult{ObjectInfo: result.ObjectInfo, StartOffset: attempt.start}
	c.rememberAppendAttempt(id, encryptedAppendAttempt{object: attempt.object, digest: attempt.digest, complete: true, result: out})
	return out, nil
}

func (c *Client) encryptedAppend(ctx context.Context, key [32]byte, id ObjectID, data []byte, opt AppendOptions) (AppendResult, error) {
	callerID := opt.RequestID != (RequestID{})
	if opt.RequestID == (RequestID{}) {
		opt.RequestID = NewRequestID()
	}
	digest := sha256.Sum256(data)
	c.mu.Lock()
	attempt, retry := c.appendAttempts[opt.RequestID]
	c.mu.Unlock()
	if retry {
		if attempt.object != id || attempt.digest != digest {
			return AppendResult{}, ErrPrecondition
		}
		return c.replayAppendAttempt(ctx, opt.RequestID, attempt, nil)
	}
	if opt.Compare != nil {
		return c.encryptedAppendWithCompare(ctx, key, id, data, opt, callerID)
	}
	for {
		info, err := c.rawStat(ctx, id)
		exists := err == nil
		if err != nil && !errors.Is(err, ErrNotFound) {
			return AppendResult{}, err
		}
		cipherLength := uint64(0)
		start := uint64(0)
		if exists {
			cipherLength = info.Length
			start, err = encryptedPlainLength(cipherLength)
			if err != nil {
				return AppendResult{}, err
			}
		}
		if opt.Absent && exists || opt.ExpectedLength != nil && *opt.ExpectedLength != start {
			return AppendResult{}, ErrPrecondition
		}
		if uint64(len(data)) > ^uint64(0)-start {
			return AppendResult{}, ErrRange
		}
		index := start / encryptedBlockSize
		cipherOff := index * encryptedFullFrameSize
		var oldTailFrame, oldTail []byte
		if exists && cipherOff < cipherLength {
			oldTailFrame, info, err = c.getBuffered(ctx, id, cipherOff, cipherLength-cipherOff, true)
			if err != nil {
				return AppendResult{}, err
			}
			if info.Length != cipherLength {
				opt.RequestID = NewRequestID()
				continue
			}
			oldTail, err = decryptObjectBlock(key, id, index, oldTailFrame)
			if err != nil || uint64(len(oldTail)) != start%encryptedBlockSize {
				return AppendResult{}, errInvalidEncryptedObject
			}
		}
		joined := append(append([]byte(nil), oldTail...), data...)
		newSpan, err := encryptBlocksFrom(key, id, index, joined)
		if err != nil {
			return AppendResult{}, err
		}
		if exists && len(data) == 0 && len(oldTailFrame) == 0 {
			return AppendResult{ObjectInfo: ObjectInfo{Length: start}, StartOffset: start}, nil
		}
		opcode, offset := uint16(objectPutRange), cipherOff
		if !exists {
			opcode, offset = objectPut, 0
		}
		oldLength := cipherLength
		options := MutationOptions{RequestID: opt.RequestID, Accepted: opt.Accepted, ExpectedLength: &oldLength, CompareOffset: cipherOff, Compare: oldTailFrame, Absent: !exists}
		if !exists {
			options.ExpectedLength = nil
		}
		attempt := encryptedAppendAttempt{object: id, digest: digest, opcode: opcode, offset: offset, payload: newSpan, options: options, start: start, length: start + uint64(len(data))}
		result, err := c.writePayload(ctx, opcode, id, offset, bytes.NewReader(newSpan), uint64(len(newSpan)), options)
		var unknown *UnknownOutcomeError
		if errors.As(err, &unknown) {
			c.rememberAppendAttempt(opt.RequestID, attempt)
			return AppendResult{}, err
		}
		if errors.Is(err, ErrPrecondition) && opt.ExpectedLength == nil && opt.Compare == nil && !opt.Absent {
			opt.RequestID = NewRequestID()
			continue
		}
		if err != nil {
			return AppendResult{}, err
		}
		result.Length, result.PayloadDigest = attempt.length, nil
		out := AppendResult{ObjectInfo: result.ObjectInfo, StartOffset: start}
		if callerID {
			c.rememberAppendAttempt(opt.RequestID, encryptedAppendAttempt{object: id, digest: digest, complete: true, result: out})
		}
		return out, nil
	}
}

func encryptBlocksFrom(key [32]byte, id ObjectID, index uint64, cleartext []byte) ([]byte, error) {
	var result []byte
	for len(cleartext) > 0 || len(result) == 0 {
		n := min(len(cleartext), encryptedBlockSize)
		frame, err := encryptObjectBlock(key, id, index, cleartext[:n])
		if err != nil {
			return nil, err
		}
		result = append(result, frame...)
		cleartext = cleartext[n:]
		index++
	}
	return result, nil
}

// appendPlainSeeker presents a partial final frame followed by a seekable
// source as one plaintext stream without copying the entire append into RAM.
type appendPlainSeeker struct {
	prefix []byte
	source io.ReadSeeker
	base   int64
	length int64
	pos    int64
}

func (r *appendPlainSeeker) Read(p []byte) (int, error) {
	if r.pos >= r.length {
		return 0, io.EOF
	}
	if int64(len(p)) > r.length-r.pos {
		p = p[:r.length-r.pos]
	}
	n := 0
	if r.pos < int64(len(r.prefix)) {
		n = copy(p, r.prefix[r.pos:])
		r.pos += int64(n)
	}
	if n == len(p) {
		return n, nil
	}
	if _, err := r.source.Seek(r.base+r.pos-int64(len(r.prefix)), io.SeekStart); err != nil {
		return n, err
	}
	m, err := r.source.Read(p[n:])
	r.pos += int64(m)
	return n + m, err
}

func (r *appendPlainSeeker) Seek(offset int64, whence int) (int64, error) {
	var pos int64
	switch whence {
	case io.SeekStart:
		pos = offset
	case io.SeekCurrent:
		pos = r.pos + offset
	case io.SeekEnd:
		pos = r.length + offset
	default:
		return 0, ErrRange
	}
	if pos < 0 || pos > r.length {
		return 0, ErrRange
	}
	r.pos = pos
	return pos, nil
}

// newEncryptedAppendReader hashes the caller's bytes and fixes the frame
// layout. Reusing its nonce seed produces identical ciphertext on a retry.
func newEncryptedAppendReader(key [32]byte, id ObjectID, index uint64, prefix []byte, src io.Reader, length uint64) (*encryptedReadSeeker, [32]byte, error) {
	var digest [32]byte
	seeker, ok := src.(io.ReadSeeker)
	if !ok || length > math.MaxInt64-uint64(len(prefix)) {
		return nil, digest, ErrTooLarge
	}
	base, err := seeker.Seek(0, io.SeekCurrent)
	if err != nil || base < 0 || uint64(base) > math.MaxInt64-length {
		return nil, digest, ErrRange
	}
	digest, err = hashAppendSource(seeker, length)
	if err != nil {
		return nil, digest, err
	}
	plain := &appendPlainSeeker{prefix: prefix, source: seeker, base: base, length: int64(length) + int64(len(prefix))}
	reader, err := newEncryptedReadSeeker(plain, uint64(plain.length), key, id)
	if err != nil {
		return nil, digest, err
	}
	// The stream begins at the object's frame index, not at frame zero.
	reader.frameBase = index
	return reader, digest, nil
}

func hashAppendSource(src io.Reader, length uint64) ([32]byte, error) {
	var digest [32]byte
	seeker, ok := src.(io.ReadSeeker)
	if !ok || length > math.MaxInt64 {
		return digest, ErrTooLarge
	}
	base, err := seeker.Seek(0, io.SeekCurrent)
	if err != nil || base < 0 || uint64(base) > math.MaxInt64-length {
		return digest, ErrRange
	}
	hash := sha256.New()
	if _, err := io.CopyN(hash, seeker, int64(length)); err != nil {
		return digest, err
	}
	if _, err := seeker.Seek(base, io.SeekStart); err != nil {
		return digest, err
	}
	copy(digest[:], hash.Sum(nil))
	return digest, nil
}

func (c *Client) encryptedAppendStream(ctx context.Context, key [32]byte, id ObjectID, src io.Reader, length uint64, opt AppendOptions) (AppendResult, error) {
	if opt.RequestID != (RequestID{}) {
		c.mu.Lock()
		attempt, retry := c.appendAttempts[opt.RequestID]
		c.mu.Unlock()
		if retry {
			if attempt.object != id || attempt.appendBytes != length {
				return AppendResult{}, ErrPrecondition
			}
			if attempt.complete {
				digest, err := hashAppendSource(src, length)
				if err != nil {
					return AppendResult{}, err
				}
				if digest != attempt.digest {
					return AppendResult{}, ErrPrecondition
				}
			}
			return c.replayAppendAttempt(ctx, opt.RequestID, attempt, src)
		}
	}
	seeker, ok := src.(io.ReadSeeker)
	if !ok || length > math.MaxInt64 {
		return AppendResult{}, ErrTooLarge
	}
	base, err := seeker.Seek(0, io.SeekCurrent)
	if err != nil || base < 0 || uint64(base) > math.MaxInt64-length {
		return AppendResult{}, ErrRange
	}
	callerID := opt.RequestID != (RequestID{})
	if !callerID {
		opt.RequestID = NewRequestID()
	}
	for {
		var prefix, oldFrame, compareSpan []byte
		var start, cipherLength, cipherOff, index uint64
		var exists bool
		if opt.Compare != nil {
			old, ciphertext, present, err := c.readEncryptedMaybeAbsent(ctx, key, id)
			if err != nil {
				return AppendResult{}, err
			}
			if !preconditionMatches(old, present, opt) {
				return AppendResult{}, ErrPrecondition
			}
			exists = present
			start, cipherLength = uint64(len(old)), uint64(len(ciphertext))
			index = start / encryptedBlockSize
			cipherOff = index * encryptedFullFrameSize
			prefix = old[index*encryptedBlockSize:]
			if exists {
				compareStart := opt.CompareOffset / encryptedBlockSize * encryptedFullFrameSize
				if len(opt.Compare) == 0 {
					compareStart = cipherOff
				}
				if cipherLength-compareStart > MaxMessage-20 {
					return AppendResult{}, ErrTooLarge
				}
				compareSpan = ciphertext[compareStart:]
			}
		} else {
			info, err := c.rawStat(ctx, id)
			exists = err == nil
			if err != nil && !errors.Is(err, ErrNotFound) {
				return AppendResult{}, err
			}
			if exists {
				cipherLength = info.Length
				start, err = encryptedPlainLength(cipherLength)
				if err != nil {
					return AppendResult{}, err
				}
			}
			if opt.Absent && exists || opt.ExpectedLength != nil && *opt.ExpectedLength != start {
				return AppendResult{}, ErrPrecondition
			}
			index = start / encryptedBlockSize
			cipherOff = index * encryptedFullFrameSize
			if exists && cipherOff < cipherLength {
				oldFrame, info, err = c.getBuffered(ctx, id, cipherOff, cipherLength-cipherOff, true)
				if err != nil {
					return AppendResult{}, err
				}
				if info.Length != cipherLength {
					opt.RequestID = NewRequestID()
					continue
				}
				prefix, err = decryptObjectBlock(key, id, index, oldFrame)
				if err != nil || uint64(len(prefix)) != start%encryptedBlockSize {
					return AppendResult{}, errInvalidEncryptedObject
				}
			}
		}
		if length > ^uint64(0)-start {
			return AppendResult{}, ErrRange
		}
		if _, err := seeker.Seek(base, io.SeekStart); err != nil {
			return AppendResult{}, err
		}
		reader, digest, err := newEncryptedAppendReader(key, id, index, prefix, seeker, length)
		if err != nil {
			return AppendResult{}, err
		}
		wireLength := reader.cipherLength
		opcode, offset := uint16(objectPutRange), cipherOff
		options := MutationOptions{RequestID: opt.RequestID, Accepted: opt.Accepted}
		if !exists {
			opcode, offset, options.Absent = objectPut, 0, true
		} else {
			options.ExpectedLength = &cipherLength
			if opt.Compare != nil {
				options.CompareOffset = opt.CompareOffset / encryptedBlockSize * encryptedFullFrameSize
				if len(opt.Compare) == 0 {
					options.CompareOffset = cipherOff
				}
				options.Compare = compareSpan
			} else {
				options.CompareOffset, options.Compare = cipherOff, oldFrame
			}
		}
		attempt := encryptedAppendAttempt{object: id, digest: digest, streamMu: &sync.Mutex{}, streamLength: wireLength, streamPrefix: bytes.Clone(prefix), streamIndex: index, streamSeed: reader.nonceSeed, appendBytes: length, opcode: opcode, offset: offset, options: options, start: start, length: start + length}
		result, err := c.writePayload(ctx, opcode, id, offset, reader, wireLength, options)
		var unknown *UnknownOutcomeError
		if errors.As(err, &unknown) {
			c.rememberAppendAttempt(opt.RequestID, attempt)
			return AppendResult{}, err
		}
		if errors.Is(err, ErrPrecondition) && opt.ExpectedLength == nil && opt.Compare == nil && !opt.Absent {
			opt.RequestID = NewRequestID()
			continue
		}
		if err != nil {
			return AppendResult{}, err
		}
		result.Length, result.PayloadDigest = start+length, nil
		out := AppendResult{ObjectInfo: result.ObjectInfo, StartOffset: start}
		if callerID {
			c.rememberAppendAttempt(opt.RequestID, encryptedAppendAttempt{object: id, digest: digest, appendBytes: length, complete: true, result: out})
		}
		return out, nil
	}
}

func (c *Client) encryptedAppendWithCompare(ctx context.Context, key [32]byte, id ObjectID, data []byte, opt AppendOptions, callerID bool) (AppendResult, error) {
	old, oldCipher, exists, err := c.readEncryptedMaybeAbsent(ctx, key, id)
	if err != nil {
		return AppendResult{}, err
	}
	if !preconditionMatches(old, exists, opt) {
		return AppendResult{}, ErrPrecondition
	}
	start := uint64(len(old))
	next := append(append([]byte(nil), old...), data...)
	nextCipher, err := encryptObjectBytes(key, id, next)
	if err != nil {
		return AppendResult{}, err
	}
	if uint64(len(oldCipher))+uint64(len(nextCipher)) > MaxMessage-256 {
		return c.encryptedAppendStream(ctx, key, id, bytes.NewReader(data), uint64(len(data)), opt)
	}
	options := MutationOptions{RequestID: opt.RequestID, Absent: !exists, Accepted: opt.Accepted}
	info, err := c.rawCAS(ctx, id, 0, oldCipher, nextCipher, CASOptions{Scope: CASObject, MutationOptions: options})
	var unknown *UnknownOutcomeError
	if errors.As(err, &unknown) {
		c.rememberAppendAttempt(opt.RequestID, encryptedAppendAttempt{object: id, digest: sha256.Sum256(data), cas: true, old: oldCipher, payload: nextCipher, options: options, start: start, length: uint64(len(next))})
	}
	if err != nil {
		return AppendResult{}, err
	}
	info.Length, info.PayloadDigest = uint64(len(next)), nil
	out := AppendResult{ObjectInfo: info, StartOffset: start}
	// An explicit request ID may be replayed by the caller after a lost
	// response. Preserve the original offset, even if the server deduplicates.
	if callerID {
		c.rememberAppendAttempt(opt.RequestID, encryptedAppendAttempt{object: id, digest: sha256.Sum256(data), complete: true, result: out})
	}
	return out, nil
}

func (c *Client) encryptedTrunc(ctx context.Context, key [32]byte, id ObjectID, length uint64, opt TruncOptions) (ObjectInfo, error) {
	for {
		nextCipherLength, lengthErr := encryptedCipherLength(length)
		if lengthErr != nil {
			return ObjectInfo{}, lengthErr
		}
		stat, statErr := c.rawStat(ctx, id)
		exists := statErr == nil
		if statErr != nil && !errors.Is(statErr, ErrNotFound) {
			return ObjectInfo{}, statErr
		}
		oldLength := uint64(0)
		if exists {
			var err error
			oldLength, err = encryptedPlainLength(stat.Length)
			if err != nil {
				return ObjectInfo{}, err
			}
		}
		if opt.Absent && exists || opt.ExpectedLength != nil && *opt.ExpectedLength != oldLength {
			return ObjectInfo{}, ErrPrecondition
		}
		if opt.Compare != nil && (stat.Length > MaxMessage-256 || nextCipherLength > MaxMessage-256-stat.Length) {
			return ObjectInfo{}, ErrTooLarge
		}
		if opt.Compare != nil || stat.Length <= MaxMessage-256 && nextCipherLength <= MaxMessage-256-stat.Length {
			old, oldCipher, present, err := c.readEncryptedMaybeAbsent(ctx, key, id)
			if err != nil {
				return ObjectInfo{}, err
			}
			if !preconditionMatches(old, present, opt) {
				return ObjectInfo{}, ErrPrecondition
			}
			if uint64(len(oldCipher))+nextCipherLength > MaxMessage-256 {
				return ObjectInfo{}, ErrTooLarge
			}
			next := make([]byte, int(length))
			copy(next, old)
			info, err := c.commitEncryptedReplacement(ctx, key, id, oldCipher, present, next, opt)
			if errors.Is(err, ErrPrecondition) && opt.ExpectedLength == nil && opt.Compare == nil && !opt.Absent {
				opt.RequestID = NewRequestID()
				continue
			}
			return info, err
		}
		// Large objects change in valid encrypted-frame steps. A failed later
		// step may leave a shorter or longer valid object, as with plain Trunc.
		if length > oldLength {
			if !exists {
				info, err := c.commitEncryptedReplacement(ctx, key, id, nil, false, nil, opt)
				if err != nil {
					return info, err
				}
			}
			var info ObjectInfo
			for remaining := length - oldLength; remaining > 0; {
				n := min(remaining, uint64(1<<20))
				part := make([]byte, int(n))
				result, err := c.encryptedAppend(ctx, key, id, part, AppendOptions{RequestID: NewRequestID(), ExpectedLength: &oldLength})
				if err != nil {
					return ObjectInfo{}, err
				}
				oldLength += n
				remaining -= n
				info = result.ObjectInfo
			}
			return info, nil
		}
		if length == oldLength {
			return c.encryptedStat(ctx, key, id)
		}
		index := length / encryptedBlockSize
		boundary := index * encryptedFullFrameSize
		// The first frame supplies the comparison when shrinking below one block.
		if index == 0 {
			boundary = encryptedFullFrameSize
		}
		frameOffset := index * encryptedFullFrameSize
		frame, info, err := c.getBuffered(ctx, id, frameOffset, min(encryptedFullFrameSize, stat.Length-frameOffset), true)
		if err != nil {
			return ObjectInfo{}, err
		}
		if info.Length != stat.Length {
			opt.RequestID = NewRequestID()
			continue
		}
		plain, err := decryptObjectBlock(key, id, index, frame)
		if err != nil {
			return ObjectInfo{}, err
		}
		options := opt
		options.ExpectedLength = &stat.Length
		options.CompareOffset, options.Compare = index*encryptedFullFrameSize, frame
		_, err = c.rawTrunc(ctx, id, boundary, options)
		if errors.Is(err, ErrPrecondition) && opt.ExpectedLength == nil && !opt.Absent {
			opt.RequestID = NewRequestID()
			continue
		}
		if err != nil {
			return ObjectInfo{}, err
		}
		if index == 0 {
			short, err := encryptObjectBlock(key, id, 0, plain[:length])
			if err != nil {
				return ObjectInfo{}, err
			}
			info, err = c.rawCAS(ctx, id, 0, frame, short, CASOptions{Scope: CASObject, MutationOptions: MutationOptions{RequestID: NewRequestID()}})
		} else if length%encryptedBlockSize != 0 {
			short, err := encryptObjectBlock(key, id, index, plain[:length%encryptedBlockSize])
			if err != nil {
				return ObjectInfo{}, err
			}
			var result AppendResult
			result, err = c.writePayload(ctx, objectPutRange, id, boundary, bytes.NewReader(short), uint64(len(short)), MutationOptions{RequestID: NewRequestID(), ExpectedLength: &boundary})
			info = result.ObjectInfo
		}
		if err != nil {
			return ObjectInfo{}, err
		}
		info.Length, info.PayloadDigest = length, nil
		return info, nil
	}
}

func (c *Client) encryptedDelete(ctx context.Context, key [32]byte, id ObjectID, opt DeleteOptions) error {
	if opt.Compare != nil {
		old, ciphertext, exists, err := c.readEncryptedMaybeAbsent(ctx, key, id)
		if err != nil {
			return err
		}
		if !preconditionMatches(old, exists, opt) {
			return ErrPrecondition
		}
		opt.CompareOffset = 0
		opt.Compare = ciphertext
	}
	converted, err := encryptedPrecondition(MutationOptions{ExpectedLength: opt.ExpectedLength})
	if err != nil {
		return err
	}
	opt.ExpectedLength = converted.ExpectedLength
	return c.rawDelete(ctx, id, opt)
}

func (c *Client) encryptedCAS(ctx context.Context, key [32]byte, id ObjectID, off uint64, expected, replacement []byte, opt CASOptions) (ObjectInfo, error) {
	if opt.Scope > CASObject || opt.Scope == CASObject && off != 0 || opt.Scope == CASRange && len(expected) != len(replacement) || uint64(len(replacement)) > ^uint64(0)-off {
		return ObjectInfo{}, ErrRange
	}
	if opt.Scope == CASRange {
		return c.encryptedCASRange(ctx, key, id, off, expected, replacement, opt, true)
	}
	old, oldCipher, exists, err := c.readEncryptedMaybeAbsent(ctx, key, id)
	if err != nil {
		return ObjectInfo{}, err
	}
	if !preconditionMatches(old, exists, opt.MutationOptions) {
		return ObjectInfo{}, ErrPrecondition
	}
	if !bytes.Equal(old, expected) {
		return ObjectInfo{}, ErrPrecondition
	}
	return c.commitEncryptedReplacement(ctx, key, id, oldCipher, exists, replacement, opt.MutationOptions)
}

func (c *Client) encryptedCASRange(ctx context.Context, key [32]byte, id ObjectID, off uint64, expected, replacement []byte, opt CASOptions, strict bool) (ObjectInfo, error) {
	if opt.Compare == nil && len(replacement) > 0 && uint64(len(replacement)) <= ^uint64(0)-off {
		for {
			stat, err := c.rawStat(ctx, id)
			if err != nil && !errors.Is(err, ErrNotFound) {
				return ObjectInfo{}, err
			}
			if err == nil {
				plainLength, err := encryptedPlainLength(stat.Length)
				if err != nil {
					return ObjectInfo{}, err
				}
				end := off + uint64(len(replacement))
				if opt.Absent || opt.ExpectedLength != nil && *opt.ExpectedLength != plainLength {
					return ObjectInfo{}, ErrPrecondition
				}
				// Whole aligned frames have no unchanged bytes to merge. The raw
				// length guard prevents a concurrent truncate from creating gaps;
				// writes to these frames retain ordinary PutRange semantics.
				if !strict && off%encryptedBlockSize == 0 && len(replacement)%encryptedBlockSize == 0 && end <= plainLength {
					ciphertext, err := encryptBlocksFrom(key, id, off/encryptedBlockSize, replacement)
					if err != nil {
						return ObjectInfo{}, err
					}
					options := opt.MutationOptions
					options.ExpectedLength = &stat.Length
					result, err := c.writePayload(ctx, objectPutRange, id, off/encryptedBlockSize*encryptedFullFrameSize, bytes.NewReader(ciphertext), uint64(len(ciphertext)), options)
					if err != nil {
						if errors.Is(err, ErrPrecondition) {
							opt.RequestID = NewRequestID()
							continue
						}
						return ObjectInfo{}, err
					}
					result.Length, result.PayloadDigest = plainLength, nil
					return result.ObjectInfo, nil
				}
				if off <= plainLength {
					first, last := off/encryptedBlockSize, (end-1)/encryptedBlockSize
					startCipher := first * encryptedFullFrameSize
					endCipher := min(stat.Length, (last+1)*encryptedFullFrameSize)
					var oldSpan []byte
					if endCipher > startCipher {
						var current ObjectInfo
						oldSpan, current, err = c.getBuffered(ctx, id, startCipher, endCipher-startCipher, true)
						if err != nil {
							return ObjectInfo{}, err
						}
						if current.Length != stat.Length {
							opt.RequestID = NewRequestID()
							continue
						}
					}
					clearSpan := make([]byte, 0, (last-first+1)*encryptedBlockSize)
					for index, at := first, uint64(0); at < uint64(len(oldSpan)); index++ {
						frameLength := min(encryptedFullFrameSize, uint64(len(oldSpan))-at)
						block, err := decryptObjectBlock(key, id, index, oldSpan[at:at+frameLength])
						if err != nil {
							return ObjectInfo{}, err
						}
						clearSpan = append(clearSpan, block...)
						at += frameLength
					}
					relative := off - first*encryptedBlockSize
					if required := end - first*encryptedBlockSize; required > uint64(len(clearSpan)) {
						clearSpan = append(clearSpan, make([]byte, int(required)-len(clearSpan))...)
					}
					if strict && !bytes.Equal(clearSpan[relative:relative+uint64(len(expected))], expected) {
						return ObjectInfo{}, ErrPrecondition
					}
					copy(clearSpan[relative:], replacement)
					newSpan, err := encryptBlocksFrom(key, id, first, clearSpan)
					if err != nil {
						if errors.Is(err, ErrPrecondition) {
							opt.RequestID = NewRequestID()
							continue
						}
						return ObjectInfo{}, err
					}
					options, err := encryptedPrecondition(opt.MutationOptions)
					if err != nil {
						return ObjectInfo{}, err
					}
					var info ObjectInfo
					if len(oldSpan) == len(newSpan) {
						info, err = c.rawCAS(ctx, id, startCipher, oldSpan, newSpan, CASOptions{Scope: CASRange, MutationOptions: options})
					} else {
						options.ExpectedLength = &stat.Length
						options.CompareOffset, options.Compare = startCipher, oldSpan
						var result AppendResult
						result, err = c.writePayload(ctx, objectPutRange, id, startCipher, bytes.NewReader(newSpan), uint64(len(newSpan)), options)
						info = result.ObjectInfo
					}
					if err != nil {
						return ObjectInfo{}, err
					}
					info.Length, info.PayloadDigest = max(plainLength, end), nil
					return info, nil
				}
			}
			break
		}
	}
	old, oldCipher, exists, err := c.readEncryptedMaybeAbsent(ctx, key, id)
	if err != nil {
		return ObjectInfo{}, err
	}
	if !preconditionMatches(old, exists, opt.MutationOptions) {
		return ObjectInfo{}, ErrPrecondition
	}
	end := off + uint64(len(replacement))
	if end > uint64(^uint(0)>>1) {
		return ObjectInfo{}, ErrRange
	}
	if opt.Compare != nil {
		nextCipherLength, lengthErr := encryptedCipherLength(max(uint64(len(old)), end))
		if lengthErr != nil || uint64(len(oldCipher)) > MaxMessage-256 || nextCipherLength > MaxMessage-256-uint64(len(oldCipher)) {
			return ObjectInfo{}, ErrTooLarge
		}
	}
	next := make([]byte, max(uint64(len(old)), end))
	copy(next, old)
	if strict && !bytes.Equal(next[off:end], expected) {
		return ObjectInfo{}, ErrPrecondition
	}
	copy(next[off:end], replacement)
	if opt.Compare != nil {
		return c.commitEncryptedReplacement(ctx, key, id, oldCipher, exists, next, opt.MutationOptions)
	}
	if !exists {
		return c.commitEncryptedReplacement(ctx, key, id, nil, false, next, opt.MutationOptions)
	}
	if len(replacement) == 0 {
		info, err := c.encryptedStat(ctx, key, id)
		return info, err
	}
	first := off / encryptedBlockSize
	last := (end - 1) / encryptedBlockSize
	// An append or sparse range write must extend the old terminal frame first.
	if first > uint64(len(old))/encryptedBlockSize {
		first = uint64(len(old)) / encryptedBlockSize
	}
	startCipher := first * encryptedFullFrameSize
	endCipher := min(uint64(len(oldCipher)), (last+1)*encryptedFullFrameSize)
	oldSpan := oldCipher[startCipher:endCipher]
	var newSpan []byte
	for index := first; index <= last; index++ {
		start := index * encryptedBlockSize
		blockEnd := min(uint64(len(next)), start+encryptedBlockSize)
		frame, err := encryptObjectBlock(key, id, index, next[start:blockEnd])
		if err != nil {
			return ObjectInfo{}, err
		}
		newSpan = append(newSpan, frame...)
	}
	options := opt.MutationOptions
	if options.ExpectedLength != nil {
		converted, err := encryptedCipherLength(*options.ExpectedLength)
		if err != nil {
			return ObjectInfo{}, err
		}
		options.ExpectedLength = &converted
	}
	options.Compare, options.CompareOffset = nil, 0
	if len(oldSpan) == len(newSpan) {
		info, err := c.rawCAS(ctx, id, startCipher, oldSpan, newSpan, CASOptions{Scope: CASRange, MutationOptions: options})
		if err != nil {
			return ObjectInfo{}, err
		}
		info.Length, err = encryptedPlainLength(info.Length)
		info.PayloadDigest = nil
		return info, err
	}
	// PutRange can atomically replace a short final frame and grow the object.
	// The exact old frame plus old total length guard the same state as CAS.
	oldLength := uint64(len(oldCipher))
	options.ExpectedLength = &oldLength
	options.CompareOffset, options.Compare = startCipher, oldSpan
	result, err := c.writePayload(ctx, objectPutRange, id, startCipher, bytes.NewReader(newSpan), uint64(len(newSpan)), options)
	if err != nil {
		return ObjectInfo{}, err
	}
	result.Length, err = encryptedPlainLength(result.Length)
	result.PayloadDigest = nil
	return result.ObjectInfo, err
}
