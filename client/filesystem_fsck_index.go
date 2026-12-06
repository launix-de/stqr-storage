// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

// The offline collector keeps one fixed-size record per scanned object on the
// local scratch disk. Object IDs are already ordered by BucketScan, so lookup
// needs bounded memory and logarithmic random I/O. The file is disposable:
// interrupted fsck rebuilds it before it can delete another object.
const fsCheckRecordSize = 80

type fsCheckRecord struct {
	id         ObjectID
	length     uint64
	references uint64
	indexLen   uint64
	links      uint32
	role       uint8
	kind       uint8
	indexDepth uint8
	dependency bool
}

type fsCheckInventory struct {
	file  *os.File
	count uint64
	err   error
}

func newFSCheckInventory() (*fsCheckInventory, error) {
	dir, err := fsckScratchDir()
	if err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(dir, "stqr-fsck-index-*")
	if err != nil {
		return nil, err
	}
	return &fsCheckInventory{file: f}, nil
}

func fsckScratchDir() (string, error) {
	dir := os.Getenv("TMPDIR")
	if dir == "" {
		cache, err := os.UserCacheDir()
		if err != nil {
			return "", err
		}
		dir = filepath.Join(cache, "stqr", "fsck")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", err
	}
	return dir, nil
}

func (i *fsCheckInventory) Close() error {
	if i == nil || i.file == nil {
		return nil
	}
	name := i.file.Name()
	err := i.file.Close()
	if removeErr := os.Remove(name); err == nil {
		err = removeErr
	}
	i.file = nil
	return err
}

func (i *fsCheckInventory) Err() error  { return i.err }
func (i *fsCheckInventory) Len() uint64 { return i.count }

func (r fsCheckRecord) encode() [fsCheckRecordSize]byte {
	var b [fsCheckRecordSize]byte
	copy(b[:32], r.id[:])
	binary.LittleEndian.PutUint64(b[32:40], r.length)
	binary.LittleEndian.PutUint64(b[40:48], r.references)
	binary.LittleEndian.PutUint64(b[48:56], r.indexLen)
	binary.LittleEndian.PutUint32(b[56:60], r.links)
	b[60], b[61], b[62] = r.role, r.kind, r.indexDepth
	if r.dependency {
		b[63] = 1
	}
	binary.LittleEndian.PutUint32(b[64:68], crc32.ChecksumIEEE(b[:64]))
	return b
}

func decodeFSCheckRecord(b []byte) (fsCheckRecord, error) {
	if binary.LittleEndian.Uint32(b[64:68]) != crc32.ChecksumIEEE(b[:64]) {
		return fsCheckRecord{}, errFSCheckIndex
	}
	var r fsCheckRecord
	copy(r.id[:], b[:32])
	r.length = binary.LittleEndian.Uint64(b[32:40])
	r.references = binary.LittleEndian.Uint64(b[40:48])
	r.indexLen = binary.LittleEndian.Uint64(b[48:56])
	r.links = binary.LittleEndian.Uint32(b[56:60])
	r.role, r.kind, r.indexDepth, r.dependency = b[60], b[61], b[62], b[63] != 0
	return r, nil
}

func (i *fsCheckInventory) read(n uint64) (fsCheckRecord, bool) {
	if i.err != nil || n >= i.count {
		return fsCheckRecord{}, false
	}
	var b [fsCheckRecordSize]byte
	_, err := i.file.ReadAt(b[:], int64(n*fsCheckRecordSize))
	if err != nil {
		i.err = err
		return fsCheckRecord{}, false
	}
	r, err := decodeFSCheckRecord(b[:])
	if err != nil {
		i.err = err
		return fsCheckRecord{}, false
	}
	return r, true
}

func (i *fsCheckInventory) write(n uint64, r fsCheckRecord) {
	if i.err != nil || n >= i.count {
		return
	}
	b := r.encode()
	_, i.err = i.file.WriteAt(b[:], int64(n*fsCheckRecordSize))
}

func (i *fsCheckInventory) append(r fsCheckRecord) {
	if i.err != nil {
		return
	}
	b := r.encode()
	_, i.err = i.file.WriteAt(b[:], int64(i.count*fsCheckRecordSize))
	if i.err == nil {
		i.count++
	}
}

func (i *fsCheckInventory) find(id ObjectID) (fsCheckRecord, uint64, bool) {
	low, high := uint64(0), i.count
	for low < high && i.err == nil {
		mid := low + (high-low)/2
		r, ok := i.read(mid)
		if !ok {
			break
		}
		switch compareObjectID(r.id, id) {
		case -1:
			low = mid + 1
		case 0:
			return r, mid, true
		default:
			high = mid
		}
	}
	return fsCheckRecord{}, 0, false
}

func compareObjectID(a, b ObjectID) int {
	for n := 0; n < len(a); n++ {
		if a[n] < b[n] {
			return -1
		}
		if a[n] > b[n] {
			return 1
		}
	}
	return 0
}

func (i *fsCheckInventory) get(id ObjectID) (fsCheckRecord, bool) {
	r, _, ok := i.find(id)
	return r, ok
}
func (i *fsCheckInventory) has(id ObjectID) bool {
	_, _, ok := i.find(id)
	return ok
}
func (i *fsCheckInventory) update(id ObjectID, fn func(*fsCheckRecord)) bool {
	r, n, ok := i.find(id)
	if ok {
		fn(&r)
		i.write(n, r)
	}
	return ok
}
func (i *fsCheckInventory) each(fn func(fsCheckRecord) error) error {
	if i.err != nil {
		return i.err
	}
	for n := uint64(0); n < i.count; n++ {
		r, ok := i.read(n)
		if !ok {
			break
		}
		if err := fn(r); err != nil {
			return err
		}
	}
	if i.err != nil {
		return i.err
	}
	return nil
}

var errFSCheckIndex = errors.New("filesystem fsck scratch index unavailable")

func (i *fsCheckInventory) checked() error {
	if i.err == nil {
		return nil
	}
	if errors.Is(i.err, io.EOF) {
		return errors.Join(errFSCheckIndex, io.ErrUnexpectedEOF)
	}
	return errors.Join(errFSCheckIndex, i.err)
}
