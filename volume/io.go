// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"io"
	"os"
	"path/filepath"
	"sync"
)

// FileIO owns an exclusively locked regular file or raw block device. Existing
// files are never resized by OpenFile. Creation is exclusive and explicit.
type FileIO struct {
	file                   *os.File
	path                   string // absolute original name; never follow a replacement inode
	mapMu                  sync.RWMutex
	mapping                []byte // demand-paged, read-only; mapping changes require Volume exclusivity
	metadataMapping        []byte // independent random-access view for sparse metadata
	metadataMapUnavailable bool   // advice/mapping is optional; retry only after remap
	size                   int64
	once                   sync.Once
	closeErr               error
}

func OpenFile(path string) (*FileIO, error) {
	f, e := openVolumeFile(path)
	if e != nil {
		return nil, e
	}
	if e = checkDeviceAvailable(f); e != nil {
		f.Close()
		return nil, e
	}
	if e = lockFile(f); e != nil {
		f.Close()
		return nil, e
	}
	size, e := fileSize(f)
	if e != nil {
		f.Close()
		return nil, e
	}
	return newFileIO(f, size)
}
func CreateFile(path string, size int64) (*FileIO, error) {
	if size < MinVolumeSize || size%PageSize != 0 {
		return nil, ErrRange
	}
	f, e := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0600)
	if e != nil {
		return nil, e
	}
	if e = lockFile(f); e == nil {
		e = f.Truncate(size)
	}
	if e == nil {
		e = f.Sync()
	}
	if e != nil {
		f.Close()
		os.Remove(path)
		return nil, e
	}
	// The directory entry must survive a power loss as well as the file contents.
	dir, e := os.Open(parentDir(path))
	if e == nil {
		e = dir.Sync()
		dir.Close()
	}
	if e != nil {
		f.Close()
		return nil, e
	}
	return newFileIO(f, size)
}
func (f *FileIO) ReadAt(p []byte, off int64) (int, error) {
	f.mapMu.RLock()
	defer f.mapMu.RUnlock()
	if f.mapping == nil {
		return f.file.ReadAt(p, off)
	}
	if off < 0 {
		return 0, ErrRange
	}
	if len(p) == 0 {
		return 0, nil
	}
	if off >= int64(len(f.mapping)) {
		return 0, io.EOF
	}
	// Single-page positioned reads include packed write neighbours.
	mapping := f.mapping
	if len(p) <= PageSize && f.metadataMapping != nil {
		mapping = f.metadataMapping
	}
	n := copy(p, mapping[off:])
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}
func (f *FileIO) WriteAt(p []byte, off int64) (int, error) { return f.file.WriteAt(p, off) }
func (f *FileIO) Sync() error {
	if err := f.backingError(); err != nil {
		return err
	}
	if err := syncVolumeFile(f.file); err != nil {
		return err
	}
	return f.backingError()
}
func (f *FileIO) Size() (int64, error) { return fileSize(f.file) }
func (f *FileIO) Close() error {
	f.once.Do(func() {
		f.mapMu.Lock()
		defer f.mapMu.Unlock()
		f.closeErr = errors.Join(unmapVolumeFile(f.metadataMapping), unmapVolumeFile(f.mapping), f.file.Close())
		f.metadataMapping = nil
		f.metadataMapUnavailable = true
		f.mapping = nil
	})
	return f.closeErr
}

// MemoryIO is a bounded, sparse RAM device. Closing it discards every page.
// It intentionally has no eviction policy and no disk-persistence claim.
type MemoryIO struct {
	budget  *memorybudget.Pool
	credits map[int64]*memorybudget.Credit

	mu     sync.RWMutex
	size   int64
	pages  map[int64][]byte
	closed bool
}

func NewMemory(size int64) (*MemoryIO, error) {
	if size < MinVolumeSize || size%PageSize != 0 {
		return nil, ErrRange
	}
	return &MemoryIO{size: size, pages: make(map[int64][]byte)}, nil
}
func (m *MemoryIO) Size() (int64, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return 0, ErrClosed
	}
	return m.size, nil
}
func (m *MemoryIO) Sync() error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return ErrClosed
	}
	return nil
}
func (m *MemoryIO) ReadAt(p []byte, off int64) (int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return 0, ErrClosed
	}
	if off < 0 {
		return 0, ErrRange
	}
	n := 0
	for n < len(p) && off < m.size {
		i := off / PageSize
		at := int(off % PageSize)
		k := min(len(p)-n, PageSize-at, int(m.size-off))
		if page := m.pages[i]; page != nil {
			copy(p[n:n+k], page[at:at+k])
		} else {
			clear(p[n : n+k])
		}
		off += int64(k)
		n += k
	}
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}
func (m *MemoryIO) WriteAt(p []byte, off int64) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return 0, ErrClosed
	}
	if off < 0 || off > m.size || int64(len(p)) > m.size-off {
		return 0, ErrFull
	}
	// Charge every missing canonical RAM page before modifying any byte. A
	// pressure rejection is definitely not executed and needs no recovery fence.
	if m.budget != nil && len(p) > 0 {
		added := make(map[int64]*memorybudget.Credit)
		for page := off / PageSize; page <= (off+int64(len(p))-1)/PageSize; page++ {
			if m.pages[page] == nil {
				credit, ok := reserveRetained(m.budget, PageSize+128)
				if !ok {
					for _, c := range added {
						c.Release()
					}
					return 0, ErrWritebackPressure
				}
				added[page] = credit
			}
		}
		for page, c := range added {
			m.credits[page] = c
		}
	}
	n := 0
	for n < len(p) {
		i := off / PageSize
		at := int(off % PageSize)
		k := min(len(p)-n, PageSize-at)
		page := m.pages[i]
		if page == nil {
			page = make([]byte, PageSize)
			m.pages[i] = page
		}
		copy(page[at:at+k], p[n:n+k])
		off += int64(k)
		n += k
	}
	return n, nil
}
func (m *MemoryIO) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.closed = true
	m.pages = nil
	for _, credit := range m.credits {
		credit.Release()
	}
	m.credits = nil
	return nil
}

// grow changes only the bounded RAM address space. Existing sparse pages remain
// intact; the owning Volume rewrites/publishes its layout while holding its lock.
func (m *MemoryIO) grow(size int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return ErrClosed
	}
	if size < MinVolumeSize || size%PageSize != 0 {
		return ErrRange
	}
	if size > m.size {
		m.size = size
	}
	return nil
}

// newFileIO maps only virtual address space. It does not populate pages or build
// a RAM index of every object. A successful Open/Format transfers exclusive
// lifecycle ownership: callers must not independently Close, resize or truncate
// its file while a Volume (and any of its handles) is alive. On failure, callers
// remain responsible for closing the FileIO.
func newFileIO(file *os.File, size int64) (*FileIO, error) {
	path, err := filepath.Abs(file.Name())
	if err != nil {
		file.Close()
		return nil, err
	}
	f := &FileIO{file: file, path: path, size: size}
	if err := f.remap(size); err != nil {
		file.Close()
		return nil, err
	}
	return f, nil
}

// remap is called only with the owning Volume's exclusive lock and no active
// checkpoint, or before ownership transfer. Existing read handles therefore pin
// their mapping and borrowed slices for their complete lifetime. Map the new
// extent first: a failed mapping leaves the previous extent usable for recovery.
func (f *FileIO) remap(size int64) error {
	f.mapMu.Lock()
	defer f.mapMu.Unlock()
	if int64(len(f.mapping)) == size {
		return nil
	}
	mapping, err := mapVolumeFile(f.file, size)
	if err != nil {
		return err
	}
	// Accounting borrowers use the same owning Volume lock as normal borrowers.
	// Discard the private advice view before a resize, then create it lazily at
	// the new extent. No advice is ever applied to foreground payload mappings.
	if err = unmapVolumeFile(f.metadataMapping); err != nil {
		unmapVolumeFile(mapping)
		return err
	}
	f.metadataMapping = nil
	f.metadataMapUnavailable = false
	if err = unmapVolumeFile(f.mapping); err != nil {
		unmapVolumeFile(mapping)
		return err
	}
	f.mapping, f.size = mapping, size
	return nil
}

// borrowAt is an internal read-only capability, not a public unlocked view.
// The owning Volume pins its lifetime with its read/write lock. Callers must
// never modify this slice or retain it beyond the Volume's protected operation.
func (f *FileIO) borrowAt(off uint64, n int) ([]byte, int, error) {
	f.mapMu.RLock()
	defer f.mapMu.RUnlock()
	if f.mapping == nil {
		return nil, 0, ErrUnsupported
	}
	if n < 0 || off > uint64(len(f.mapping)) || uint64(n) > uint64(len(f.mapping))-off {
		return nil, 0, ErrRange
	}
	return f.mapping[off : off+uint64(n) : off+uint64(n)], n, nil
}

// borrowMetadataAt has exactly borrowAt's lifetime contract: the owning Volume
// must remain locked until every returned byte has been consumed. The separate
// VMA disables speculative payload readahead for sparse metadata reads,
// without changing the advice used by concurrent sequential payload readers.
// A platform/resource limitation is an optional-capability miss, not corruption.
func (f *FileIO) borrowMetadataAt(off uint64, n int) ([]byte, int, error) {
	f.mapMu.RLock()
	if f.mapping == nil || f.metadataMapUnavailable {
		f.mapMu.RUnlock()
		return nil, 0, ErrUnsupported
	}
	if f.metadataMapping != nil {
		data, read, err := borrowMapping(f.metadataMapping, off, n)
		f.mapMu.RUnlock()
		return data, read, err
	}
	f.mapMu.RUnlock()
	f.mapMu.Lock()
	defer f.mapMu.Unlock()
	if f.mapping == nil || f.metadataMapUnavailable {
		return nil, 0, ErrUnsupported
	}
	if f.metadataMapping == nil {
		mapping, err := mapMetadataVolumeFile(f.file, f.size)
		if err != nil || mapping == nil {
			f.metadataMapUnavailable = true
			return nil, 0, ErrUnsupported
		}
		f.metadataMapping = mapping
	}
	return borrowMapping(f.metadataMapping, off, n)
}

func borrowMapping(mapping []byte, off uint64, n int) ([]byte, int, error) {
	if n < 0 || off > uint64(len(mapping)) || uint64(n) > uint64(len(mapping))-off {
		return nil, 0, ErrRange
	}
	return mapping[off : off+uint64(n) : off+uint64(n)], n, nil
}

// A RAM volume borrows its existing sparse page, without a disk mapping or a
// copy. Missing pages represent zero runs and allocate no resident payload.
func (m *MemoryIO) borrowAt(off uint64, n int) ([]byte, int, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.closed {
		return nil, 0, ErrClosed
	}
	if n < 0 || off > uint64(m.size) || uint64(n) > uint64(m.size)-off {
		return nil, 0, ErrRange
	}
	at := int(off % PageSize)
	n = min(n, PageSize-at)
	if page := m.pages[int64(off/PageSize)]; page != nil {
		return page[at : at+n : at+n], n, nil
	}
	return nil, n, nil
}

func (f *FileIO) hasMapping() bool {
	f.mapMu.RLock()
	defer f.mapMu.RUnlock()
	return f.mapping != nil
}
