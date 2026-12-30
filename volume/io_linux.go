// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package volume

import (
	"errors"
	"fmt"
	"hash/maphash"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"
)

// Keep the path replacement check, but avoid constructing an os.FileInfo
// for every metadata access. The locked descriptor pins the original inode.
func sameBackingFile(opened os.FileInfo, path string) (bool, error) {
	var named syscall.Stat_t
	if err := syscall.Stat(path, &named); err != nil {
		return false, err
	}
	original := opened.Sys().(*syscall.Stat_t)
	return named.Dev == original.Dev && named.Ino == original.Ino, nil
}

func parentDir(p string) string { return filepath.Dir(p) }
func lockFile(f *os.File) error { return syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB) }
func fileSize(f *os.File) (int64, error) {
	st, e := f.Stat()
	if e != nil {
		return 0, e
	}
	if st.Mode().IsRegular() {
		return st.Size(), nil
	}
	if st.Mode()&os.ModeDevice == 0 || st.Mode()&os.ModeCharDevice != 0 {
		return 0, ErrUnsupported
	}
	var size uint64
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, f.Fd(), 0x80081272, uintptr(unsafe.Pointer(&size)))
	if errno != 0 {
		return 0, errno
	}
	if size > uint64(^uint64(0)>>1) {
		return 0, ErrRange
	}
	return int64(size), nil
}

func (f *FileIO) Alignment() uint32 {
	st, e := f.file.Stat()
	if e != nil {
		return 0
	}
	if st.Mode().IsRegular() {
		return PageSize
	}
	var n uint32
	_, _, errno := syscall.Syscall(syscall.SYS_IOCTL, f.file.Fd(), 0x1268, uintptr(unsafe.Pointer(&n)))
	if errno != 0 {
		return 0
	}
	return n
}

// O_EXCL on Linux block devices takes the kernel's exclusive device claim. This
// complements mountinfo checks and prevents a competing mount after discovery.
func openVolumeFile(path string) (*os.File, error) {
	st, e := os.Stat(path)
	if e != nil {
		return nil, e
	}
	flags := os.O_RDWR
	if st.Mode()&os.ModeDevice != 0 {
		if st.Mode()&os.ModeCharDevice != 0 {
			return nil, ErrUnsupported
		}
		flags |= syscall.O_EXCL
	}
	f, e := os.OpenFile(path, flags, 0)
	if errors.Is(e, syscall.EBUSY) {
		return nil, fmt.Errorf("%w: %v", ErrBusy, e)
	}
	return f, e
}

func ensureFileBacking(f *os.File, size int64) error {
	st, err := f.Stat()
	if err != nil {
		return err
	}
	if !st.Mode().IsRegular() {
		return nil
	}
	// KEEP_SIZE: a larger physical backing must never resize the STQR header or
	// truncate trailing bytes of an externally grown file/device.
	if err = syscall.Fallocate(int(f.Fd()), 1, 0, size); err != nil {
		return fmt.Errorf("%w: preallocate physical backing: %v", ErrFull, err)
	}
	return f.Sync()
}

// fdatasync is a real persistence barrier, including file-size/allocation
// metadata needed to retrieve the data, but not unrelated timestamp updates.
// SyscallConn pins the descriptor against Close without serializing ReadAt or
// WriteAt through an application-wide file/volume lock.
func syncVolumeFile(f *os.File) error {
	raw, err := f.SyscallConn()
	if err != nil {
		return err
	}
	var syncErr error
	if err = raw.Control(func(fd uintptr) {
		for {
			syncErr = syscall.Fdatasync(int(fd))
			if syncErr != syscall.EINTR {
				break
			}
		}
	}); err != nil {
		return err
	}
	return syncErr
}

// Reads and writes share the kernel page cache. No eager touching: disk-sized volumes
// consume virtual address space and fault only the pages actually accessed.
func mapVolumeFile(file *os.File, size int64) ([]byte, error) {
	if size == 0 {
		return nil, nil
	}
	if size < 0 || uint64(size) > uint64(^uint(0)>>1) {
		return nil, ErrRange
	}
	data, err := syscall.Mmap(int(file.Fd()), 0, int(size), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		return nil, fmt.Errorf("map volume: %w", err)
	}
	// Adjacent pages can belong to unrelated objects, even for a
	// sequential client. Apply this to every mapping, including remaps.
	if err = syscall.Madvise(data, syscall.MADV_RANDOM); err != nil {
		_ = syscall.Munmap(data)
		return nil, fmt.Errorf("advise random volume access: %w", err)
	}
	return data, nil
}
func unmapVolumeFile(data []byte) error {
	if data == nil {
		return nil
	}
	return syscall.Munmap(data)
}

// A hint can cost more than resolving a warm range. Suppress repeats
// within the same second. This bounded filter has no bearing on the
// bytes read: collisions and failed advice only affect readahead.
type volumeAdvice [64]atomic.Uint64

var adviceSeed = maphash.MakeSeed()

func (f *FileIO) prefetchVolumeRange(off, n int) {
	if n <= os.Getpagesize() {
		return
	}
	start := off - off%os.Getpagesize()
	key := maphash.Comparable(adviceSeed, [3]int64{int64(start), int64(off + n), time.Now().Unix()})
	slot := &f.advice[key%uint64(len(f.advice))]
	if slot.Load() == key {
		return
	}
	slot.Store(key)
	_ = syscall.Madvise(f.mapping[start:off+n], syscall.MADV_WILLNEED)
}

// AdmissionIdentity binds a destructive confirmation to the locked file or
// block device. A disk sequence changes on replacement, even for a reused path.
// SEEK_DATA can prove a sparse file empty without reading the whole device.
func (f *FileIO) AdmissionIdentity() (identity string, blank bool, err error) {
	var st syscall.Stat_t
	fd := int(f.file.Fd())
	if err = syscall.Fstat(fd, &st); err != nil {
		return "", false, err
	}
	var seq uint64
	if f.opened.Mode().IsRegular() {
		_, e := syscall.Seek(fd, 0, 3) // SEEK_DATA
		blank = errors.Is(e, syscall.ENXIO)
	} else {
		_, _, e := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), 0x80081280, uintptr(unsafe.Pointer(&seq))) // BLKGETDISKSEQ
		if e != 0 {
			return "", false, fmt.Errorf("cannot verify disk identity: %w", e)
		}
	}
	return fmt.Sprintf("%d:%d:%d:%d:%v:%d", st.Dev, st.Ino, st.Rdev, f.size, st.Ctim, seq), blank, f.backingError()
}
