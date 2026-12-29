// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"fmt"
	"os"
)

// Checking the configured directory entry also detects rename/replacement and
// deletion of a parent directory. No object or volume contents are scanned.
// Keep the descriptor open: an administrator may still rescue its live inode.
func (f *FileIO) backingError() error {
	// The descriptor cannot change inode. The configured name can, so
	// recheck that name on every access to a regular file.
	opened := f.opened
	if !opened.Mode().IsRegular() {
		return nil // raw devices have their own availability contract
	}
	named, err := os.Stat(f.path)
	if err != nil {
		return fmt.Errorf("%w: volume backing %q unavailable (data at risk on restart): %v", ErrRecovery, f.path, err)
	}
	if !os.SameFile(opened, named) {
		return fmt.Errorf("%w: volume backing %q replaced (data at risk on restart)", ErrRecovery, f.path)
	}
	return nil
}

func (v *Volume) backingError() error {
	dev := v.dev
	if metered, ok := dev.(*meteredIO); ok {
		dev = metered.VolumeIO
	}
	if f, ok := dev.(*FileIO); ok {
		return f.backingError()
	}
	return nil
}

// Health checks backing availability even on idle volumes. It leaves the open
// descriptor and mapping alive for recovery instead of discarding lost data.
func (v *Volume) Health() error {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.check(false)
}

// EnsurePhysicalBacking provisions a regular file's advertised address space
// before it backs a persistent capacity promise. A sparse ftruncate alone does
// not reserve filesystem blocks: unrelated volumes could otherwise consume
// their backing despite correct in-volume quota admission. Linux fallocate
// keeps file length and every existing payload byte unchanged. Raw devices are
// already provisioned; RAM/custom VolumeIO providers own their pool contract.
// The conservative file policy provisions the whole volume, rather than
// claiming that a preallocated prefix covers arbitrary allocator offsets.
func (v *Volume) EnsurePhysicalBacking() error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.check(false); err != nil {
		return err
	}
	if f, ok := v.dev.(*FileIO); ok {
		if err := v.flushDeferred(); err != nil {
			return err
		}
		var backingErr error
		if err := v.checkpointIO(func(ioView *Volume) error {
			backingErr = ensureFileBacking(f.file, int64(ioView.sb.Identity.Size))
			return nil
		}); err != nil {
			return err
		}
		return backingErr
	}
	return nil
}
