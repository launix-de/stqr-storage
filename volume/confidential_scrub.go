// SPDX-License-Identifier: GPL-3.0-only
package volume

import "context"

// ScrubFreeSpace overwrites every currently free byte of a volume and confirms
// the overwrite with a persistence barrier. It is an explicit, potentially
// long-running maintenance operation. No allocation can race the sweep because
// the volume lock remains held until the barrier completes. The caller must
// first purge the retired bucket on this volume and confirm that purge.
func (v *Volume) ScrubFreeSpace(ctx context.Context) error {
	if err := v.Sync(); err != nil {
		return err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if err := v.check(false); err != nil {
		return err
	}
	if v.deferred != nil || v.preparing || v.checkpointing || v.payloads.any() {
		return ErrBusy
	}
	zero := make([]byte, 1<<20)
	err := treeWalk(v.node, v.sb.FreeRoot, func(entry treeEntry) error {
		offset, remaining := keyOffset(entry.key), entry.value
		for remaining != 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			n := min(remaining, uint64(len(zero)))
			if err := writeFullAt(v.dev, zero[:int(n)], offset); err != nil {
				return err
			}
			offset += n
			remaining -= n
		}
		return nil
	})
	if err != nil {
		return err
	}
	return v.dev.Sync()
}
