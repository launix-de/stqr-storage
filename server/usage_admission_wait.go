// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"time"
)

// Only audited prepublication accounting checks return this token. Mutex
// contention is not unknown usage and cannot justify replay after publication.
// The attempt owner drops its complete stripe/native admission before waiting.
type usageAdmissionWait struct{ bucket *Bucket }

func (*usageAdmissionWait) Error() string { return "bucket usage admission is busy" }
func (*usageAdmissionWait) Unwrap() error { return fail(503, "bucket usage admission is busy") }
func (w *usageAdmissionWait) wait(ctx context.Context) error {
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if w.bucket.usage.mu.TryLock() {
			w.bucket.usage.mu.Unlock()
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}
