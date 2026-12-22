// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"errors"
	"fmt"
	"testing"

	"github.com/launix-de/stqr-storage/volume"
)

func TestUsageDistinguishesBusyFromPublishedFailure(t *testing.T) {
	for _, tc := range []struct {
		name  string
		err   error
		valid bool
	}{
		{"busy", volume.ErrBusy, true},
		{"late_mask", &volume.StripeRequirementsError{}, true},
		{"predicate", volume.ErrPrecondition, true},
		{"capacity", volume.ErrFull, true},
		{"published_busy", &volume.PublicationError{Cause: volume.ErrBusy}, false},
		{"published_capacity", &volume.PublicationError{Cause: volume.ErrFull}, false},
		{"published_predicate", fmt.Errorf("wrapped: %w", &volume.PublicationError{Cause: volume.ErrPrecondition}), false},
		{"recovery_capacity", errors.Join(volume.ErrFull, volume.ErrRecovery), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &Bucket{usage: bucketUsage{valid: true, bytes: 123}}
			b.updateUsage(volume.ObjectID{}, 3, 5, false, tc.err)
			if b.usage.valid != tc.valid || b.usage.bytes != 123 {
				t.Fatalf("valid=%v bytes=%d", b.usage.valid, b.usage.bytes)
			}
			if statusOf(volume.ErrBusy) != 503 {
				t.Fatal("contention must be retryable")
			}
		})
	}
}
