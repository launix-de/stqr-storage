// SPDX-License-Identifier: GPL-3.0-only
package volume

import "github.com/launix-de/stqr-storage/internal/stripelock"

// StripeRequirementsError discovers a late physical/identity write stripe that
// cannot join the current mask without an unsafe lock upgrade. The caller must
// release its complete guard, merge Writes into the next initial mask, reacquire
// it once, and revalidate authority/predicates. Retrying the identical read mask
// would livelock on deterministic hash collisions. No mutation was published.
type StripeRequirementsError struct{ Writes []stripelock.Index }

func (e *StripeRequirementsError) Error() string {
	return "volumes: retry with expanded write stripe mask"
}
func (e *StripeRequirementsError) Unwrap() error { return ErrBusy }
