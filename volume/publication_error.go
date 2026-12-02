// SPDX-License-Identifier: GPL-3.0-only
package volume

// PublicationError means this call crossed logical/native publication before
// its later durability step failed. It may wrap ErrBusy/pressure; callers must
// not classify that nested error as a definite nonexecution. Retry identities
// remain authoritative. Generic transport cancellation/timeout is also never
// evidence of nonexecution.
type PublicationError struct{ Cause error }

func (e *PublicationError) Error() string {
	return "volumes: publication completed before follow-up failed: " + e.Cause.Error()
}
func (e *PublicationError) Unwrap() error          { return e.Cause }
func (e *PublicationError) MayHavePublished() bool { return true }
func publicationFailure(err error) error {
	if err == nil {
		return nil
	}
	if _, ok := err.(*PublicationError); ok {
		return err
	}
	return &PublicationError{Cause: err}
}
