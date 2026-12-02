// SPDX-License-Identifier: GPL-3.0-only
package volume

// AdmissionBusyError certifies that this native invocation did not enter its
// mutation callback: only a metadata lock or private preparation prevented it.
// A caller may release its complete object admission, wait, revalidate and retry
// with the same request identity and a rewound, owned input. Private preparation
// may already have consumed input. This certificate never describes a failed
// durability step, a replica decision, or an arbitrary ErrBusy from a mutator.
type AdmissionBusyError struct{ volume *Volume }

func (*AdmissionBusyError) Error() string     { return ErrBusy.Error() }
func (*AdmissionBusyError) Unwrap() error     { return ErrBusy }
func (e *AdmissionBusyError) Volume() *Volume { return e.volume }
