// SPDX-License-Identifier: GPL-3.0-only
package volume

import (
	"errors"
	"testing"
	"time"
)

// Even an unsupported shrink must inspect write admission safely when a real
// physical checkpoint temporarily releases the metadata mutex.
func TestShrinkAdmissionDuringCheckpoint(t *testing.T) {
	v, disk := newCheckpointGate(t)
	if _, err := testPut(v, testKey(1), []byte("accepted"), Options{Accepted: true}); err != nil {
		t.Fatal(err)
	}
	entered, release := disk.arm(nil)
	defer release()
	fenced := make(chan error, 1)
	go func() { fenced <- v.Sync() }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("physical checkpoint did not start")
	}
	shrunk := make(chan error, 1)
	go func() { shrunk <- v.Shrink(8 << 20) }()
	select {
	case err := <-shrunk:
		t.Fatal("shrink bypassed the running checkpoint", err)
	case <-time.After(25 * time.Millisecond):
	}
	release()
	awaitCheckpointTest(t, fenced)
	select {
	case err := <-shrunk:
		// checkpointGateIO deliberately wraps the supported backing device;
		// it must keep the usual unsupported-device result after admission.
		if !errors.Is(err, ErrUnsupported) {
			t.Fatal("unexpected shrink result", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("shrink did not resume after checkpoint")
	}
	mustGet(t, v, testKey(1), []byte("accepted"))
}
