// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func TestObjectReadConditionPrecedesInheritedRange(t *testing.T) {
	s := storageTestServer(t)
	addTestVolume(t, s, "read-condition", "hdd", 8<<20)
	source := createQuotaBucket(t, s, "read-condition-source", "logical", 0, 0)
	child := createQuotaBucket(t, s, "read-condition-child", "logical", 0, 0)
	p := userPrincipal(t, s)
	id := volume.ObjectID{0x65}
	if _, err := source.Put(context.Background(), p, id, []byte("new"), volume.Options{RequestID: volume.ID(client.NewRequestID()), Accepted: true}); err != nil {
		t.Fatal(err)
	}
	if err := referenceAdminClone(t, s, source, child); err != nil {
		t.Fatal(err)
	}
	// The child has only an inherited value, so this exercises the COW branch
	// rather than the native shortcut for a materialized child object.
	oldLength, currentLength := uint64(2*volume.PageSize), uint64(3)
	cases := []struct {
		name      string
		off       uint64
		condition *volume.Options
		want      error
		data      string
	}{
		{name: "stale-length", off: volume.PageSize, condition: &volume.Options{ExpectedLength: &oldLength}, want: volume.ErrPrecondition},
		{name: "stale-bytes", off: volume.PageSize, condition: &volume.Options{Compare: []byte("old")}, want: volume.ErrPrecondition},
		{name: "matching-condition-invalid-range", off: volume.PageSize, condition: &volume.Options{ExpectedLength: &currentLength, Compare: []byte("new")}, want: volume.ErrRange},
		{name: "ordinary-invalid-range", off: volume.PageSize, want: volume.ErrRange},
		{name: "readable-part", off: 1, data: "ew"},
		{name: "eof", off: 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var output bytes.Buffer
			_, n, err := child.copyToChecked(context.Background(), p, id, tc.off, volume.PageSize, &output, tc.condition)
			if !errors.Is(err, tc.want) {
				t.Fatalf("got %v want %v", err, tc.want)
			}
			if err != nil {
				if output.Len() != 0 || n != 0 {
					t.Fatal("failed predicate/range emitted bytes", n, output.Len())
				}
				return
			}
			if output.String() != tc.data || n != uint64(len(tc.data)) {
				t.Fatal(output.String(), n)
			}
		})
	}
	got, _, err := source.Get(context.Background(), p, id)
	if err != nil || string(got) != "new" {
		t.Fatal("conditional read changed ancestor", string(got), err)
	}
}
