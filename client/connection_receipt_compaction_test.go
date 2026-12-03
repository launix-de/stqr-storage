// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"encoding/binary"
	"testing"
)

func TestAcknowledgedWritesNeedNoSyncToReleaseRequestMemory(t *testing.T) {
	before, limit := receiptMemory.Usage()
	transport := &objectTransport{capabilities: CapabilityConnectionSync, send: make(chan outboundObject, 1), done: make(chan struct{})}
	defer transport.forgetConnectionWrites()
	boot := ID{7}
	// Exceed the entire receipt class in aggregate while keeping only one
	// request in flight. Optional durability must not become a hidden barrier.
	count := limit/256 + 1
	for i := uint64(1); i <= count; i++ {
		var id ID
		binary.BigEndian.PutUint64(id[8:], i)
		message := Message{Kind: Request, Opcode: ObjectAccepted, ID: id, Body: make([]byte, 82)}
		if err := transport.enqueueOperation(context.Background(), message, true); err != nil {
			t.Fatalf("write%d: %v", i, err)
		}
		out := <-transport.send
		out.credit.Release()
		mark := CommitMark{Boot: boot, Sequence: i}
		transport.finishConnectionRequest(id, wireReply{headers: map[uint64][]byte{DurabilityHeader: mark.MarshalBinary()}}, nil)
		if len(transport.connectionWrites) != 0 {
			t.Fatal("answered request retained")
		}
	}
	if used, _ := receiptMemory.Usage(); used != before {
		t.Fatalf("receipt memory leaked: before%d after%d", before, used)
	}
	if len(transport.connectionReceipts) != 1 || transport.connectionReceipts[boot].mark.Sequence != count || !transport.hasConnectionWork() {
		t.Fatal("compaction lost explicit durability dependency")
	}
}
