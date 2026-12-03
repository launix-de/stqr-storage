// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"testing"

	"github.com/launix-de/stqr-storage/client"
)

func TestUploadMemoryRefusalCompletesCoveringFenceOnce(t *testing.T) {
	ws := &wsSession{ctx: context.Background(), done: make(chan struct{}), responses: make(chan []byte, 8)}
	defer ws.releaseQueuedOutputMemory()
	ws.connectionFenceCap.Store(true)
	message := client.Message{Kind: client.FireAndForget, Opcode: 0x0102, ID: client.NewRequestID()}
	if !ws.admitConnectionMessage(message) {
		t.Fatal("header admission")
	}
	job := ws.connectionJobs[message.ID]
	upload := &serverObjectUpload{op: &objectMutation{message: message, length: 123}}
	ws.uploads = map[client.ID]*serverObjectUpload{message.ID: upload}
	ws.stagedBytes = 123
	fence := client.Message{Kind: client.Request, Opcode: client.ConnectionSync, ID: client.NewRequestID()}
	if !ws.admitConnectionMessage(fence) {
		t.Fatal("fence admission")
	}
	ws.rejectUploadMemory(message.ID)
	select {
	case <-job.done:
	default:
		t.Fatal("refused chunk left original header unfinished")
	}
	if ws.stagedBytes != 0 || len(ws.uploads) != 0 {
		t.Fatal("refusal leaked reservation accounting")
	}
	if _, status := ws.executeConnectionSync(context.Background(), fence); status != 503 {
		t.Fatalf("covering fence hid the failed upload: %d", status)
	}
	ws.rejectUploadMemory(message.ID)
	if err := ws.finishUpload(upload, nil, 200, nil); err != nil {
		t.Fatal(err)
	}
	if len(ws.responses) != 1 {
		t.Fatalf("late completion emitted another terminal response: %d", len(ws.responses))
	}
}
