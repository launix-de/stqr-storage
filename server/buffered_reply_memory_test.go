// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"io"
	"net/http/httptest"
	"testing"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
)

func TestBufferedReplyMemoryHTTPInputCapacityAndPressure(t *testing.T) {
	for _, known := range []bool{false, true} {
		ctx, m := httpMemoryFixture(t, 16<<20, 16<<20)
		payload := bytes.Repeat([]byte("x"), 8191)
		r := httptest.NewRequest("POST", "/api/message", bytes.NewReader(payload)).WithContext(ctx)
		if !known {
			r.ContentLength = -1
		}
		got, err := readHTTPMessage(r)
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatal(known, len(got), err)
		}
		used, _ := m.pool.Usage()
		if used < uint64(cap(got))+512 {
			t.Fatal("input backing released before consumer", used, cap(got))
		}
		m.Close()
		if used, _ = m.pool.Usage(); used != 0 {
			t.Fatal("HTTP input retained", used)
		}
	}
	ctx, m := httpMemoryFixture(t, 4096, 4096)
	r := httptest.NewRequest("POST", "/api/message", bytes.NewReader(make([]byte, 8192))).WithContext(ctx)
	if _, err := readHTTPMessage(r); objectStatus(err) != 503 {
		t.Fatal("budget refusal became size violation", err)
	}
	r = httptest.NewRequest("POST", "/api/message", io.NopCloser(bytes.NewReader(nil))).WithContext(ctx)
	r.ContentLength = client.MaxMessage + 1
	if _, err := readHTTPMessage(r); objectStatus(err) != 413 {
		t.Fatal("wire limit not enforced", err)
	}
	m.Close()
	if used, _ := m.pool.Usage(); used != 0 {
		t.Fatal("failed reader leaked", used)
	}
}

func TestBufferedReplyMemoryConnectionHandoffAndClose(t *testing.T) {
	s := testServer(t)
	ws := connectionTestSession(s)
	m := connectionTestMessage(client.Ping, client.Request)
	if !ws.admitConnectionMessage(m) {
		t.Fatal("job admission")
	}
	ctx := ws.connectionContext(context.Background(), m.ID)
	baseline, _ := s.memoryBudgetPool().Usage()
	if err := s.retainBufferedReply(ctx, ws, 4096); err != nil {
		t.Fatal(err)
	}
	used, _ := s.memoryBudgetPool().Usage()
	if used < baseline+4096 {
		t.Fatal("source reply uncharged", used, baseline)
	}
	// The source is not owned by closeMemoryAdmission: an executing callback
	// may still hold it after the socket has closed.
	ws.close()
	if current, _ := s.memoryBudgetPool().Usage(); current != used {
		t.Fatal("socket close donated active reply", current, used)
	}
	ws.completeConnectionMessage(m, 200, nil)
	if current, _ := s.memoryBudgetPool().Usage(); current != baseline {
		t.Fatal("completed source reply leaked", current, baseline)
	}
	ws.releaseConnectionTrackingMemory()
}

func TestBufferedReplyMemoryConcurrentTerminal(t *testing.T) {
	pool := memorybudget.New(1 << 20)
	var owner bufferedReplyMemory
	c, ok := pool.TryReserve(nil, 1000)
	if !ok {
		t.Fatal("reserve")
	}
	if !owner.retain(c) {
		t.Fatal("retain")
	}
	owner.close()
	owner.close()
	c, ok = pool.TryReserve(nil, 1000)
	if !ok {
		t.Fatal("reserve2")
	}
	if owner.retain(c) {
		t.Fatal("closed owner accepted late allocation")
	}
	if used, _ := pool.Usage(); used != 0 {
		t.Fatal("late credit leaked", used)
	}
}

func TestBufferedReplyMemorySourceToChargedWire(t *testing.T) {
	s := testServer(t)
	ws := connectionTestSession(s)
	m := connectionTestMessage(client.Ping, client.Request)
	if !ws.admitConnectionMessage(m) {
		t.Fatal("admit")
	}
	ctx := ws.connectionContext(context.Background(), m.ID)
	baseline, _ := s.memoryBudgetPool().Usage()
	body, status := s.bufferedResponse(ctx, ws, 200, bytes.Repeat([]byte("r"), 8192), "")
	if status != 200 {
		t.Fatal(status)
	}
	source, _ := s.memoryBudgetPool().Usage()
	if source < baseline+16384 {
		t.Fatal("source copy uncharged", source, baseline)
	}
	if err := ws.queueMessage(ws.ctx, client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: body}); err != nil {
		t.Fatal(err)
	}
	both, _ := s.memoryBudgetPool().Usage()
	if both <= source {
		t.Fatal("wire copy not independently owned", both, source)
	}
	ws.completeConnectionMessage(m, 200, body)
	wire := <-ws.responses
	if current, _ := s.memoryBudgetPool().Usage(); current >= both || current <= baseline {
		t.Fatal("handoff did not leave only charged wire", current, baseline, both)
	}
	ws.releaseOutputMemory(wire)
	if current, _ := s.memoryBudgetPool().Usage(); current != baseline {
		t.Fatal("wire completion leaked", current, baseline)
	}
	ws.close()
	ws.releaseConnectionTrackingMemory()
}

func TestBufferedReplyMemoryPressureChangesBothStatuses(t *testing.T) {
	s := testServer(t)
	ctx, owner := httpMemoryFixture(t, 4096, 4096)
	before, _ := owner.pool.Usage()
	body, status := s.bufferedResponse(ctx, nil, 200, make([]byte, 8192), "")
	if status != 503 || connectionTestStatus(body) != 503 {
		t.Fatal("reply pressure retained success status", status, body)
	}
	if after, _ := owner.pool.Usage(); after != before {
		t.Fatal("refused reply installed memory", before, after)
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	body, status = s.bufferedResponse(canceled, nil, 200, nil, "")
	if status != 499 || connectionTestStatus(body) != 499 {
		t.Fatal("canceled reply status", status, body)
	}
}
