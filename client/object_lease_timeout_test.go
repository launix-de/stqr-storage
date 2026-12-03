// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func TestObjectLeaseTimeoutKeepsLastServerReason(t *testing.T) {
	var leaseRequests atomic.Int64
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := (&websocket.Upgrader{Subprotocols: []string{"stqr.v2"}}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		for {
			_, raw, err := ws.ReadMessage()
			if err != nil {
				return
			}
			m, err := DecodeMessage(raw)
			if err != nil {
				t.Error(err)
				return
			}
			status, body := 200, []byte(nil)
			switch m.Opcode {
			case Hello:
				e := Encoder{}
				e.U16(2)
				e.U64(CapabilityResumableLease)
				e.ID(ID{1})
				e.ID(ID{2})
				e.U64(1)
				e.U64(1)
				body = e.B
			case BucketObjectLease:
				leaseRequests.Add(1)
				status = 503
			case BucketMaintenanceEnd:
			default:
				t.Errorf("unexpected opcode %04x", m.Opcode)
				return
			}
			reply := ResponseBody(status, body, "lease owner is still active")
			if err := ws.WriteMessage(websocket.BinaryMessage, EncodeMessage(Message{Kind: Response, Opcode: m.Opcode, ID: m.ID, Body: reply})); err != nil {
				return
			}
		}
	}))
	defer host.Close()
	c, err := Dial(context.Background(), host.URL, "user", "credential", ID{7}, "bd")
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Millisecond)
	defer cancel()
	err = c.BeginObjectLease(ctx, false)
	if !errors.Is(err, context.DeadlineExceeded) || !strings.Contains(err.Error(), "lease owner is still active") {
		t.Fatalf("lease deadline lost the last 503 reason: %v", err)
	}
	if leaseRequests.Load() == 0 {
		t.Fatal("lease acquisition was not attempted")
	}
}
