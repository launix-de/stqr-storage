// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/launix-de/stqr-storage/client"
)

func TestControlRetriesRejectedRangeHandoff(t *testing.T) {
	var count atomic.Int32
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if testChallenge(t, w, r, "admin", "test") {
			return
		}
		defer r.Body.Close()
		raw, _ := io.ReadAll(r.Body)
		m, err := client.DecodeMessage(raw)
		if err != nil {
			t.Error(err)
			return
		}
		status := 200
		if count.Add(1) == 1 {
			status = 503
		}
		w.Write(client.EncodeMessage(client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: client.ResponseBody(status, nil, "handoff")}))
	}))
	defer host.Close()
	if _, err := control(context.Background(), config{URI: host.URL, Username: "admin", Password: "test"}, client.UserDelete, make([]byte, 16)); err != nil {
		t.Fatal(err)
	}
	if count.Load() != 2 {
		t.Fatal(count.Load())
	}
}
func TestParseBootIDRejectsMalformed(t *testing.T) {
	for _, s := range []string{"", "0", "0000000000000000000000000000000x"} {
		if _, err := parseBootID(s); err == nil {
			t.Fatal(s)
		}
	}
}

func TestCreateUpperIncludesQuotaInInitialBucketMessage(t *testing.T) {
	for _, quota := range []uint64{0, 4 << 30} {
		var count atomic.Int32
		host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if testChallenge(t, w, r, "admin", "test") {
				return
			}
			count.Add(1)
			defer r.Body.Close()
			raw, _ := io.ReadAll(r.Body)
			m, err := client.DecodeMessage(raw)
			if err != nil || m.Opcode != client.BucketCreate {
				t.Errorf("unexpected create: %v opcode %d", err, m.Opcode)
				return
			}
			d := client.Decoder{B: m.Body}
			d.ID()
			d.U64()
			d.Text()
			for i := 0; i < 4; i++ {
				d.U8()
			}
			d.U16()
			d.U16()
			d.U16()
			d.Bool()
			d.U16()
			d.U64()
			d.U8()
			d.U64()
			unlimited, limit := d.Bool(), d.U64()
			d.U32()
			if d.Done() != nil || unlimited != (quota == 0) || limit != quota {
				t.Errorf("initial quota unlimited=%v limit=%d error=%v", unlimited, limit, d.Err)
			}
			w.Write(client.EncodeMessage(client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: client.ResponseBody(201, nil, "")}))
		}))
		if _, err := createIDWithQuota(context.Background(), config{URI: host.URL, Username: "admin", Password: "test"}, "upper", client.NewRequestID(), quota); err != nil {
			t.Fatal(err)
		}
		host.Close()
		if count.Load() != 1 {
			t.Fatal("extra admin calls", count.Load())
		}
	}
}

func TestControlPeerPromiseConflict(t *testing.T) {
	const conflict = "peer status 409: control promise conflicts with local durable state"
	for _, tc := range []struct {
		name, detail  string
		reject, calls int
	}{
		{"release", conflict, 1, 2},
		{"persistent", conflict, 5, 4},
		{"duplicate", "bucket already exists", 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var count atomic.Int32
			var first atomic.Value
			host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if testChallenge(t, w, r, "admin", "test") {
					return
				}
				raw, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
					return
				}
				m, err := client.DecodeMessage(raw)
				if err != nil {
					t.Error(err)
					return
				}
				if count.Add(1) == 1 {
					first.Store(string(raw))
				} else if first.Load() != string(raw) {
					t.Error("retry changed operation or request ID")
				}
				status, detail := 200, ""
				if int(count.Load()) <= tc.reject {
					status, detail = 409, tc.detail
				}
				w.Write(client.EncodeMessage(client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: client.ResponseBody(status, nil, detail)}))
			}))
			defer host.Close()
			_, err := create(context.Background(), config{URI: host.URL, Username: "admin", Password: "test"}, "bd-copy")
			if tc.calls > tc.reject {
				if err != nil {
					t.Fatal(err)
				}
			} else if api, ok := err.(*apiError); !ok || api.Status != 409 || api.Detail != tc.detail {
				t.Fatalf("expected original conflict, got %v", err)
			}
			if got := int(count.Load()); got != tc.calls {
				t.Fatalf("got %d requests, want %d", got, tc.calls)
			}
		})
	}
}
