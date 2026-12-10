// SPDX-License-Identifier: GPL-3.0-only
package nbd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/launix-de/stqr-storage/client"
)

type wireFUAStore struct {
	*testStore
	native       *client.Client
	writeTimeout time.Duration
	outcomes     chan error
}

func (s *wireFUAStore) PutAsync(ctx context.Context, id client.ObjectID, b []byte, o client.PutOptions) error {
	return s.native.PutAsync(ctx, id, b, o)
}
func (s *wireFUAStore) PutRangeAsync(ctx context.Context, id client.ObjectID, off uint64, b []byte, o client.PutOptions) error {
	return s.native.PutRangeAsync(ctx, id, off, b, o)
}
func (s *wireFUAStore) Put(ctx context.Context, id client.ObjectID, b []byte, o client.PutOptions) (client.ObjectInfo, error) {
	if s.writeTimeout != 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.writeTimeout)
		defer cancel()
	}
	info, err := s.native.Put(ctx, id, b, o)
	if s.outcomes != nil {
		s.outcomes <- err
	}
	return info, err
}
func (s *wireFUAStore) PutRange(ctx context.Context, id client.ObjectID, off uint64, b []byte, o client.PutOptions) (client.ObjectInfo, error) {
	if s.writeTimeout != 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.writeTimeout)
		defer cancel()
	}
	info, err := s.native.PutRange(ctx, id, off, b, o)
	if s.outcomes != nil {
		s.outcomes <- err
	}
	return info, err
}
func (s *wireFUAStore) ConcurrentObjectRequests() bool { return true }
func (s *wireFUAStore) Sync(ctx context.Context) error { return s.native.Sync(ctx) }
func (s *wireFUAStore) GetRange(ctx context.Context, id client.ObjectID, off, n uint64) ([]byte, client.ObjectInfo, error) {
	return s.native.GetRange(ctx, id, off, n)
}

// Exercise the real SDK's serialization, accepted acknowledgement retries and
// connection fence against busy/redirect responses and applied-but-unanswered
// mutations. A timeout is an unknown outcome even if a later fence succeeds.
func TestNBDPipelineFUARealSDKWire(t *testing.T) {
	for _, retryStatus := range []int{0, 503, 301, -1, -2} {
		t.Run(map[int]string{0: "visible_after_fence", 503: "retryable_busy_each_stripe", 301: "redirect_each_stripe", -1: "unknown_applied_without_ack", -2: "retryable_busy_fence"}[retryStatus], func(t *testing.T) {
			var puts, fences, noACK atomic.Int64
			var host *httptest.Server
			host = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/api/auth/challenge" {
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write([]byte(`{"salt":"00000000000000000000000000000000","nonce":"0000000000000000000000000000000000000000000000000000000000000000"}`))
					return
				}
				ws, err := (&websocket.Upgrader{Subprotocols: []string{"stqr.v2"}}).Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer ws.Close()
				objects := map[client.ObjectID][]byte{}
				attempts := map[client.ObjectID]int{}
				identities := map[client.ObjectID]client.ID{}
				var rejected bool
				respond := func(m client.Message, status int, data []byte) {
					body := client.ResponseBody(status, data, "")
					if status == 301 {
						patch := client.MapPatch{Membership: 1, Generation: 1, Revision: 1, Bucket: client.ID{7}, ToEnd: true, Entries: []client.RangeEntry{{PolicyVersion: 1, OwnerEpoch: 1, Locations: []client.Location{{Node: client.ID{1}}}}}, Addresses: []client.NodeAddress{{Node: client.ID{1}, Addresses: []string{host.URL}}}, Policies: []client.PlacementPolicy{{Bucket: client.ID{7}, Version: 1, Name: "nbd", Replicas: 1, Unlimited: true}}}
						encoded, err := patch.MarshalBinary()
						if err != nil {
							t.Error(err)
							return
						}
						headers := client.Encoder{}
						headers.V(1)
						headers.V(2)
						headers.Blob(encoded)
						envelope := client.Encoder{}
						envelope.V(301)
						envelope.Blob(headers.B)
						body = envelope.B
					}
					ws.WriteMessage(websocket.BinaryMessage, client.EncodeMessage(client.Message{Kind: client.Response, Opcode: m.Opcode, ID: m.ID, Body: body}))
				}
				for {
					_, raw, err := ws.ReadMessage()
					if err != nil {
						return
					}
					m, err := client.DecodeMessage(raw)
					if err != nil {
						t.Error(err)
						return
					}
					switch m.Opcode {
					case client.Hello:
						e := client.Encoder{}
						e.U16(2)
						e.U64(client.CapabilityDurability | client.CapabilityConnectionSync)
						e.ID(client.ID{1})
						e.ID(client.ID{42})
						e.U64(1)
						e.U64(1)
						respond(m, 200, e.B)
					case client.ObjectAccepted:
						if m.Kind == client.FireAndForget {
							noACK.Add(1)
						}
						puts.Add(1)
						d := client.Decoder{B: m.Body}
						d.ID()
						var id client.ObjectID
						copy(id[:], d.Take(32))
						d.Take(32)
						op := d.U16()
						off := uint64(0)
						if op == 0x0103 {
							off = d.U64()
						} else if op != 0x0102 {
							t.Error("unexpected FUA opcode", op)
							return
						}
						if d.Bool() {
							d.U64()
						}
						d.Bool()
						if d.Bool() {
							d.U64()
							d.Blob()
						}
						mode, n := d.U8(), d.U64()
						d.Take(32)
						payload := bytes.Clone(d.Blob())
						if d.Done() != nil || mode != 0 || uint64(len(payload)) != n {
							t.Error("invalid SDK payload")
							return
						}
						attempts[id]++
						if attempts[id] == 1 {
							identities[id] = m.ID
						} else if identities[id] != m.ID {
							t.Error("SDK retried a stripe with a new request identity")
							return
						}
						if retryStatus > 0 && attempts[id] == 1 {
							rejected = true
							respond(m, retryStatus, nil)
							continue
						}
						func() {
							old := objects[id]
							if op == 0x0102 {
								old = nil
							}
							if uint64(len(old)) < off+n {
								old = append(old, make([]byte, int(off+n)-len(old))...)
							}
							copy(old[off:], payload)
							objects[id] = old
						}()
						if m.Kind == client.Request && retryStatus != -1 {
							e := client.Encoder{}
							wireObjectInfo(&e, uint64(len(objects[id])))
							if op == 0x0103 {
								e.U64(off)
								e.U64(n)
								e.U64(uint64(len(objects[id])))
							}
							respond(m, 200, e.B)
						}
					case 7: // Cancel cannot undo the mutation already applied by this peer.
						continue
					case client.ConnectionSync:
						fenceAttempt := fences.Add(1)
						if retryStatus == -2 && fenceAttempt == 1 {
							respond(m, 503, nil)
							continue
						}
						if noACK.Load() != 0 && rejected {
							respond(m, 503, nil)
							continue
						}
						e := client.Encoder{}
						e.ID(client.ID{9})
						e.U64(uint64(puts.Load()))
						respond(m, 200, e.B)
					case 0x0101: // GET_RANGE after the NBD FUA reply.
						d := client.Decoder{B: m.Body}
						d.ID()
						var id client.ObjectID
						copy(id[:], d.Take(32))
						d.Take(32)
						off, n := d.U64(), d.U64()
						object := objects[id]
						if off+n > uint64(len(object)) {
							respond(m, 416, nil)
							continue
						}
						data := object[off : off+n]
						e := client.Encoder{}
						e.U64(uint64(len(object)))
						e.Bool(false)
						e.U32(0)
						e.ID(client.ID{})
						e.U16(1)
						e.U64(off)
						e.U64(n)
						e.U64(uint64(len(object)))
						e.U8(0)
						e.U64(n)
						hash := sha256.Sum256(data)
						e.B = append(e.B, hash[:]...)
						e.Blob(data)
						respond(m, 200, e.B)
					default:
						t.Error("unexpected SDK opcode", m.Opcode)
						return
					}
				}
			}))
			defer host.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			native, err := client.Dial(ctx, host.URL, "user", "password", client.ID{7}, "bd")
			if err != nil {
				t.Fatal(err)
			}
			defer native.Close()
			s := &wireFUAStore{testStore: newTestStore(), native: native}
			if retryStatus == -1 {
				s.writeTimeout = 250 * time.Millisecond
				s.outcomes = make(chan error, 2)
			}
			c := pipelineCatalog(t, s)
			p := startNBDPeer(t, c, Options{DefaultExport: "disk"})
			payload := bytes.Repeat([]byte{42}, int(StripeSize+512))
			p.request(1, 1, 1, 0, uint32(len(payload)), payload)
			_, code, _ := p.reply(0)
			want := uint32(0)
			if retryStatus == -1 {
				want = 5
			}
			if code != want {
				t.Fatal("accepted SDK result", code, want)
			}
			expectedPuts := int64(2)
			if retryStatus > 0 {
				expectedPuts = 4
			}
			expectedFences := int64(1)
			if retryStatus == -2 {
				expectedFences = 2
			}
			if puts.Load() != expectedPuts || fences.Load() != expectedFences || noACK.Load() != 0 {
				t.Fatal("unexpected SDK submission/fence count", puts.Load(), fences.Load())
			}
			if retryStatus == -1 {
				for i := 0; i < 2; i++ {
					err := <-s.outcomes
					var unknown *client.UnknownOutcomeError
					if !errors.As(err, &unknown) {
						t.Fatal("lost unknown SDK outcome", err)
					}
				}
			} else {
				p.request(0, 0, 2, StripeSize, 512, nil)
				_, code, data := p.reply(512)
				if code != 0 || !bytes.Equal(data, payload[StripeSize:]) {
					t.Fatal("read-after-FUA lost submitted SDK bytes", code)
				}
			}
		})
	}
}

func wireObjectInfo(e *client.Encoder, n uint64) {
	e.U64(n)
	e.Bool(false)
	e.U32(0)
	e.ID(client.ID{})
	e.U16(1)
}
