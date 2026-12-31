// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http/httptest"
	"os"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

// Deliberately do not start HTTP or TCP on this address.
func udpTestAddress(t *testing.T, s *Server) string {
	t.Helper()
	dir := t.TempDir()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	der, err := x509.CreateCertificate(rand.Reader, cert, cert, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string][]byte{"CERTIFICATE": der, "EC PRIVATE KEY": raw} {
		if err = os.WriteFile(dir+"/"+name, pem.EncodeToMemory(&pem.Block{Type: name, Bytes: data}), 0600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("STQR_UDP_CA", dir+"/CERTIFICATE")
	ln, err := s.listenUDP("127.0.0.1:0", dir+"/CERTIFICATE", dir+"/EC PRIVATE KEY")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	return ln.Addr().String()
}

func TestUDPOnlyPeer(t *testing.T) {
	target := testServer(t)
	addr := udpTestAddress(t, target)
	t.Setenv("STQR_UDP_CERT", "enabled")
	t.Setenv("STQR_PEER_UDP", "1")
	source := peerTestNode(t, target.cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	id, _ := parseID(target.cfg.Node.ID)
	p, err := source.dialPeer(ctx, "http://"+addr, client.ID(id))
	if err != nil {
		t.Fatal(err)
	}
	defer p.close()
	verifyPeerPing(t, p)
	verifyPeerSnapshot(t, p)
	if _, err = p.request(ctx, client.UserList, nil); statusOf(err) != 403 {
		t.Fatal("peer privilege", err)
	}
}

func TestUDPOnlyBucket(t *testing.T) {
	s := storageTestServer(t)
	addTestVolume(t, s, "datagrams", "hdd", 256<<20)
	b, _ := createProtocolBucket(t, s, "datagrams")
	addr := "udp://" + udpTestAddress(t, s)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	a := s.cfg.Auth.BootstrapAdmin
	dial := func(password string) (*client.Client, error) {
		return client.Dial(ctx, addr, a.Username, password, client.BucketID(b.ID()), "fs")
	}
	if c, err := dial("wrong"); err == nil {
		c.Close()
		t.Fatal("wrong password accepted")
	}
	c, err := dial(a.Password)
	if err != nil {
		t.Fatal("dial", err)
	}
	defer c.Close()
	id := client.ObjectID{17}
	// Different keys and request IDs must remain correlated under reordering.
	for i := range 8 {
		if _, err = c.Put(ctx, client.ObjectID{byte(i)}, bytes.Repeat([]byte{byte(i)}, 65536), client.PutOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("concurrent", func(t *testing.T) {
		for i := range 8 {
			t.Run(strconv.Itoa(i), func(t *testing.T) {
				t.Parallel()
				want := bytes.Repeat([]byte{byte(i)}, 65536)
				for range 4 {
					got, _, e := c.Get(ctx, client.ObjectID{byte(i)})
					if e != nil || !bytes.Equal(got, want) {
						t.Fatal("wrong response", e)
					}
				}
			})
		}
	})
	for _, n := range []int{32, 1 << 20, 2 << 20, 25 << 20} {
		data := bytes.Repeat([]byte{27}, n)
		if _, err = c.Put(ctx, id, data, client.PutOptions{}); err != nil {
			t.Fatal("put", n, err)
		}
		next := bytes.Repeat([]byte{48}, n)
		if _, err = c.CAS(ctx, id, 0, data, next, client.CASOptions{}); err != nil {
			t.Fatal("CAS", n, err)
		}
		// A mismatch in the last byte must leave every earlier byte intact.
		copy(data, next)
		data[n-1] ^= 1
		if _, err = c.CAS(ctx, id, 0, data, bytes.Repeat([]byte{77}, n), client.CASOptions{}); !errors.Is(err, client.ErrPrecondition) {
			t.Fatal("mismatch", n, err)
		}
		if err = c.Sync(ctx); err != nil {
			t.Fatal("sync", err)
		}
		got, _, err := c.Get(ctx, id)
		if err != nil || !bytes.Equal(got, next) {
			t.Fatal("get", n, len(got), err)
		}
	}
}

// Compare both directions of the same end-to-end operation, excluding setup.
func TestUDPTransportComparison(t *testing.T) {
	if os.Getenv("STQR_COMPARE_UDP") != "1" {
		t.Skip("set STQR_COMPARE_UDP=1 for paired measurements")
	}
	s := storageTestServer(t)
	addTestVolume(t, s, "bench", "hdd", 128<<20)
	b, _ := createProtocolBucket(t, s, "bench")
	udp := "udp://" + udpTestAddress(t, s)
	ws := httptest.NewServer(s.Handler())
	defer ws.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	a := s.cfg.Auth.BootstrapAdmin
	for pass, endpoint := range []string{ws.URL, udp, udp, ws.URL} {
		c, err := client.Dial(ctx, endpoint, a.Username, a.Password, client.BucketID(b.ID()), "fs")
		if err != nil {
			t.Fatal(err)
		}
		for i, n := range []int{4096, 65536, 1 << 20} {
			id := client.ObjectID{byte(i + 1), byte(pass)}
			data := bytes.Repeat([]byte{27}, n)
			if _, err = c.Put(ctx, id, data, client.PutOptions{}); err != nil {
				t.Fatal(err)
			}
			next := bytes.Repeat([]byte{28}, n)
			count := 100
			if n == 4096 {
				count = 400
			}
			for _, op := range []string{"GET", "CAS"} {
				times := make([]time.Duration, 0, count)
				var elapsed time.Duration
				var before, after runtime.MemStats
				var startCPU, endCPU syscall.Rusage
				for j := -8; j < count; j++ {
					if j == 0 {
						runtime.ReadMemStats(&before)
						if err := syscall.Getrusage(syscall.RUSAGE_SELF, &startCPU); err != nil {
							t.Fatal(err)
						}
					}
					var got []byte
					start := time.Now()
					if op == "GET" {
						got, _, err = c.Get(ctx, id)
					} else {
						_, err = c.CAS(ctx, id, 0, data, next, client.CASOptions{})
						data, next = next, data
					}
					d := time.Since(start)
					if err != nil {
						t.Fatal(op, n, err)
					}
					if op == "GET" && !bytes.Equal(got, data) {
						t.Fatal("incorrect GET payload", n)
					}
					if j >= 0 {
						times = append(times, d)
						elapsed += d
					}
				}
				if err := syscall.Getrusage(syscall.RUSAGE_SELF, &endCPU); err != nil {
					t.Fatal(err)
				}
				runtime.ReadMemStats(&after)
				got, _, err := c.Get(ctx, id)
				if err != nil || !bytes.Equal(got, data) {
					t.Fatal("readback", op, n, err)
				}
				slices.Sort(times)
				cpu := endCPU.Utime.Nano() + endCPU.Stime.Nano() - startCPU.Utime.Nano() - startCPU.Stime.Nano()
				t.Logf("%s %s %d bytes %.1f MiB/s p50 %v p99 %v %d allocs/op %d B/op %d CPU us/op", endpoint, op, n, float64(count*n)/1048576/elapsed.Seconds(), times[count/2], times[count*99/100-1], (after.Mallocs-before.Mallocs)/uint64(count), (after.TotalAlloc-before.TotalAlloc)/uint64(count), cpu/int64(count)/1000)
			}
		}
		// A fresh key and one overwrite for each transport. Mixing these
		// layouts across passes biases the first transport in the pair.
		id := client.ObjectID{7, byte(pass)}
		data := make([]byte, 1<<20)
		for version, layout := range []string{"fresh", "overwritten"} {
			for i := range data {
				data[i] = byte(i>>12) ^ byte(i) ^ byte(version)
			}
			if _, err = c.Put(ctx, id, data, client.PutOptions{}); err != nil {
				t.Fatal(err)
			}
			for _, workers := range []int{8, 32} {
				const count = 2048
				lat := make([]time.Duration, count)
				var jobs sync.WaitGroup
				start := time.Now()
				for i := range workers {
					jobs.Add(1)
					go func() {
						defer jobs.Done()
						for j := i; j < count; j += workers {
							off := j * 4096 % len(data)
							now := time.Now()
							got, _, e := c.GetRange(ctx, id, uint64(off), 4096)
							lat[j] = time.Since(now)
							if e != nil || !bytes.Equal(got, data[off:off+4096]) {
								t.Errorf("range %d: %v", off, e)
								return
							}
						}
					}()
				}
				jobs.Wait()
				elapsed := time.Since(start)
				if t.Failed() {
					c.Close()
					return
				}
				slices.Sort(lat)
				t.Logf("%s %s 4096 Q%d %.1f MiB/s p50 %v p99 %v", endpoint, layout, workers, float64(count)/256/elapsed.Seconds(), lat[count/2], lat[count*99/100])
			}
		}
		c.Close()
	}
}
