// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func processClient(t *testing.T, ctx context.Context, p *storageProcess, admin BootstrapAdmin, id volume.ID) *client.Client {
	t.Helper()
	c, err := client.Dial(ctx, "http://"+p.address, admin.Username, admin.Password, client.ID(id), "fs")
	if err != nil {
		t.Fatal("dial", p.address, err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestBothProcessesLost(t *testing.T) {
	for order, name := range []string{"primary-first", "secondary-first", "parallel"} {
		t.Run(name, func(t *testing.T) {
			nodes, admin, id, pm := processPair(t)
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			c := processClient(t, ctx, nodes[0], admin, id)
			confirmed := map[client.ObjectID][]byte{}
			put := func(key byte, v []byte) {
				if _, err := c.Put(ctx, client.ObjectID{key}, v, client.PutOptions{}); err != nil {
					t.Fatal("put", key, err)
				}
				confirmed[client.ObjectID{key}] = v
			}
			put(17, []byte("synced marker"))
			put(18, bytes.Repeat([]byte{0xac}, 256<<10))
			if err := c.Sync(ctx); err != nil {
				t.Fatal("first barrier", err)
			}
			key := client.ObjectID{19}
			if _, err := c.Append(ctx, key, []byte("once"), client.AppendOptions{RequestID: client.NewRequestID()}); err != nil {
				t.Fatal("append", err)
			}
			confirmed[key] = []byte("once")
			if err := c.Sync(ctx); err != nil {
				t.Fatal("second barrier", err)
			}
			tail := bytes.Repeat([]byte{0xbe}, 64<<10)
			if _, err := c.Put(ctx, client.ObjectID{20}, tail, client.PutOptions{}); err != nil {
				t.Fatal(err)
			}
			for _, p := range nodes {
				p.stop(t)
			}
			start := time.Now()
			first := order % 2
			nodes[first].start(t)
			if order != 2 && nodes[first].ready(t) != pm {
				t.Fatal("isolated placement changed")
			}
			nodes[1-first].start(t)
			var seen bool
			for i, p := range nodes {
				if p.ready(t) != pm {
					t.Fatal("owners diverged")
				}
				reader := processClient(t, ctx, p, admin, id)
				for k, want := range confirmed {
					got, _, err := reader.Get(ctx, k)
					if err != nil || !bytes.Equal(got, want) {
						t.Fatalf("node %d confirmed key %d got %d bytes want %d: %v", i, k[0], len(got), len(want), err)
					}
				}
				got, _, err := reader.Get(ctx, client.ObjectID{20})
				if err == nil && !bytes.Equal(got, tail) || err != nil && !errors.Is(err, client.ErrNotFound) {
					t.Fatalf("node %d unsynced tail %d bytes: %v", i, len(got), err)
				}
				if i != 0 && seen != (err == nil) {
					t.Fatal("unsynced outcomes diverged")
				}
				seen = err == nil
			}
			t.Logf("converged in %s, unsynced tail retained=%t", time.Since(start), seen)
		})
	}
}

func TestProcessCASDecisionCrash(t *testing.T) {
	for name, opcode := range map[string]uint16{"before-prepare": peerReplicaPrepare, "after-decision": peerReplicaCommit} {
		t.Run(name, func(t *testing.T) {
			nodes, admin, id, pm := processPair(t)
			ctx, cancel := context.WithTimeout(context.Background(), 50*time.Second)
			defer cancel()
			c := processClient(t, ctx, nodes[0], admin, id)
			key := client.ObjectID{21}
			values := [][]byte{bytes.Repeat([]byte("A"), 4096), bytes.Repeat([]byte("B"), 4096), bytes.Repeat([]byte("C"), 4096)}
			if _, err := c.Put(ctx, client.ObjectID{17}, []byte("synced marker"), client.PutOptions{}); err != nil {
				t.Fatal(err)
			}
			if _, err := c.Put(ctx, key, values[0], client.PutOptions{}); err != nil {
				t.Fatal(err)
			}
			if err := c.Sync(ctx); err != nil {
				t.Fatal(err)
			}
			p := nodes[0]
			if err := os.WriteFile(p.path+".arm", []byte(fmt.Sprint(opcode)), 0600); err != nil {
				t.Fatal(err)
			}
			writers := [2]*client.Client{c, processClient(t, ctx, nodes[0], admin, id)}
			opts := [2]client.CASOptions{}
			type result struct {
				i   int
				err error
			}
			done := make(chan result, 2)
			race, stop := context.WithCancel(ctx)
			defer stop()
			for i := range opts {
				opts[i].RequestID = client.NewRequestID()
				go func() {
					_, err := writers[i].CAS(race, key, 0, values[0], values[i+1], opts[i])
					done <- result{i, err}
				}()
			}
			auditSplitWait(t, func() bool { _, err := os.Stat(p.path + ".paused"); return err == nil })
			p.stop(t)
			stop()
			for range opts {
				select {
				case res := <-done:
					t.Logf("ambiguous request %s: %v", opts[res.i].RequestID, res.err)
					if res.err == nil {
						t.Fatal("confirmed during suspended replication")
					}
				case <-ctx.Done():
					t.Fatal("stalled CAS")
				}
			}
			p.start(t)
			if p.ready(t) != pm {
				t.Fatal("owner changed")
			}
			recovered := processClient(t, ctx, p, admin, id)
			read := func() int {
				got, _, err := recovered.Get(ctx, key)
				if err != nil {
					t.Fatal("read", err)
				}
				for i, v := range values {
					if bytes.Equal(got, v) {
						return i
					}
				}
				t.Fatalf("torn value %d bytes", len(got))
				return -1
			}
			prior := read()
			wins := 0
			for i, opt := range opts {
				_, err := recovered.CAS(ctx, key, 0, values[0], values[i+1], opt)
				if err == nil {
					wins++
					if read() != i+1 || prior != 0 && prior != i+1 {
						t.Fatal("receipt differs from published value", i, prior)
					}
				} else if !errors.Is(err, client.ErrPrecondition) {
					var status *client.StatusError
					if !errors.As(err, &status) || status.Status != 409 {
						t.Fatal("replay", i, err)
					}
					t.Logf("request %s aborted: %v", opt.RequestID, err)
				}
			}
			if wins != 1 {
				t.Fatalf("conflicting CAS winners=%d, initial recovery=%d final=%d", wins, prior, read())
			}
		})
	}
}

func TestPartitionCannotConfirmConflictingWrites(t *testing.T) {
	net, nodes := splitDaemons(t, 2)
	s := nodes[0].node
	for _, d := range nodes {
		addReplicaDataVolume(t, d.node, "data", "hdd", 16<<20)
	}
	awaitReplicaDestinations(t, s, 2)
	group := volume.ID(client.NewRequestID())
	policy := storagePolicy(DefaultBucketPolicy())
	policy.Redundancy = BucketRedundancy{Mode: "replication", Replicas: 2, ACK: "all"}
	centralPGRequest(t, s, group, 0, PlacementMask{NodeSelection: "all", Storage: &policy})
	b := replicaTestBucket(t, s, group, "split-cas")
	actor := userPrincipal(t, s)
	_, owner, b := replicaPlacementNodes(t, s, nodes[1].node, b)
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	key := volume.ObjectID{1}
	if _, err := b.Put(ctx, actor, key, []byte("A"), parallelOpts()); err != nil {
		t.Fatal(err)
	}
	admin := s.cfg.Auth.BootstrapAdmin
	connect := func(node *daemonTestNode) *client.Client {
		c, e := client.Dial(ctx, node.node.cfg.Node.Advertise, admin.Username, admin.Password, client.ID(b.ID()), "fs")
		if e != nil {
			t.Fatal(e)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	clients := []*client.Client{connect(nodes[0]), connect(nodes[1])}
	net.split(nodes)
	var requests [2]volume.Options
	appendID := parallelOpts()
	for i, node := range nodes {
		copy, err := node.node.Bucket(b.ID())
		if err != nil {
			t.Fatal(err)
		}
		requests[i] = parallelOpts()
		short, stop := context.WithTimeout(ctx, 250*time.Millisecond)
		_, err = copy.CAS(short, actor, key, 0, []byte("A"), []byte{byte('B' + i)}, requests[i])
		stop()
		if err == nil {
			t.Fatal("partition confirmed CAS", i)
		}
		t.Logf("side %d primary=%t CAS %s unconfirmed: %v", i, node.node == owner, requests[i].RequestID, err)
		if got, _, e := copy.Get(ctx, actor, key); e == nil && string(got) != "A" || errors.Is(e, volume.ErrNotFound) {
			t.Fatalf("side %d read %q: %v", i, got, e)
		}
	}
	short, stop := context.WithTimeout(ctx, 250*time.Millisecond)
	_, err := b.Append(short, actor, volume.ObjectID{2}, []byte("!"), appendID)
	stop()
	if err == nil {
		t.Fatal("partition confirmed append")
	}
	for i, c := range clients {
		short, stop := context.WithTimeout(ctx, 250*time.Millisecond)
		t.Logf("side %d idle session barrier during split: %v", i, c.Sync(short))
		stop()
	}
	net.cut.Store(false)
	awaitReplicaDestinations(t, owner, 2)
	wins := 0
	first := 0
	if nodes[0].node != owner {
		first = 1
	}
	for _, i := range []int{first, 1 - first} {
		opt := requests[i]
		for {
			_, err = b.CAS(ctx, actor, key, 0, []byte("A"), []byte{byte('B' + i)}, opt)
			if err == nil {
				wins++
				break
			}
			if errors.Is(err, volume.ErrPrecondition) || statusOf(err) == 409 {
				break
			}
			if ctx.Err() != nil || statusOf(err) != 503 {
				t.Fatal("heal", err)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	if wins != 1 {
		t.Fatal("unexpected winners", wins)
	}
	for range 2 {
		retryReplicaMutation(t, ctx, func() (volume.Result, error) { return b.Append(ctx, actor, volume.ObjectID{2}, []byte("!"), appendID) })
	}
	writer := connect(nodes[first])
	mark := client.ObjectID{3}
	if _, err := writer.Append(ctx, mark, []byte("confirmed"), client.AppendOptions{}); err != nil {
		t.Fatal("after heal", err)
	}
	if err := writer.Sync(ctx); err != nil {
		t.Fatal("healed barrier", err)
	}
	for _, c := range clients {
		c.Close()
	}
	writer.Close()
	// Restart the follower first. The owner must retain its local sync proof
	// even when it observes the follower's new boot before its own restart.
	for _, i := range []int{1 - first, first} {
		nodes[i] = restartDaemonTestNode(t, nodes[i])
		restarted := nodes[i].node
		awaitPeerObservation(t, nodes[1-i].node, restarted.scopes.node, func(p *peerObservation) bool {
			return p.online && p.connection != nil && p.connection.Boot == restarted.boot
		})
	}
	var history string
	for _, n := range nodes {
		copy, _ := n.node.Bucket(b.ID())
		marker, _, e := copy.Get(ctx, actor, volume.ObjectID(mark))
		if e != nil || string(marker) != "confirmed" {
			t.Fatal("lost barrier", string(marker), e)
		}
		got, _, err := copy.Get(ctx, actor, key)
		if err != nil || string(got) != "B" && string(got) != "C" || history != "" && history != string(got) {
			t.Fatalf("conflicting history %q / %q: %v", history, got, err)
		}
		history = string(got)
		got, _, err = copy.Get(ctx, actor, volume.ObjectID{2})
		if err != nil || string(got) != "!" {
			t.Fatalf("duplicate append %q: %v", got, err)
		}
	}
}
