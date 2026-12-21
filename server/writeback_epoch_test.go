// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/volume"
)

func testEpochProof() *writebackEpochProof {
	proof := &writebackEpochProof{Cut: writebackEpochCut{Node: client.ID{1}, Cluster: client.ID{2}, OSBoot: client.ID{3}, Epoch: client.ID{4}, Nonce: client.ID{5}, Volumes: []writebackEpochVolume{{ID: volume.ID{6}, Generation: 10}}, Buckets: []writebackEpochBucket{{ID: volume.ID{7}, Sequence: 12, Durable: 9, Volumes: []writebackEpochVolume{{ID: volume.ID{6}, Generation: 10}}}}}}
	proof.Token = writebackCutToken(proof.Cut)
	proof.Facts = []volume.WritebackFact{{VolumeID: volume.ID{6}, CutToken: proof.Token, AcceptedGeneration: 10, BaseCanonicalGeneration: 8, BaseCanonicalFingerprint: [32]byte{10}, PayloadSHA: [32]byte{11}, Complete: true}}
	return proof
}
func TestWritebackEpochCacheConsumedAndAuthenticated(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "proof")
	proof := testEpochProof()
	// A prior process may die mid-publication. One fixed scratch file is
	// replaced, never accumulated or mistaken for the reusable descriptor.
	if err := os.WriteFile(path+".publishing", []byte("partial"), 0644); err != nil {
		t.Fatal(err)
	}
	publishWritebackEpoch(path, proof)
	if _, err := os.Stat(path + ".publishing"); !os.IsNotExist(err) {
		t.Fatal("publication scratch retained", err)
	}
	if stat, err := os.Stat(path); err != nil || stat.Mode().Perm() != 0600 {
		t.Fatal("proof cache not private", stat, err)
	}
	got := consumeWritebackEpoch(path)
	if got == nil || got.Token != proof.Token {
		t.Fatal("valid proof not read")
	}
	// Model a new process admitting higher sequences then failing its close:
	// no previous reusable descriptor may remain after the first consumption.
	if consumeWritebackEpoch(path) != nil {
		t.Fatal("old sequence highwater was reusable after failed next process")
	}
	if _, err := os.Stat(path + ".consumed"); !os.IsNotExist(err) {
		t.Fatal("consumed cache retained", err)
	}
	raw, err := encodeWritebackEpoch(proof)
	if err != nil {
		t.Fatal(err)
	}
	for _, corrupt := range [][]byte{raw[:len(raw)-1], append([]byte(nil), raw...), []byte("{}")} {
		if len(corrupt) == len(raw) {
			corrupt[len(corrupt)-3] ^= 1
		}
		if decodeWritebackEpoch(corrupt) != nil {
			t.Fatal("torn/modified optional cache accepted")
		}
	}
	// Recomputing the outer checksum still cannot bind altered highwaters to
	// the actual native cut token.
	proof.Cut.Buckets[0].Sequence++
	raw, err = encodeWritebackEpoch(proof)
	if err != nil {
		t.Fatal(err)
	}
	if decodeWritebackEpoch(raw) != nil {
		t.Fatal("edited highwater escaped native cut binding")
	}
	if err = os.WriteFile(path, []byte("incomplete"), 0600); err != nil {
		t.Fatal(err)
	}
	if consumeWritebackEpoch(path) != nil {
		t.Fatal("bad cache accepted")
	}
	if _, err = os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("bad cache remained reusable", err)
	}
}
func TestWritebackEpochFactsRequireEveryExactNativeCut(t *testing.T) {
	proof := testEpochProof()
	original := proof.Facts[0]
	test := func(fact volume.WritebackFact) bool {
		return writebackFactsMatch(proof, map[volume.ID]volume.WritebackFact{fact.VolumeID: fact})
	}
	if !test(original) {
		t.Fatal("complete exact proof rejected")
	}
	if writebackFactsMatch(proof, nil) {
		t.Fatal("missing managed volume was certified")
	}
	for _, mutate := range []func(*volume.WritebackFact){
		func(f *volume.WritebackFact) { f.Complete = false }, func(f *volume.WritebackFact) { f.CutToken[0] ^= 1 },
		func(f *volume.WritebackFact) { f.AcceptedGeneration++ }, func(f *volume.WritebackFact) { f.BaseCanonicalGeneration++ },
		func(f *volume.WritebackFact) { f.PayloadSHA[0] ^= 1 }, func(f *volume.WritebackFact) { f.BaseCanonicalFingerprint[0] ^= 1 },
	} {
		fact := original
		mutate(&fact)
		if test(fact) {
			t.Fatal("inexact native fact certified highwater", fact)
		}
	}
	// No generation>= shortcut, duplicate row or empty fact-set proof.
	proof.Cut.Volumes = append(proof.Cut.Volumes, proof.Cut.Volumes[0])
	proof.Facts = append(proof.Facts, original)
	if test(original) {
		t.Fatal("duplicate volume accepted")
	}
	if writebackFactsMatch(&writebackEpochProof{}, map[volume.ID]volume.WritebackFact{}) {
		t.Fatal("empty native proof certified an epoch")
	}
}
func TestWritebackEpochWrongOSOrIdentityNeverReused(t *testing.T) {
	proof := testEpochProof()
	for _, change := range []func(*Server){
		func(s *Server) { s.writeEpochOSBoot = client.ID{99} }, func(s *Server) { s.cfg.Node.ID = client.ID{99}.String() },
		func(s *Server) { s.cfg.ClusterID = client.ID{99}.String() },
	} {
		s := &Server{boot: client.ID{8}, writeEpoch: client.ID{8}, writeEpochOSBoot: proof.Cut.OSBoot}
		s.cfg.Node.ID = proof.Cut.Node.String()
		s.cfg.ClusterID = proof.Cut.Cluster.String()
		change(s)
		s.restoreWritebackEpoch(proof)
		if s.writeMarkEpoch() != (client.ID{8}) || s.durability.buckets != nil {
			t.Fatal("wrong OS/node/cluster reused old stream")
		}
	}
}
func TestNodeWritebackEpochTwoRestartsAndExplicitSync(t *testing.T) {
	if trustedWritebackOSBoot() == (client.ID{}) {
		t.Skip("trusted host boot identity unavailable")
	}
	s := storageTestServer(t)
	path := s.configPath
	addTestVolume(t, s, "epoch-data", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, s, "epoch-data")
	id := volume.ObjectID{99}
	actor := quotaPrincipal(t, s)
	if _, err := b.Put(context.Background(), actor, id, []byte("accepted-before-restart"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	mark, ok := s.acceptedMark(b.ID())
	if !ok {
		t.Fatal("missing actual accepted mark")
	}
	epoch, boot, bucket := mark.Boot, s.boot, b.ID()
	for round := 0; round < 2; round++ {
		syncCounts := map[*volume.Volume]uint64{}
		for _, managed := range s.volumes {
			syncCounts[managed.store] = managed.store.IOStats().SyncOps
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		for v, before := range syncCounts {
			if v.IOStats().SyncOps != before {
				t.Fatal("ordinary daemon close added Sync")
			}
		}
		next, err := openTestNode(Options{ConfigPath: path})
		if err != nil {
			t.Fatal(err)
		}
		s = next
		waitWarmupAuthority(t, s)
		t.Cleanup(func() { next.Close() })
		if s.boot == boot || s.writeMarkEpoch() != epoch {
			t.Fatal("stats incarnation/mark epoch continuity", s.boot, boot, s.writeMarkEpoch(), epoch)
		}
		boot = s.boot
		current, err := s.Bucket(bucket)
		if err != nil {
			t.Fatal(err)
		}
		raw, _, err := current.Get(context.Background(), quotaPrincipal(t, s), id)
		want := "accepted-before-restart"
		if round == 1 {
			want = "second-accepted-tail"
		}
		if err != nil || string(raw) != want {
			t.Fatal("accepted payload not restored", string(raw), err)
		}
		e := client.Encoder{}
		e.ID(client.ID(bucket))
		e.ID(mark.Boot)
		e.U64(mark.Sequence)
		confirmed, status, err := s.executeSync(context.Background(), client.Message{Opcode: client.BucketSync, Body: e.B}, nil, quotaPrincipal(t, s))
		if err != nil || status != 200 {
			t.Fatal("explicit old-prefix sync", status, err)
		}
		cut, err := client.DecodeCommitMark(confirmed)
		if err != nil || cut.Boot != epoch || cut.Sequence < mark.Sequence {
			t.Fatal("wrong confirmed prefix", cut, err)
		}
		if round == 0 {
			if _, err = current.Put(context.Background(), quotaPrincipal(t, s), id, []byte("second-accepted-tail"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
				t.Fatal(err)
			}
			newer, ok := s.acceptedMark(bucket)
			if !ok || newer.Boot != epoch || newer.Sequence <= mark.Sequence {
				t.Fatal("sequence highwater reset", newer, mark)
			}
		}
	}
}

func TestNodeWritebackEpochCacheFailuresKeepNativeAvailability(t *testing.T) {
	if trustedWritebackOSBoot() == (client.ID{}) {
		t.Skip("trusted OS boot unavailable")
	}
	for _, mode := range []string{"missing", "torn", "wrong-os", "native-mismatch", "ram"} {
		t.Run(mode, func(t *testing.T) {
			s := storageTestServer(t)
			path := s.configPath
			addTestVolume(t, s, "data", "hdd", 16<<20)
			b, _ := createProtocolBucket(t, s, "epoch-failure")
			id := volume.ObjectID{90}
			if _, err := b.Put(context.Background(), quotaPrincipal(t, s), id, []byte("unconfirmed-native"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
				t.Fatal(err)
			}
			old := s.writeMarkEpoch()
			bucket := b.ID()
			proofPath := s.writeEpochProofPath
			if mode == "ram" {
				if _, err := s.AddVolume(newID(), AddVolumeRequest{Name: "volatile", Source: 2, Class: "ram", SizeBytes: 4 << 20}); err != nil {
					t.Fatal(err)
				}
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			if mode == "missing" {
				if err := os.Remove(proofPath); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "torn" {
				if err := os.WriteFile(proofPath, []byte("incomplete"), 0600); err != nil {
					t.Fatal(err)
				}
			}
			if mode == "wrong-os" || mode == "native-mismatch" {
				raw, err := os.ReadFile(proofPath)
				if err != nil {
					t.Fatal(err)
				}
				proof := decodeWritebackEpoch(raw)
				if proof == nil {
					t.Fatal("fixture proof missing")
				}
				if mode == "wrong-os" {
					proof.Cut.OSBoot[0] ^= 1
					proof.Token = writebackCutToken(proof.Cut)
				} else {
					proof.Facts[0].PayloadSHA[0] ^= 1
				}
				publishWritebackEpoch(proofPath, proof)
			}
			if mode == "ram" {
				if _, err := os.Stat(proofPath); !os.IsNotExist(err) {
					t.Fatal("volatile tier published persistent node proof", err)
				}
			}
			next, err := openTestNode(Options{ConfigPath: path})
			if err != nil {
				t.Fatal("optional proof blocked canonical availability", err)
			}
			defer next.Close()
			if next.writeMarkEpoch() == old {
				t.Fatal("unsafe optional proof reused mark domain")
			}
			current, err := next.Bucket(bucket)
			if err != nil {
				t.Fatal(err)
			}
			data, _, err := current.Get(context.Background(), quotaPrincipal(t, next), id)
			if err != nil || string(data) != "unconfirmed-native" {
				t.Fatal("bad optional node metadata changed independently valid native payload", string(data), err)
			}
		})
	}
}
func TestNodeWritebackEpochConsumedBeforeHigherACKsAndProcessExit(t *testing.T) {
	if childPath := os.Getenv("STQR_EPOCH_CHILD_CONFIG"); childPath != "" {
		s, err := openTestNode(Options{ConfigPath: childPath})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.WaitStorageReady(context.Background()); err != nil {
			t.Fatal(err)
		}
		bucket, err := parseID(os.Getenv("STQR_EPOCH_CHILD_BUCKET"))
		if err != nil {
			t.Fatal(err)
		}
		b, err := s.Bucket(bucket)
		if err != nil {
			t.Fatal(err)
		}
		actor := quotaPrincipal(t, s)
		actor.connection = &connectionAuthorization{bucket: b, bucketID: b.ID(), permissions: BucketRead | BucketWrite | BucketAppend | BucketDelete, admin: true}
		// Preserve the optional native image bytes while issuing a HIGHER
		// real accepted sequence. Otherwise payload corruption alone can
		// hide a missing consume-before-admission check in this oracle.
		if _, err = b.Put(context.Background(), actor, volume.ObjectID{91}, []byte("lower-accepted"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
			t.Fatal(err)
		}
		mark, ok := s.acceptedMark(bucket)
		if !ok {
			t.Fatal("child did not issue accepted mark")
		}
		raw, _ := json.Marshal(mark)
		if err = os.WriteFile(childPath+".child-mark", raw, 0600); err != nil {
			t.Fatal(err)
		}
		os.Exit(0) // Actual process exit: no Server.Close or new reusable descriptor.
	}
	if trustedWritebackOSBoot() == (client.ID{}) {
		t.Skip("trusted OS boot unavailable")
	}
	s := storageTestServer(t)
	path := s.configPath
	addTestVolume(t, s, "data", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, s, "epoch-consumption")
	baseline := volume.ObjectID{92}
	if _, err := b.Put(context.Background(), quotaPrincipal(t, s), baseline, []byte("confirmed"), volume.Options{RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Put(context.Background(), quotaPrincipal(t, s), volume.ObjectID{91}, []byte("lower-accepted"), volume.Options{Accepted: true, RequestID: volume.ID(client.NewRequestID())}); err != nil {
		t.Fatal(err)
	}
	old, ok := s.acceptedMark(b.ID())
	if !ok {
		t.Fatal("missing accepted mark")
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestNodeWritebackEpochConsumedBeforeHigherACKsAndProcessExit$")
	cmd.Env = append(os.Environ(), "STQR_EPOCH_CHILD_CONFIG="+path, "STQR_EPOCH_CHILD_BUCKET="+b.ID().String())
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("real child: %v %s", err, out)
	}
	raw, err := os.ReadFile(path + ".child-mark")
	if err != nil {
		t.Fatal(err)
	}
	var higher client.CommitMark
	if err = json.Unmarshal(raw, &higher); err != nil {
		t.Fatal(err)
	}
	if higher.Boot != old.Boot || higher.Sequence <= old.Sequence {
		t.Fatal("child did not reuse verified epoch then issue higher ACK", old, higher)
	}
	next, err := openTestNode(Options{ConfigPath: path})
	// This real-exit fixture can briefly observe EAGAIN after child reaping.
	// Wait only for that explicit OS lock-busy result, never for corruption,
	// identity failures or an arbitrary startup/recovery error.
	deadline := time.Now().Add(time.Second)
	for errors.Is(err, syscall.EAGAIN) && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
		next, err = openTestNode(Options{ConfigPath: path})
	}
	if err != nil {
		t.Fatal("unclean process exit blocked canonical availability", err)
	}
	defer next.Close()
	if next.writeMarkEpoch() == old.Boot {
		t.Fatal("previous complete cut reused lower counter after higher ACK process exit")
	}
	current, err := next.Bucket(b.ID())
	if err != nil {
		t.Fatal(err)
	}
	data, _, err := current.Get(context.Background(), quotaPrincipal(t, next), baseline)
	if err != nil || string(data) != "confirmed" {
		t.Fatal("unclean optional tail damaged confirmed canonical data", string(data), err)
	}
	e := client.Encoder{}
	e.ID(client.ID(b.ID()))
	e.ID(higher.Boot)
	e.U64(higher.Sequence)
	_, status, err := next.executeSync(context.Background(), client.Message{Opcode: client.BucketSync, Body: e.B}, nil, quotaPrincipal(t, next))
	if status != 410 || statusOf(err) != 410 {
		t.Fatal("lost higher prefix falsely certified", status, err)
	}
}

func TestNodeWritebackEpochSameLiveSDKAcrossRestarts(t *testing.T) {
	if trustedWritebackOSBoot() == (client.ID{}) {
		t.Skip("trusted OS boot unavailable")
	}
	s := storageTestServer(t)
	path := s.configPath
	addTestVolume(t, s, "data", "hdd", 16<<20)
	b, _ := createProtocolBucket(t, s, "same-live-sdk")
	var active atomic.Pointer[Server]
	active.Store(s)
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { active.Load().Handler().ServeHTTP(w, r) }))
	defer host.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	admin := s.cfg.Auth.BootstrapAdmin
	live, err := client.Dial(ctx, host.URL, admin.Username, admin.Password, client.BucketID(b.ID()), "fs")
	if err != nil {
		t.Fatal(err)
	}
	defer live.Close()
	epoch := s.writeMarkEpoch()
	for round := 0; round < 2; round++ {
		payload := []byte{byte(round + 1), 0, 9, 8, 7}
		id := client.ObjectID{byte(110 + round)}
		if _, err = live.Put(ctx, id, payload, client.PutOptions{Accepted: true, RequestID: client.NewRequestID()}); err != nil {
			t.Fatal(err)
		}
		oldBoot := s.boot
		if err = s.Close(); err != nil {
			t.Fatal(err)
		}
		next, openErr := openTestNode(Options{ConfigPath: path})
		if openErr != nil {
			t.Fatal(openErr)
		}
		s = next
		active.Store(s)
		defer next.Close()
		if s.boot == oldBoot || s.writeMarkEpoch() != epoch {
			t.Fatal("mark epoch incorrectly bound to statistics boot")
		}
		// The SAME SDK still owns the old acknowledged socket prefix. Its own
		// reconnect+SyncThrough path must certify it, not a manually forged call.
		if err = live.Sync(ctx); err != nil {
			t.Fatal("same client old-prefix sync after actual daemon close/reopen", err)
		}
		got, _, readErr := live.Get(ctx, id)
		if readErr != nil || !bytes.Equal(got, payload) {
			t.Fatal("same client readback", got, readErr)
		}
	}
}
