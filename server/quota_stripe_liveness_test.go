// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

//go:noinline
func quotaStripeDebitProbe(l *quotaLedger, g quotaGrant, done chan<- error) {
	_, err := l.debit(g, 100)
	done <- err
}

func quotaProbeStack(t *testing.T, done <-chan error, function, waiting string) {
	t.Helper()
	stack := make([]byte, 1<<20)
	deadline := time.Now().Add(3 * time.Second)
	for {
		n := runtime.Stack(stack, true)
		if n == len(stack) {
			stack = make([]byte, len(stack)*2)
			continue
		}
		for _, frame := range strings.Split(string(stack[:n]), "\n\n") {
			if strings.Contains(frame, function) && strings.Contains(frame, waiting) {
				return
			}
		}
		select {
		case err := <-done:
			t.Fatal("operation escaped expected barrier", function, err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("operation did not reach actual wait", function, waiting)
		}
		runtime.Gosched()
	}
}

// This is the actual journal and shared stripe, not a stand-in mutex. The
// admission callback may not use even an exact cached allowance while a grant
// is between its durable journal append and ledger publication.
func TestQuotaAllowanceStripeCollisionRejectsInFlightLedgerCut(t *testing.T) {
	cluster, node, bucket, epoch := volume.ID{1}, client.ID{2}, client.ID{4}, client.ID{5}
	ledger, err := openQuotaLedger(filepath.Join(t.TempDir(), "quota.stqr"), cluster, volume.ID(node), true)
	if err != nil {
		t.Fatal(err)
	}
	defer ledger.journal.close()
	s := &Server{quotas: &quotaManager{ledger: ledger, wake: make(chan struct{}, 1)}, controller: &clusterController{}}
	view := &systemView{manifest: systemManifest{Quotas: []quotaAllocation{{Bucket: bucket, Epoch: epoch, Limit: 100, Accounting: "physical", Nodes: []quotaNodeAllocation{{Node: node, Bytes: 100, Grants: ledger.sequence}}}}}}
	s.currentSystem.Store(view)
	policy := DefaultBucketPolicy()
	policy.Limits.Unlimited = false
	policy.Limits.Accounting = "physical"
	policy.Limits.Absolute = 100
	s.quotaPolicies.Store(&quotaPolicyImage{descriptions: []BucketDescription{{ID: volume.ID(bucket).String(), Policy: policy}}})
	if allowance, e := s.quotaAllowance(bucket); e != nil || allowance != 100 {
		t.Fatal(allowance, e)
	}
	guard := stripelock.Lock(stripelock.Object(controlLogKey.Bucket, controlLogKey.Object))
	defer guard.Close()
	done := make(chan error, 1)
	go quotaStripeDebitProbe(ledger, quotaGrant{ID: client.ID{8}, Bucket: bucket, Epoch: epoch, Source: node, Target: client.ID{3}, Bytes: 1}, done)
	quotaProbeStack(t, done, "quotaStripeDebitProbe", "stripelock.Acquire")
	before := ledger.journal.store.IOStats()
	callback := s.quotaAdmission(ledger.journal.store, client.ID{})
	checked := make(chan error, 1)
	go func() {
		_, e := callback(volume.StorageChange{BeforeOwned: []volume.BucketStorage{{Bucket: volume.ID(bucket), Physical: 1}}, AfterOwned: []volume.BucketStorage{{Bucket: volume.ID(bucket), Physical: 2}}})
		checked <- e
	}()
	var wait *quotaLedgerWait
	select {
	case err := <-checked:
		if !errors.As(err, &wait) || !errors.Is(err, volume.ErrBusy) || statusOf(err) != 503 {
			guard.Close()
			<-done
			t.Fatalf("in-flight quota cut returned %T %v", err, err)
		}
	case <-time.After(time.Second):
		guard.Close()
		<-done
		<-checked
		t.Fatal("quota admission waited on ledger while retaining the journal's object stripe")
	}
	if ledger.journal.store.IOStats().SyncOps != before.SyncOps {
		t.Fatal("busy quota admission requested Sync")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := wait.wait(ctx); !errors.Is(err, context.Canceled) {
		t.Fatal("ledger wait lost cancellation", err)
	}
	guard.Close()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("journal failed to resume after stripe release")
	}
	if allowance, e := s.quotaAllowance(bucket); e != nil || allowance != 99 {
		t.Fatal("cache reused pre-debit allowance", allowance, e)
	}
}

// The observer checks position while the worker is parked outside admission.
// A mutex supplies a real happens-before edge; a sampled stack alone does not.
type quotaReplaySource struct {
	mu sync.Mutex
	r  *bytes.Reader
}

func (r *quotaReplaySource) Read(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.r.Read(p)
}
func (r *quotaReplaySource) Seek(n int64, whence int) (int64, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.r.Seek(n, whence)
}
func (r *quotaReplaySource) Len() int { r.mu.Lock(); defer r.mu.Unlock(); return r.r.Len() }

//go:noinline
func quotaStripeMutationProbe(ctx context.Context, b *Bucket, p principal, id volume.ObjectID, source io.Reader, op uint16, n uint64, opt volume.Options, done chan<- error) {
	_, err := b.mutateUnmetered(ctx, p, id, op, 0, n, source, nil, opt)
	done <- err
}

func TestQuotaAdmissionStripeWaitUnwindsAndRewindsConsumedSource(t *testing.T) {
	for _, mode := range []string{"cancel", "resume", "one-shot"} {
		t.Run(mode, func(t *testing.T) {
			s, a, b, va, vb := parallelAdmissionFixture(t, false, "physical", 1<<20)
			p := quotaPrincipal(t, s)
			id := volume.ObjectID{1}
			// Match the request slot to the existing object's slot; deliberately do not
			// introduce a random exclusive identity which could obscure this barrier.
			request := volume.ID(client.NewRequestID())
			word := binary.BigEndian.Uint64(request[8:])
			index := stripelock.Object(a.ID(), id)
			binary.BigEndian.PutUint64(request[8:], word&^uint64(stripelock.Count-1)|uint64(index))
			options := volume.Options{Accepted: true, RequestID: request}
			ledger := s.quotas.ledger
			ledger.mu.Lock()
			locked := true
			defer func() {
				if locked {
					ledger.mu.Unlock()
				}
			}()
			beforeA, beforeB := va.IOStats(), vb.IOStats()
			source := &quotaReplaySource{r: bytes.NewReader([]byte("tail"))}
			var input io.Reader = source
			if mode == "one-shot" {
				input = struct{ io.Reader }{source}
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go quotaStripeMutationProbe(ctx, a, p, id, input, 0x0104, 4, options, done)
			if mode == "one-shot" {
				select {
				case err := <-done:
					var wait *quotaLedgerWait
					if !errors.As(err, &wait) || source.Len() != 0 {
						t.Fatal("one-shot source replayed or error lost", source.Len(), err)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("one-shot callback collision was retried")
				}
			} else {
				quotaProbeStack(t, done, "quotaStripeMutationProbe", "(*quotaLedgerWait).wait")
				if source.Len() != 4 {
					t.Fatal("consumed source was not rewound before waiting", source.Len())
				}
			}
			assertObjectStripeFree(t, volume.Key{Bucket: a.ID(), Object: id}, true)
			if !s.parallelQuota.mu.TryLock() {
				t.Fatal("ledger wait retained reservation mutex")
			}
			s.parallelQuota.mu.Unlock()
			h, acquired, err := va.TryOpen(true)
			if err != nil || !acquired {
				t.Fatal("ledger wait retained native metadata mutex", acquired, err)
			}
			h.Close()
			got, _, err := b.Get(context.Background(), p, volume.ObjectID{129})
			if err != nil || string(got) != "seed" {
				t.Fatal("independent volume read was blocked", string(got), err)
			}
			if mode == "cancel" {
				cancel()
				select {
				case err := <-done:
					if !errors.Is(err, context.Canceled) {
						t.Fatal(err)
					}
				case <-time.After(time.Second):
					t.Fatal("quota wait ignored cancellation")
				}
			}
			ledger.mu.Unlock()
			locked = false
			if mode == "resume" {
				select {
				case err := <-done:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("quota retry failed to resume")
				}
			}
			expected := "seed"
			if mode == "resume" {
				expected += "tail"
			}
			got, _, err = a.Get(context.Background(), p, id)
			if err != nil || string(got) != expected {
				t.Fatal("retry exposed or repeated append", string(got), expected, err)
			}
			if va.IOStats().SyncOps != beforeA.SyncOps || vb.IOStats().SyncOps != beforeB.SyncOps {
				t.Fatal("quota wait forced a physical Sync")
			}
			assertParallelReservationsEmpty(t, s, a)
		})
	}
}

//go:noinline
func quotaStripeDonationProbe(s *Server, bucket client.ID, view *systemView, allocation *quotaAllocation, done chan<- error) {
	_, _, err := s.donateQuota(client.ID{0x41}, bucket, allocation.Epoch, client.ID{0x42}, 1, view, allocation)
	done <- err
}

func TestQuotaDonationStripeReleasedBeforeJournalAndOldAllowanceCannotPublish(t *testing.T) {
	s, a, _, va, _ := parallelAdmissionFixture(t, false, "physical", 1<<20)
	bucket := client.ID(a.ID())
	view := s.currentSystem.Load()
	allocation := findQuota(view, bucket)
	if allocation == nil {
		t.Fatal("fixture quota missing")
	}
	guard := stripelock.Lock(stripelock.Object(controlLogKey.Bucket, controlLogKey.Object))
	defer guard.Close()
	done := make(chan error, 1)
	go quotaStripeDonationProbe(s, bucket, view, allocation, done)
	quotaProbeStack(t, done, "quotaStripeDonationProbe", "(*quotaLedger).debitLocked")
	// A journal-stripe collision must not keep semantic admission. Use TryExtend
	// so a regression fails rather than introducing a second unbounded wait.
	identity := stripelock.Acquire(stripelock.Set{})
	defer identity.Close()
	var want stripelock.Set
	bucketID := a.ID()
	want.Add(stripelock.Identity(bucketID[:]), true)
	deadline := time.Now().Add(time.Second)
	for !identity.TryExtend(want) {
		if time.Now().After(deadline) {
			guard.Close()
			<-done
			t.Fatal("donor retained identity over journal I/O")
		}
		runtime.Gosched()
	}
	identity.Close()
	callback := s.quotaAdmission(va, client.ID(va.Identity().VolumeID))
	_, err := callback(volume.StorageChange{BeforeOwned: []volume.BucketStorage{{Bucket: a.ID(), Physical: 1}}, AfterOwned: []volume.BucketStorage{{Bucket: a.ID(), Physical: 2}}})
	var waiting *quotaLedgerWait
	if !errors.As(err, &waiting) {
		guard.Close()
		<-done
		t.Fatal("write spent allowance during debit", err)
	}
	guard.Close()
	awaitParallel(t, done)
}

func TestQuotaDonationAdmissionIncludesPendingTicket(t *testing.T) {
	for _, accounting := range []string{"logical", "physical"} {
		t.Run(accounting, func(t *testing.T) {
			s, a, _, va, _ := parallelAdmissionFixture(t, false, accounting, 1<<20)
			baseline, err := s.quotaDonationUsage(client.ID(a.ID()), accounting)
			if err != nil {
				t.Fatal(err)
			}
			kind := mutationLogicalQuota
			if accounting == "physical" {
				kind = mutationPhysicalOnlyQuota
			}
			ticket, err := s.reserveMutationQuota(a, a.storageDescription(), va.Identity().VolumeID, volume.Key{Bucket: a.ID(), Object: volume.ObjectID{1}}, 0x0104, 0, 200, volume.Info{Length: 4}, false, volume.Options{}, kind)
			if err != nil {
				t.Fatal(err)
			}
			defer s.finishMutationQuota(ticket, 4, 4, false, volume.ErrBusy, volume.ErrBusy)
			if accounting == "physical" {
				// Exercise the real late native callback that retains physical growth
				// until its tagged observer or ticket settlement publishes the result.
				_, err = s.quotaAdmission(va, client.ID(va.Identity().VolumeID))(volume.StorageChange{AdmissionTag: ticket.tag, BeforeOwned: []volume.BucketStorage{{Bucket: a.ID(), Physical: baseline}}, AfterOwned: []volume.BucketStorage{{Bucket: a.ID(), Physical: baseline + 200}}})
				if err != nil {
					t.Fatal(err)
				}
			}
			if accounting == "logical" {
				a.usage.mu.Lock()
				a.usage.invalidate()
				a.usage.mu.Unlock()
			}
			used, err := s.quotaDonationUsage(client.ID(a.ID()), accounting)
			if err != nil || used != baseline+200 {
				t.Fatalf("pending growth donated: got %d want %d err %v", used, baseline+200, err)
			}
		})
	}
}

func TestQuotaColdDonorUsesOnlyMaintainedAggregates(t *testing.T) {
	for _, mode := range []string{"zero", "nonzero", "unknown"} {
		t.Run(mode, func(t *testing.T) {
			s, a, _, va, vb := parallelAdmissionFixture(t, false, "logical", 1<<20)
			if mode == "zero" {
				if err := a.Delete(context.Background(), quotaPrincipal(t, s), volume.ObjectID{1}, parallelOpts()); err != nil {
					t.Fatal(err)
				}
			}
			// Model a cold/invalidated scalar independently of the already maintained
			// native aggregate. A live publisher makes that observation unknown.
			a.usage.mu.Lock()
			a.usage.invalidate()
			if mode == "unknown" {
				a.usage.activeAdmissions++
			}
			a.usage.mu.Unlock()
			if mode == "unknown" {
				defer func() { a.usage.mu.Lock(); a.usage.activeAdmissions--; a.usage.mu.Unlock() }()
			}
			beforeA, beforeB := va.IOStats(), vb.IOStats()
			used, err := s.quotaDonationUsage(client.ID(a.ID()), "logical")
			a.usage.mu.Lock()
			valid, scheduled, active := a.usage.valid, a.usage.backgroundScheduled, a.usage.bootstrapActive
			a.usage.mu.Unlock()
			if mode == "unknown" {
				if err == nil || valid {
					t.Fatalf("unknown usage became spendable zero: used=%d valid=%v err=%v", used, valid, err)
				}
			} else {
				expected := uint64(4)
				if mode == "zero" {
					expected = 0
				}
				if err != nil || !valid || used != expected {
					t.Fatalf("cold aggregate got %d valid=%v err=%v want %d", used, valid, err, expected)
				}
			}
			if scheduled || active {
				t.Fatal("quota observation scheduled a census")
			}
			for _, pair := range [][2]volume.IOStats{{beforeA, va.IOStats()}, {beforeB, vb.IOStats()}} {
				before, after := pair[0], pair[1]
				if after.ReadOps != before.ReadOps || after.ReadBytes != before.ReadBytes || after.ViewReadOps != before.ViewReadOps || after.ViewReadBytes != before.ViewReadBytes || after.SyncOps != before.SyncOps {
					t.Fatalf("cold donor performed storage reads or sync: before=%+v after=%+v", before, after)
				}
			}
		})
	}
}
