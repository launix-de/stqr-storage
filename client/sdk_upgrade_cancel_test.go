// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestDialCancellationWhileUpgradeResponseIsPending(t *testing.T) {
	for _, mode := range []string{"cancel", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			entered := make(chan struct{})
			host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				close(entered)
				<-r.Context().Done()
			}))
			defer host.Close()
			ctx, cancel := context.WithCancel(context.Background())
			want := context.Canceled
			if mode == "deadline" {
				cancel()
				ctx, cancel = context.WithTimeout(context.Background(), 150*time.Millisecond)
				want = context.DeadlineExceeded
			}
			defer cancel()
			done := make(chan error, 1)
			go func() {
				c, err := Dial(ctx, host.URL, "admin", "password", ID{1}, "fs")
				if c != nil {
					c.Close()
				}
				done <- err
			}()
			select {
			case <-entered:
			case <-time.After(3 * time.Second):
				t.Fatal("upgrade did not reach server")
			}
			if mode == "cancel" {
				cancel()
			}
			select {
			case err := <-done:
				// The socket deadline may wake before the context timer is scheduled.
				// Both retain deadline semantics; plain network-close errors do not.
				var timeout net.Error
				deadline := mode == "deadline" && errors.As(err, &timeout) && timeout.Timeout()
				if !errors.Is(err, want) && !deadline {
					t.Fatalf("upgrade cancellation: got %v, want %v", err, want)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("cancellation did not interrupt upgrade")
			}
		})
	}
}

func TestDialUpgradeRejectionKeepsStatusWithoutCancellation(t *testing.T) {
	host := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "denied", http.StatusForbidden) }))
	defer host.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	c, err := Dial(ctx, host.URL, "admin", "password", ID{1}, "fs")
	if c != nil {
		c.Close()
	}
	var status *StatusError
	if !errors.As(err, &status) || status.Status != http.StatusForbidden || ctx.Err() != nil {
		t.Fatal("upgrade status lost", err)
	}
}
