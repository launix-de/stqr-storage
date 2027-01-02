// SPDX-License-Identifier: GPL-3.0-only
//go:build linux

package main

import (
	"context"
	"errors"
	"syscall"
	"testing"

	"github.com/launix-de/stqr-storage/client"
)

func TestFilesystemShutdownPublishesAndSyncsWithLiveContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	id := client.ObjectID{1}
	released, published, synced := false, false, false
	buffer := client.NewFileWriteBuffer(func(ctx context.Context, _ client.ObjectID, p []byte, _ int64) (int, error) {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		published = true
		return len(p), nil
	})
	if _, err := buffer.Write(ctx, id, []byte("shutdown"), 0); err != nil {
		t.Fatal(err)
	}
	buffer.DeferRelease(id, client.RequestID{1}, func(ctx context.Context) error {
		if !published {
			t.Fatal("release before publication")
		}
		released = true
		return ctx.Err()
	})
	cancel()
	err := drainFilesystemWrites(ctx, buffer, func(ctx context.Context) error {
		if !published || !released {
			t.Fatal("fence before publication/reference drain")
		}
		synced = true
		return ctx.Err()
	})
	if err != nil || !synced {
		t.Fatal("shutdown lost live fence", err, synced)
	}
}

func TestFilesystemShutdownReportsPublicationAndFenceFailures(t *testing.T) {
	id := client.ObjectID{1}
	buffer := client.NewFileWriteBuffer(func(context.Context, client.ObjectID, []byte, int64) (int, error) { return 0, syscall.EIO })
	buffer.Write(context.Background(), id, []byte("retry"), 0)
	fenced := false
	err := drainFilesystemWrites(context.Background(), buffer, func(context.Context) error { fenced = true; return syscall.ENOSPC })
	if !errors.Is(err, syscall.EIO) || !errors.Is(err, syscall.ENOSPC) || !fenced {
		t.Fatal(err, fenced)
	}
	if _, _, pending := buffer.Pending(id); !pending {
		t.Fatal("failed shutdown discarded dirty bytes")
	}
}
