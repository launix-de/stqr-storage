// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/launix-de/stqr-storage/client"
)

func validateImage(ctx context.Context, conn *client.Client) error {
	raw, _, err := conn.Get(ctx, manifestID)
	if err != nil {
		return err
	}
	var m manifest
	if json.Unmarshal(raw, &m) != nil || m.Schema != 2 || m.RootBucket != conn.BucketID() {
		return errors.New("image must contain its own native root filesystem and boot manifest")
	}
	_, err = client.OpenFilesystem(ctx, conn, client.FSOptions{ReadOnly: true})
	return err
}

// cloneImage asks STQR to link the two object namespaces through its native COW
// mechanism. Only the destination's small boot manifest changes: its root is
// self-contained even for a clone of a clone. No filesystem payload is copied
// through the helper, and an uncertain result never causes automatic deletion.
func cloneImage(ctx context.Context, c config, source, destination string) error {
	src, err := connectImage(ctx, c, source, false)
	if err != nil {
		return err
	}
	srcID := src.BucketID()
	err = validateImage(ctx, src)
	src.Close()
	if err != nil {
		return err
	}
	if _, err = resolve(ctx, c, destination); err == nil {
		return errors.New("clone destination already exists")
	}
	var status *apiError
	if !errors.As(err, &status) || status.Status != 404 {
		return err
	}
	dstID := client.NewRequestID()
	var e client.Encoder
	e.ID(srcID)
	e.ID(dstID)
	e.Text(destination)
	if _, err = control(ctx, c, client.BucketClone, e.B); err != nil {
		return err
	}
	return rebaseSessionManifest(ctx, c, srcID, dstID)
}
