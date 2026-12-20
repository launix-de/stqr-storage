// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

// Only retry the read-only lookup. A create may already have taken effect.
func inspectHome(ctx context.Context, c config, name string) (client.BucketIdentity, error) {
	for attempt := 0; ; attempt++ {
		bucket, err := client.InspectBucket(ctx, c.URI, c.Username, c.Password, name, "fs")
		var status *client.StatusError
		if !errors.As(err, &status) || status.Status != http.StatusServiceUnavailable {
			return bucket, err
		}
		if attempt == 3 {
			return bucket, errStorageUnavailable
		}
		select {
		case <-ctx.Done():
			return bucket, ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// userHome is a filesystem login policy in the boot client, not a server op.
func userHome(ctx context.Context, c config, name string, encrypted bool) (map[string]string, error) {
	if name != c.Username {
		return nil, errors.New("home login must match the credential account")
	}
	account, err := client.GetCurrentAccount(ctx, c.URI, c.Username, c.Password)
	if err != nil {
		return nil, err
	}
	if account.PrefixQuota == 0 {
		return nil, &client.StatusError{Status: http.StatusForbidden, Message: "user quota is disabled"}
	}
	bucketName := account.Name + "-home"
	bucket, err := inspectHome(ctx, c, bucketName)
	creating := err != nil
	if creating {
		var status *client.StatusError
		if !errors.As(err, &status) || status.Status != http.StatusNotFound {
			return nil, err
		}
		create := client.CreatePrefixBucket
		if encrypted {
			create = client.CreateEncryptedPrefixBucket
		}
		_, createErr := create(ctx, c.URI, c.Username, c.Password, bucketName)
		bucket, err = inspectHome(ctx, c, bucketName)
		if err != nil {
			return nil, errors.Join(createErr, err)
		}
	}
	if bucket.PrefixOwner != account.ID {
		return nil, &client.StatusError{Status: http.StatusForbidden, Message: "bucket belongs to another account"}
	}
	conn, err := client.DialBucket(ctx, c.URI, c.Username, c.Password, bucketName, "fs")
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	if conn.BucketID() != bucket.ID {
		return nil, errors.New("home bucket identity changed during login")
	}
	// A concurrent creator may have won the name after our initial 404.
	if creating && encrypted && !conn.Encrypted() {
		return nil, errors.New("new home bucket is not encrypted")
	}
	access, err := conn.BucketAccess(ctx)
	if err != nil {
		return nil, err
	}
	if access != client.BucketAccessReadWrite {
		return nil, errors.New("home bucket requires read, write, append and delete object permissions")
	}
	return map[string]string{"id": account.ID.String(), "bucket": bucket.ID.String(), "name": account.Name}, nil
}
