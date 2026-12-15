// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"errors"
	"net/http"

	"github.com/launix-de/stqr-storage/client"
)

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
	bucket, err := client.InspectBucket(ctx, c.URI, c.Username, c.Password, bucketName, "fs")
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
		bucket, err = client.InspectBucket(ctx, c.URI, c.Username, c.Password, bucketName, "fs")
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
