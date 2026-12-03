// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"encoding/json"
	"os"
)

// Login preparation publishes only the node address. Accounts and home
// buckets are discovered and created after each user's own authentication.
func prepareLogins(c config, path string) error {
	raw, err := json.MarshalIndent(struct {
		Schema int    `json:"schema"`
		URI    string `json:"uri"`
	}{2, c.URI}, "", "  ")
	if err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, err = f.Write(append(raw, '\n'))
	closeErr := f.Close()
	if err != nil {
		return err
	}
	return closeErr
}
