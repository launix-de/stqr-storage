// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/launix-de/stqr-storage/client"
)

func sessionRecordFields(path string, user, upper, lower client.ID) (map[string]json.RawMessage, error) {
	fields := map[string]json.RawMessage{}
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return fields, nil
	}
	if err != nil {
		return nil, err
	}
	stat, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !stat.Mode().IsRegular() || stat.Mode().Perm()&0077 != 0 {
		return nil, errors.New("session recovery record must be a private regular file")
	}
	if err = json.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	for key, want := range map[string]string{"user": user.String(), "upper": upper.String(), "lower": lower.String()} {
		var actual string
		if err = json.Unmarshal(fields[key], &actual); err != nil || actual != want {
			return nil, fmt.Errorf("session recovery record %s does not match cleanup", key)
		}
	}
	return fields, nil
}

func saveSessionRecordFields(path string, fields map[string]json.RawMessage) error {
	temporary, err := os.CreateTemp(filepath.Dir(path), ".session-record-*")
	if err != nil {
		return err
	}
	defer os.Remove(temporary.Name())
	if err = json.NewEncoder(temporary).Encode(fields); err == nil {
		err = temporary.Sync()
	}
	closed := temporary.Close()
	if err != nil {
		return err
	}
	if closed != nil {
		return closed
	}
	if err = os.Rename(temporary.Name(), path); err != nil {
		return err
	}
	return syncSessionRecordDirectory(path)
}

func sessionCleanupComplete(path string, user, upper, lower client.ID) (bool, error) {
	fields, err := sessionRecordFields(path, user, upper, lower)
	if err != nil {
		return false, err
	}
	var complete bool
	if raw := fields["cleanup_complete"]; len(raw) != 0 {
		if err := json.Unmarshal(raw, &complete); err != nil {
			return false, err
		}
	}
	return complete, nil
}

func markSessionCleanupComplete(path string, user, upper, lower client.ID) error {
	fields, err := sessionRecordFields(path, user, upper, lower)
	if err != nil {
		return err
	}
	for key, value := range map[string]string{"user": user.String(), "upper": upper.String(), "lower": lower.String()} {
		fields[key], err = json.Marshal(value)
		if err != nil {
			return err
		}
	}
	fields["cleanup_complete"] = json.RawMessage("true")
	return saveSessionRecordFields(path, fields)
}
