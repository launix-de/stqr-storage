// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

const sessionUpperNotStarted = "not-started"
const sessionUpperStarted = "started"

// The lock inode is separate from the atomically replaced recovery record. A
// surviving provisioner must not race recovery from another gateway process.
// Keep the sidecar until its private runtime directory is removed: unlinking a
// locked inode could let a third process acquire a different lock for this path.
func lockSessionRecord(path string) (func(), error) {
	if path == "" {
		return func() {}, nil
	}
	f, err := os.OpenFile(path+".lock", os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, err
	}
	stat, err := f.Stat()
	if err != nil || !stat.Mode().IsRegular() || stat.Mode().Perm()&0077 != 0 {
		f.Close()
		if err != nil {
			return nil, err
		}
		return nil, errors.New("session recovery lock must be a private regular file")
	}
	if err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN) {
			return nil, fmt.Errorf("%w: session provisioning or cleanup is in progress", errSessionActive)
		}
		return nil, err
	}
	var once sync.Once
	return func() { once.Do(func() { _ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN); _ = f.Close() }) }, nil
}

// Missing legacy state is UNKNOWN. A 404 alone must never turn a previously
// initialized/deleted upper into an invented empty dependency-retirement plan.
func sessionUpperNeverStarted(path string, user, upper, lower client.ID) (bool, error) {
	fields, err := sessionRecordFields(path, user, upper, lower)
	if err != nil {
		return false, err
	}
	raw, ok := fields["upper_creation"]
	if !ok {
		return false, nil
	}
	var phase string
	if err = json.Unmarshal(raw, &phase); err != nil {
		return false, err
	}
	switch phase {
	case sessionUpperNotStarted:
		return true, nil
	case sessionUpperStarted:
		return false, nil
	default:
		return false, errors.New("invalid upper creation phase; retain session record")
	}
}

// Persist BEFORE submitting BucketCreate. A timeout after this transition is
// ambiguous and cannot authorize deletion without the ordinary graph proof.
func markSessionUpperStarted(path string, user, upper, lower client.ID) error {
	if path == "" {
		return nil
	}
	fields, err := sessionRecordFields(path, user, upper, lower)
	if err != nil {
		return err
	}
	var phase string
	if err = json.Unmarshal(fields["upper_creation"], &phase); err != nil || phase != sessionUpperNotStarted {
		return errors.New("upper creation needs a recorded not-started phase")
	}
	fields["upper_creation"], _ = json.Marshal(sessionUpperStarted)
	return saveSessionRecordFields(path, fields)
}

func syncSessionRecordDirectory(path string) error {
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	err = dir.Sync()
	closed := dir.Close()
	if err != nil {
		return err
	}
	return closed
}

const sessionUserNotStarted = "not-started"
const sessionUserStarted = "started"
const sessionUserCreated = "created"

var errSessionProvisioningPending = errors.New("temporary user creation outcome is pending; retain session record and retry collection")

// Readiness is an optimization, not authority to assume a later mutation worked.
// Wait before issuing credentials/creating a marker so an ordinary startup wait
// cannot accumulate disposable resources. The durable phases cover later races.
func waitImageSessionReady(ctx context.Context, c config) error {
	var reported time.Time
	for {
		raw, err := request(ctx, c, client.StatsGet, []byte{0, 0, 0, 0, 0})
		if err != nil {
			return err
		}
		stats, err := client.DecodeStats(raw)
		if err != nil {
			return err
		}
		if stats.NodeState == 0 {
			return nil
		}
		if reported.IsZero() || time.Since(reported) >= 10*time.Second {
			fmt.Fprintln(os.Stderr, "Waiting for cluster: node recovery or maintenance is still in progress")
			reported = time.Now()
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

func sessionUserCreationPhase(path string, user, upper, lower client.ID) (string, error) {
	fields, err := sessionRecordFields(path, user, upper, lower)
	if err != nil {
		return "", err
	}
	raw, ok := fields["user_creation"]
	if !ok {
		return "", nil
	}
	var phase string
	if err = json.Unmarshal(raw, &phase); err != nil {
		return "", err
	}
	if phase != sessionUserNotStarted && phase != sessionUserStarted && phase != sessionUserCreated {
		return "", errors.New("invalid user creation phase; retain session record")
	}
	return phase, nil
}

func markSessionUserPhase(path string, user, upper, lower client.ID, phase string) error {
	if path == "" {
		return nil
	}
	fields, err := sessionRecordFields(path, user, upper, lower)
	if err != nil {
		return err
	}
	prior, err := sessionUserCreationPhase(path, user, upper, lower)
	if err != nil {
		return err
	}
	if phase == sessionUserStarted && prior != sessionUserNotStarted || phase == sessionUserCreated && prior != sessionUserStarted && prior != "" {
		return errors.New("invalid user provisioning phase transition")
	}
	fields["user_creation"], _ = json.Marshal(phase)
	return saveSessionRecordFields(path, fields)
}
