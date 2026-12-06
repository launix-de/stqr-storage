// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"

	"github.com/launix-de/stqr-storage/client"
)

var bootMAC = regexp.MustCompile(`^[0-9a-f]{12}$`)

func reuseIdentity(secret []byte, image, mac string) (client.ID, client.ID, string, error) {
	if len(secret) < 32 || !bootMAC.MatchString(mac) || image == "" || len(image)+13 > 255 {
		return client.ID{}, client.ID{}, "", errors.New("reuse requires a 32-byte secret, image label and canonical MAC")
	}
	derive := func(label string) []byte {
		h := hmac.New(sha256.New, secret)
		h.Write([]byte(label))
		h.Write([]byte{0})
		h.Write([]byte(image))
		h.Write([]byte{0})
		h.Write([]byte(mac))
		return h.Sum(nil)
	}
	var user, upper client.ID
	copy(user[:], derive("stqr-reuse-user")[:16])
	copy(upper[:], derive("stqr-reuse-upper")[:16])
	return user, upper, hex.EncodeToString(derive("stqr-reuse-password")), nil
}

func readReuseSecret(path string) ([]byte, error) {
	if path == "" {
		return nil, errors.New("reuse secret file required")
	}
	st, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Mode().Perm() != 0600 {
		return nil, errors.New("reuse secret must be a regular 0600 file")
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(b) != 32 {
		return nil, errors.New("reuse secret must contain exactly 32 bytes")
	}
	return b, nil
}

func existingStatus(err error, status int) bool {
	var a *apiError
	return errors.As(err, &a) && a.Status == uint64(status)
}

func reuseImageSession(ctx context.Context, c config, lowerName, image, mac string, quota uint64, secret []byte, record string) (s bootSession, err error) {
	if quota == 0 {
		return s, errors.New("reuse upper quota must be positive")
	}
	s.User, s.Upper, s.Password, err = reuseIdentity(secret, image, mac)
	if err != nil {
		return s, err
	}
	s.URI, s.Mode, s.Username = c.URI, "reuse", "boot-"+s.User.String()
	s.Lower, err = parseBootID(lowerName)
	if err != nil {
		s.Lower, err = resolve(ctx, c, lowerName)
	}
	if err != nil {
		return s, err
	}
	if s.Lower == s.Upper {
		return s, errors.New("reuse upper equals image")
	}
	lower, err := client.Dial(ctx, c.URI, c.Username, c.Password, s.Lower, "fs")
	if err != nil {
		return s, err
	}
	defer lower.Close()
	if _, err = client.OpenFilesystem(ctx, lower, client.FSOptions{ReadOnly: true}); err != nil {
		return s, err
	}
	if err = waitImageSessionReady(ctx, c); err != nil {
		return s, err
	}

	// The names and IDs are stable; a collision with any other identity fails
	// closed. Authenticate a pre-existing account before granting it anything.
	e := client.Encoder{}
	e.ID(s.User)
	e.Text(s.Username)
	e.U8(0)
	e.Bool(false)
	e.Text(s.Password)
	_, err = control(ctx, c, client.UserCreate, e.B)
	if err != nil && !existingStatus(err, 409) {
		return s, err
	}
	account, authErr := client.GetCurrentAccount(ctx, c.URI, s.Username, s.Password)
	if authErr != nil || account.ID != s.User || account.Name != s.Username {
		return s, fmt.Errorf("reusable boot identity authentication failed: %w", authErr)
	}
	name := image + "-" + mac
	existing, findErr := resolve(ctx, c, name)
	if findErr == nil && existing != s.Upper {
		return s, errors.New("reuse bucket name belongs to another identity")
	}
	if findErr != nil && !existingStatus(findErr, 404) && !errors.Is(findErr, client.ErrNotFound) {
		return s, findErr
	}
	if existing == (client.ID{}) {
		_, err = createIDWithQuota(ctx, c, name, s.Upper, quota)
		if err != nil && !existingStatus(err, 409) {
			return s, err
		}
		found, lookupErr := resolve(ctx, c, name)
		if lookupErr != nil || found != s.Upper {
			return s, errors.New("reuse bucket identity mismatch after creation")
		}
	}
	upper, err := client.Dial(ctx, c.URI, c.Username, c.Password, s.Upper, "fs")
	if err != nil {
		return s, err
	}
	// Reject a second live mount, including one surviving a gateway restart.
	if err = upper.BeginMaintenance(ctx); err != nil {
		upper.Close()
		return s, fmt.Errorf("reusable boot upper is still active: %w", err)
	}
	if err = upper.Close(); err != nil {
		return s, err
	}
	upper, err = client.Dial(ctx, c.URI, c.Username, c.Password, s.Upper, "fs")
	if err != nil {
		return s, err
	}
	defer upper.Close()
	if _, err = client.OpenOverlayFilesystem(ctx, lower, upper, client.OverlayOptions{Create: true, LowerBucketID: s.Lower}); err != nil {
		return s, err
	}
	if err = upper.Sync(ctx); err != nil {
		return s, err
	}
	if err = grant(ctx, c, s.Lower, s.User, 1); err != nil {
		return s, err
	}
	if err = grant(ctx, c, s.Upper, s.User, 15); err != nil {
		return s, err
	}
	// A connection with the derived credentials proves the grant and password.
	usable, err := client.Dial(ctx, c.URI, s.Username, s.Password, s.Upper, "fs")
	if err != nil {
		return s, err
	}
	err = usable.Close()
	if err != nil {
		return s, err
	}
	if record != "" {
		file, createErr := os.OpenFile(record, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if createErr != nil {
			return s, createErr
		}
		createErr = json.NewEncoder(file).Encode(map[string]string{"user": s.User.String(), "upper": s.Upper.String(), "lower": s.Lower.String(), "mode": s.Mode})
		if createErr == nil {
			createErr = file.Sync()
		}
		closeErr := file.Close()
		if createErr == nil {
			createErr = closeErr
		}
		if createErr != nil {
			return s, createErr
		}
		if createErr = syncSessionRecordDirectory(record); createErr != nil {
			return s, createErr
		}
	}
	return s, err
}

func idleReuseSession(ctx context.Context, c config, upper client.ID) error {
	conn, err := client.Dial(ctx, c.URI, c.Username, c.Password, upper, "fs")
	if err != nil {
		return err
	}
	defer conn.Close()
	if err = conn.BeginMaintenance(ctx); err != nil {
		var status *client.StatusError
		if errors.As(err, &status) && status.Status == 409 {
			return fmt.Errorf("%w: %v", errSessionActive, err)
		}
		return err
	}
	return nil
}
