// SPDX-License-Identifier: GPL-3.0-only
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

type bootSession struct {
	Mode     string    `json:"mode"`
	URI      string    `json:"uri"`
	Username string    `json:"username"`
	Password string    `json:"password"`
	User     client.ID `json:"user"`
	Lower    client.ID `json:"lower"`
	Upper    client.ID `json:"upper"`
}

// Global control may return 503 while a range moves or a durable decision waits
// for required peers. Retry the same body with one stable operation ID so the
// server can replay an already accepted result. Neither 503 nor a timeout proves
// non-execution; provisioning journals retain outcomes that remain uncertain.
func control(ctx context.Context, c config, op uint16, body []byte) ([]byte, error) {
	id := client.NewRequestID()
	var reported time.Time
	conflictRetries := 0
	for attempt := 0; ; attempt++ {
		raw, err := requestWithID(ctx, c, op, body, id)
		var api *apiError
		if !errors.As(err, &api) {
			return raw, err
		}
		// A peer may still hold the previous round's promise during
		// release. The same rejection can indicate a persistent mismatch,
		// so bound retries and preserve all other conflicts verbatim.
		if api.Status == 409 && api.Detail == "peer status 409: control promise conflicts with local durable state" && conflictRetries < 3 {
			conflictRetries++
		} else if api.Status != 503 {
			return raw, err
		} else if reported.IsZero() || time.Since(reported) >= 10*time.Second {
			fmt.Fprintln(os.Stderr, "Waiting for cluster:", api.Detail)
			reported = time.Now()
		}
		timer := time.NewTimer(time.Duration(min(attempt+1, 8)) * 250 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}

}

func byID(ctx context.Context, c config, op uint16, id client.ID) error {
	e := client.Encoder{}
	e.ID(id)
	_, err := control(ctx, c, op, e.B)
	return err
}
func grant(ctx context.Context, c config, bucket, user client.ID, permissions uint32) error {
	e := client.Encoder{}
	e.ID(bucket)
	e.ID(user)
	e.U32(permissions)
	_, err := control(ctx, c, client.BucketGrant, e.B)
	return err
}
func newBootSession(ctx context.Context, c config, lowerName string, quota uint64, record string, imageName ...string) (bootSession, error) {
	label := lowerName
	if len(imageName) > 0 && imageName[0] != "" {
		label = imageName[0]
	}
	return newImageSession(ctx, c, lowerName, label, quota, record, false)
}

// A clone boot gets a disposable, writable COW copy owned by its temporary
// user. An editor instead mounts the published image directly.
func newImageSession(ctx context.Context, c config, lowerName, imageName string, quota uint64, record string, edit bool, cloneMode ...bool) (s bootSession, err error) {
	clone := len(cloneMode) != 0 && cloneMode[0]
	s.URI, s.Mode = c.URI, "overlay"
	if edit {
		s.Mode = "edit"
	} else if clone {
		s.Mode = "clone"
	} else if imageName == "" || len(imageName)+33 > 255 {
		return s, errors.New("invalid image name for session upper")
	}
	if err = checkImageSessionReady(ctx, c); err != nil {
		return s, err
	}
	s.Lower, err = parseBootID(lowerName)
	if err != nil {
		s.Lower, err = resolve(ctx, c, lowerName)
	}
	if err != nil {
		return
	}
	lower, err := client.Dial(ctx, c.URI, c.Username, c.Password, s.Lower, "fs")
	if err != nil {
		return s, fmt.Errorf("open published rootfs %s: %w", s.Lower, err)
	}
	defer lower.Close()
	if _, err = client.OpenFilesystem(ctx, lower, client.FSOptions{ReadOnly: true}); err != nil {
		return s, fmt.Errorf("read published rootfs %s: %w", s.Lower, err)
	}
	s.User = client.NewRequestID()
	s.Upper = client.NewRequestID()
	if edit {
		s.Upper = s.Lower
	}
	s.Username = "boot-" + s.User.String()
	s.Password = client.NewRequestID().String() + client.NewRequestID().String()
	releaseRecord, err := lockSessionRecord(record)
	if err != nil {
		return s, err
	}
	defer releaseRecord()
	if record != "" {
		f, e := os.OpenFile(record, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if e != nil {
			err = e
			return
		}
		fields := map[string]string{"user": s.User.String(), "upper": s.Upper.String(), "lower": s.Lower.String(), "mode": s.Mode}
		fields["user_creation"] = sessionUserNotStarted
		if !edit {
			fields["upper_creation"] = sessionUpperNotStarted
		}
		e = json.NewEncoder(f).Encode(fields)
		if e == nil {
			e = f.Sync()
		}
		closeErr := f.Close()
		if e == nil {
			e = closeErr
		}
		if e == nil {
			e = syncSessionRecordDirectory(record)
		}
		if e != nil {
			err = e
			return
		}
	}
	defer func() {
		if err != nil {
			// No more provisioning is possible on this return path. End its
			// lock lifetime before entering the ordinary locked cleanup path.
			releaseRecord()
			cleanupCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if removeImageSessionMode(cleanupCtx, c, s.User, s.Upper, s.Lower, edit, clone, record) == nil && record != "" {
				_ = os.Remove(record)
			}
		}
	}()

	e := client.Encoder{}
	e.ID(s.User)
	e.Text(s.Username)
	e.U8(0)
	e.Bool(false)
	publicKey, keyErr := client.NewPublicCredential(s.Password)
	if keyErr != nil {
		err = keyErr
		return
	}
	e.Text(publicKey)
	if err = markSessionUserPhase(record, s.User, s.Upper, s.Lower, sessionUserStarted); err != nil {
		return
	}
	if _, err = control(ctx, c, client.UserCreate, e.B); err != nil {
		return
	}
	if err = markSessionUserPhase(record, s.User, s.Upper, s.Lower, sessionUserCreated); err != nil {
		return
	}
	if clone {
		quotaRequest := client.Encoder{}
		quotaRequest.ID(s.User)
		quotaRequest.U64(quota)
		if _, err = control(ctx, c, client.UserQuotaSet, quotaRequest.B); err != nil {
			return
		}
		if err = grant(ctx, c, s.Lower, s.User, 1); err != nil {
			return
		}
	}
	if edit {
		// Compatibility with images published by older helpers, which globally
		// locked the bucket. Read-only PXE mounts are enforced by their grant and
		// lower mount; the editable image has stable IDs and remains writable.
		unlock := client.Encoder{}
		unlock.ID(s.Lower)
		unlock.Bool(false)
		if _, err = control(ctx, c, client.BucketLock, unlock.B); err != nil {
			return
		}
	} else {
		if err = markSessionUpperStarted(record, s.User, s.Upper, s.Lower); err != nil {
			return
		}
		creator, name := c, imageName+"-"+s.Upper.String()
		if clone {
			creator = config{URI: c.URI, Username: s.Username, Password: s.Password}
			name = s.Username + "-" + s.Upper.String()
		}
		if clone {
			err = client.CreatePrefixBucketWithID(ctx, creator.URI, creator.Username, creator.Password, name, client.BucketID(s.Upper))
		} else {
			s.Upper, err = createIDWithQuota(ctx, creator, name, s.Upper, quota)
		}
		if err != nil {
			return
		}
		if clone {
			err = cloneSessionRoot(ctx, creator, s.Lower, s.Upper)
		} else {
			var conn *client.Client
			conn, err = client.Dial(ctx, c.URI, c.Username, c.Password, s.Upper, "fs")
			if err != nil {
				return
			}
			func() {
				defer conn.Close()
				_, err = client.OpenOverlayFilesystem(ctx, lower, conn, client.OverlayOptions{Create: true, LowerBucketID: s.Lower})
				if err == nil {
					err = conn.Sync(ctx)
				}
			}()
		}
		if err != nil {
			return
		}
		if !clone {
			err = grant(ctx, c, s.Lower, s.User, 1)
		}
		if err != nil {
			return
		}
	}
	if !clone {
		err = grant(ctx, c, s.Upper, s.User, 15)
	}
	return
}

// The temporary ordinary account owns its username-prefixed destination.
// It copies the published image through the server's generic bucket COW, then
// makes the cloned image self-contained before the gateway publishes a claim.
func cloneSessionRoot(ctx context.Context, c config, source, destination client.ID) error {
	e := client.Encoder{}
	e.ID(source)
	e.ID(destination)
	if _, err := control(ctx, c, client.BucketClone, e.B); err != nil {
		return err
	}
	conn, err := client.Dial(ctx, c.URI, c.Username, c.Password, destination, "fs")
	if err != nil {
		return err
	}
	defer conn.Close()
	inherited, _, err := conn.Get(ctx, manifestID)
	if err != nil {
		return err
	}
	var m manifest
	if err = json.Unmarshal(inherited, &m); err != nil || m.Schema != 2 || m.RootBucket != source {
		return errors.New("unexpected cloned image manifest")
	}
	m.RootBucket = destination
	rebased, err := json.Marshal(m)
	if err != nil {
		return err
	}
	if _, err = conn.CAS(ctx, manifestID, 0, inherited, rebased, client.CASOptions{Scope: client.CASObject, MutationOptions: client.MutationOptions{RequestID: client.NewRequestID()}}); err != nil {
		return err
	}
	return conn.Sync(ctx)
}

// errSessionActive is an expected collection deferral. The command exits 75
// silently so gateways can back off without repeating an error every poll.
// It never means that revocation or deletion has occurred.
var errSessionActive = errors.New("temporary upper still active; retained")

func removeBootSession(ctx context.Context, c config, user, upper, lower client.ID, records ...string) error {
	return removeImageSession(ctx, c, user, upper, lower, false, records...)
}
func removeImageSession(ctx context.Context, c config, user, upper, lower client.ID, edit bool, records ...string) error {
	record := ""
	if len(records) > 0 {
		record = records[0]
	}
	return removeImageSessionMode(ctx, c, user, upper, lower, edit, false, record)
}
func removeImageSessionMode(ctx context.Context, c config, user, upper, lower client.ID, edit, clone bool, record string) error {
	if upper == (client.ID{}) || lower == (client.ID{}) || user == (client.ID{}) || (upper == lower) != edit {
		return errors.New("session mode does not match bucket identities; refusing cleanup")
	}
	releaseRecord, err := lockSessionRecord(record)
	if err != nil {
		return err
	}
	defer releaseRecord()
	if record != "" {
		complete, checkErr := sessionCleanupComplete(record, user, upper, lower)
		if checkErr != nil || complete {
			return checkErr
		}
	}
	var neverStarted bool
	if !edit {
		if record == "" {
			return errors.New("session record required for recoverable cleanup; use --session-record")
		}
		neverStarted, err = sessionUpperNeverStarted(record, user, upper, lower)
		if err != nil {
			return err
		}
	}
	// An unknown upper-creation result is not proof that the upper is absent.
	// Probe existence without locking the bucket across later requests.
	probe, probeErr := client.Dial(ctx, c.URI, c.Username, c.Password, upper, "fs")
	if probeErr == nil {
		if err := probe.Close(); err != nil {
			return err
		}
	} else if !errors.Is(probeErr, client.ErrNotFound) && !errors.Is(probeErr, client.ErrUnauthorized) {
		return probeErr
	} else if !edit && !neverStarted {
		return errors.New("upper creation outcome is unknown; retain session record for recovery")
	}
	// The gateway owns session shutdown. Bucket administration does not hold a
	// server lease while it revokes this session's credentials and removes its
	// upper bucket. A reconnect after revocation receives an authorization error.
	userPhase := ""
	if record != "" {
		userPhase, err = sessionUserCreationPhase(record, user, upper, lower)
		if err != nil {
			return err
		}
	}
	pendingUser := userPhase == sessionUserStarted || neverStarted && userPhase == ""
	revokeRead := func() error {
		e := client.Encoder{}
		e.ID(lower)
		e.ID(user)
		if _, err := control(ctx, c, client.BucketRevoke, e.B); err != nil {
			var a *apiError
			if !errors.As(err, &a) || a.Status != 404 {
				return fmt.Errorf("revoke temporary boot read grant: %w", err)
			}
		}
		return nil
	}
	if clone {
		// A COW child may still reference source data while being retired.
		// Remove the session's source grant before publishing child deletion.
		if err := revokeRead(); err != nil {
			return err
		}
	}
	deleteUser := func() error {
		if !clone {
			return byID(ctx, c, client.UserDelete, user)
		}
		e := client.Encoder{}
		e.ID(user)
		e.Bool(true) // atomically retire all exclusive prefix buckets
		_, err := control(ctx, c, client.UserDelete, e.B)
		return err
	}
	if err := deleteUser(); err != nil {
		var a *apiError
		if !errors.As(err, &a) || a.Status != 404 {
			return fmt.Errorf("delete temporary boot user: %w", err)
		}
		if pendingUser {
			return errSessionProvisioningPending
		}
	} else if pendingUser {
		// A confirmed deletion proves this unique identity was created. Its
		// original request's durable replay receipt prevents late recreation.
		if err = markSessionUserPhase(record, user, upper, lower, sessionUserCreated); err != nil {
			return err
		}
	}
	if !clone {
		if err := revokeRead(); err != nil {
			return err
		}
	}
	if edit {
		return nil // The image belongs to the administrator, never to the session.
	}
	if clone {
		// UserDelete already published deletion of the exclusive COW bucket.
		return markSessionCleanupComplete(record, user, upper, lower)
	}
	// DELETE persists a blocked namespace and schedules batched cluster purge.
	// Clearing object-by-object first is unnecessary and much more expensive.
	err = byID(ctx, c, client.BucketDelete, upper)
	var api *apiError
	if err != nil && !(errors.As(err, &api) && api.Status == 404) {
		return err
	}
	return markSessionCleanupComplete(record, user, upper, lower)

}

// Keep accepted writes bounded by the importer; a Sync separates each published
// tree from the manifest which makes it reachable by booting clients.
// The Go client multiplexes concurrent requests on one connection. Import
// workers share it, then one explicit fence covers the entire completed tree.
type acceptedImport struct{ *client.Client }

func openImport(ctx context.Context, c config, id client.ID) (*acceptedImport, error) {
	conn, err := client.Dial(ctx, c.URI, c.Username, c.Password, id, "fs")
	if err != nil {
		return nil, err
	}
	return &acceptedImport{Client: conn}, nil
}
func (s *acceptedImport) CAS(ctx context.Context, id client.ObjectID, off uint64, old, data []byte, opt client.CASOptions) (client.ObjectInfo, error) {
	opt.Accepted = true
	return s.Client.CAS(ctx, id, off, old, data, opt)
}

var importStateID = client.ObjectID(sha256.Sum256([]byte("STQR networkboot root import v1")))

type rootImportState struct {
	SourceSHA256 string `json:"source_sha256"`
	RootSHA256   string `json:"root_sha256,omitempty"`
}

func publishNativeRoot(ctx context.Context, c config, dir string, id client.ID) (client.ID, error) {
	f, err := os.Open(filepath.Join(dir, "rootfs.tar"))
	if err != nil {
		return id, err
	}
	defer f.Close()
	hash := sha256.New()
	if _, err = io.Copy(hash, f); err != nil {
		return id, err
	}
	sourceHash := hex.EncodeToString(hash.Sum(nil))
	if _, err = f.Seek(0, 0); err != nil {
		return id, err
	}
	conn, err := openImport(ctx, c, id)
	if err != nil {
		return id, err
	}
	defer conn.Close()
	stateRaw, _, stateErr := conn.Get(ctx, importStateID)
	var state rootImportState
	if stateErr == nil {
		if json.Unmarshal(stateRaw, &state) != nil || state.SourceSHA256 != sourceHash {
			return id, errors.New("target contains a different rootfs import")
		}
	} else if !errors.Is(stateErr, client.ErrNotFound) {
		return id, stateErr
	}
	root, _, rootErr := conn.Get(ctx, client.FilesystemRootID())
	if rootErr == nil {
		digest := sha256.Sum256(root)
		if state.RootSHA256 != "" && state.RootSHA256 == hex.EncodeToString(digest[:]) {
			return id, nil
		}
		return id, errors.New("target already contains a filesystem without a completed matching import; refusing to replace it")
	}
	if !errors.Is(rootErr, client.ErrNotFound) {
		return id, rootErr
	}
	if stateErr != nil {
		state.SourceSHA256 = sourceHash
		raw, _ := json.Marshal(state)
		if _, err = conn.Client.CAS(ctx, importStateID, 0, nil, raw, client.CASOptions{Scope: client.CASObject, MutationOptions: client.MutationOptions{Absent: true, RequestID: client.NewRequestID()}}); err != nil {
			return id, err
		}
	}
	fmt.Fprintln(os.Stderr, "Importing native root filesystem into", id.String())
	stop := reportImportProgress(ctx, f)
	defer stop()
	if err = client.ImportFilesystemTar(ctx, conn, f); err != nil {
		return id, fmt.Errorf("native import retained in target %s: %w", id, err)
	}
	// Fence all import streams before publishing a bootable image, rather than
	// checkpointing only the separate connection which writes its manifest.
	if err = conn.Sync(ctx); err != nil {
		return id, err
	}
	root, _, err = conn.Get(ctx, client.FilesystemRootID())
	if err != nil {
		return id, err
	}
	digest := sha256.Sum256(root)
	state.RootSHA256 = hex.EncodeToString(digest[:])
	raw, _ := json.Marshal(state)
	_, err = conn.Client.Put(ctx, importStateID, raw, client.PutOptions{RequestID: client.NewRequestID()})
	return id, err
}
func nativeCommand(ctx context.Context, c config, cmd string, args []string, size uint64, record, imageName string) error {
	switch cmd {
	case "boot-session-create", "edit-session-create", "clone-session-create":
		if len(args) != 1 {
			return errors.New("one root bucket required")
		}
		if imageName == "" {
			imageName = args[0]
		}
		s, err := newImageSession(ctx, c, args[0], imageName, size, record, cmd == "edit-session-create", cmd == "clone-session-create")
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(s)
	case "boot-session-delete", "edit-session-delete", "clone-session-delete":
		if len(args) != 3 {
			return errors.New("user ID, upper bucket ID and lower bucket ID required")
		}
		user, err := parseBootID(args[0])
		if err != nil {
			return err
		}
		upper, err := parseBootID(args[1])
		if err != nil {
			return err
		}
		lower, err := parseBootID(args[2])
		if err != nil {
			return err
		}
		return removeImageSessionMode(ctx, c, user, upper, lower, cmd == "edit-session-delete", cmd == "clone-session-delete", record)
	}
	return errors.New("unknown native command")
}

func parseBootID(s string) (id client.ID, err error) {
	b, e := hex.DecodeString(s)
	if e != nil || len(b) != 16 {
		return id, errors.New("invalid ID")
	}
	copy(id[:], b)
	return id, nil
}
