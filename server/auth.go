// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/stripelock"
	"github.com/launix-de/stqr-storage/volume"
)

// Stable system IDs identify ordinary objects. ALL admission publishes their
// immutable system graph through the EVERYWHERE placement group before use.
var systemBucket = volume.ID{0x53, 0x54, 0x51, 0x52, 0x53, 0x59, 0x53, 1}

func systemKey(name string) volume.Key {
	return volume.Key{Bucket: systemBucket, Object: volume.ObjectID(sha256.Sum256([]byte(name)))}
}

type account struct {
	ID                  string        `json:"id"`
	Name                string        `json:"name"`
	Role                string        `json:"role"`
	Disabled            bool          `json:"disabled"`
	PasswordHash        string        `json:"password_hash"`
	PublicKey           string        `json:"public_key,omitempty"`
	BootstrapPrivateKey string        `json:"bootstrap_private_key,omitempty"`
	S3Keys              []s3AccessKey `json:"s3_keys,omitempty"`
	PrefixQuota         int64         `json:"prefix_quota,omitempty"`
}
type accountsImage struct {
	Schema   int              `json:"schema"`
	Users    []account        `json:"users"`
	Receipts []accountReceipt `json:"receipts,omitempty"`
}

func (s *Server) readBlob(name string, dst any) error {
	if name == "accounts" {
		if out, ok := dst.(*accountsImage); ok {
			x, err := s.accountIndex()
			if err != nil {
				return err
			}
			*out = cloneAccountsImage(x.image)
			return nil
		}
	}
	return s.readStoredBlob(name, dst)
}

// readStoredBlob is reserved for startup/recovery and nonresident local records.
func (s *Server) readStoredBlob(name string, dst any) error {
	store, e := s.metadataStore()
	if e != nil {
		return e
	}
	h, e := store.Open(false)
	if e != nil {
		return e
	}
	defer h.Close()
	b, _, e := h.Get(systemKey(name))
	if e != nil {
		return e
	}
	return json.Unmarshal(b, dst)
}

// System writes grow only the regular admin file. No fixed maximum is imposed;
// allocation/I/O failure is reported as 507 rather than pretending to have space.
func (s *Server) writeBlob(name string, value any) error {
	if name == "accounts" {
		if image, ok := value.(accountsImage); ok {
			image = cloneAccountsImage(image)
			for i := range image.Users {
				image.Users[i].BootstrapPrivateKey = ""
			}
			value = image
		}
	}
	b, e := json.Marshal(value)
	if e != nil {
		return e
	}
	var index *accountsIndex
	if name == "accounts" {
		var image accountsImage
		if e = json.Unmarshal(b, &image); e != nil {
			return e
		}
		if index, e = newAccountsIndex(image); e != nil {
			return e
		}
	}
	if index != nil {
		return s.publishLocalAccounts(b, index)
	}
	return s.metadataWriteAndPublish(func(h *volume.Handle) error {
		_, e := h.Put(systemKey(name), b, volume.Options{})
		return e
	}, nil)
}

func (s *Server) metadataWrite(write func(*volume.Handle) error) error {
	return s.metadataWriteAndPublish(write, nil)
}

// Keep persistence and RAM publication in the same writer critical section.
func (s *Server) metadataWriteAndPublish(write func(*volume.Handle) error, publish func()) error {
	return s.metadataWriteAndPublishGuarded(nil, write, publish)
}

// The caller owns the complete identity/mirror mask. Late native stripe
// requirements and metadata waits escape to its outer, fully unwound retry.
func (s *Server) metadataWriteAndPublishGuarded(guard *stripelock.Guard, write func(*volume.Handle) error, publish func()) error {
	if guard != nil {
		if !s.systemMu.TryLock() {
			return &systemMirrorWait{server: s}
		}
	} else {
		s.systemMu.Lock()
	}
	defer s.systemMu.Unlock()
	store, err := s.metadataStore()
	if err != nil {
		return err
	}
	for {
		var h *volume.Handle
		if guard != nil {
			var acquired bool
			h, acquired, err = store.TryOpenGuarded(true, guard)
			if err == nil && !acquired {
				return &authorityWait{store: store}
			}
		} else {
			h, err = store.Open(true)
		}
		if err != nil {
			// This exact constructor refusal precedes the callback. Resource
			// pressure and recovery errors also unwrap Busy, but are distinct.
			if guard != nil && err == volume.ErrBusy {
				return &authorityWait{store: store}
			}
			return err
		}
		err = write(h)
		h.Close()
		var admission *volume.AdmissionBusyError
		var published interface{ MayHavePublished() bool }
		if guard != nil && errors.As(err, &admission) && !errors.Is(err, volume.ErrRecovery) &&
			!(errors.As(err, &published) && published.MayHavePublished()) {
			// TryOpen grants a handle, not a retained metadata lock. A later
			// native phase may still refuse admission before publication. Fixed
			// mirror writers unwind their whole identity cut, wait, and rebuild
			// the same candidate; never replay an arbitrary Busy or a failed ACK.
			return &authorityWait{store: admission.Volume()}
		}
		if !errors.Is(err, volume.ErrFull) || errors.Is(err, volume.ErrRecovery) {
			if err == nil && publish != nil {
				publish()
			}
			return err
		}
		if guard != nil {
			return &metadataGrowthRequired{store: store}
		}
		if err = s.growMetadataStoreLocked(store); err != nil {
			return err
		}
	}
}

// A legacy mirror writer can own systemMu while waiting for one of our
// native stripes. Never wait for that mutex beneath an inherited guard.
type systemMirrorWait struct{ server *Server }

func (*systemMirrorWait) Error() string { return "system mirror publication admission is busy" }
func (*systemMirrorWait) Unwrap() error {
	return fail(503, "system mirror publication admission is busy")
}
func (w *systemMirrorWait) wait() { w.server.systemMu.Lock(); w.server.systemMu.Unlock() }

type metadataGrowthRequired struct{ store *volume.Volume }

func (*metadataGrowthRequired) Error() string {
	return "system metadata volume needs growth outside identity publication"
}
func (*metadataGrowthRequired) Unwrap() error { return volume.ErrFull }
func (s *Server) growMetadataStore(store *volume.Volume) error {
	s.systemMu.Lock()
	defer s.systemMu.Unlock()
	return s.growMetadataStoreLocked(store)
}
func (s *Server) growMetadataStoreLocked(store *volume.Volume) error {
	current := store.Size()
	if current > uint64(^uint64(0)>>1)/2 {
		return volume.ErrFull
	}
	if err := store.Grow(int64(current * 2)); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	cfg := copyConfig(s.cfg)
	for i := range cfg.Volumes {
		if cfg.Volumes[i].ID == store.Identity().VolumeID.String() {
			cfg.Volumes[i].SizeBytes = int64(store.Size())
			if managed := s.volumes[cfg.Volumes[i].ID]; managed != nil {
				managed.config.SizeBytes = cfg.Volumes[i].SizeBytes
			}
		}
	}
	s.cfg = cfg
	if !s.metadataPreview {
		return saveConfig(s.configPath, cfg)
	}
	return nil
}
func (s *Server) initAccounts(allowBootstrap bool) error {
	var users accountsImage
	e := s.loadAccounts(&users)
	if errors.Is(e, volume.ErrNotFound) && allowBootstrap {
		// Only an empty newly adopted system volume may bootstrap. A corrupt/missing
		// account blob in an existing configured system volume is a recovery error.
		if s.system.Stats().Objects != 0 {
			return errors.New("system account object missing from nonempty admin volume")
		}
		a := s.cfg.Auth.BootstrapAdmin
		if _, e := client.ParsePublicCredential(a.PublicKey); e != nil {
			return e
		}
		return s.writeBlob("accounts", accountsImage{Schema: 1, Users: []account{{ID: newID(), Name: a.Username, Role: "ADMIN", PublicKey: a.PublicKey}}})
	}
	if e != nil {
		return e
	}
	if users.Schema != 1 || len(users.Users) == 0 {
		return errors.New("invalid system account image")
	}
	// Retire private bootstrap keys written by earlier releases before the node
	// can serve requests. No new account image may carry this legacy field.
	scrubbed := false
	for i := range users.Users {
		if users.Users[i].BootstrapPrivateKey != "" {
			users.Users[i].BootstrapPrivateKey = ""
			scrubbed = true
		}
	}
	if scrubbed {
		return s.writeBlob("accounts", users)
	}
	return nil
}

// loadAccounts reconstructs the serving index from persistent recovery state.
// It is called only while opening a node, before it can accept requests.
func (s *Server) loadAccounts(out *accountsImage) error {
	if err := s.readStoredBlob("accounts", out); err != nil {
		return err
	}
	x, err := newAccountsIndex(*out)
	if err != nil {
		return err
	}
	s.publishAccountIndex(x)
	return nil
}

func (s *Server) findAccount(name string) (account, error) {
	x, err := s.accountIndex()
	if err != nil {
		return account{}, err
	}
	if i, exists := x.byName[name]; exists && !x.image.Users[i].Disabled {
		return cloneAccount(x.image.Users[i]), nil
	}
	return account{}, errors.New("unknown account")
}

type session struct {
	referenceAuth          *referenceAccountStamp
	Username, UserID, CSRF string
	Expires                time.Time
}
type authChallenge struct {
	username string
	stamp    *referenceAccountStamp
	expires  time.Time
}

// Challenge state is bounded and consumed before signature verification. A
// failed attempt cannot be replayed, and an account change invalidates it.
func (s *Server) serveAuthChallenge(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	name := r.URL.Query().Get("username")
	if !validUsername(name) {
		httpError(w, 400, errors.New("invalid username"))
		return
	}
	u, stamp, err := s.findAccountWithReferenceStamp(name)
	if err == nil && u.PublicKey == "" {
		httpError(w, 409, errors.New("account requires an administrator password reset"))
		return
	}
	var salt [16]byte
	if err == nil {
		c, parseErr := client.ParsePublicCredential(u.PublicKey)
		if parseErr != nil {
			httpError(w, 503, parseErr)
			return
		}
		salt = c.Salt
	} else if _, err = rand.Read(salt[:]); err != nil {
		httpError(w, 503, err)
		return
	}
	var nonce [32]byte
	if _, err = rand.Read(nonce[:]); err != nil {
		httpError(w, 503, err)
		return
	}
	id := hex.EncodeToString(nonce[:])
	s.authMu.Lock()
	if s.challenges == nil {
		s.challenges = make(map[string]authChallenge)
	}
	for k, v := range s.challenges {
		if !time.Now().Before(v.expires) {
			delete(s.challenges, k)
		}
	}
	if len(s.challenges) >= 1024 {
		s.authMu.Unlock()
		httpError(w, 503, errors.New("challenge capacity exhausted"))
		return
	}
	s.challenges[id] = authChallenge{username: name, stamp: stamp, expires: time.Now().Add(time.Minute)}
	s.authMu.Unlock()
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, 200, map[string]string{"salt": hex.EncodeToString(salt[:]), "nonce": id})
}

func (s *Server) authenticatePublic(raw string) (principal, error) {
	parts := strings.Split(raw, ":")
	if len(parts) != 3 || !validUsername(parts[0]) {
		return principal{}, errors.New("invalid public proof")
	}
	if len(parts[1]) != 64 {
		return principal{}, errors.New("invalid public proof")
	}
	s.authMu.Lock()
	challenge, ok := s.challenges[parts[1]]
	delete(s.challenges, parts[1])
	s.authMu.Unlock()
	if !ok || challenge.username != parts[0] || !time.Now().Before(challenge.expires) {
		return principal{}, errors.New("invalid challenge")
	}
	sig, err := hex.DecodeString(parts[2])
	if err != nil || len(sig) != ed25519.SignatureSize {
		return principal{}, errors.New("invalid public proof")
	}
	u, stamp, err := s.findAccountWithReferenceStamp(parts[0])
	if err != nil || stamp != challenge.stamp {
		return principal{}, errors.New("account changed")
	}
	c, err := client.ParsePublicCredential(u.PublicKey)
	if err != nil || !ed25519.Verify(c.SigningKey, client.ChallengeMessage(parts[0], parts[1]), sig) {
		return principal{}, errors.New("invalid signature")
	}
	return principal{User: u, referenceAuth: stamp}, nil
}

type principal struct {
	referenceAuth        *referenceAccountStamp // immutable original native-auth continuity token
	requestContext       context.Context
	internalCoordination bool // private metrics-only marker; never grants permission or comes from wire
	cowInternal          bool // admitted node preservation; never decoded from a client
	// Internal S3 operations retain the original HTTP operation grant, including
	// write-only/delete-only users. Native clients cannot set this field.
	frontendPermission BucketPermissions
	frontendIssuer     client.ID
	connection         *connectionAuthorization
	ClusterPeer        bool
	User               account
	SessionToken       string
	CSRF               string
	Cookie             bool
}

func (s *Server) authenticate(r *http.Request) (principal, error) {
	// Password work and issuer RPCs precede admission. Only a fresh immutable
	// account/session cut may become the returned authority afterwards.
	var networkBefore *accountsIndex
	networkCredential := false
	if strings.HasPrefix(r.Header.Get("Authorization"), "STQR-Frontend ") {
		networkCredential = true
		networkBefore = s.accounts.Load()
	} else if name, _, ok := r.BasicAuth(); ok && strings.HasPrefix(name, browserCredentialPrefix) {
		networkCredential = true
		networkBefore = s.accounts.Load()
	}
	p, err := s.authenticateUnchecked(r)
	if err != nil || p.ClusterPeer {
		return p, err
	}
	actor, err := parseID(p.User.ID)
	if err != nil {
		return principal{}, ErrBucketForbidden
	}
	guard := stripelock.Acquire(systemIdentityReadMask(actor, volume.ID{}))
	defer guard.Close()
	p, err = s.revalidateAuthenticationGuarded(p, guard)
	if err == nil && networkCredential && !networkAuthenticationUnchanged(networkBefore, p) {
		return principal{}, ErrBucketForbidden
	}
	return p, err
}

// Called inside the actor read cut, after issuer RPC and fresh local account
// validation. An equivalent row from a new incarnation is not the old grant.
func networkAuthenticationUnchanged(before *accountsIndex, p principal) bool {
	if before == nil || p.referenceAuth == nil {
		return false
	}
	index, known := before.byID[p.User.ID]
	return known && index < len(before.referenceAuth) && before.referenceAuth[index] != nil && before.referenceAuth[index] == p.referenceAuth
}
func (s *Server) revalidateAuthenticationGuarded(p principal, guard *stripelock.Guard) (principal, error) {
	actor, err := parseID(p.User.ID)
	if err != nil || guard == nil || !guard.Covers(stripelock.Identity(actor[:]), false) {
		return principal{}, ErrBucketForbidden
	}
	current, stamp, err := s.findAccountWithReferenceStamp(p.User.Name)
	if err != nil || !sameReferenceAuth(current, p.User) || stamp == nil || p.referenceAuth != nil && p.referenceAuth != stamp || current.Role != "ADMIN" && current.Role != "USER" {
		return principal{}, ErrBucketForbidden
	}
	if p.frontendPermission != 0 && frontendAccountRevision(current) != frontendAccountRevision(p.User) {
		return principal{}, ErrBucketForbidden
	}
	if p.connection != nil && p.connection.invalid.Load() {
		return principal{}, ErrBucketForbidden
	}
	if p.Cookie {
		s.authMu.Lock()
		session, ok := s.sessions[p.SessionToken]
		s.authMu.Unlock()
		if !ok || session.UserID != current.ID || session.Username != current.Name || session.referenceAuth != stamp || session.CSRF != p.CSRF || !time.Now().Before(session.Expires) {
			return principal{}, ErrBucketForbidden
		}
	}
	p.User = current
	p.referenceAuth = stamp
	return p, nil
}
func (s *Server) authenticateUnchecked(r *http.Request) (principal, error) {
	if raw := strings.TrimPrefix(r.Header.Get("Authorization"), "STQR-Frontend "); raw != r.Header.Get("Authorization") {
		at := strings.LastIndexByte(raw, ':')
		if at < 0 {
			return principal{}, ErrBucketForbidden
		}
		return s.authenticateFrontend(r, raw[:at], raw[at+1:])
	}
	if raw := strings.TrimPrefix(r.Header.Get("Authorization"), "STQR "); raw != r.Header.Get("Authorization") {
		if s.joinPending() {
			return principal{}, fail(503, "node is waiting for committed cluster admission")
		}
		return s.authenticatePublic(raw)
	}
	if name, password, ok := r.BasicAuth(); ok {
		if strings.HasPrefix(name, browserCredentialPrefix) {
			return s.authenticateBrowserTunnel(r, name, password)
		}
		if strings.HasPrefix(name, "node-") {
			id, err := bucketID(strings.TrimPrefix(name, "node-"))
			if err != nil {
				return principal{}, errors.New("invalid peer identity")
			}
			s.mu.RLock()
			token := s.cfg.Auth.ClusterToken
			s.mu.RUnlock()
			if token == "" || !constantEqual(password, token) {
				return principal{}, errors.New("invalid peer credentials")
			}
			return principal{User: account{ID: id.String(), Name: name, Role: "NODE"}, ClusterPeer: true}, nil
		}
		if s.joinPending() {
			return principal{}, fail(503, "node is waiting for committed cluster admission")
		}
		return principal{}, errors.New("user password authentication disabled")
	}
	if s.joinPending() {
		return principal{}, fail(503, "node is waiting for committed cluster admission")
	}
	c, e := r.Cookie("stqr_session")
	if e != nil {
		return principal{}, e
	}
	s.authMu.Lock()
	ss, ok := s.sessions[c.Value]
	if ok && time.Now().After(ss.Expires) {
		delete(s.sessions, c.Value)
		ok = false
	}
	s.authMu.Unlock()
	if !ok {
		return principal{}, errors.New("session expired")
	}
	u, stamp, e := s.findAccountWithReferenceStamp(ss.Username)
	if e != nil || u.ID != ss.UserID || u.Role != "ADMIN" || ss.referenceAuth == nil || ss.referenceAuth != stamp {
		return principal{}, errors.New("session revoked")
	}
	return principal{User: u, referenceAuth: stamp, SessionToken: c.Value, CSRF: ss.CSRF, Cookie: true}, nil
}
func constantEqual(a, b string) bool { return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1 }
func (s *Server) createSession(w http.ResponseWriter, p principal) {
	s.opMu.Lock()
	locked := true
	var guard *stripelock.Guard
	release := func() {
		if guard != nil {
			guard.Close()
		}
		if locked {
			s.opMu.Unlock()
			locked = false
		}
	}
	defer release()
	actor, err := parseID(p.User.ID)
	if err != nil {
		release()
		httpError(w, 403, ErrBucketForbidden)
		return
	}
	guard = stripelock.Acquire(systemIdentityReadMask(actor, volume.ID{}))
	p, err = s.revalidateAuthenticationGuarded(p, guard)
	if err != nil {
		release()
		httpError(w, 403, err)
		return
	}
	if err := s.requireAdmin(p); err != nil {
		release()
		httpError(w, 403, err)
		return
	}
	_, stamp, authErr := s.referenceAccountSnapshot(p)
	if authErr != nil || p.referenceAuth == nil {
		release()
		httpError(w, 403, ErrBucketForbidden)
		return
	}
	token, e := randomSecret()
	if e != nil {
		release()
		httpError(w, 500, e)
		return
	}
	csrf, e := randomSecret()
	if e != nil {
		release()
		httpError(w, 500, e)
		return
	}
	ss := session{referenceAuth: stamp, Username: p.User.Name, UserID: p.User.ID, CSRF: csrf, Expires: time.Now().Add(12 * time.Hour)}
	s.authMu.Lock()
	for k, v := range s.sessions {
		if time.Now().After(v.Expires) {
			delete(s.sessions, k)
		}
	}
	if len(s.sessions) >= 1024 {
		s.authMu.Unlock()
		release()
		httpError(w, 503, errors.New("session limit reached"))
		return
	}
	s.sessions[token] = ss
	s.authMu.Unlock()
	release()
	http.SetCookie(w, &http.Cookie{Name: "stqr_session", Value: token, Path: "/", HttpOnly: true, SameSite: http.SameSiteStrictMode, MaxAge: 12 * 3600})
	writeJSON(w, 200, map[string]any{"username": p.User.Name, "csrf_token": csrf})
}
