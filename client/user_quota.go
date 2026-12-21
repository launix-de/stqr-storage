// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
)

type CurrentAccount struct {
	ID          ID
	Name        string
	PrefixQuota int64
}

// GetCurrentAccount returns only the account authenticated by these credentials.
// It never enumerates users and creates no browser session cookie.
func GetCurrentAccount(ctx context.Context, endpoint, username, password string) (CurrentAccount, error) {
	var account struct {
		Name  string `json:"username"`
		ID    string `json:"id"`
		Quota int64  `json:"prefix_quota"`
	}
	if _, err := userJSONRequest(ctx, endpoint, username, password, http.MethodGet, "/api/session", "", "", &account); err != nil {
		return CurrentAccount{}, err
	}
	accountID, err := hex.DecodeString(account.ID)
	if err != nil || len(accountID) != 16 || account.Name != username || account.Quota < -1 {
		return CurrentAccount{}, ErrProtocol
	}
	info := CurrentAccount{Name: account.Name, PrefixQuota: account.Quota}
	copy(info.ID[:], accountID)
	if info.ID == (ID{}) {
		return CurrentAccount{}, ErrProtocol
	}
	return info, nil
}

type BucketIdentity struct {
	ID          BucketID
	PrefixOwner ID
}

// InspectBucket resolves a bucket through the caller's existing ACL and returns
// its immutable prefix owner. An inaccessible bucket is never reported as absent.
func InspectBucket(ctx context.Context, endpoint, username, password, selector, format string) (BucketIdentity, error) {
	var bucket struct {
		ID    string `json:"bucket"`
		Owner string `json:"prefix_owner"`
	}
	_, err := userJSONRequest(ctx, endpoint, username, password, http.MethodPost, "/api/bucket-connect", selector, format, &bucket)
	if err != nil {
		return BucketIdentity{}, err
	}
	bucketID, err := hex.DecodeString(bucket.ID)
	if err != nil || len(bucketID) != 16 {
		return BucketIdentity{}, ErrProtocol
	}
	info := BucketIdentity{}
	copy(info.ID[:], bucketID)
	if info.ID == (BucketID{}) {
		return BucketIdentity{}, ErrProtocol
	}
	if bucket.Owner != "" {
		owner, err := hex.DecodeString(bucket.Owner)
		if err != nil || len(owner) != 16 {
			return BucketIdentity{}, ErrProtocol
		}
		copy(info.PrefixOwner[:], owner)
	}
	return info, nil
}

func userJSONRequest(ctx context.Context, endpoint, username, password, method, path, bucket, format string, result any) (int, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.RawPath != "" || (u.Path != "" && u.Path != "/" && u.Path != "/api/ws") {
		return 0, fmt.Errorf("client: invalid control endpoint")
	}
	if u.Scheme == "ws" {
		u.Scheme = "http"
	}
	if u.Scheme != "http" {
		return 0, fmt.Errorf("client: unsupported control endpoint")
	}
	u.Path = path
	req, err := http.NewRequestWithContext(ctx, method, u.String(), nil)
	if err != nil {
		return 0, err
	}
	authHeaders, err := AuthenticationHeaders(ctx, endpoint, username, password)
	if err != nil {
		return 0, err
	}
	for key, values := range authHeaders {
		req.Header[key] = values
	}
	if bucket != "" {
		req.Header.Set(BucketHeader, bucket)
		req.Header.Set(FormatHeader, format)
	}
	transport := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	response, err := transport.Do(req)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return response.StatusCode, &StatusError{Status: response.StatusCode, Message: "authenticated request rejected"}
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, 4097))
	if err != nil {
		return response.StatusCode, err
	}
	if len(data) > 4096 || json.Unmarshal(data, result) != nil {
		return response.StatusCode, ErrProtocol
	}
	return response.StatusCode, nil
}

// CreatePrefixBucket creates a fresh standard-placement bucket using only the
// authenticated account's create permission. It does not bind a client format;
// DialBucket binds the source format after successful creation. On request
// failure the prospective ID is returned for reconciliation, not as proof of
// creation. Credentials are
// used for this request only and are never returned or persisted.
func CreatePrefixBucket(ctx context.Context, endpoint, username, password, name string) (BucketID, error) {
	bucket := BucketID(NewRequestID())
	return bucket, CreatePrefixBucketWithID(ctx, endpoint, username, password, name, bucket)
}

// CreatePrefixBucketWithID uses a caller-chosen ID so interrupted provisioning
// can reconcile the exact bucket before retrying or cleaning it up.
func CreatePrefixBucketWithID(ctx context.Context, endpoint, username, password, name string, bucket BucketID) error {
	return createPrefixBucket(ctx, endpoint, username, password, name, bucket, false)
}

// CreateEncryptedPrefixBucket creates the bucket and its owner's sealed grant
// atomically. As with CreatePrefixBucket, reconcile uncertain outcomes by ID.
func CreateEncryptedPrefixBucket(ctx context.Context, endpoint, username, password, name string) (BucketID, error) {
	id := BucketID(NewRequestID())
	return id, createPrefixBucket(ctx, endpoint, username, password, name, id, true)
}

func createPrefixBucket(ctx context.Context, endpoint, username, password, name string, bucket BucketID, encrypted bool) error {
	e := Encoder{}
	e.U16(1)
	e.ID(ID(bucket))
	e.Text(name)
	e.ID(ID{0xff, 'S', 'T', 'Q', 'R', 'D', 'E', 'F', 'A', 'U', 'L', 'T', 1})
	e.U8(0)
	e.U64(0)
	e.Bool(true)
	e.U64(0)
	e.U32(0)
	var public string
	target, auth, err := prepareUserControl(ctx, endpoint, username, password, &public)
	if err != nil {
		return err
	}
	if encrypted {
		var key [32]byte
		defer clear(key[:])
		if _, err := rand.Read(key[:]); err != nil {
			return err
		}
		packed, err := SealForCredential(public, key[:])
		if err != nil {
			return err
		}
		e.Bool(true)
		e.Text(hex.EncodeToString(packed))
	}
	raw, err := sendUserControl(ctx, target, auth, BucketCreateInGroup, e.B, ID(bucket))
	if err != nil {
		return err
	}
	d := Decoder{B: raw}
	d.ID()
	state := d.U8()
	hasBucket := d.Bool()
	got := d.ID()
	if d.Done() != nil || state != 2 || !hasBucket || got != ID(bucket) {
		return ErrProtocol
	}
	return nil
}

func userControlRequest(ctx context.Context, endpoint, username, password string, opcode uint16, body []byte, operation ID) ([]byte, error) {
	target, auth, err := prepareUserControl(ctx, endpoint, username, password, nil)
	if err != nil {
		return nil, err
	}
	return sendUserControl(ctx, target, auth, opcode, body, operation)
}

func prepareUserControl(ctx context.Context, endpoint, username, password string, public *string) (string, http.Header, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.RawPath != "" || (u.Path != "" && u.Path != "/" && u.Path != "/api/ws") {
		return "", nil, fmt.Errorf("client: invalid control endpoint")
	}
	if u.Scheme == "ws" {
		u.Scheme = "http"
	}
	if u.Scheme != "http" {
		return "", nil, fmt.Errorf("client: unsupported control endpoint")
	}
	u.Path = "/api/message"
	headers, err := authenticationHeaders(ctx, endpoint, username, password, public)
	return u.String(), headers, err
}

func sendUserControl(ctx context.Context, target string, authHeaders http.Header, opcode uint16, body []byte, operation ID) ([]byte, error) {
	message := Message{Kind: Request, Opcode: opcode, ID: operation, Body: body}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(EncodeMessage(message)))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	for key, values := range authHeaders {
		req.Header[key] = values
	}
	// Redirecting credentials or replaying an uncertain create onto another
	// endpoint is never automatic. The caller retains outcome uncertainty.
	transport := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	response, err := transport.Do(req)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, MaxMessage+1))
	if err != nil {
		return nil, err
	}
	reply, err := DecodeMessage(data)
	if err != nil || reply.Kind != Response || reply.Opcode != opcode || reply.ID != operation {
		if response.StatusCode >= 300 {
			return nil, &StatusError{Status: response.StatusCode, Message: "control request rejected", RequestID: operation}
		}
		return nil, ErrProtocol
	}
	d := Decoder{B: reply.Body}
	status := d.V()
	headers := Decoder{B: d.Blob()}
	detail := ""
	for n := headers.Count(MaxMessage); n > 0; n-- {
		tag := headers.V()
		raw := headers.Blob()
		if tag == 3 {
			x := Decoder{B: raw}
			detail = x.Text()
			if x.Done() != nil {
				return nil, ErrProtocol
			}
		}
	}
	if d.Err != nil || headers.Done() != nil || status > 999 {
		return nil, ErrProtocol
	}
	if status >= 300 {
		return nil, &StatusError{Status: int(status), Message: detail, RequestID: operation}
	}
	return d.B, nil
}

// GetUserQuota reads an administrator-managed prefix-bucket byte budget.
// Zero is a zero-byte budget; reducing a finite cap below existing usage is
// rejected. Minus one is unlimited.
func GetUserQuota(ctx context.Context, endpoint, username, password string, user ID) (int64, error) {
	e := Encoder{}
	e.ID(user)
	raw, err := userControlRequest(ctx, endpoint, username, password, UserQuotaGet, e.B, NewRequestID())
	if err != nil {
		return 0, err
	}
	d := Decoder{B: raw}
	quota := int64(d.U64())
	if d.Done() != nil || quota < -1 {
		return 0, ErrProtocol
	}
	return quota, nil
}
func SetUserQuota(ctx context.Context, endpoint, username, password string, user ID, quota int64, operation ID) error {
	if quota < -1 || operation == (ID{}) {
		return ErrRange
	}
	e := Encoder{}
	e.ID(user)
	e.U64(uint64(quota))
	_, err := userControlRequest(ctx, endpoint, username, password, UserQuotaSet, e.B, operation)
	return err
}

// DetachBucket requests an independent bucket. The admin operation is
// asynchronous. Reuse operation after a lost response.
func DetachBucket(ctx context.Context, endpoint, username, password string, bucket BucketID, operation ID) error {
	if operation == (ID{}) || bucket == (BucketID{}) {
		return ErrRange
	}
	raw, err := userControlRequest(ctx, endpoint, username, password, BucketDetach, bucket[:], operation)
	if err != nil {
		return err
	}
	d := Decoder{B: raw}
	id, state, ok, target := d.ID(), d.U8(), d.Bool(), d.ID()
	if d.Done() != nil || id != operation || (state != 1 && state != 2) || !ok || target != ID(bucket) {
		return ErrProtocol
	}
	return nil
}

// ClonePrefixBucket links a readable source into an existing fresh prefix bucket
// owned by this account. Its inherited logical bytes consume the shared account
// budget. Source grants are not copied. Reuse operation after an uncertain reply;
// it identifies this same snapshot and must never be reused with other inputs.
// This control request does not change a bucket-bound Client's capabilities.
func ClonePrefixBucket(ctx context.Context, endpoint, username, password string, source, destination BucketID, operation ID) error {
	return cloneBucket(ctx, endpoint, username, password, source, destination, operation, "")
}

func cloneBucket(ctx context.Context, endpoint, username, password string, source, destination BucketID, operation ID, name string) error {
	if operation == (ID{}) || source == destination {
		return ErrRange
	}
	e := Encoder{}
	e.ID(ID(source))
	e.ID(ID(destination))
	if name != "" {
		e.Text(name)
	}
	raw, err := userControlRequest(ctx, endpoint, username, password, BucketClone, e.B, operation)
	if err != nil {
		return err
	}
	d := Decoder{B: raw}
	d.U64()
	return d.Done()
}

// PrefixCloneOperationID binds retries to one destination.
func PrefixCloneOperationID(destination BucketID) ID {
	hash := sha256.New()
	hash.Write([]byte("stqr-prefix-clone-v1"))
	hash.Write(destination[:])
	var id ID
	copy(id[:], hash.Sum(nil))
	return id
}

// CreatePrefixBucketCopy publishes a fresh bucket and its snapshot together.
// Retry an uncertain operation with the returned ID and the same inputs.
func CreatePrefixBucketCopy(ctx context.Context, endpoint, username, password, name string, source BucketID) (BucketID, error) {
	destination := BucketID(NewRequestID())
	return destination, CreatePrefixBucketCopyWithID(ctx, endpoint, username, password, name, source, destination)
}

func CreatePrefixBucketCopyWithID(ctx context.Context, endpoint, username, password, name string, source, destination BucketID) error {
	if name == "" || destination == (BucketID{}) {
		return ErrRange
	}
	return cloneBucket(ctx, endpoint, username, password, source, destination, PrefixCloneOperationID(destination), name)
}
