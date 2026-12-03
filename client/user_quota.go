// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
)

type SelfHome struct {
	ID     ID
	Name   string
	Quota  int64
	Bucket BucketID
	Exists bool
}

// GetSelfHome returns only this authenticated account's identity and owned
// home. The server rejects disabled quotas and foreign same-name buckets.
func GetSelfHome(ctx context.Context, endpoint, username, password string) (SelfHome, error) {
	raw, err := userControlRequest(ctx, endpoint, username, password, UserSelfGet, nil, NewRequestID())
	if err != nil {
		return SelfHome{}, err
	}
	d := Decoder{B: raw}
	info := SelfHome{ID: d.ID(), Name: d.Text(), Quota: int64(d.U64()), Exists: d.Bool()}
	if info.Exists {
		info.Bucket = BucketID(d.ID())
	}
	if d.Done() != nil || info.Name != username || info.Quota == 0 || info.Quota < -1 || info.ID == (ID{}) || info.Exists && info.Bucket == (BucketID{}) {
		return SelfHome{}, ErrProtocol
	}
	return info, nil
}

// CreatePrefixBucket creates a fresh standard-placement bucket using only the
// authenticated account's create permission. It does not bind a client format;
// DialBucket binds the source format after successful creation. On request
// failure the prospective ID is returned for reconciliation, not as proof of
// creation. Credentials are
// used for this request only and are never returned or persisted.
func CreatePrefixBucket(ctx context.Context, endpoint, username, password, name string) (BucketID, error) {
	bucket := BucketID(NewRequestID())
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
	raw, err := userControlRequest(ctx, endpoint, username, password, BucketCreateInGroup, e.B, NewRequestID())
	if err != nil {
		return bucket, err
	}
	d := Decoder{B: raw}
	d.ID()
	state := d.U8()
	hasBucket := d.Bool()
	got := d.ID()
	if d.Done() != nil || state != 2 || !hasBucket || got != ID(bucket) {
		return bucket, ErrProtocol
	}
	return bucket, nil
}

func userControlRequest(ctx context.Context, endpoint, username, password string, opcode uint16, body []byte, operation ID) ([]byte, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.RawPath != "" || (u.Path != "" && u.Path != "/" && u.Path != "/api/ws") {
		return nil, fmt.Errorf("client: invalid control endpoint")
	}
	if u.Scheme == "ws" {
		u.Scheme = "http"
	}
	if u.Scheme != "http" {
		return nil, fmt.Errorf("client: unsupported control endpoint")
	}
	u.Path = "/api/message"
	message := Message{Kind: Request, Opcode: opcode, ID: operation, Body: body}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(EncodeMessage(message)))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.SetBasicAuth(username, password)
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

// ClonePrefixBucket links a readable source into an existing fresh prefix bucket
// owned by this account. Its inherited logical bytes consume the shared account
// budget. Source grants are not copied. Reuse operation after an uncertain reply;
// it identifies this same snapshot and must never be reused with other inputs.
// This control request does not change a bucket-bound Client's capabilities.
func ClonePrefixBucket(ctx context.Context, endpoint, username, password string, source, destination BucketID, operation ID) error {
	if operation == (ID{}) || source == destination {
		return ErrRange
	}
	e := Encoder{}
	e.ID(ID(source))
	e.ID(ID(destination))
	raw, err := userControlRequest(ctx, endpoint, username, password, BucketClone, e.B, operation)
	if err != nil {
		return err
	}
	d := Decoder{B: raw}
	d.U64()
	return d.Done()
}

// CreatePrefixBucketCopy creates name and links a COW snapshot from source.
// On failure destination is returned for reconciliation and may be absent/empty;
// creation and cloning are two explicit operations, not a cross-request atomic
// transaction. Retry only ClonePrefixBucket with operation=ID(destination).
func CreatePrefixBucketCopy(ctx context.Context, endpoint, username, password, name string, source BucketID) (BucketID, error) {
	destination, err := CreatePrefixBucket(ctx, endpoint, username, password, name)
	if err != nil {
		return destination, err
	}
	return destination, ClonePrefixBucket(ctx, endpoint, username, password, source, destination, ID(destination))
}
