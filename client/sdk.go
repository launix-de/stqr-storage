// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
	"weak"

	"github.com/gorilla/websocket"
	"github.com/launix-de/stqr-storage/internal/frames"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/internal/tcpbuffer"
	"github.com/launix-de/stqr-storage/internal/udpwire"
	"github.com/launix-de/stqr-storage/internal/wsframe"
)

// Client is an authenticated connection to exactly one bucket. Object methods
// cannot switch buckets, administer the cluster or fetch
// cluster statistics. IDs are native 256-bit object addresses, never rehashed.
// It is safe to call methods concurrently; Close is idempotent.
type Client struct {
	udp             bool
	readTurn        bool // protected by mu
	appendAttempts  map[RequestID]encryptedAppendAttempt
	encryptionKey   [32]byte
	encrypted       bool
	securityKnown   bool
	authorization   func(context.Context, string) (http.Header, error)
	memory          *memorybudget.Pool
	durabilityError error

	durability map[ID]pendingDurability

	connectionTransports map[*objectTransport]struct{}

	subMu                        sync.Mutex
	subscriptions                map[ID]weak.Pointer[Subscription]
	subscriptionSources          map[ID]*objectTransport
	endpoint, username, password string
	format                       string
	bucket                       BucketID
	bucketSelector               string
	runtime                      ID
	mu                           sync.Mutex
	transport                    *objectTransport
	dialGate                     chan struct{}
	closed                       bool
	closeOnce                    sync.Once
	life                         context.Context
	cancel                       context.CancelFunc
	done                         chan struct{}
	routes                       PartialMap
	cluster                      ID
	routed                       map[string]*objectTransport
	routeGates                   map[string]chan struct{}
	clusterRouting               bool
	routers                      map[string]ID
	seedRoute                    string // first advertised address represented by the caller's seed URL
	departed                     map[ID]uint64
	paused                       map[ID]bool
}

// Dial establishes the bucket connection. All connection parameters, including the opaque format, are
// mandatory. ctx controls establishment; individual operations take their own
// contexts. There is no TLS or implicit HTTP redirect/credential forwarding.
func Dial(ctx context.Context, rawURL, username, password string, bucket BucketID, format string) (*Client, error) {
	if bucket == (BucketID{}) {
		return nil, errors.New("client: a nonzero bucket ID is required")
	}
	return dialBucket(ctx, rawURL, username, password, bucket, bucket.String(), format)
}

// DialWithAuthorization is for server-issued internal capabilities. User
// programs use Dial, which always signs a fresh challenge with the locally
// derived private key. The callback is invoked again for every reconnect.
func DialWithAuthorization(ctx context.Context, rawURL string, bucket BucketID, format string, authorize func(context.Context, string) (http.Header, error)) (*Client, error) {
	if bucket == (BucketID{}) || authorize == nil {
		return nil, errors.New("client: bucket and authorization callback are required")
	}
	return dialBucketWithAuthorization(ctx, rawURL, "", "", bucket, bucket.String(), format, authorize)
}

// DialBucket accepts a bucket name or hexadecimal ID. The authenticated server
// resolves it once and returns its canonical ID during upgrade. A name: prefix
// selects a literal name, including names that look like IDs. Reconnect and
// placement-owner sessions always use the canonical ID, never a mutable name.
func DialBucket(ctx context.Context, rawURL, username, password, selector, format string) (*Client, error) {
	if selector == "" || len(selector) > 260 || !utf8.ValidString(selector) || strings.ContainsFunc(selector, func(r rune) bool { return r < 32 || r == 127 }) || strings.TrimSpace(selector) != selector {
		return nil, errors.New("client: a valid bucket name or ID is required")
	}
	var id BucketID
	if raw, err := hex.DecodeString(selector); err == nil && len(raw) == 16 {
		copy(id[:], raw)
		if id == (BucketID{}) {
			return nil, errors.New("client: a nonzero bucket ID is required")
		}
	}
	return dialBucket(ctx, rawURL, username, password, id, selector, format)
}

// BucketID is the immutable bucket selected when the connection was opened.
func (c *Client) BucketID() BucketID { return c.bucket }

func dialBucket(ctx context.Context, rawURL, username, password string, bucket BucketID, selector, format string) (*Client, error) {
	return dialBucketWithAuthorization(ctx, rawURL, username, password, bucket, selector, format, nil)
}
func dialBucketWithAuthorization(ctx context.Context, rawURL, username, password string, bucket BucketID, selector, format string, authorize func(context.Context, string) (http.Header, error)) (*Client, error) {
	if e := ctx.Err(); e != nil {
		return nil, e
	}
	u, e := url.Parse(rawURL)
	if e != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || u.Scheme != "http" && u.Scheme != "ws" && u.Scheme != "udp" || u.Path != "" && u.Path != "/" && u.Path != "/api/ws" {
		return nil, errors.New("client: URL must be udp://host:port, http://host:port or ws://host:port/api/ws without embedded credentials")
	}
	if authorize == nil && (username == "" || strings.Contains(username, ":") || password == "") {
		return nil, errors.New("client: URL, username, password and a nonzero bucket ID are required")
	}
	if u.Scheme == "udp" {
		if u.Path == "/api/ws" || authorize != nil {
			return nil, ErrProtocol
		}
		u.Path = ""
	} else {
		u.Scheme = "ws"
		u.Path = "/api/ws"
	}
	life, cancel := context.WithCancel(context.Background())
	if format == "" || len(format) > 255 || strings.ContainsFunc(format, func(r rune) bool { return r < 32 || r == 127 }) || !utf8.ValidString(format) || strings.TrimSpace(format) != format {
		cancel()
		return nil, errors.New("client: a nonempty bucket format is required")
	}
	c := &Client{udp: u.Scheme == "udp", memory: contextMemory(ctx), endpoint: u.String(), username: username, password: password, authorization: authorize, bucket: bucket, bucketSelector: selector, format: format, done: make(chan struct{}), dialGate: make(chan struct{}, 1), life: life, cancel: cancel}
	t, e := c.connect(ctx)
	if e != nil {
		cancel()
		return nil, e
	}
	c.transport = t
	return c, nil
}
func (c *Client) connect(ctx context.Context) (*objectTransport, error) {
	return c.connectEndpoint(ctx, c.endpoint)
}

// Amortize masking and socket writes for large requests without retaining
// a large write buffer on every idle owner connection.
var objectWriteBuffers sync.Pool

func (c *Client) connectEndpoint(ctx context.Context, endpoint string) (*objectTransport, error) {
	for backoff := 50 * time.Millisecond; ; backoff = min(backoff*2, time.Second) {
		t, err := c.connectEndpointOnce(ctx, endpoint)
		var status *StatusError
		if !errors.As(err, &status) || status.Status != 503 {
			return t, err
		}
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, fmt.Errorf("%w: last server response: %s", ctx.Err(), status.Message)
		case <-c.done:
			timer.Stop()
			return nil, ErrClosed
		case <-timer.C:
		}
	}
}
func (c *Client) connectEndpointOnce(ctx context.Context, endpoint string) (*objectTransport, error) {
	merged, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.life, cancel)
	defer stop()
	defer cancel()
	ctx = merged
	headers := http.Header{}
	if c.bucket == (BucketID{}) {
		headers.Set(BucketHeader, c.bucketSelector)
	} else {
		headers.Set(BucketHeader, c.bucket.String())
	}
	headers.Set(FormatHeader, c.format)
	var conn frames.Conn
	var canonical []string
	if c.udp {
		u, err := url.Parse(endpoint)
		if err != nil {
			return nil, err
		}
		login := udpwire.Login{User: c.username, Bucket: headers.Get(BucketHeader), Format: c.format}
		reserve := func(n uint64) (*memorybudget.Credit, bool) { return receiveMemory.TryReserve(nil, n) }
		ch, w, err := udpwire.Dial(ctx, u.Host, login, reserve, func(challenge udpwire.Challenge) (string, error) {
			h, e := signChallenge(c.username, c.password, nil, challenge)
			return h.Get("Authorization"), e
		})
		if err != nil {
			if w.Status >= 400 {
				return nil, &StatusError{Status: w.Status, Message: w.Error}
			}
			return nil, err
		}
		conn = ch
		canonical = []string{w.Bucket}
	} else {
		var authHeaders http.Header
		var err error
		if c.authorization != nil {
			authHeaders, err = c.authorization(ctx, endpoint)
		} else {
			authHeaders, err = AuthenticationHeaders(ctx, endpoint, c.username, c.password)
		}
		if err != nil {
			return nil, err
		}
		for key, values := range authHeaders {
			headers[key] = values
		}
		dialer := websocket.Dialer{
			Subprotocols:    []string{"stqr.v3"},
			WriteBufferSize: 64 << 10,
			WriteBufferPool: &objectWriteBuffers,
		}
		var stopSocket func() bool
		defer func() {
			if stopSocket != nil {
				stopSocket()
			}
		}()
		// Cancel an HTTP upgrade waiting for response headers as well as TCP dial.
		// Stop this hook before ownership passes to the long-lived transport.
		dialer.NetDialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			conn, e := tcpbuffer.DialContext(ctx, network, address)
			if e == nil {
				if strings.HasPrefix(endpoint, "ws://") {
					conn = &wsframe.Conn{Conn: conn}
				}
				stopSocket = context.AfterFunc(ctx, func() { conn.Close() })
			}
			return conn, e
		}
		wsConn, response, e := dialer.DialContext(ctx, endpoint, headers)
		if e != nil {
			// Cancellation closes a pending upgrade socket. Its read may report the
			// resulting network close before DialContext returns the context cause.
			if err := ctx.Err(); err != nil {
				if response != nil && response.Body != nil {
					response.Body.Close()
				}
				return nil, err
			}
			if response != nil {
				detail, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
				response.Body.Close()
				message := "connection rejected"
				var rejection struct {
					Error string `json:"error"`
				}
				if json.Unmarshal(detail, &rejection) == nil && rejection.Error != "" {
					message = rejection.Error
				}
				return nil, &StatusError{Status: response.StatusCode, Message: message}
			}
			return nil, e
		}
		if wsConn.Subprotocol() != "stqr.v3" {
			wsConn.Close()
			return nil, ErrProtocol
		}
		canonical = response.Header.Values(BucketHeader)
		conn = wsConn
	}
	// A named connection must learn its canonical ID before any wire request.
	if values := canonical; len(values) > 0 {
		raw, err := hex.DecodeString(values[0])
		var id BucketID
		copy(id[:], raw)
		if err != nil || len(values) != 1 || len(raw) != 16 || id == (BucketID{}) || c.bucket != (BucketID{}) && c.bucket != id {
			conn.Close()
			return nil, ErrProtocol
		}
		if c.bucket == (BucketID{}) {
			c.bucket = id
		}
	}
	if c.bucket == (BucketID{}) {
		conn.Close()
		return nil, ErrProtocol
	}
	t := newObjectTransport(conn, c, func(m Message) error { return c.learnGoAway(endpoint, m) })
	hello := Encoder{}
	hello.U16(WireVersion)
	hello.U16(WireVersion)
	hello.U64(CapabilityDurability | CapabilityConnectionSync | CapabilityAcceptedStreams | CapabilityEncryptedBuckets)
	hello.Text("stqr-go")
	r, e := t.roundTrip(ctx, Message{Kind: Request, Opcode: Hello, ID: NewRequestID(), Body: hello.B}, false, nil)
	if e == nil {
		d := Decoder{B: r.result}
		version := d.U16()
		capabilities := d.U64()
		t.capabilities = capabilities
		t.endpoint = endpoint
		t.node = d.ID()
		cluster := d.ID()
		membership := d.U64()
		d.U64()
		if d.Done() != nil || version != WireVersion {
			e = ErrProtocol
		}
		c.mu.Lock()
		if capabilities&CapabilityClusterControl != 0 {
			c.clusterRouting = true
		}
		if c.cluster != (ID{}) && c.cluster != cluster {
			e = ErrProtocol
		} else {
			c.cluster = cluster
		}
		if e == nil {
			if c.routers == nil {
				c.routers = make(map[string]ID)
			}
			c.routers[endpoint] = t.node
			delete(c.paused, t.node)
			if membership > c.departed[t.node] {
				delete(c.departed, t.node)
			}
		}
		c.mu.Unlock()
	}
	r.close()
	if e == nil {
		e = ctx.Err()
	}
	if e != nil {
		t.fail(e)
		t.workers.Wait()
		return nil, e
	}
	if e = c.probeBucketSecurity(ctx, t); e != nil {
		t.fail(e)
		t.workers.Wait()
		return nil, e
	}
	return t, nil
}
func (c *Client) Close() error {
	if c == nil {
		return nil
	}
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.mu.Unlock()
		if c.cancel != nil {
			c.cancel()
		}
		if c.done != nil {
			close(c.done)
		}
		c.mu.Lock()
		c.closed = true
		t := c.transport
		var routed []*objectTransport
		for _, transport := range c.routed {
			routed = append(routed, transport)
		}
		for old := range c.connectionTransports {
			routed = append(routed, old)
		}
		// Closing discards volatile durability tracking; it is never an implicit Sync.
		c.connectionTransports = nil
		c.durability = nil
		c.mu.Unlock()
		if t != nil {
			t.fail(ErrClosed)
			t.workers.Wait()
			t.forgetConnectionWrites()
		}
		for _, transport := range routed {
			transport.fail(ErrClosed)
			transport.workers.Wait()
			transport.forgetConnectionWrites()
		}
		c.mu.Lock()
		c.appendAttempts = nil
		c.mu.Unlock()
	})
	return nil
}
func (c *Client) activeTransport() (*objectTransport, error) {
	if c == nil {
		return nil, ErrClosed
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.done == nil {
		return nil, ErrClosed
	}
	select {
	case <-c.done:
		return nil, ErrClosed
	default:
	}
	if c.transport != nil {
		select {
		case <-c.transport.done:
		default:
			return c.transport, nil
		}
	}
	return nil, nil
}
func (c *Client) connection(ctx context.Context) (*objectTransport, error) {
	if t, e := c.activeTransport(); t != nil || e != nil {
		return t, e
	}
	// A caller must be able to cancel while another caller is reconnecting. Never
	// hold the state mutex across dial/HELLO; the gate is context-aware.
	select {
	case c.dialGate <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.done:
		return nil, ErrClosed
	}
	defer func() { <-c.dialGate }()
	if t, e := c.activeTransport(); t != nil || e != nil {
		return t, e
	}
	t, e := c.connect(ctx)
	if e != nil {
		return nil, e
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		t.fail(ErrClosed)
		t.workers.Wait()
		return nil, ErrClosed
	}
	select {
	case <-c.done:
		c.mu.Unlock()
		t.fail(ErrClosed)
		t.workers.Wait()
		return nil, ErrClosed
	default:
	}
	c.transport = t
	c.mu.Unlock()
	return t, nil
}
func (c *Client) ready(ctx context.Context) error {
	if e := ctx.Err(); e != nil {
		return e
	}
	if c == nil {
		return ErrClosed
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed || c.done == nil {
		return ErrClosed
	}
	select {
	case <-c.done:
		return ErrClosed
	default:
	}
	return nil
}
func (c *Client) do(ctx context.Context, opcode uint16, body []byte, id RequestID, mutation bool, upload uploadFunc) (wireReply, error) {
	// Keep the immutable suffix out of every
	// per-attempt routing patch and accepted-write envelope.
	if mutation && len(body) > 80 && (opcode >= objectPut && opcode <= objectDelete || opcode == objectCAS) {
		return c.doPayload(ctx, opcode, body[:80:80], body[80:], nil, id, mutation, upload)
	}
	return c.doPayload(ctx, opcode, body, nil, nil, id, mutation, upload)
}
func (c *Client) doPayload(ctx context.Context, opcode uint16, body, payload []byte, tail *casSuffix, id RequestID, mutation bool, upload uploadFunc) (wireReply, error) {
	if e := c.ready(ctx); e != nil {
		return wireReply{}, e
	}
	if id == (RequestID{}) {
		id = NewRequestID()
	}
	m := Message{Kind: Request, Opcode: opcode, ID: id, Body: body}
	backoff := time.Millisecond
	routes := &c.routes
	redirects, temporary := 0, 0
	var lastServerResponse string
	deadlineError := func() error {
		err := ctx.Err()
		if lastServerResponse != "" {
			return fmt.Errorf("%w: last server response: %s", err, lastServerResponse)
		}
		return err
	}
	for {
		var t *objectTransport
		var e error
		var routeNode ID
		if objectMessage(m) {
			e = c.ensureRoute(ctx, m)
		}
		if e == nil {
			endpoint, node, routeErr := c.routeVia(&m, routes)
			routes = &c.routes
			routeNode = node
			if routeErr != nil {
				return wireReply{}, routeErr
			}
			t, e = c.connectionFor(ctx, endpoint, node)
		}
		if e == nil {
			if (m.Opcode == ObjectSubscribe || m.Opcode == ObjectInvalidate) && len(m.Body) >= 96 {
				var subscription ID
				copy(subscription[:], m.Body[80:96])
				if err := c.bindSubscriptionTransport(subscription, t); err != nil {
					return wireReply{}, err
				}
			}
			outgoing, referenceAccepted, err := outgoingMutation(ctx, t, m, mutation, upload)
			if err != nil {
				return wireReply{}, err
			}
			r, er := t.roundTripParts(ctx, outgoing, payload, tail, mutation || referenceAccepted, upload)
			if er == nil {
				if b := r.headers[DurabilityHeader]; len(b) > 0 {
					if err := c.observeDurability(t, b); err != nil {
						r.close()
						return wireReply{}, err
					}
				}
				return r, nil
			}
			e = er
			// A local reply-admission failure can happen after publication.
			// Preserve its request identity before classifying the wrapped
			// budget error as ordinary pre-dispatch backpressure.
			var receive *incomingTransferError
			if errors.As(e, &receive) {
				return wireReply{}, receive.outcome(id, mutation)
			}
			if !mutation {
				if partial := partialStreamError(ctx, e); partial != nil {
					return wireReply{}, partial
				}
				if websocket.IsCloseError(e, websocket.ClosePolicyViolation) {
					return wireReply{}, ErrUnauthorized
				}
			}
			var status *StatusError
			if errors.As(e, &status) && (status.Status == 301 || status.Status == 302) {
				redirects++
				if status.Status == 301 {
					temporary = 0
				} else {
					temporary++
				}
				if redirects > 16 || temporary > 2 || mutation && temporary > 1 {
					return wireReply{}, &StatusError{Status: 503, RequestID: id, Message: "owner routing did not converge"}
				}
				routes, e = c.learnRedirect(m, status)
				if e != nil {
					return wireReply{}, e
				}
				continue
			}
			if errors.As(e, &status) && status.Status != 503 || errors.Is(e, ErrWouldBlock) || errors.Is(e, ErrProtocol) {
				return wireReply{}, e
			}
			if status != nil && status.Status == 503 {
				lastServerResponse = status.Message
			}
		}
		if ctx.Err() != nil {
			if mutation {
				return wireReply{}, &UnknownOutcomeError{RequestID: id, Cause: deadlineError()}
			}
			return wireReply{}, deadlineError()
		}
		if errors.Is(e, ErrClosed) {
			select {
			case <-c.done:
				return wireReply{}, ErrClosed
			default:
			}
		}
		var receive *incomingTransferError
		if errors.As(e, &receive) {
			return wireReply{}, receive.outcome(id, mutation)
		}
		var local *uploadError
		if errors.As(e, &local) {
			if mutation {
				return wireReply{}, &UnknownOutcomeError{RequestID: id, Cause: local.Cause}
			}
			return wireReply{}, local.Cause
		}
		var status *StatusError
		if errors.As(e, &status) && status.Status != 503 {
			return wireReply{}, e
		}
		var network net.Error
		var closed *websocket.CloseError
		if !(status != nil && status.Status == 503) && !errors.As(e, &network) && !errors.As(e, &closed) && !errors.Is(e, io.EOF) && !errors.Is(e, ErrClosed) && !errors.Is(e, websocket.ErrCloseSent) {
			return wireReply{}, e
		}
		// A live owner can be busy for just one metadata publication.
		// Keep the longer reconnect delay for an actual transport loss.
		if status == nil {
			backoff = max(backoff, 100*time.Millisecond)
		}
		// A busy key is not a failed connection. In particular a transient
		// 503 must not disable subscriptions to every object on this node.
		if objectMessage(m) && status == nil {
			c.mu.Lock()
			if c.paused == nil {
				c.paused = make(map[ID]bool)
			}
			c.paused[routeNode] = true
			var object ObjectID
			copy(object[:], m.Body[16:48])
			c.routes.ForgetObject(c.bucket, object)
			c.mu.Unlock()
		}
		// A broken transport is not a failed node or a failed mutation. Reconnect
		// and resend identical logical input under the same persistent request ID.
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			if mutation {
				return wireReply{}, &UnknownOutcomeError{RequestID: id, Cause: deadlineError()}
			}
			return wireReply{}, deadlineError()
		case <-c.done:
			timer.Stop()
			return wireReply{}, ErrClosed
		case <-timer.C:
		}
		// A retry after transport loss or a busy owner starts at the cached
		// route again. Only consecutive redirects form a routing chain.
		// Keep the original request ID even if NEW lost its reply.
		redirects, temporary = 0, 0
		backoff = min(3*time.Second, backoff*2)
	}
}

// A durability fence is idempotent, but a failed mutation is not a fence.
// Keep unknown outcomes and terminal protocol/status failures outside retries.
func terminalFenceError(err error) bool {
	var unknown *UnknownOutcomeError
	if errors.As(err, &unknown) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, ErrProtocol) || errors.Is(err, ErrWouldBlock) || errors.Is(err, ErrGone) || errors.Is(err, ErrFull) {
		return true
	}
	var status *StatusError
	return errors.As(err, &status) && status.Status != 503
}
func retryableFenceError(err error) bool {
	if terminalFenceError(err) {
		return false
	}
	var status *StatusError
	if errors.As(err, &status) {
		return status.Status == 503
	}

	var network net.Error
	var closed *websocket.CloseError
	return errors.As(err, &network) || errors.As(err, &closed) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, ErrClosed) || errors.Is(err, websocket.ErrCloseSent)
}
func waitFenceRetry(ctx context.Context, done <-chan struct{}, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return ErrClosed
	case <-timer.C:
		return nil
	}
}

// StatusError retains the original protocol status and optional follow headers.
// Redirects carry validated bucket-specific map segments; authenticated
// destinations are selected independently for each learned range.
type StatusError struct {
	Status    int
	Message   string
	RequestID RequestID
	Headers   map[uint64][]byte
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("client: status %d: %s", e.Status, e.Message)
}
func (e *StatusError) Is(target error) bool {
	switch e.Status {
	case 404:
		return target == ErrNotFound
	case 410:
		return target == ErrGone
	case 412:
		return target == ErrPrecondition
	case 507:
		return target == ErrFull
	case 501:
		return target == ErrNotImplemented
	case 401, 403:
		return target == ErrUnauthorized
	case 301, 302:
		return target == ErrRedirect
	}
	return false
}

// UnknownOutcomeError means cancellation/disconnection cannot prove a mutation
// absent. Retry with RequestID unchanged; never manufacture a new logical write.
type UnknownOutcomeError struct {
	RequestID RequestID
	Cause     error
}

func (e *UnknownOutcomeError) Error() string {
	return fmt.Sprintf("client: outcome unknown for %s: %v", e.RequestID, e.Cause)
}
func (e *UnknownOutcomeError) Unwrap() error { return e.Cause }

// acceptObjectInfo learns the single-node bucket runtime after its first reply.
// A learned RAM identity must survive reconnects so a pre-reset retry cannot be
// replayed as a new mutation. Multinode will bind this to learned range entries.
func (c *Client) acceptObjectInfo(info ObjectInfo) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.clusterRouting {
		return nil
	} // each request is bound to its range runtime
	if c.runtime != (ID{}) && c.runtime != info.RuntimeID {
		return ErrGone
	}
	if info.RuntimeID != (ID{}) {
		c.runtime = info.RuntimeID
	}
	return nil
}

func transportAlive(t *objectTransport) bool {
	select {
	case <-t.done:
		return false
	default:
		return true
	}
}
