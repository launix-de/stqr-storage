// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"fmt"
	"strings"
	"sync"

	"github.com/launix-de/stqr-storage/client"
	"github.com/launix-de/stqr-storage/internal/memorybudget"
	"github.com/launix-de/stqr-storage/volume"
)

// Connection fences describe progress, not transactions or object versions.
// Admission is performed by the socket receiver before starting any worker.
// A fence retains the preceding in-flight jobs and their final touched-volume
// generations. Later messages cannot overtake that cut or extend its lifetime.
// The server interprets no client format and contacts no other node for a fence.
const maxConnectionFailures = 256
const maxConnectionFailureDetail = 1024

type connectionWork struct {
	replyMemory bufferedReplyMemory
	session     *wsSession
	inputKey    transportMessageKey
	sequence    uint64
	opcode      uint16
	done        chan struct{}
	touches     map[*volume.Volume]uint64 // session.fenceMu, immutable after done
	headerReady chan struct{}
	headerOnce  sync.Once
	failure     *connectionFailure
	budgeted    bool // receiver reserved budget bytes in requestBudget
	budget      int
	fenceRefs   int
}
type connectionFailure struct {
	sequence uint64
	id       client.ID
	opcode   uint16
	status   int
	detail   string
	memory   *connectionFailureMemory
}
type connectionFailureMemory struct {
	credit *memorybudget.Credit
	refs   int
}

func (m *connectionFailureMemory) release() {
	if m != nil {
		m.refs--
		if m.refs == 0 {
			m.credit.Release()
		}
	}
}

type connectionFence struct {
	memory   *memorybudget.Credit
	cut      uint64
	prior    []*connectionWork
	failures []connectionFailure
	touches  map[*volume.Volume]uint64
}
type connectionWorkKey struct{}

func (ws *wsSession) admitConnectionMessage(m client.Message) bool {
	// Subscription controls release only connection-local RAM. They have no
	// storage work or terminal reply; native clients may repeat the zero ID.
	if isObjectSubscriptionControl(m.Opcode) {
		return true
	}
	ws.fenceMu.Lock()
	defer ws.fenceMu.Unlock()
	if ws.connectionJobs == nil {
		ws.connectionJobs = map[client.ID]*connectionWork{}
	}
	if ws.connectionTouches == nil {
		ws.connectionTouches = map[*volume.Volume]uint64{}
	}
	if ws.connectionFences == nil {
		ws.connectionFences = map[client.ID]*connectionFence{}
	}
	if ws.uploadTails == nil {
		ws.uploadTails = map[client.ID]chan struct{}{}
	}
	if _, exists := ws.connectionJobs[m.ID]; exists {
		return false
	}
	if _, exists := ws.connectionFences[m.ID]; exists {
		return false
	}
	if m.Opcode == client.ConnectionSync {
		if len(ws.connectionFences) >= maxPendingConnectionFences {
			return false
		}
		credit, ok := ws.reserveControlMemory(uint64(len(ws.connectionJobs))*1024 + uint64(len(ws.connectionTouches))*160 + uint64(len(ws.connectionFailures))*128 + 256)
		if !ok {
			return false
		}
		f := &connectionFence{memory: credit, cut: ws.connectionSequence, touches: map[*volume.Volume]uint64{}}
		for v, g := range ws.connectionTouches {
			f.touches[v] = g
		}
		f.failures = append(f.failures, ws.connectionFailures...)
		for _, failure := range f.failures {
			if failure.memory != nil {
				failure.memory.refs++
			}
		}
		for _, job := range ws.connectionJobs {
			job.fenceRefs++
			f.prior = append(f.prior, job)
		}
		ws.connectionFences[m.ID] = f
		return true
	}
	ws.connectionSequence++
	ws.connectionJobs[m.ID] = &connectionWork{session: ws, inputKey: messageMemoryKey(m), sequence: ws.connectionSequence, opcode: m.Opcode, done: make(chan struct{}), headerReady: make(chan struct{}), touches: map[*volume.Volume]uint64{}}
	return true
}
func (ws *wsSession) connectionContext(ctx context.Context, id client.ID) context.Context {
	ws.fenceMu.Lock()
	job := ws.connectionJobs[id]
	ws.fenceMu.Unlock()
	if job != nil {
		return context.WithValue(ctx, connectionWorkKey{}, job)
	}
	return ctx
}
func connectionWorkFrom(ctx context.Context) *connectionWork {
	job, _ := ctx.Value(connectionWorkKey{}).(*connectionWork)
	return job
}
func connectionFenced(ctx context.Context) bool {
	job := connectionWorkFrom(ctx)
	return job != nil && job.session.connectionFenceCap.Load()
}
func touchConnectionVolume(ctx context.Context, v *volume.Volume, g uint64) {
	job := connectionWorkFrom(ctx)
	if job == nil || !job.session.connectionFenceCap.Load() {
		return
	}
	ws := job.session
	ws.fenceMu.Lock()
	defer ws.fenceMu.Unlock()
	if !ws.touchConnectionVolumeLocked(v, g) {
		return
	}
	job.touches[v] = max(job.touches[v], g)
}
func (ws *wsSession) connectionHeaderReady(id client.ID) {
	ws.fenceMu.Lock()
	job := ws.connectionJobs[id]
	ws.fenceMu.Unlock()
	if job != nil {
		job.headerOnce.Do(func() { close(job.headerReady) })
	}
}
func (ws *wsSession) completeConnectionMessage(m client.Message, status int, body []byte) {
	ws.completeConnectionMessageBeforeReply(m, status, body, nil)
}

// A visible terminal response permits immediate request-ID reuse. Retire the
// exact ledger entry before exposing that response, but keep input and reply
// credits alive until the sender has copied their bytes into its paid wire.
// Detached ownership also prevents old cleanup from releasing a reused ID's
// newly admitted input. No fence mutex is held during the send callback.
func (ws *wsSession) completeConnectionMessageBeforeReply(m client.Message, status int, body []byte, reply func()) {
	if release := ws.detachInputMemory(m); release != nil {
		defer release()
	}
	var completed *connectionWork
	var releaseHeader func()
	func() {
		if isObjectSubscriptionControl(m.Opcode) {
			return
		}
		ws.fenceMu.Lock()
		defer ws.fenceMu.Unlock()
		if m.Opcode == client.ConnectionSync {
			if f := ws.connectionFences[m.ID]; f != nil {
				ws.releaseConnectionFenceMemory(f)
			}
			delete(ws.connectionFences, m.ID)
			return
		}
		job := ws.connectionJobs[m.ID]
		if job == nil {
			return
		}
		completed = job
		releaseHeader = ws.detachInputMemoryKey(job.inputKey)
		job.inputKey = transportMessageKey{} // fences retain only job metadata, never parser backing
		if m.Kind == client.FireAndForget && ws.connectionFenceCap.Load() && status >= 300 {
			detail := "asynchronous object request failed"
			d := client.Decoder{B: body}
			d.V()
			headers := client.Decoder{B: d.Blob()}
			count := headers.V()
			for i := uint64(0); i < count && headers.Err == nil; i++ {
				tag := headers.V()
				data := headers.Blob()
				if tag == 3 {
					text := client.Decoder{B: data}
					if value := text.Text(); text.Done() == nil {
						detail = value
					}
				}
			}
			if len(detail) > maxConnectionFailureDetail {
				detail = detail[:maxConnectionFailureDetail]
			}
			credit, ok := ws.reserveControlMemory(uint64(len(detail)) + 128)
			failure := connectionFailure{sequence: job.sequence, id: m.ID, opcode: m.Opcode, status: status}
			if !ok {
				ws.close()
			} else {
				failure.detail = strings.Clone(detail)
				failure.memory = &connectionFailureMemory{credit: credit, refs: 1 + job.fenceRefs}
				job.failure = &failure
			}
			if len(ws.connectionFailures) >= maxConnectionFailures {
				// Never forget a covering error to make room. Disconnect makes the
				// unfinished prefix uncertain to clients; no successful fence follows.
				ws.close()
				failure.memory.release() // no global ledger ownership; prior fences retain theirs
			} else if failure.memory != nil {
				ws.connectionFailures = append(ws.connectionFailures, failure)
			}
		}
		delete(ws.connectionJobs, m.ID)
		job.headerOnce.Do(func() { close(job.headerReady) })
		close(job.done)
		if job.budgeted {
			ws.requestBudget.release(job.budget)
		}
	}()
	if completed != nil {
		defer completed.replyMemory.close()
	}
	if releaseHeader != nil {
		defer releaseHeader()
	}
	if reply != nil {
		reply()
	}
}

// Called in receiver order for upload frames. The predecessor is only the
// preceding frame of this transfer, never another object's request. It protects
// streaming offset/hash validation; file I/O occurs in the frame's goroutine.
func (ws *wsSession) connectionUploadFrame(id client.ID) (<-chan struct{}, chan struct{}) {
	ws.fenceMu.Lock()
	defer ws.fenceMu.Unlock()
	if ws.uploadTails == nil {
		ws.uploadTails = make(map[client.ID]chan struct{})
	}
	previous := ws.uploadTails[id]
	if previous == nil {
		if job := ws.connectionJobs[id]; job != nil {
			previous = job.headerReady
		}
	}
	done := make(chan struct{})
	ws.uploadTails[id] = done
	return previous, done
}
func (ws *wsSession) finishConnectionUploadFrames(id client.ID, tail chan struct{}) {
	close(tail)
	ws.fenceMu.Lock()
	if ws.uploadTails[id] == tail {
		delete(ws.uploadTails, id)
	}
	ws.fenceMu.Unlock()
}
func (ws *wsSession) executeConnectionSync(ctx context.Context, m client.Message) ([]byte, int) {
	if !ws.connectionFenceCap.Load() {
		return client.ResponseBody(501, nil, "connection sync capability was not negotiated"), 501
	}
	if len(m.Body) != 0 {
		return client.ResponseBody(400, nil, "connection sync body must be empty"), 400
	}
	ws.fenceMu.Lock()
	f := ws.connectionFences[m.ID]
	ws.fenceMu.Unlock()
	if f == nil {
		return client.ResponseBody(412, nil, "connection fence was not admitted"), 412
	}
	failures := append([]connectionFailure(nil), f.failures...)
	touches := make(map[*volume.Volume]uint64, len(f.touches))
	for v, g := range f.touches {
		touches[v] = g
	}
	for _, job := range f.prior {
		select {
		case <-job.done:
		case <-ctx.Done():
			return client.ResponseBody(499, nil, ctx.Err().Error()), 499
		}
		for v, g := range job.touches {
			touches[v] = max(touches[v], g)
		}
		if job.failure != nil {
			failures = append(failures, *job.failure)
		}
	}
	// Every volume may already have been checkpointed by another socket or an
	// explicitly durable operation. CheckpointThrough then returns without I/O.
	var wait sync.WaitGroup
	errors := make(chan error, len(touches))
	for v, g := range touches {
		wait.Add(1)
		go func(v *volume.Volume, g uint64) {
			defer wait.Done()
			if err := v.CheckpointThrough(g); err != nil {
				errors <- err
			}
		}(v, g)
	}
	wait.Wait()
	close(errors)
	for err := range errors {
		status := objectStatus(err)
		return client.ResponseBody(status, nil, err.Error()), status
	}
	// Remove only generations actually covered. Writes after the captured cut
	// remain for the next fence; they never delay this ACK indefinitely.
	ws.fenceMu.Lock()
	for v, g := range touches {
		if current := ws.connectionTouches[v]; current <= g {
			delete(ws.connectionTouches, v)
			if credit := ws.connectionTouchCredits[v]; credit != nil {
				credit.Release()
				delete(ws.connectionTouchCredits, v)
			}
		}
	}
	var first *connectionFailure
	for i := range failures {
		failure := failures[i]
		if first == nil || failure.sequence < first.sequence {
			copy := failure
			first = &copy
		}
	}
	retained := ws.connectionFailures[:0]
	for i := range ws.connectionFailures {
		failure := ws.connectionFailures[i]
		if failure.sequence > f.cut {
			retained = append(retained, failure)
		} else {
			failure.memory.release()
		}
	}
	ws.connectionFailures = retained
	ws.fenceMu.Unlock()
	if first != nil {
		return client.ResponseBody(first.status, nil, fmt.Sprintf("request %s opcode %04x: %s", first.id.String(), first.opcode, first.detail)), first.status
	}
	e := client.Encoder{}
	e.ID(ws.server.writeMarkEpoch())
	e.U64(f.cut)
	return client.ResponseBody(200, e.B, ""), 200
}

// Unsolicited subscription updates can introduce a read dependency without a
// pending request. Track only the exact publishing local volume, not all volumes
// written by unrelated users of that bucket.
func (ws *wsSession) observeConnectionVolume(v *volume.Volume, g uint64) {
	if !ws.connectionFenceCap.Load() {
		return
	}
	ws.fenceMu.Lock()
	defer ws.fenceMu.Unlock()
	ws.touchConnectionVolumeLocked(v, g)
}

// The sole receiver establishes transfer order before enqueueing. In particular,
// an admission refusal must not overtake an earlier frame still in the mailbox.
type uploadFrameOrder struct {
	previous <-chan struct{}
	finished chan struct{}
}

func (ws *wsSession) markUploadFrame(m client.Message, parent client.ID) {
	previous, finished := ws.connectionUploadFrame(parent)
	ws.fenceMu.Lock()
	defer ws.fenceMu.Unlock()
	if ws.uploadOrder == nil {
		ws.uploadOrder = make(map[transportMessageKey]uploadFrameOrder)
	}
	ws.uploadOrder[messageMemoryKey(m)] = uploadFrameOrder{previous, finished}
}
func (ws *wsSession) takeUploadFrame(m client.Message, parent client.ID) (<-chan struct{}, chan struct{}) {
	ws.fenceMu.Lock()
	order, ok := ws.uploadOrder[messageMemoryKey(m)]
	delete(ws.uploadOrder, messageMemoryKey(m))
	ws.fenceMu.Unlock()
	if ok {
		return order.previous, order.finished
	}
	return ws.connectionUploadFrame(parent) // direct protocol unit fixtures
}

// All references are serialized by fenceMu; an earlier Sync may remove the
// global failure entry while another admitted fence still reads its detail.
func (ws *wsSession) releaseConnectionFenceMemory(f *connectionFence) {
	for _, job := range f.prior {
		job.fenceRefs--
		if job.failure != nil {
			job.failure.memory.release()
		}
	}
	for _, failure := range f.failures {
		failure.memory.release()
	}
	if f.memory != nil {
		f.memory.Release()
	}
}
func (ws *wsSession) releaseConnectionTrackingMemory() {
	for _, job := range ws.connectionJobs {
		job.replyMemory.close()
	}
	for _, f := range ws.connectionFences {
		ws.releaseConnectionFenceMemory(f)
	}
	for _, failure := range ws.connectionFailures {
		failure.memory.release()
	}
	for _, credit := range ws.connectionTouchCredits {
		credit.Release()
	}
	ws.connectionTouchCredits = nil
}

func (ws *wsSession) touchConnectionVolumeLocked(v *volume.Volume, g uint64) bool {
	if _, exists := ws.connectionTouches[v]; !exists {
		credit, ok := ws.reserveControlMemory(512)
		if !ok {
			ws.close()
			return false
		}
		if ws.connectionTouchCredits == nil {
			ws.connectionTouchCredits = make(map[*volume.Volume]*memorybudget.Credit)
		}
		if ws.connectionTouches == nil {
			ws.connectionTouches = make(map[*volume.Volume]uint64)
		}
		ws.connectionTouchCredits[v] = credit
	}
	ws.connectionTouches[v] = max(ws.connectionTouches[v], g)
	return true
}
