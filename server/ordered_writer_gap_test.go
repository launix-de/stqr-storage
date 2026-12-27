// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func writerMemoryCreditSource(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("subscription_memory.go")
	if err != nil {
		t.Fatal(err)
	}
	source := string(raw)
	start := strings.Index(source, "// Reserve metadata")
	end := strings.Index(source, "// Caller holds the registry mutex")
	if start < 0 || end <= start {
		t.Fatal("actual memory credit boundary missing")
	}
	// The scheduler harness has no node budget: all fixture notices supply a
	// nil node credit. Keep the actual session-counter/release algorithm and
	// replace only its opaque external credit dependency with a local stub.
	return strings.ReplaceAll(source[start:end], "memorybudget.Credit", "writerNodeCredit")
}

// Compile the actual sole-writer and mailbox code with deterministic gates at
// the two scheduling boundaries. Socket writes are captured, not modeled by a
// different selection algorithm. No gate or callback is added to production.
func TestOrderedMutationWriterSchedulingGaps(t *testing.T) {
	memory := writerMemoryCreditSource(t)
	transport, err := os.ReadFile("transport.go")
	if err != nil {
		t.Fatal(err)
	}
	mailbox, err := os.ReadFile("subscription_resync.go")
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := os.ReadFile("testdata/ordered_resync_legacy.go.txt")
	if err != nil {
		t.Fatal(err)
	}
	span := func(s, a, b string) string {
		i := strings.Index(s, a)
		if i < 0 {
			t.Fatal(a)
		}
		j := strings.Index(s[i:], b)
		if j < 0 {
			t.Fatal(b)
		}
		return s[i : i+j]
	}
	writer := span(string(transport), "func (ws *wsSession) writeLoop()", "\nfunc (ws *wsSession) requestLoop()")
	writer = strings.Replace(writer, "\t\tvar batch [][]byte", "\t\tws.gap()\n\t\tvar batch [][]byte", 1)
	q := strings.Replace(span(string(mailbox), "// A saturated response queue", "// Caller owns objectSubscriptionRegistry.mu."), "// The socket writer performs", writerResyncHarness+"// The socket writer performs", 1)
	for _, scenario := range []string{"selected-fixed", "selected-old-negative", "take-fixed", "take-old-negative"} {
		t.Run(scenario, func(t *testing.T) {
			code, entry, loop := q, writerSelectedGapMain, writer
			if strings.HasPrefix(scenario, "take-") {
				entry = writerTakeGapMain
				loop = ""
			}
			if scenario == "selected-old-negative" {
				a := strings.Index(loop, "\t\t\tif orderedMutationReply(b) {")
				if a < 0 {
					t.Fatal("missing selected reply recheck")
				}
				b := strings.Index(loop[a:], "\n\t\t\tif !write(b)")
				if b < 0 {
					t.Fatal("missing selected reply boundary")
				}
				loop = loop[:a] + loop[a+b:]
			}
			if scenario == "take-old-negative" {
				a := strings.Index(code, "func (ws *wsSession) writeSubscriptionResync(")
				b := strings.Index(code, "// Only completed mutations")
				if a < 0 || b < a {
					t.Fatal("missing notice selection methods")
				}
				code = code[:a] + string(legacy) + code[b:]
			}
			needle := "pending := ws.subscriptionResync.take()"
			if !strings.Contains(code, needle) {
				t.Fatal("missing actual notice selection")
			}
			code = strings.Replace(code, needle, needle+"\nws.takeGap()", 1)
			dir := t.TempDir()
			path := filepath.Join(dir, "writer.go")
			if err := os.WriteFile(path, []byte(writerGapTypes+memory+code+"\n"+loop+"\n"+entry), 0600); err != nil {
				t.Fatal(err)
			}
			out, err := exec.Command("go", "run", path).CombinedOutput()
			if strings.HasSuffix(scenario, "negative") {
				if err == nil || !strings.Contains(string(out), "ORDERED_ACK_OVERTAKES") {
					t.Fatalf("negative did not reproduce actual gap: %v\n%s", err, out)
				}
			} else if err != nil || !strings.Contains(string(out), "SAFE") {
				t.Fatalf("actual writer gap: %v\n%s", err, out)
			}
			t.Log(strings.TrimSpace(string(out)))
		})
	}
}

const writerGapTypes = `package main
import("fmt";"os";"sync";"sync/atomic";"time";"github.com/gorilla/websocket";"github.com/launix-de/stqr-storage/client")
const maxSessionObjectSubscriptions=2048
var _=websocket.BinaryMessage
type writerNodeCredit struct{}
func(*writerNodeCredit)Release(){panic("unexpected node credit in scheduler-only harness")}
func(*wsSession)clearTelemetryMemory(){}
func(*wsSession)releaseQueuedOutputMemory(){}
func(*wsSession)releaseOutputMemory([]byte){}
type fakeConn struct { sent chan []byte }
func(c *fakeConn)SetWriteDeadline(time.Time)error{return nil}
func(c *fakeConn)WriteMessage(_ int,b []byte)error{c.sent<-b;return nil}
type terminalReply struct{wire []byte;done chan struct{}}
type borrowedWrite struct{done chan error;run func()error}
type telemetry struct{wake chan struct{}}
func(telemetry)take()[][]byte{return nil}
type borrowedWriteJob = borrowedWrite
type writerServer struct{ioPriority writerPriority;netOut atomic.Uint64}
type writerPriority struct{}
const loadNetwork = 1
func(writerPriority)recordDelay(client.ID, int, time.Duration){}
type wsSession struct{server writerServer; authorization *struct{bucket *int; bucketID client.ID};conn *fakeConn;done chan struct{};responses chan []byte;terminal chan terminalReply;borrowedWrites chan borrowedWrite;telemetry telemetry;subscriptionResync subscriptionResyncMailbox;gap func();takeGap func();once sync.Once}
func(ws *wsSession)close(){ws.once.Do(func(){close(ws.done)})}
`

const writerSelectedGapMain = `func main(){
for trial:=0;trial<64;trial++{
 ws:=&wsSession{conn:&fakeConn{make(chan []byte,8)},done:make(chan struct{}),responses:make(chan []byte,1)}
 entered,release,finished:=make(chan struct{}),make(chan struct{}),make(chan struct{});var once sync.Once
 ws.takeGap=func(){};ws.gap=func(){once.Do(func(){close(entered);<-release})}
 go func(){ws.writeLoop();close(finished)}();<-entered
 sid:=client.ID{1};var credit atomic.Int64
 notice:=client.EncodeMessage(client.Message{Kind:client.Push,Opcode:client.ObjectUpdateMessage,ID:client.ID{2}})
 if !ws.subscriptionResync.put(sid,notice,&credit,nil){panic("notice rejected")}
 ws.responses<-client.EncodeMessage(client.Message{Kind:client.Response,Opcode:client.ObjectAccepted,ID:client.ID{3},Body:client.ResponseBody(200,nil,"")})
 close(release);first:=<-ws.conn.sent;second:=<-ws.conn.sent;_,_=second,sid;ws.close();<-finished
 m,e:=client.DecodeMessage(first);if e!=nil{panic(e)}
 if m.Opcode==client.ObjectAccepted{fmt.Printf("ORDERED_ACK_OVERTAKES_RESYNC trial=%d both_ready_after_fast_precheck\n",trial);os.Exit(1)}
}
fmt.Println("ORDERED_WRITER_GAP_SAFE trials=64")
}
`

const writerTakeGapMain = `func main(){
 ws:=&wsSession{conn:&fakeConn{make(chan []byte,8)},done:make(chan struct{}),responses:make(chan []byte,3)}
 var credit atomic.Int64
 notice:=func(id byte)[]byte{return client.EncodeMessage(client.Message{Kind:client.Push,Opcode:client.ObjectUpdateMessage,ID:client.ID{id}})}
 if !ws.subscriptionResync.put(client.ID{1},notice(11),&credit,nil){panic("old notice rejected")}
 ws.responses<-client.EncodeMessage(client.Message{Kind:client.Response,Opcode:client.Ping,ID:client.ID{12}})
 var once sync.Once;ws.takeGap=func(){once.Do(func(){
 if !ws.subscriptionResync.put(client.ID{2},notice(22),&credit,nil){panic("new notice rejected")}
 ws.responses<-client.EncodeMessage(client.Message{Kind:client.Response,Opcode:client.ObjectAccepted,ID:client.ID{33},Body:client.ResponseBody(200,nil,"")})
 })}
 var sent []client.Message
 if !ws.writeSubscriptionResync(func(wire []byte)bool{m,e:=client.DecodeMessage(wire);if e!=nil{panic(e)};sent=append(sent,m);return true}){panic("writer failed")}
 resync,ack:=-1,-1
 for i,m:=range sent{if m.ID==(client.ID{22}){resync=i};if m.ID==(client.ID{33}){ack=i}}
 if resync<0||ack<=resync{fmt.Printf("ORDERED_ACK_OVERTAKES_NEW_NOTICE resync=%d ack=%d\n",resync,ack);os.Exit(1)}
 if ws.subscriptionResync.count()!=0||credit.Load()!=0{panic("notice credits retained")}
 fmt.Println("ORDERED_WRITER_TAKE_GAP_SAFE")
}
`

func TestOrderedMutationWriterContinuousProducerProgress(t *testing.T) {
	memory := writerMemoryCreditSource(t)
	transport, err := os.ReadFile("transport.go")
	if err != nil {
		t.Fatal(err)
	}
	mailbox, err := os.ReadFile("subscription_resync.go")
	if err != nil {
		t.Fatal(err)
	}
	previous, err := os.ReadFile("testdata/ordered_writer_unbounded.go.txt")
	if err != nil {
		t.Fatal(err)
	}
	span := func(s, a, b string) string {
		i := strings.Index(s, a)
		if i < 0 {
			t.Fatal(a)
		}
		j := strings.Index(s[i:], b)
		if j < 0 {
			t.Fatal(b)
		}
		return s[i : i+j]
	}
	writer := span(string(transport), "func (ws *wsSession) writeLoop()", "\nfunc (ws *wsSession) requestLoop()")
	q := strings.Replace(span(string(mailbox), "// A saturated response queue", "// Caller owns objectSubscriptionRegistry.mu."), "// The socket writer performs", writerResyncHarness+"// The socket writer performs", 1)
	types := strings.Replace(writerGapTypes, "type fakeConn struct { sent chan []byte }", "type fakeConn struct { sent chan []byte; onWrite func([]byte) }", 1)
	types = strings.Replace(types, "c.sent<-b;return nil", "if c.onWrite!=nil {c.onWrite(b)};return nil", 1)
	types = strings.Replace(types, "func(telemetry)take()[][]byte{return nil}", "func(telemetry)take()[][]byte{return [][]byte{client.EncodeMessage(client.Message{Kind:client.Response,Opcode:client.Ping,ID:client.ID{90}})}}", 1)
	for _, scenario := range []string{"bounded-fixed", "unbounded-turn-negative"} {
		t.Run(scenario, func(t *testing.T) {
			loop := writer
			if scenario == "unbounded-turn-negative" {
				loop = string(previous)
			}
			path := filepath.Join(t.TempDir(), "progress.go")
			if err := os.WriteFile(path, []byte(types+memory+q+"\n"+loop+"\n"+writerProgressMain), 0600); err != nil {
				t.Fatal(err)
			}
			out, err := exec.Command("go", "run", path).CombinedOutput()
			if strings.HasSuffix(scenario, "negative") {
				if err == nil || !strings.Contains(string(out), "ORDERED_WRITER_TURN_STARVES") {
					t.Fatalf("continuous negative: %v\n%s", err, out)
				}
			} else if err != nil || !strings.Contains(string(out), "ORDERED_WRITER_PROGRESS_SAFE") {
				t.Fatalf("bounded writer: %v\n%s", err, out)
			}
			t.Log(strings.TrimSpace(string(out)))
		})
	}
}

const writerProgressMain = `func main(){
 ws:=&wsSession{conn:&fakeConn{},done:make(chan struct{}),responses:make(chan []byte,4),terminal:make(chan terminalReply,1),borrowedWrites:make(chan borrowedWrite,1),telemetry:telemetry{make(chan struct{},1)}}
 ws.gap=func(){};ws.takeGap=func(){}
 var credit atomic.Int64
 if !ws.subscriptionResync.put(client.ID{1},client.EncodeMessage(client.Message{Kind:client.Push,Opcode:client.ObjectUpdateMessage,ID:client.ID{2}}),&credit,nil){panic("notice rejected")}
 ack:=client.EncodeMessage(client.Message{Kind:client.Response,Opcode:client.ObjectAccepted,ID:client.ID{3},Body:client.ResponseBody(200,nil,"")})
 refill:=func(){for len(ws.responses)<cap(ws.responses){ws.responses<-ack}}
 var acknowledgements,borrowed,telemetrySent int
 terminalDone:=make(chan struct{})
 ws.conn.onWrite=func(wire []byte){
  m,e:=client.DecodeMessage(wire);if e!=nil{panic(e)}
  if m.Opcode==client.ObjectAccepted{
   acknowledgements++
   if acknowledgements==8{ws.borrowedWrites<-borrowedWrite{done:make(chan error,1),run:func()error{borrowed++;ws.telemetry.wake<-struct{}{};return nil}}}
   if acknowledgements>128{fmt.Printf("ORDERED_WRITER_TURN_STARVES acks=%d borrowed=%d telemetry=%d\n",acknowledgements,borrowed,telemetrySent);os.Exit(1)}
  }
  if m.ID==(client.ID{90}){telemetrySent++;ws.terminal<-terminalReply{wire:client.EncodeMessage(client.Message{Kind:client.Response,Opcode:client.Ping,ID:client.ID{99}}),done:terminalDone}}
  refill()
 }
 refill();finished:=make(chan struct{});go func(){ws.writeLoop();close(finished)}();<-finished
 select{case<-terminalDone:default:panic("terminal output did not finish")}
 if borrowed!=1||telemetrySent!=1||acknowledgements>32{panic("independent output starved")}
 fmt.Printf("ORDERED_WRITER_PROGRESS_SAFE acks=%d borrowed=%d telemetry=%d terminal=1\n",acknowledgements,borrowed,telemetrySent)
}
`

// Only the historical unbounded loop and the isolated take scenario drain
// until empty. The production writer runs a single step per turn.
const writerResyncHarness = `
func (ws *wsSession) writeSubscriptionResync(write func([]byte) bool) bool {
	return ws.writeSubscriptionResyncBefore(write, nil)
}
func (ws *wsSession) writeSubscriptionResyncBefore(write func([]byte) bool, pending [][]byte) bool {
	for {
		next, ok := ws.writeSubscriptionResyncStep(write, pending)
		if !ok || len(next)==0 { return ok }
		pending=next
	}
}
`
