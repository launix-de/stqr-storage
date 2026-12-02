// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

type forbiddenMetadataCodec struct{ called *bool }
type forbiddenPointerMetadataCodec struct{ called *bool }

func (c *forbiddenPointerMetadataCodec) MarshalJSON() ([]byte, error) {
	*c.called = true
	return []byte(`"unexpected"`), nil
}

func (c forbiddenMetadataCodec) MarshalJSON() ([]byte, error) {
	*c.called = true
	return []byte(`"unexpected"`), nil
}
func TestMetadataEncodingEstimateEscapingAndCollections(t *testing.T) {
	type inner struct {
		Text string `json:"text"`
	}
	type dto struct {
		inner
		N      uint64          `json:"n,string"`
		Absent string          `json:"absent,omitempty"`
		Time   *time.Time      `json:"time"`
		Raw    json.RawMessage `json:"raw"`
	}
	type quoted struct {
		Value string `json:"value,string"`
	}
	now := time.Now()
	values := []any{quoted{"<>&\"\n"}, (*time.Time)(nil), nil, true, "\x00\n\t<>&\"\\\u2028\u2029\xff", []byte{0, 1, 2}, map[string]any{"<quoted>": []any{nil, -44, 3.14159}}, map[int]string{42: "y"}, dto{inner: inner{"escaped<"}, N: ^uint64(0), Time: &now, Raw: json.RawMessage(`{"a":"<>&"}`)}}
	for _, v := range values {
		n, _, err := metadataJSONEstimate(v)
		if err != nil {
			t.Fatalf("estimate%T: %v", v, err)
		}
		raw, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if n < uint64(len(raw)) {
			t.Fatalf("underestimate %T %d<%d: %s", v, n, len(raw), raw)
		}
	}
}
func TestMetadataEncodingRejectsCyclesDepthAndUnknownCodecs(t *testing.T) {
	cycle := map[string]any{}
	cycle["self"] = cycle
	if _, _, err := metadataJSONEstimate(cycle); err == nil {
		t.Fatal("cycle accepted")
	}
	var nested any = 0
	for i := 0; i < metadataDepthLimit+1; i++ {
		nested = []any{nested}
	}
	if _, _, err := metadataJSONEstimate(nested); err == nil {
		t.Fatal("excessive nesting accepted")
	}
	called := false
	if _, _, err := metadataJSONEstimate(forbiddenMetadataCodec{&called}); err == nil || called {
		t.Fatal("unbounded custom codec invoked", err, called)
	}
	holder := struct{ V forbiddenPointerMetadataCodec }{forbiddenPointerMetadataCodec{&called}}
	if _, _, err := metadataJSONEstimate(&holder); err == nil || called {
		t.Fatal("addressable pointer codec was not rejected", err, called)
	}
}
func TestMetadataEncodingCreditsFollowFinalConsumer(t *testing.T) {
	s := testServer(t)
	ctx, owner := httpMemoryFixture(t, 1<<20, 1<<20)
	value := map[string]string{"message": strings.Repeat("a<&", 1000)}
	before, _ := owner.pool.Usage()
	raw, err := s.metadataJSON(ctx, value)
	if err != nil {
		t.Fatal(err)
	}
	d := client.Decoder{B: raw}
	text := d.Text()
	if d.Done() != nil {
		t.Fatal(d.Err)
	}
	want, _ := json.Marshal(value)
	if text != string(want) {
		t.Fatal("framed JSON schema changed")
	}
	used, _ := owner.pool.Usage()
	if used <= before+uint64(len(raw)) {
		t.Fatal("returned encoding lost credit", used, before, len(raw))
	}
	owner.Close()
	if used, _ = owner.pool.Usage(); used != 0 {
		t.Fatal("consumer completion leaked", used)
	}
}
func TestMetadataEncodingPressureBeforeMarshal(t *testing.T) {
	s := testServer(t)
	ctx, owner := httpMemoryFixture(t, 4096, 4096)
	before, _ := owner.pool.Usage()
	if data, err := s.metadataJSON(ctx, map[string]string{"large": strings.Repeat("x", 8192)}); objectStatus(err) != 503 || data != nil {
		t.Fatal("oversized metadata allocated before refusal", len(data), err)
	}
	if used, _ := owner.pool.Usage(); used != before {
		t.Fatal("refused builder leaked", used, before)
	}
	// Invalid codecs/JSON never install a retained result buffer.
	badCtx, badOwner := httpMemoryFixture(t, 1<<20, 1<<20)
	badBefore, _ := badOwner.pool.Usage()
	if _, err := s.metadataJSON(badCtx, json.RawMessage(`{"broken":`)); err == nil {
		t.Fatal("malformed JSON accepted")
	}
	if used, _ := badOwner.pool.Usage(); used != badBefore {
		t.Fatal("failed JSON retained result", used, badBefore)
	}
}
