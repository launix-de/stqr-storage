// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/launix-de/stqr-storage/client"
)

func s3MetadataRequest(t *testing.T, body string, limit uint64) (*httpRequestMemory, *http.Request) {
	t.Helper()
	ctx, m := httpMemoryFixture(t, 32<<20, limit)
	ctx = client.WithMetadataMemory(ctx, reserveHTTPMetadata)
	return m, httptest.NewRequest("POST", "http://example/s3/bucket", strings.NewReader(body)).WithContext(ctx)
}
func TestS3MetadataMemoryXMLRejectsCountsBeforeDecodedSlice(t *testing.T) {
	body := "<Delete>" + strings.Repeat("<Object><Key>x</Key></Object>", 1001) + "</Delete>"
	memory, r := s3MetadataRequest(t, body, 8<<20)
	var dst struct {
		XMLName xml.Name               `xml:"Delete"`
		Objects []struct{ Key string } `xml:"Object"`
	}
	if err := s3ReadXML(r, &dst, 2<<20); !errors.Is(err, client.ErrRange) {
		t.Fatal(err)
	}
	if len(dst.Objects) != 0 {
		t.Fatal("decoded/amplified slice allocated before count rejection")
	}
	if used, _ := memory.pool.Usage(); used != 512 {
		t.Fatal("count rejection leaked scratch/raw", used)
	}
}
func TestS3MetadataMemorySmallXMLReturnedLifetimeAndCumulativePressure(t *testing.T) {
	memory, r := s3MetadataRequest(t, "<Delete><Object><Key>small</Key></Object></Delete>", 32<<10)
	var dst struct {
		XMLName xml.Name               `xml:"Delete"`
		Objects []struct{ Key string } `xml:"Object"`
	}
	if err := s3ReadXML(r, &dst, 2<<20); err != nil {
		t.Fatal("tiny document reserved protocol maximum", err)
	}
	used, _ := memory.pool.Usage()
	if used <= 512 || dst.Objects[0].Key != "small" {
		t.Fatal("decoded result not owned through consumer", used)
	}
	memory.pool.SetLimit(used + 512)
	next := httptest.NewRequest("POST", "http://example/s3/bucket", strings.NewReader("<Delete/> ")).WithContext(r.Context())
	var second struct{ XMLName xml.Name }
	if err := s3ReadXML(next, &second, 2<<20); statusOf(err) != 503 && !errors.Is(err, client.ErrWouldBlock) {
		t.Fatal("second operation escaped same request pool", err)
	}
	if after, _ := memory.pool.Usage(); after != used {
		t.Fatal("pressure leaked metadata", used, after)
	}
	memory.Close()
	memory.Close()
	if used, _ := memory.pool.Usage(); used != 0 {
		t.Fatal("HTTP completion did not own returned decoded data", used)
	}
}
func TestS3MetadataMemoryCompletionRejectsPartAmplification(t *testing.T) {
	body := "<CompleteMultipartUpload>" + strings.Repeat("<Part><PartNumber>1</PartNumber><ETag>x</ETag></Part>", 10001) + "</CompleteMultipartUpload>"
	memory, r := s3MetadataRequest(t, body, 24<<20)
	var dst struct {
		Parts []s3XMLPart `xml:"Part"`
	}
	if err := s3ReadXML(r, &dst, 4<<20); !errors.Is(err, client.ErrRange) {
		t.Fatal(err)
	}
	if len(dst.Parts) != 0 {
		t.Fatal("parts appended before upper count validation")
	}
	if used, _ := memory.pool.Usage(); used != 512 {
		t.Fatal("multipart amplification rejection leaked", used)
	}
}
func TestS3MetadataMemoryRawBufferTracksGrowthAndConsumerScope(t *testing.T) {
	memory, r := s3MetadataRequest(t, "", 64<<10)
	scoped, finish := client.MetadataMemoryScope(r.Context())
	buffer := &s3MetadataBuffer{ctx: scoped}
	if _, err := buffer.Write([]byte(strings.Repeat("a", 4000))); err != nil {
		t.Fatal(err)
	}
	first, _ := memory.pool.Usage()
	if _, err := buffer.Write([]byte(strings.Repeat("b", 4000))); err != nil {
		t.Fatal(err)
	}
	after, _ := memory.pool.Usage()
	if after <= first || len(buffer.data) != 8000 {
		t.Fatal("raw growth not credited", first, after)
	}
	finish()
	finish()
	buffer.Close()
	if used, _ := memory.pool.Usage(); used != 512 {
		t.Fatal("discarded raw buffer survived child consumer", used)
	}
}
func TestS3MetadataMemoryPressureIsRetryable(t *testing.T) {
	w := httptest.NewRecorder()
	if !s3XMLPressure(w, client.ErrWouldBlock) || w.Code != 503 {
		t.Fatal("working memory pressure became malformed XML", w.Code)
	}
}

func TestS3MetadataMemoryPutHeaderLimitBeforeMapConstruction(t *testing.T) {
	memory, r := s3MetadataRequest(t, "", 64<<10)
	for i := 0; i < 1000; i++ {
		r.Header.Set(fmt.Sprintf("X-Amz-Meta-Value-%04d", i), "x")
	}
	if _, err := s3PutOptions(r); !errors.Is(err, client.ErrRange) {
		t.Fatal(err)
	}
	if used, _ := memory.pool.Usage(); used != 512 {
		t.Fatal("invalid metadata headers allocated before size check", used)
	}
}

func TestS3MetadataMemoryXMLAttributesRejectedBeforeStdlibAmplification(t *testing.T) {
	body := "<Delete" + strings.Repeat(" a=\"\"", 100000) + "/>"
	memory, r := s3MetadataRequest(t, body, 2<<20)
	var dst struct{ XMLName xml.Name }
	if err := s3ReadXML(r, &dst, 2<<20); !errors.Is(err, client.ErrRange) {
		t.Fatal("attribute amplification reached stdlib/token budget", err)
	}
	if dst.XMLName.Local != "" {
		t.Fatal("decoded before attribute count bound")
	}
	if used, _ := memory.pool.Usage(); used != 512 {
		t.Fatal("attribute preflight leaked", used)
	}
}

func TestS3MetadataMemoryXMLMarkupBoundsRespectCDATAAndComments(t *testing.T) {
	content := "<fake" + strings.Repeat(" a=\"\"", 100) + "/>"
	for _, body := range []string{"<Delete><![CDATA[" + content + "]]></Delete>", "<Delete><!--" + content + "--></Delete>"} {
		memory, r := s3MetadataRequest(t, body, 64<<10)
		var dst struct {
			XMLName xml.Name `xml:"Delete"`
		}
		if err := s3ReadXML(r, &dst, 2<<20); err != nil {
			t.Fatal("text/comment was interpreted as attribute markup", err)
		}
		memory.Close()
		if used, _ := memory.pool.Usage(); used != 0 {
			t.Fatal("markup lifetime leaked", used)
		}
	}
}

func TestS3MetadataMemoryXMLBodyLimitBeforeBufferGrowth(t *testing.T) {
	memory, r := s3MetadataRequest(t, "", 64<<10)
	buffer := &s3MetadataBuffer{ctx: r.Context(), limit: 1024}
	if _, err := buffer.Write(make([]byte, 1024)); err != nil {
		t.Fatal(err)
	}
	before, _ := memory.pool.Usage()
	if _, err := buffer.Write([]byte("x")); !errors.Is(err, client.ErrRange) {
		t.Fatal("limit+one grew the returned buffer", err)
	}
	if after, _ := memory.pool.Usage(); after != before || len(buffer.data) != 1024 {
		t.Fatal("rejected byte allocated/mutated storage", before, after)
	}
	buffer.Close()
	if used, _ := memory.pool.Usage(); used != 512 {
		t.Fatal("bounded buffer cleanup leaked", used)
	}
}
