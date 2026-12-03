// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"encoding/base64"
	"encoding/xml"
	"net/http"
	"strconv"
	"time"

	"github.com/launix-de/stqr-storage/client"
)

type s3ListContent struct {
	Key          string
	LastModified string
	ETag         string
	Size         uint64
	StorageClass string
}
type s3ListPrefix struct{ Prefix string }
type s3ListResult struct {
	XMLName               xml.Name `xml:"ListBucketResult"`
	XMLNS                 string   `xml:"xmlns,attr"`
	Name                  string
	Prefix                string
	Marker                *string `xml:",omitempty"`
	NextMarker            string  `xml:",omitempty"`
	ContinuationToken     string  `xml:",omitempty"`
	NextContinuationToken string  `xml:",omitempty"`
	StartAfter            string  `xml:",omitempty"`
	KeyCount              *int    `xml:",omitempty"`
	MaxKeys               int
	Delimiter             string `xml:",omitempty"`
	EncodingType          string `xml:",omitempty"`
	IsTruncated           bool
	Contents              []s3ListContent
	CommonPrefixes        []s3ListPrefix
}

func (s *Server) serveS3List(w http.ResponseWriter, r *http.Request, api *client.S3, bucket string) {
	q := r.URL.Query()
	version := q.Get("list-type")
	if version != "" && version != "2" {
		s3Error(w, 400, "InvalidArgument", "Invalid list type")
		return
	}
	maxKeys := 1000
	if raw := q.Get("max-keys"); raw != "" {
		n, e := strconv.Atoi(raw)
		if e != nil || n < 0 {
			s3Error(w, 400, "InvalidArgument", "Invalid max-keys")
			return
		}
		maxKeys = min(n, 1000)
	}
	prefix, delimiter, marker := q.Get("prefix"), q.Get("delimiter"), q.Get("marker")
	if version == "2" {
		marker = q.Get("start-after")
		if token := q.Get("continuation-token"); token != "" {
			raw, e := base64.RawURLEncoding.DecodeString(token)
			if e != nil {
				s3Error(w, 400, "InvalidArgument", "Invalid continuation token")
				return
			}
			marker = string(raw)
		}
	}
	encoding := q.Get("encoding-type")
	if encoding != "" && encoding != "url" {
		s3Error(w, 400, "InvalidArgument", "Invalid encoding type")
		return
	}
	encode := func(v string) string {
		if encoding == "url" {
			return s3Escape(v, false)
		}
		return v
	}
	result := s3ListResult{XMLNS: "http://s3.amazonaws.com/doc/2006-03-01/", Name: bucket, Prefix: encode(prefix), MaxKeys: maxKeys, Delimiter: encode(delimiter), EncodingType: encoding}
	if version == "2" {
		result.ContinuationToken = q.Get("continuation-token")
		result.StartAfter = encode(q.Get("start-after"))
		count := 0
		result.KeyCount = &count
	} else {
		m := encode(marker)
		result.Marker = &m
	}
	if maxKeys > 0 {
		page, err := api.ListPage(r.Context(), client.S3ListPageOptions{Prefix: prefix, Delimiter: delimiter, Marker: marker, Limit: maxKeys})
		if err != nil {
			s3Failure(w, err)
			return
		}
		defer page.Release()
		cost := uint64(len(page.Entries))*512 + 256
		for _, entry := range page.Entries {
			cost += uint64(len(entry.Key)) * 4
		}
		release, err := reserveHTTPMetadata(r.Context(), cost)
		if err != nil {
			s3Failure(w, err)
			return
		}
		defer release()
		result.Contents = make([]s3ListContent, 0, len(page.Entries))
		result.CommonPrefixes = make([]s3ListPrefix, 0, len(page.Entries))
		result.IsTruncated = page.Truncated
		for _, entry := range page.Entries {
			if entry.Prefix {
				result.CommonPrefixes = append(result.CommonPrefixes, s3ListPrefix{encode(entry.Key)})
			} else {
				object := entry.Object
				result.Contents = append(result.Contents, s3ListContent{encode(object.Key), object.Modified.Format(time.RFC3339Nano), "\"" + object.ETag + "\"", object.Size, "STANDARD"})
			}
		}
		if result.KeyCount != nil {
			*result.KeyCount = len(page.Entries)
		}
		if result.IsTruncated && len(page.Entries) > 0 {
			last := page.Entries[len(page.Entries)-1].Key
			if version == "2" {
				result.NextContinuationToken = base64.RawURLEncoding.EncodeToString([]byte(last))
			} else {
				result.NextMarker = encode(last)
			}
		}
	}
	w.Header().Set("Content-Type", "application/xml")
	w.Write([]byte(xml.Header))
	xml.NewEncoder(w).Encode(result)
}
