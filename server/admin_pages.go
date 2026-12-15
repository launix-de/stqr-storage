// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/launix-de/stqr-storage/client"
)

type adminPageQuery struct {
	After, Query string
	Limit        int
	IDs          map[string]bool
}

func decodeAdminPage(body []byte) (adminPageQuery, error) {
	d := client.Decoder{B: body}
	q := adminPageQuery{}
	if d.U16() != 1 {
		return q, client.ErrProtocol
	}
	after := d.Blob()
	if len(after) > 255 || !utf8.Valid(after) {
		return q, ErrBucketInvalid
	}
	q.After = string(after)
	q.Limit = int(d.U32())
	query := d.Blob()
	if len(query) > 256 || !utf8.Valid(query) {
		return q, ErrBucketInvalid
	}
	q.Query = strings.ToLower(strings.TrimSpace(string(query)))
	q.IDs = map[string]bool{}
	for i, n := 0, d.Count(1000); i < n; i++ {
		id := d.ID()
		if id == (client.ID{}) || q.IDs[id.String()] {
			return q, ErrBucketInvalid
		}
		q.IDs[id.String()] = true
	}
	if d.Done() != nil || q.Limit < 1 || q.Limit > 1000 || len(q.After) > 255 || len(q.Query) > 256 || !utf8.ValidString(q.Query) || !utf8.ValidString(q.After) {
		return q, ErrBucketInvalid
	}
	return q, nil
}
func (q adminPageQuery) matches(id, text string) bool {
	return (len(q.IDs) == 0 || q.IDs[id]) && (q.Query == "" || strings.Contains(strings.ToLower(text), q.Query))
}

type userPageEntry struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Role        uint8  `json:"role"`
	Disabled    bool   `json:"disabled"`
	PublicKey   string `json:"public_key,omitempty"`
	PrefixGroup string `json:"prefix_group,omitempty"`
	PrefixQuota int64  `json:"prefix_quota,string"`
	ReadBytes   uint64 `json:"read_bytes,string"`
	WriteBytes  uint64 `json:"write_bytes,string"`
}

func userListPage(body []byte, image accountsImage, source ...*Server) ([]byte, int, error) {
	return userListPageContext(context.Background(), body, image, source...)
}
func userListPageContext(ctx context.Context, body []byte, image accountsImage, source ...*Server) ([]byte, int, error) {
	var s *Server
	if len(source) > 0 {
		s = source[0]
	}

	if s != nil {
		queryRelease, err := s.metadataScratch(ctx, uint64(len(body))*8+512)
		if err != nil {
			return nil, 0, err
		}
		defer queryRelease()
	}
	q, err := decodeAdminPage(body)
	if err != nil {
		return nil, 0, err
	}
	projectionBytes := uint64(len(image.Users))*(uint64(reflect.TypeFor[account]().Size())+128) + uint64(min(q.Limit, len(image.Users)))*uint64(reflect.TypeFor[userPageEntry]().Size()) + 512
	var longest uint64
	for _, u := range image.Users {
		longest = max(longest, uint64(len(u.Name)+len(u.ID)+1))
	}
	if s != nil {
		release, err := s.metadataScratch(ctx, projectionBytes+4*longest)
		if err != nil {
			return nil, 0, err
		}
		defer release()
	}
	users := append([]account(nil), image.Users...)
	sort.Slice(users, func(i, j int) bool { return users[i].Name < users[j].Name })
	page := make([]userPageEntry, 0, min(q.Limit, len(image.Users)))
	total := 0
	next := ""
	full := false
	budget := client.MaxMessage - 1024
	for _, u := range users {
		if !q.matches(u.ID, u.Name+" "+u.ID) {
			continue
		}
		total++
		if u.Name <= q.After {
			continue
		}
		if len(page) == q.Limit || full {
			if next == "" {
				next = page[len(page)-1].Name
			}
			continue
		}
		entry := userPageEntry{ID: u.ID, Name: u.Name, Disabled: u.Disabled, PublicKey: u.PublicKey,
			PrefixGroup: u.PrefixGroup, PrefixQuota: u.PrefixQuota}
		if len(source) > 0 {
			entry.ReadBytes, entry.WriteBytes = source[0].userTraffic(u.ID)
		}
		if u.Role == "ADMIN" {
			entry.Role = 1
		}
		raw, rowRelease, rowErr := s.metadataRow(ctx, entry)
		if rowErr != nil {
			return nil, 0, rowErr
		}
		rowSize := len(raw)
		rowRelease()
		if rowSize+1 > budget {
			if len(page) == 0 {
				return nil, 0, fail(413, "user entry exceeds response budget")
			}
			if next == "" {
				next = page[len(page)-1].Name
			}
			full = true
			continue
		}
		budget -= rowSize + 1
		page = append(page, entry)
	}
	var node, boot string
	var totalRead, totalWrite uint64
	if len(source) > 0 {
		s := source[0]
		node = s.quotaNode.String()
		boot = s.boot.String()
		valid := make(map[string]bool, len(image.Users))
		for _, u := range image.Users {
			valid[u.ID] = true
			read, write := s.userTraffic(u.ID)
			totalRead = addCapacity(totalRead, read)
			totalWrite = addCapacity(totalWrite, write)
		}
		s.userIO.Range(func(key, value any) bool {
			if !valid[key.(string)] {
				s.userIO.Delete(key)
			}
			return true
		})
	}
	return s.metadataResult(ctx, struct {
		Users           []userPageEntry `json:"users"`
		Next            string          `json:"next"`
		Total           int             `json:"total"`
		AllTotal        int             `json:"all_total"`
		Node            string          `json:"node"`
		Boot            string          `json:"boot"`
		Captured        string          `json:"captured_ns"`
		ReadBytesTotal  uint64          `json:"read_bytes_total,string"`
		WriteBytesTotal uint64          `json:"write_bytes_total,string"`
	}{page, next, total, len(users), node, boot, strconv.FormatInt(time.Now().UnixNano(), 10), totalRead, totalWrite}, 200)
}
func (s *Server) executeBucketListPage(body []byte, p principal) ([]byte, int, error) {
	if err := s.requireAdmin(p); err != nil {
		return nil, 0, err
	}
	ctx, cancel := context.WithTimeout(adminRequestContext(s, p), 3*time.Second)
	defer cancel()
	queryRelease, queryErr := s.metadataScratch(ctx, uint64(len(body))*8+512)
	if queryErr != nil {
		return nil, 0, queryErr
	}
	defer queryRelease()
	q, err := decodeAdminPage(body)
	if err != nil {
		return nil, 0, err
	}
	list, listRelease, err := s.metadataBucketSnapshots(ctx)
	if err != nil {
		return nil, 0, err
	}
	defer listRelease()
	sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
	groupImage := s.placementGroups.Load()
	pageCapacity := min(q.Limit, len(list))
	projection, err := s.metadataScratch(ctx, uint64(pageCapacity)*uint64(reflect.TypeFor[bucketListEntry]().Size())+uint64(len(groupImage.object.Groups))*128+512)
	if err != nil {
		return nil, 0, err
	}
	defer projection()
	groups := make(map[string]string, len(groupImage.object.Groups))
	for _, g := range groupImage.object.Groups {
		groups[g.ID] = g.Name
	}
	page := make([]bucketListEntry, 0, pageCapacity)
	next := ""
	total, all, active, locked := 0, 0, 0, 0
	budget := client.MaxMessage - 1024
	full := false

	usageImage, usageErr := s.dashboardBucketUsageMetadata(ctx)
	if usageErr != nil {
		return nil, 0, usageErr
	}
	for _, b := range list {
		if b.DeletionComplete {
			continue
		}
		all++
		if !q.matches(b.ID, b.Name+" "+b.ID+" "+b.Policy.StorageStrategy+" "+groups[b.Policy.PlacementGroup]) {
			continue
		}
		total++
		if b.State == BucketActive {
			active++
		}
		if b.State == BucketLocked {
			locked++
		}
		if b.Name <= q.After {
			continue
		}
		if len(page) == q.Limit || full {
			if next == "" {
				next = page[len(page)-1].Name
			}
			continue
		}
		b.Receipts = nil
		entry := bucketListEntry{BucketDescription: b, Replication: s.bucketReplicationStatus(client.ID(newVolumeID(b.ID)))}
		if !b.Policy.Limits.Unlimited {
			bucket, e := s.Bucket(mustBucketID(b.ID))
			if e != nil {
				return nil, 0, e
			}
			used, e := bucket.administrativeUsage(ctx, p)
			if e != nil {
				entry.UsageError = e.Error()
			} else {
				entry.UsedBytes = &used
			}
		} else {
			usageImage.annotate(&entry)
		}
		s.addQuotaDiagnostics(&entry)
		raw, rowRelease, e := s.metadataRow(ctx, entry)
		if e != nil {
			return nil, 0, e
		}
		rowSize := len(raw)
		rowRelease()
		if rowSize+1 > budget {
			if len(page) == 0 {
				return nil, 0, fail(413, "bucket entry exceeds response budget")
			}
			next = page[len(page)-1].Name
			full = true
			continue
		}
		budget -= rowSize + 1
		page = append(page, entry)
	}
	return s.metadataResult(ctx, struct {
		Buckets  []bucketListEntry `json:"buckets"`
		Next     string            `json:"next"`
		Total    int               `json:"total"`
		AllTotal int               `json:"all_total"`
		Active   int               `json:"active"`
		Locked   int               `json:"locked"`
	}{page, next, total, all, active, locked}, 200)
}
