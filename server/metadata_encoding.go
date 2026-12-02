// SPDX-License-Identifier: GPL-3.0-only
package server

import (
	"context"
	"encoding"
	"encoding/json"
	"fmt"
	"math"
	"reflect"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/launix-de/stqr-storage/client"
)

const metadataDepthLimit = 64

var metadataTimeType = reflect.TypeFor[time.Time]()
var metadataRawType = reflect.TypeFor[json.RawMessage]()
var metadataMarshalerType = reflect.TypeFor[json.Marshaler]()
var metadataTextType = reflect.TypeFor[encoding.TextMarshaler]()

// Administrative DTO sizing is outside object/storage hotpaths. It never calls
// user codecs or MapKeys, and uses a fixed ancestor stack rather than allocating
// a visited-object index. Omitted fields count conservatively; field/value data
// and map sorting workspace are paid before encoding/json can allocate them.
type metadataSizer struct {
	ancestors        [metadataDepthLimit]uintptr
	total, workspace uint64
}

func (s *metadataSizer) add(n uint64) error {
	if n > math.MaxUint64-s.total {
		return fmt.Errorf("metadata size overflow")
	}
	s.total += n
	return nil
}
func metadataDecimalDigits(n uint64) uint64 {
	digits := uint64(1)
	for n >= 10 {
		digits++
		n /= 10
	}
	return digits
}
func metadataStringBytes(v string) uint64 {
	n := uint64(2)
	for len(v) > 0 {
		r, size := utf8.DecodeRuneInString(v)
		switch {
		case r == utf8.RuneError && size == 1:
			n += 6
		case r == '"' || r == '\\':
			n += 2
		case r == '\n' || r == '\r' || r == '\t' || r == '\b' || r == '\f':
			n += 2
		case r < 32 || r == '<' || r == '>' || r == '&' || r == '\u2028' || r == '\u2029':
			n += 6
		default:
			n += uint64(size)
		}
		v = v[size:]
	}
	return n
}
func (s *metadataSizer) walk(v reflect.Value, depth int) error {
	if depth >= metadataDepthLimit {
		return fmt.Errorf("metadata nesting exceeds limit")
	}
	if !v.IsValid() {
		return s.add(4)
	}
	if v.Type() == metadataTimeType {
		return s.add(40)
	}
	if v.Type() == metadataRawType {
		if uint64(v.Len()) > (math.MaxUint64-4)/6 {
			return fmt.Errorf("metadata raw JSON overflow")
		}
		return s.add(uint64(v.Len())*6 + 4)
	}
	if v.Kind() == reflect.Pointer && !v.IsNil() && (v.Type().Elem() == metadataTimeType || v.Type().Elem() == metadataRawType) {
		return s.walk(v.Elem(), depth+1)
	}
	if v.Kind() == reflect.Pointer && v.IsNil() {
		return s.add(4)
	}
	customPointer := v.Kind() != reflect.Pointer && v.CanAddr() && (reflect.PointerTo(v.Type()).Implements(metadataMarshalerType) || reflect.PointerTo(v.Type()).Implements(metadataTextType))
	if v.Type().Implements(metadataMarshalerType) || v.Type().Implements(metadataTextType) || customPointer {
		return fmt.Errorf("unsupported administrative codec %s", v.Type())
	}
	if v.Kind() == reflect.Interface {
		if v.IsNil() {
			return s.add(4)
		}
		return s.walk(v.Elem(), depth+1)
	}
	if v.Kind() == reflect.Pointer || v.Kind() == reflect.Map || v.Kind() == reflect.Slice {
		if v.IsNil() {
			return s.add(4)
		}
		p := uintptr(0)
		if v.Kind() == reflect.Map {
			p = uintptr(v.UnsafePointer())
		} else {
			p = v.Pointer()
		}
		for i := 0; i < depth; i++ {
			if p != 0 && s.ancestors[i] == p {
				return fmt.Errorf("cyclic metadata")
			}
		}
		s.ancestors[depth] = p
		defer func() { s.ancestors[depth] = 0 }()
	}
	switch v.Kind() {
	case reflect.Pointer:
		return s.walk(v.Elem(), depth+1)
	case reflect.Bool:
		return s.add(5)
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		value := v.Int()
		digits := uint64(0)
		var magnitude uint64
		if value < 0 {
			digits = 1
			magnitude = uint64(-(value + 1)) + 1
		} else {
			magnitude = uint64(value)
		}
		return s.add(digits + metadataDecimalDigits(magnitude))
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
		return s.add(metadataDecimalDigits(v.Uint()))
	case reflect.Float32, reflect.Float64:
		return s.add(34)
	case reflect.String:
		return s.add(metadataStringBytes(v.String()))
	case reflect.Slice:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			if uint64(v.Len()) > (math.MaxUint64-2)/4 {
				return fmt.Errorf("metadata size overflow")
			}
			return s.add(uint64(v.Len())*4 + 2)
		}
		fallthrough
	case reflect.Array:
		if err := s.add(2); err != nil {
			return err
		}
		for i := 0; i < v.Len(); i++ {
			if err := s.add(1); err != nil {
				return err
			}
			if err := s.walk(v.Index(i), depth+1); err != nil {
				return err
			}
		}
		return nil
	case reflect.Struct:
		if err := s.add(2); err != nil {
			return err
		}
		typ := v.Type()
		for i := 0; i < v.NumField(); i++ {
			f := typ.Field(i)
			if f.PkgPath != "" {
				kind := f.Type.Kind()
				embedded := f.Anonymous && (kind == reflect.Struct || kind == reflect.Pointer && f.Type.Elem().Kind() == reflect.Struct)
				if !embedded {
					continue
				}
			}
			name, opts, _ := strings.Cut(f.Tag.Get("json"), ",")
			if name == "-" {
				continue
			}
			if name == "" {
				name = f.Name
			}
			if err := s.add(max(metadataStringBytes(name), metadataStringBytes(f.Name)) + 2); err != nil {
				return err
			}
			if strings.Contains(opts, "string") {
				extra := uint64(4)
				if v.Field(i).Kind() == reflect.String {
					extra += metadataStringBytes(v.Field(i).String())
				}
				if err := s.add(extra); err != nil {
					return err
				}
			}
			if err := s.walk(v.Field(i), depth+1); err != nil {
				return err
			}
		}
		return nil
	case reflect.Map:
		if uint64(v.Len()) > (math.MaxUint64-s.workspace)/128 {
			return fmt.Errorf("metadata map overflow")
		}
		s.workspace += uint64(v.Len()) * 128
		if err := s.add(2); err != nil {
			return err
		}
		iter := v.MapRange()
		for iter.Next() {
			key := iter.Key()
			if key.Type().Implements(metadataTextType) || key.Type().Implements(metadataMarshalerType) {
				return fmt.Errorf("unsupported administrative map key codec")
			}
			if key.Kind() == reflect.String {
				if err := s.add(metadataStringBytes(key.String()) + 2); err != nil {
					return err
				}
			} else {
				switch key.Kind() {
				case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64, reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Uintptr:
					if err := s.add(25); err != nil {
						return err
					}
				default:
					return fmt.Errorf("unsupported metadata map key")
				}
			}
			if err := s.walk(iter.Value(), depth+1); err != nil {
				return err
			}
		}
		return nil
	default:
		return fmt.Errorf("unsupported metadata value %s", v.Kind())
	}
}
func metadataJSONEstimate(v any) (uint64, uint64, error) {
	var size metadataSizer
	if err := size.walk(reflect.ValueOf(v), 0); err != nil {
		return 0, 0, err
	}
	return size.total, size.workspace, nil
}
func adminRequestContext(s *Server, p principal) context.Context {
	if p.requestContext != nil {
		return p.requestContext
	}
	if s.ctx != nil {
		return s.ctx
	}
	return context.Background()
}
func (s *Server) metadataScratch(ctx context.Context, n uint64) (func(), error) {
	if ctx == nil {
		return func() {}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if n > math.MaxUint64-128 {
		return nil, fail(503, "metadata size overflow")
	}
	c, ok := s.reserveOperationMemory(ctx, n+128)
	if !ok {
		return nil, fail(503, "administrative metadata memory is busy; retry")
	}
	return c.Release, nil
}
func (s *Server) metadataJSON(ctx context.Context, v any) ([]byte, error) {
	if s == nil {
		raw, err := json.Marshal(v)
		if err != nil {
			return nil, err
		}
		e := client.Encoder{}
		e.Blob(raw)
		return e.B, nil
	}
	n, workspace, err := metadataJSONEstimate(v)
	if err != nil {
		return nil, fail(400, err.Error())
	}
	if workspace > math.MaxUint64-256 || n > (math.MaxUint64-workspace-256)/3 {
		return nil, fail(503, "metadata size overflow")
	}
	release, err := s.metadataScratch(ctx, 3*n+workspace+256)
	if err != nil {
		return nil, err
	}
	defer release()
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	if uint64(len(raw)) > n {
		return nil, fmt.Errorf("administrative JSON exceeded estimated size")
	}
	if err = s.retainBufferedReply(ctx, nil, 2*uint64(len(raw))+16); err != nil {
		return nil, err
	}
	e := client.Encoder{B: make([]byte, 0, len(raw)+10)}
	e.Blob(raw)
	return e.B, nil
}
func (s *Server) metadataResult(ctx context.Context, v any, status int) ([]byte, int, error) {
	b, err := s.metadataJSON(ctx, v)
	return b, status, err
}
func (s *Server) metadataRow(ctx context.Context, v any) ([]byte, func(), error) {
	if s == nil {
		raw, err := json.Marshal(v)
		return raw, func() {}, err
	}
	n, workspace, err := metadataJSONEstimate(v)
	if err != nil {
		return nil, nil, err
	}
	if workspace > math.MaxUint64-256 || n > (math.MaxUint64-workspace-256)/3 {
		return nil, nil, fail(503, "metadata size overflow")
	}
	release, err := s.metadataScratch(ctx, 3*n+workspace+256)
	if err != nil {
		return nil, nil, err
	}
	raw, err := json.Marshal(v)
	if err != nil {
		release()
		return nil, nil, err
	}
	return raw, release, nil
}

// Administrative lists need a sortable slice, not deep copies of immutable
// grant/receipt/COW arrays. Capture the count and allocate under the same registry
// cut; description publication replaces those arrays rather than mutating them.
func (s *Server) metadataBucketSnapshots(ctx context.Context) ([]BucketDescription, func(), error) {
	s.bucketMu.RLock()
	defer s.bucketMu.RUnlock()
	count := uint64(len(s.bucketsByID))
	size := uint64(reflect.TypeFor[BucketDescription]().Size())
	if count > (math.MaxUint64-128)/size {
		return nil, nil, fail(503, "bucket projection overflow")
	}
	release, err := s.metadataScratch(ctx, count*size+128)
	if err != nil {
		return nil, nil, err
	}
	out := make([]BucketDescription, 0, len(s.bucketsByID))
	for _, b := range s.bucketsByID {
		out = append(out, b.storageDescription())
	}
	return out, release, nil
}

// A nil context is the existing caller-owned public collector API. Daemon
// consumers pass their HTTP/job scope and retain projections through encoding.
func (s *Server) metadataProjection(ctx context.Context, n uint64) error {
	if ctx == nil {
		return nil
	}
	return s.retainBufferedReply(ctx, nil, n)
}
