// SPDX-License-Identifier: GPL-3.0-only
package client

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"path"
	"sort"
	"strings"
	"syscall"
	"time"
)

// FSArchiveImportOptions selects the rsync-style quick check. Incremental skips
// same-type files with equal size/mtime and preserves newer destinations. It is
// a metadata quick check, not a content checksum. Missing archive paths are
// never deleted. Extraction is incremental, not an atomic whole-tree operation;
// an I/O error may leave successfully applied entries or a partial file update.
// Callers requiring a consistent source should export a quiescent/COW snapshot.
// These helpers never Sync; request durability explicitly on the client/store.
type FSArchiveImportOptions struct{ Incremental bool }
type FSArchiveResult struct{ Written, Skipped, Bytes uint64 }

func archivePath(name string) (string, error) {
	if strings.HasPrefix(name, "/") || strings.ContainsRune(name, 0) {
		return "", ErrFSFormat
	}
	for _, part := range strings.Split(name, "/") {
		if part == ".." {
			return "", ErrFSFormat
		}
	}
	name = path.Clean(name)
	if name != "." {
		for _, part := range strings.Split(name, "/") {
			if !validFSName(part) {
				return "", ErrFSFormat
			}
		}
	}
	return name, nil
}
func archiveTime(t time.Time) (uint64, error) {
	seconds := t.Unix()
	if seconds < 0 || seconds > math.MaxInt64/1_000_000_000 || seconds == math.MaxInt64/1_000_000_000 && int64(t.Nanosecond()) > math.MaxInt64%1_000_000_000 {
		return 0, ErrFSFormat
	}
	return uint64(t.UnixNano()), nil
}
func archiveHeader(h *tar.Header) (FSKind, error) {
	if h.Mode < 0 || h.Uid < 0 || h.Gid < 0 || uint64(h.Uid) > math.MaxUint32 || uint64(h.Gid) > math.MaxUint32 || h.Size < 0 {
		return 0, ErrFSFormat
	}
	if _, err := archiveTime(h.ModTime); err != nil {
		return 0, err
	}
	for _, t := range []time.Time{h.AccessTime, h.ChangeTime} {
		if !t.IsZero() {
			if _, err := archiveTime(t); err != nil {
				return 0, err
			}
		}
	}
	total := 4
	count := 0
	for k, v := range h.PAXRecords {
		if strings.HasPrefix(k, "SCHILY.acl.") && v != "" {
			return 0, fmt.Errorf("POSIX ACL archive metadata: %w", syscall.EOPNOTSUPP)
		}
		if strings.HasPrefix(k, "SCHILY.xattr.") {
			name := strings.TrimPrefix(k, "SCHILY.xattr.")
			if !validXattrName(name) || len(v) > fsXattrValue {
				return 0, ErrFSFormat
			}
			count++
			total += len(name) + len(v) + 20
		}
	}
	if count > fsXattrCount || total > fsXattrTotal {
		return 0, syscall.E2BIG
	}
	switch h.Typeflag {
	case tar.TypeReg, tar.TypeRegA:
		return FSRegular, nil
	case tar.TypeDir:
		return FSDirectory, nil
	case tar.TypeSymlink:
		if h.Linkname == "" || len(h.Linkname) > 4095 || strings.ContainsRune(h.Linkname, 0) {
			return 0, ErrFSFormat
		}
		return FSSymlink, nil
	case tar.TypeFifo:
		return FSFIFO, nil
	case tar.TypeLink:
		return FSRegular, nil
	default:
		return 0, fmt.Errorf("archive entry %q type%d: %w", h.Name, h.Typeflag, syscall.EOPNOTSUPP)
	}
}
func archiveLookup(ctx context.Context, f FilesystemView, name string) (FSInfo, error) {
	cur, err := f.Stat(ctx, FilesystemRootID())
	if err != nil {
		return cur, err
	}
	if name == "." {
		return cur, nil
	}
	for _, part := range strings.Split(name, "/") {
		if !cur.Directory {
			return FSInfo{}, syscall.ENOTDIR
		}
		cur, err = f.Lookup(ctx, cur.ID, part)
		if err != nil {
			return cur, err
		}
	}
	return cur, nil
}
func archiveParent(ctx context.Context, f *Filesystem, name string) (FSInfo, error) {
	cur, err := f.Stat(ctx, FilesystemRootID())
	if err != nil {
		return cur, err
	}
	parent := path.Dir(name)
	if parent == "." {
		return cur, nil
	}
	for _, part := range strings.Split(parent, "/") {
		if !cur.Directory {
			return FSInfo{}, syscall.ENOTDIR
		}
		next, e := f.Lookup(ctx, cur.ID, part)
		if errors.Is(e, syscall.ENOENT) {
			next, e = f.Create(ctx, cur.ID, part, 0755, 0, 0, true)
		}
		if e != nil {
			return FSInfo{}, e
		}
		if !next.Directory {
			return FSInfo{}, syscall.ENOTDIR
		}
		cur = next
	}
	return cur, nil
}
func archiveRemove(ctx context.Context, f *Filesystem, parent FSInfo, name string, info FSInfo) error {
	if info.Directory {
		return f.Rmdir(ctx, parent.ID, name)
	}
	return f.Unlink(ctx, parent.ID, name)
}
func archiveMetadata(ctx context.Context, f *Filesystem, id ObjectID, h *tar.Header, apply bool) (bool, error) {
	old, _, err := f.load(ctx, id)
	if err != nil {
		return false, err
	}
	mtime, _ := archiveTime(h.ModTime)
	atime := mtime
	if !h.AccessTime.IsZero() {
		atime, _ = archiveTime(h.AccessTime)
	}
	ctime := old.ctime
	if !h.ChangeTime.IsZero() {
		ctime, _ = archiveTime(h.ChangeTime)
	}
	changed := old.mode != uint32(h.Mode)&07777 || old.uid != uint32(h.Uid) || old.gid != uint32(h.Gid) || old.mtime != mtime || old.atime != atime || old.ctime != ctime
	for k, v := range h.PAXRecords {
		if strings.HasPrefix(k, "SCHILY.xattr.") {
			name := strings.TrimPrefix(k, "SCHILY.xattr.")
			_, present := old.xattrs[name]
			changed = changed || !bytes.Equal(old.xattrs[name], []byte(v)) || !present
		}
	}
	if !changed || !apply {
		return changed, nil
	}
	// Archive restoration is a format-client metadata operation, equivalent to
	// the fresh tar importer. Preserve valid security xattrs too, without changing
	// the runtime POSIX xattr permission/namespace API. Unlisted xattrs are retained.
	_, err = f.mutate(ctx, id, func(n *fsNode) error {
		setFSLinks(n, fsLinks(*n))
		n.mode = uint32(h.Mode) & 07777
		n.uid = uint32(h.Uid)
		n.gid = uint32(h.Gid)
		n.mtime = mtime
		n.atime = atime
		n.ctime = ctime
		n.extended = true
		total := 4
		for k, v := range h.PAXRecords {
			if strings.HasPrefix(k, "SCHILY.xattr.") {
				if n.xattrs == nil {
					n.xattrs = map[string][]byte{}
				}
				n.xattrs[strings.TrimPrefix(k, "SCHILY.xattr.")] = []byte(v)
			}
		}
		for k, v := range n.xattrs {
			total += len(k) + len(v) + 20
		}
		if len(n.xattrs) > fsXattrCount || total > fsXattrTotal {
			return syscall.E2BIG
		}
		return nil
	})
	return err == nil, err
}

// ExtractFilesystemTar updates an existing native filesystem using its normal
// namespace/data operations. Compatible existing inode and block IDs are kept.
// Parent symlinks are never followed, including for deferred tar hardlinks.
// Replacing a nonempty directory refuses rather than removing unarchived data.
func ExtractFilesystemTar(ctx context.Context, f *Filesystem, source io.Reader, opt FSArchiveImportOptions) (result FSArchiveResult, err error) {
	if f == nil || source == nil {
		return result, syscall.EINVAL
	}
	if f.readOnly {
		return result, syscall.EROFS
	}
	type pending struct {
		name    string
		h       tar.Header
		created bool
	}
	var directories, links []pending
	type inodeMetadata struct {
		id ObjectID
		h  tar.Header
	}
	var fileMetadata []inodeMetadata
	seen := map[string]FSKind{}
	independent := map[ObjectID]bool{}
	reader := tar.NewReader(source)
	buffer := make([]byte, FSObjectSize)
	for {
		if err = ctx.Err(); err != nil {
			return result, err
		}
		h, e := reader.Next()
		if e == io.EOF {
			break
		}
		if e != nil {
			return result, e
		}
		name, e := archivePath(h.Name)
		if e != nil {
			return result, e
		}
		kind, e := archiveHeader(h)
		if e != nil {
			return result, e
		}
		if prior, exists := seen[name]; exists && (kind != FSDirectory || prior != FSDirectory) {
			return result, fmt.Errorf("duplicate archive path %q: %w", name, ErrFSFormat)
		}
		seen[name] = kind
		if name == "." && kind != FSDirectory {
			return result, ErrFSFormat
		}
		if h.Typeflag == tar.TypeLink {
			if name == "." {
				return result, ErrFSFormat
			}
			if _, e = archivePath(h.Linkname); e != nil {
				return result, e
			}
			links = append(links, pending{name: name, h: *h})
			continue
		}
		parent := FSInfo{}
		var info FSInfo
		if name == "." {
			info, e = f.Stat(ctx, FilesystemRootID())
		} else {
			parent, e = archiveParent(ctx, f, name)
			if e == nil {
				info, e = f.Lookup(ctx, parent.ID, path.Base(name))
			}
		}
		exists := e == nil
		if e != nil && !errors.Is(e, syscall.ENOENT) {
			return result, e
		}
		mtime, _ := archiveTime(h.ModTime)
		if exists && info.Kind == kind && kind != FSDirectory && opt.Incremental && info.MtimeNS > mtime {
			independent[info.ID] = true
			result.Skipped++
			continue
		}
		if exists && info.Kind != kind {
			if name == "." {
				return result, ErrFSFormat
			}
			if e = archiveRemove(ctx, f, parent, path.Base(name), info); e != nil {
				return result, e
			}
			exists = false
		}
		var retainedAttrs map[string][]byte
		if exists && kind != FSDirectory && info.Nlink > 1 {
			same := kind != FSRegular || opt.Incremental && info.Size == uint64(h.Size) && info.MtimeNS == mtime
			if kind == FSSymlink {
				target, re := f.Readlink(ctx, info.ID)
				if re != nil {
					return result, re
				}
				same = string(target) == h.Linkname
			}
			meta, re := archiveMetadata(ctx, f, info.ID, h, false)
			if re != nil {
				return result, re
			}
			if !same || meta || independent[info.ID] {
				// A tar hardlink is explicit. Updating one independent entry must
				// not overwrite another name through an existing shared inode.
				old, _, re := f.load(ctx, info.ID)
				if re != nil {
					return result, re
				}
				retainedAttrs = old.xattrs
				if re = archiveRemove(ctx, f, parent, path.Base(name), info); re != nil {
					return result, re
				}
				exists = false
			}
		}
		created := !exists
		if !exists {
			switch kind {
			case FSDirectory, FSRegular:
				info, e = f.Create(ctx, parent.ID, path.Base(name), uint32(h.Mode), uint32(h.Uid), uint32(h.Gid), kind == FSDirectory)
			case FSSymlink:
				info, e = f.Symlink(ctx, parent.ID, path.Base(name), h.Linkname, uint32(h.Uid), uint32(h.Gid))
			case FSFIFO:
				info, e = f.Mknod(ctx, parent.ID, path.Base(name), FSFIFO, uint32(h.Mode), uint32(h.Uid), uint32(h.Gid))
			}
			if e != nil {
				return result, e
			}
			if len(retainedAttrs) != 0 {
				if _, e = f.mutate(ctx, info.ID, func(n *fsNode) error {
					n.xattrs = make(map[string][]byte, len(retainedAttrs))
					for key, value := range retainedAttrs {
						n.xattrs[key] = bytes.Clone(value)
					}
					return nil
				}); e != nil {
					return result, e
				}
			}
		}
		if kind == FSDirectory {
			directories = append(directories, pending{name: name, h: *h, created: created})
			continue
		}
		independent[info.ID] = true
		changed := created
		switch kind {
		case FSRegular:
			same := exists && opt.Incremental && info.Size == uint64(h.Size) && info.MtimeNS == mtime
			if !same {
				var offset int64
				for offset < h.Size {
					if e = ctx.Err(); e != nil {
						return result, e
					}
					length := int64(len(buffer))
					if length > h.Size-offset {
						length = h.Size - offset
					}
					n, re := io.ReadFull(reader, buffer[:length])
					if re != nil {
						return result, re
					}
					written, we := f.WriteAt(ctx, info.ID, buffer[:n], offset)
					if we != nil {
						return result, we
					}
					if written != n {
						return result, io.ErrShortWrite
					}
					offset += int64(n)
					result.Bytes += uint64(n)
				}
				if info.Size > uint64(h.Size) {
					if _, e = f.Truncate(ctx, info.ID, uint64(h.Size)); e != nil {
						return result, e
					}
				}
				changed = true
			}
		case FSSymlink:
			target, re := f.Readlink(ctx, info.ID)
			if re != nil {
				return result, re
			}
			if string(target) != h.Linkname {
				_, e = f.mutate(ctx, info.ID, func(n *fsNode) error {
					n.blob = fsBlob{length: uint64(len(h.Linkname)), inline: []byte(h.Linkname)}
					return nil
				})
				if e != nil {
					return result, e
				}
				changed = true
			}
		}
		fileMetadata = append(fileMetadata, inodeMetadata{info.ID, *h})
		meta, e := archiveMetadata(ctx, f, info.ID, h, true)
		if e != nil {
			return result, e
		}
		if changed || meta {
			result.Written++
		} else {
			result.Skipped++
		}
	}
	// Topologically order forward hardlinks using indexed dependencies. A long
	// alias chain must not repeatedly scan all pending links or recurse on stack.
	names := map[string]bool{}
	waiters := map[string][]pending{}
	var ordered []pending
	for _, link := range links {
		names[link.name] = true
	}
	for _, link := range links {
		target, _ := archivePath(link.h.Linkname)
		if names[target] {
			waiters[target] = append(waiters[target], link)
		} else {
			ordered = append(ordered, link)
		}
	}
	for i := 0; i < len(ordered); i++ {
		ordered = append(ordered, waiters[ordered[i].name]...)
		delete(waiters, ordered[i].name)
	}
	if len(ordered) != len(links) {
		return result, fmt.Errorf("cyclic archive hardlink: %w", ErrFSFormat)
	}
	linked := map[ObjectID]bool{}
	for _, link := range ordered {
		targetName, _ := archivePath(link.h.Linkname)
		target, e := archiveLookup(ctx, f, targetName)
		if e != nil {
			return result, e
		}
		if target.Directory {
			return result, syscall.EPERM
		}
		parent, e := archiveParent(ctx, f, link.name)
		if e != nil {
			return result, e
		}
		old, e := f.Lookup(ctx, parent.ID, path.Base(link.name))
		if e == nil && old.ID == target.ID {
			result.Skipped++
			continue
		}
		if e == nil {
			if opt.Incremental && old.Kind == target.Kind && old.MtimeNS > uint64(link.h.ModTime.UnixNano()) {
				result.Skipped++
				continue
			}
			if e = archiveRemove(ctx, f, parent, path.Base(link.name), old); e != nil {
				return result, e
			}
		} else if !errors.Is(e, syscall.ENOENT) {
			return result, e
		}
		if _, e = f.Link(ctx, parent.ID, path.Base(link.name), target.ID); e != nil {
			return result, e
		}
		result.Written++
		linked[target.ID] = true
	}

	// Linking changes target ctime. Restore each archived inode's final metadata
	// after deferred hardlinks, without changing its stable identity.
	for _, entry := range fileMetadata {
		if linked[entry.id] {
			if _, e := archiveMetadata(ctx, f, entry.id, &entry.h, true); e != nil {
				return result, e
			}
		}
	}

	sort.SliceStable(directories, func(i, j int) bool {
		return strings.Count(directories[i].name, "/") > strings.Count(directories[j].name, "/")
	})
	for _, d := range directories {
		info, e := archiveLookup(ctx, f, d.name)
		if e != nil {
			return result, e
		}

		changed, e := archiveMetadata(ctx, f, info.ID, &d.h, true)
		if e != nil {
			return result, e
		}
		if changed || d.created {
			result.Written++
		} else {
			result.Skipped++
		}
	}
	return result, nil
}

func archiveXattrs(ctx context.Context, view FilesystemView, id ObjectID) (map[string][]byte, error) {
	switch f := view.(type) {
	case *Filesystem:
		n, _, err := f.load(ctx, id)
		return n.xattrs, err
	case *OverlayFilesystem:
		state, _, _, err := f.state(ctx)
		if err != nil {
			return nil, err
		}
		if d := state.dirs[id]; d != nil && (d.metadata || d.opaque) {
			return d.node.xattrs, nil
		}
		source, oid, err := f.posixSource(ctx, id)
		if err != nil || source == nil {
			return nil, err
		}
		n, _, err := source.load(ctx, oid)
		return n.xattrs, err
	}
	return nil, nil
}

// ExportFilesystemTar streams a native (including overlay) filesystem. Hardlinks
// preserve inode sharing; symlink text is emitted without following it. Source
// metadata changes detected during a file read fail the export rather than
// claiming a consistent snapshot. Quiesce writers or use a COW bucket for one.
func ExportFilesystemTar(ctx context.Context, view FilesystemView, dst io.Writer) error {
	if view == nil || dst == nil {
		return syscall.EINVAL
	}
	writer := tar.NewWriter(dst)
	buffer := make([]byte, FSObjectSize)
	links := map[ObjectID]string{}
	dirs := map[ObjectID]bool{}
	var walk func(ObjectID, string) error
	walk = func(id ObjectID, name string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		info, err := view.Stat(ctx, id)
		if err != nil {
			return err
		}
		if info.Removed {
			return syscall.ENOENT
		}
		if info.MtimeNS > math.MaxInt64 || info.AtimeNS > math.MaxInt64 || info.CtimeNS > math.MaxInt64 {
			return ErrRange
		}
		h := &tar.Header{Name: name, Mode: int64(info.Mode), Uid: int(info.UID), Gid: int(info.GID), ModTime: time.Unix(0, int64(info.MtimeNS)), AccessTime: time.Unix(0, int64(info.AtimeNS)), ChangeTime: time.Unix(0, int64(info.CtimeNS)), Format: tar.FormatPAX}
		attrs, err := archiveXattrs(ctx, view, id)
		if err != nil {
			return err
		}
		for k, v := range attrs {
			if h.PAXRecords == nil {
				h.PAXRecords = map[string]string{}
			}
			h.PAXRecords["SCHILY.xattr."+k] = string(v)
		}
		if prior, ok := links[id]; ok && !info.Directory {
			h.Typeflag = tar.TypeLink
			h.Linkname = prior
			return writer.WriteHeader(h)
		}
		if !info.Directory {
			links[id] = name
		}
		switch info.Kind {
		case FSDirectory:
			if dirs[id] {
				return syscall.ELOOP
			}
			dirs[id] = true
			h.Typeflag = tar.TypeDir
			h.Name += "/"
		case FSRegular:
			h.Typeflag = tar.TypeReg
			if info.Size > math.MaxInt64 {
				return ErrRange
			}
			h.Size = int64(info.Size)
		case FSSymlink:
			linker, ok := view.(interface {
				Readlink(context.Context, ObjectID) ([]byte, error)
			})
			if !ok {
				return syscall.EOPNOTSUPP
			}
			target, e := linker.Readlink(ctx, id)
			if e != nil {
				return e
			}
			h.Typeflag = tar.TypeSymlink
			h.Linkname = string(target)
		case FSFIFO:
			h.Typeflag = tar.TypeFifo
		default:
			return fmt.Errorf("export %q: %w", name, syscall.EOPNOTSUPP)
		}
		if err = writer.WriteHeader(h); err != nil {
			return err
		}
		if info.Kind == FSRegular {
			var off uint64
			for off < info.Size {
				n := uint64(len(buffer))
				if n > info.Size-off {
					n = info.Size - off
				}
				if err = ctx.Err(); err != nil {
					return err
				}
				got, e := view.ReadAt(ctx, id, buffer[:n], int64(off))
				if e != nil && !(e == io.EOF && uint64(got) == n) {
					return e
				}
				if uint64(got) != n {
					return io.ErrUnexpectedEOF
				}
				written, e := writer.Write(buffer[:got])
				if e != nil {
					return e
				}
				if written != got {
					return io.ErrShortWrite
				}
				off += uint64(got)
			}
			after, e := view.Stat(ctx, id)
			if e != nil {
				return e
			}
			if after.Size != info.Size || after.MtimeNS != info.MtimeNS || after.CtimeNS != info.CtimeNS {
				return fmt.Errorf("source file %q changed during export: %w", name, ErrPrecondition)
			}
		}
		if info.Directory {
			entries, e := view.ReadDir(ctx, id)
			if e != nil {
				return e
			}
			sort.Slice(entries, func(i, j int) bool { return entries[i].Name < entries[j].Name })
			for _, entry := range entries {
				if !validFSName(entry.Name) {
					return ErrFSFormat
				}
				if e = walk(entry.ID, path.Join(name, entry.Name)); e != nil {
					return e
				}
			}
		}
		return nil
	}
	if err := walk(FilesystemRootID(), "."); err != nil {
		return err
	}
	return writer.Close()
}
