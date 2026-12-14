package parser

import (
	"bytes"
	"context"
	"encoding/binary"
	"path/filepath"
	"sort"
	"strings"

	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/manifest"
	"golang.org/x/sync/errgroup"
)

// rarVolumeHead is what the first article of a RAR volume says about its
// place in the set. Reposters rename volumes (a scene .rar/.r00 set renamed
// to .partNN.rar in the wrong order, or a first volume renamed apart from
// its .rNN siblings), so the headers are a better guide than the names.
type rarVolumeHead struct {
	rar5        bool
	volume      int64 // RAR5 volume number, 0 for the first volume
	firstFlag   bool  // RAR4 main header MHD_FIRSTVOLUME
	splitBefore bool  // the first file continues from the previous volume
	hasFile     bool  // a file header was read
	fileName    string
}

// parseRARVolumeHead reads the main and first file header from the start of
// a volume. ok is false when the bytes are not a readable RAR volume
// (unknown signature, encrypted headers, truncated data).
func parseRARVolumeHead(data []byte) (head rarVolumeHead, ok bool) {
	switch {
	case bytes.HasPrefix(data, []byte(RAR5Signature)):
		return parseRAR5VolumeHead(data[len(RAR5Signature):])
	case bytes.HasPrefix(data, []byte(RAR4Signature)):
		return parseRAR4VolumeHead(data[len(RAR4Signature):])
	}
	return head, false
}

func parseRAR4VolumeHead(data []byte) (head rarVolumeHead, ok bool) {
	pos := 0
	sawMain := false
	for pos+7 <= len(data) {
		kind := data[pos+2]
		flags := binary.LittleEndian.Uint16(data[pos+3:])
		size := int(binary.LittleEndian.Uint16(data[pos+5:]))
		if size < 7 || pos+size > len(data) {
			return head, false
		}
		switch kind {
		case 0x73: // main header
			if flags&RAR4ArchiveFlagPassword != 0 {
				return head, false
			}
			head.firstFlag = flags&0x0100 != 0
			sawMain = true
		case 0x74: // file header
			if !sawMain || size < 32 {
				return head, false
			}
			head.hasFile = true
			head.splitBefore = flags&0x0001 != 0
			nameSize := int(binary.LittleEndian.Uint16(data[pos+26:]))
			nameStart := pos + 32
			if flags&RAR4FileFlagHighSize != 0 {
				nameStart += 8
			}
			if nameStart+nameSize > pos+size {
				return head, false
			}
			name := data[nameStart : nameStart+nameSize]
			if i := bytes.IndexByte(name, 0); i >= 0 {
				name = name[:i] // unicode names follow the ASCII one
			}
			head.fileName = string(name)
			return head, true
		}
		next := pos + size
		if flags&0x8000 != 0 && kind != 0x74 {
			if pos+11 > len(data) {
				return head, false
			}
			next += int(binary.LittleEndian.Uint32(data[pos+7:]))
		}
		if next <= pos {
			return head, false
		}
		pos = next
	}
	return head, sawMain
}

func parseRAR5VolumeHead(data []byte) (head rarVolumeHead, ok bool) {
	head.rar5 = true
	pos := 0
	sawMain := false
	for pos+4 < len(data) {
		r := &vintReader{data: data, pos: pos + 4} // skip header CRC32
		size, ok1 := r.next()
		bodyStart := r.pos
		kind, ok2 := r.next()
		flags, ok3 := r.next()
		if !ok1 || !ok2 || !ok3 || size == 0 || bodyStart+int(size) > len(data) {
			return head, sawMain
		}
		var dataSize uint64
		if flags&0x0001 != 0 {
			if _, ok := r.next(); !ok {
				return head, false
			}
		}
		if flags&0x0002 != 0 {
			var ok bool
			if dataSize, ok = r.next(); !ok {
				return head, false
			}
		}
		switch kind {
		case 4: // archive encryption header: everything after it is encrypted
			return head, false
		case 1: // main header
			archiveFlags, ok := r.next()
			if !ok {
				return head, false
			}
			if archiveFlags&0x0002 != 0 {
				volume, ok := r.next()
				if !ok {
					return head, false
				}
				head.volume = int64(volume)
			}
			sawMain = true
		case 2: // file header
			if !sawMain {
				return head, false
			}
			head.hasFile = true
			head.splitBefore = flags&0x0008 != 0
			fileFlags, okA := r.next()
			_, okB := r.next() // unpacked size
			_, okC := r.next() // attributes
			if fileFlags&0x0002 != 0 {
				r.pos += 4
			}
			if fileFlags&0x0004 != 0 {
				r.pos += 4
			}
			_, okD := r.next() // compression
			_, okE := r.next() // host OS
			nameLen, okF := r.next()
			if !okA || !okB || !okC || !okD || !okE || !okF || r.pos+int(nameLen) > len(data) {
				return head, false
			}
			head.fileName = string(data[r.pos : r.pos+int(nameLen)])
			return head, true
		}
		next := bodyStart + int(size) + int(dataSize)
		if next <= pos || dataSize > uint64(len(data)) {
			return head, sawMain
		}
		pos = next
	}
	return head, sawMain
}

type vintReader struct {
	data []byte
	pos  int
}

func (r *vintReader) next() (uint64, bool) {
	var value uint64
	for shift := 0; shift < 64 && r.pos < len(r.data); shift += 7 {
		b := r.data[r.pos]
		r.pos++
		value |= uint64(b&0x7F) << shift
		if b&0x80 == 0 {
			return value, true
		}
	}
	return 0, false
}

// readVolumeHeads reads the first article of every file. ok is false if any
// file could not be read or parsed.
func readVolumeHeads(ctx context.Context, source ArticleSource, files []manifest.File, limit int) ([]rarVolumeHead, bool) {
	heads := make([]rarVolumeHead, len(files))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(max(1, limit))
	for i, f := range files {
		if len(f.Segments) == 0 {
			return nil, false
		}
		first := f.Segments[0]
		for _, s := range f.Segments {
			if s.Number < first.Number {
				first = s
			}
		}
		g.Go(func() error {
			body, err := source.Body(gctx, first.MessageID)
			if err != nil {
				return err
			}
			head, ok := parseRARVolumeHead(body)
			if !ok {
				return errUnreadableVolumeHead
			}
			heads[i] = head
			return nil
		})
	}
	if g.Wait() != nil {
		return nil, false
	}
	return heads, true
}

type volumeHeadError struct{}

func (volumeHeadError) Error() string { return "unreadable RAR volume head" }

var errUnreadableVolumeHead = volumeHeadError{}

// orderVolumesByHeader returns files in the order their RAR headers state.
// RAR5 volumes carry their number; RAR4 volumes only say which one is first,
// so that one moves to the front and the rest keep their name order. Any
// doubt (unreadable head, duplicate numbers, no single first volume) keeps
// the order unchanged.
func orderVolumesByHeader(ctx context.Context, source ArticleSource, files []manifest.File, limit int) []manifest.File {
	if len(files) < 2 || source == nil {
		return files
	}
	heads, ok := readVolumeHeads(ctx, source, files, limit)
	if !ok {
		return files
	}
	if heads[0].rar5 {
		seen := make(map[int64]bool, len(heads))
		for _, h := range heads {
			if !h.rar5 || h.volume < 0 || h.volume >= int64(len(heads)) || seen[h.volume] {
				return files
			}
			seen[h.volume] = true
		}
		ordered := make([]manifest.File, len(files))
		for i, h := range heads {
			ordered[h.volume] = files[i]
		}
		return ordered
	}
	first := -1
	for i, h := range heads {
		if h.rar5 {
			return files
		}
		if h.firstFlag || (h.hasFile && !h.splitBefore) {
			if first >= 0 {
				return files
			}
			first = i
		}
	}
	if first <= 0 {
		return files
	}
	ordered := make([]manifest.File, 0, len(files))
	ordered = append(ordered, files[first])
	ordered = append(ordered, files[:first]...)
	return append(ordered, files[first+1:]...)
}

// mergeOrphanFirstVolumes joins a single-file .rar group to a .rNN group that
// has no first volume, when the lone file's header says it is a first volume,
// it is as long as the group's volumes, and both name the same inner file.
// Seen as "Show.S02E12.part01.rar" next to "show-s02e12.r00".
func (p *NZBParser) mergeOrphanFirstVolumes(ctx context.Context, groups map[string]*FileGroup) map[string]*FileGroup {
	var orphans, headless []string
	for key, group := range groups {
		if group.Type != storage.NZBFileTypeRar || len(group.Files) == 0 {
			continue
		}
		if len(group.Files) == 1 && isFirstVolumeName(group.Files[0].Filename) {
			orphans = append(orphans, key)
			continue
		}
		if isHeadlessRNNSet(group.Files) {
			headless = append(headless, key)
		}
	}
	if p.source == nil || len(orphans) == 0 || len(headless) == 0 {
		return groups
	}
	sort.Strings(orphans)
	sort.Strings(headless)
	for _, hk := range headless {
		set := groups[hk]
		r00 := set.Files[0]
		maxSegments := 0
		for _, f := range set.Files {
			if getRARVolumeOrder(f.Filename) < getRARVolumeOrder(r00.Filename) {
				r00 = f
			}
			maxSegments = max(maxSegments, len(f.Segments))
		}
		for i, orphanKey := range orphans {
			if orphanKey == "" {
				continue
			}
			orphan := groups[orphanKey].Files[0]
			if len(orphan.Segments) != maxSegments {
				continue
			}
			heads, read := readVolumeHeads(ctx, p.source, []manifest.File{orphan, r00}, 2)
			if !read || heads[0].rar5 != heads[1].rar5 || !heads[0].hasFile || !heads[1].hasFile ||
				heads[0].splitBefore || !heads[1].splitBefore || heads[0].fileName == "" ||
				heads[0].fileName != heads[1].fileName {
				continue
			}
			// Sort it ahead of .r00 even if the header read in RARParser fails.
			minNumber := orphan.Number
			for _, f := range set.Files {
				minNumber = min(minNumber, f.Number-1)
			}
			orphan.Number = minNumber
			set.Files = append(set.Files, orphan)
			for g := range groups[orphanKey].Groups {
				set.Groups[g] = struct{}{}
			}
			for k, v := range groups[orphanKey].fileMeta {
				set.fileMeta[k] = v
			}
			set.articleObserved = set.articleObserved || groups[orphanKey].articleObserved
			delete(groups, orphanKey)
			orphans[i] = ""
			p.logger.Info().Str("group", set.BaseName).Str("first_volume", orphan.Filename).Msg("Joined a renamed first RAR volume to its .rNN set")
			break
		}
	}
	return groups
}

// isFirstVolumeName matches "x.rar", "x.part1.rar" and "x.part01.rar".
func isFirstVolumeName(name string) bool {
	lower := strings.ToLower(name)
	if filepath.Ext(lower) != ".rar" {
		return false
	}
	order := getRARVolumeOrder(lower)
	return order == 0 || (order == 1 && strings.Contains(lower, ".part"))
}

// isHeadlessRNNSet reports whether all files are .rNN continuation volumes.
func isHeadlessRNNSet(files []manifest.File) bool {
	for _, f := range files {
		ext := strings.ToLower(filepath.Ext(f.Filename))
		if ext == ".rar" || len(ext) != 4 || ext[1] < 'r' || ext[1] > 'z' {
			return false
		}
		if getRARVolumeOrder(f.Filename) == 999999 {
			return false
		}
	}
	return true
}
