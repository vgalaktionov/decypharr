package usenet

import (
	"bytes"
	"context"
	"errors"
	"io"
	"path"
	"strings"
	"sync/atomic"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/manifest"
	"github.com/sirrobot01/decypharr/pkg/usenet/parser"
)

var errPreview = errors.New("unverified news preview")

// Preview is never inserted into a catalog, stream cache, download queue
// or import directory. Its lifetime and byte counter belong to one review.
type Preview struct {
	file      *storage.NZBFile
	remaining atomic.Int64
}

func (p *Preview) Name() string { return p.file.Name }
func (p *Preview) Size() int64  { return p.file.Size }

func differentPost(content []byte, original *storage.NZBFile) bool {
	raw, err := manifest.Decode(bytes.NewReader(content))
	if err != nil || len(raw.Files) == 0 || len(raw.Files) > 1024 {
		return false
	}
	seen := map[string]bool{}
	if original != nil {
		for _, s := range original.Segments {
			seen[nntp.FormatMessageID(s.MessageID)] = true
		}
	}
	count := 0
	for _, f := range raw.Files {
		for _, s := range f.Segments {
			count++
			id := nntp.FormatMessageID(s.MessageID)
			if count > 100000 || len(id) < 3 || len(id) > 512 || strings.ContainsAny(id, "\r\n\x00 \t") || seen[id] {
				return false
			}
			seen[id] = true
		}
	}
	return count > 0
}

// PreviewNZB deliberately bypasses ParseWithID, Process and AddNewNZB.
// In particular, keep the real file name for independent identity checks.
func (u *Usenet) PreviewNZB(ctx context.Context, content []byte, originalID, originalName string) (*Preview, error) {
	var original *storage.NZBFile
	if originalID != "" {
		f, err := u.getFile(originalID, originalName)
		if err != nil || f.NzbID != originalID || f.IsDeleted || len(f.Segments) == 0 {
			return nil, errPreview
		}
		original = f
	}
	if !differentPost(content, original) {
		return nil, errPreview
	}
	a := parser.NewParser(u.nntp, 1, zerolog.Nop())
	nzb, groups, err := a.Parse(ctx, "preview.nzb", content)
	if err != nil || nzb.Password != "" {
		return nil, errPreview
	}
	value, err := a.PreviewFile(ctx, groups)
	file := &value
	if err != nil || file.Size <= 100000000 || path.Base(file.Name) != file.Name || strings.ContainsAny(file.Name, "\\\r\n\x00") || (strings.ToLower(path.Ext(file.Name)) != ".mkv" && strings.ToLower(path.Ext(file.Name)) != ".mp4") || newsPlan(file, 0).Token == "" {
		return nil, errPreview
	}
	if err = u.VerifyFileHead(ctx, file); err != nil {
		return nil, errPreview
	}
	// Probe a slice crossing a stored archive boundary, if present.
	if file.FileType == storage.NZBFileTypeRar {
		for _, s := range file.Segments[1:] {
			if s.SegmentDataStart > 0 {
				off := min(file.Size-diagnosticRange, max(int64(0), s.StartOffset-diagnosticRange/2))
				if u.CheckNews(ctx, newsPlan(file, off)) != "readable" {
					return nil, errPreview
				}
				break
			}
		}
	}
	p := &Preview{file: file}
	p.remaining.Store(256 << 20)
	return p, nil
}

type previewReader struct {
	ctx  context.Context
	p    *Preview
	read func(context.Context, []byte, int64) (int, error)
}

func (r previewReader) ReadAt(buf []byte, off int64) (int, error) {
	if r.ctx.Err() != nil || r.p.remaining.Add(-int64(len(buf))) < 0 {
		return 0, errPreview
	}
	return r.read(r.ctx, buf, off)
}

func (u *Usenet) OpenPreview(ctx context.Context, p *Preview) (io.ReadSeeker, func(), error) {
	entry, err := u.createEntry(p.file, 0, RetentionWindow)
	if err != nil {
		return nil, nil, err
	}
	reader, size, err := entry.getOrCreateReader()
	if err != nil || size != p.Size() {
		entry.cleanup()
		return nil, nil, errPreview
	}
	cursor := reader.OpenCursor()
	return io.NewSectionReader(previewReader{ctx, p, cursor.ReadAtContext}, 0, size), func() { cursor.Close(); entry.cleanup() }, nil
}
