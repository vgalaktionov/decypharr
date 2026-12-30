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
	"github.com/sirrobot01/decypharr/internal/crypto"
	"github.com/sirrobot01/decypharr/internal/customerror"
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

// Keep parser and NNTP errors (which can include filenames and message IDs)
// inside the process. Only this package can create a wire reason.
type previewReason string

func (r previewReason) Error() string { return string(r) }

func PreviewReason(err error) string {
	var code previewReason
	if errors.As(err, &code) {
		return string(code)
	}
	return "unknown"
}

func checkPost(content []byte, original *storage.NZBFile) error {
	raw, err := manifest.Decode(bytes.NewReader(content))
	if err != nil || len(raw.Files) == 0 {
		return previewReason("invalid_manifest")
	}
	if len(raw.Files) > 1024 {
		return previewReason("manifest_limit")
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
			if count > 100000 {
				return previewReason("manifest_limit")
			}
			id := nntp.FormatMessageID(s.MessageID)
			if len(id) < 3 || len(id) > 512 || strings.ContainsAny(id, "\r\n\x00 \t") {
				return previewReason("invalid_article_id")
			}
			if source, found := seen[id]; found {
				if source {
					return previewReason("original_overlap")
				}
				return previewReason("duplicate_article")
			}
			seen[id] = false
		}
	}
	if count == 0 {
		return previewReason("empty_manifest")
	}
	return nil
}

func previewCause(stage previewReason, err error) previewReason {
	var n *nntp.Error
	switch {
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return "timeout"
	case errors.Is(err, parser.ErrNoContent):
		return "no_groups"
	case errors.Is(err, parser.ErrPreviewEmpty):
		return "no_file"
	case errors.Is(err, parser.ErrPreviewMultiple):
		return "multiple_files"
	case errors.Is(err, parser.ErrPreviewArchive):
		return "unsupported_archive"
	case errors.Is(err, crypto.ErrBadPassword):
		return "password"
	case errors.Is(err, parser.ErrRAREncrypted):
		return "encrypted"
	case errors.Is(err, parser.ErrRARCompressed):
		return "rar_compressed"
	case errors.Is(err, customerror.UsenetCorruptContentError):
		return "head_signature"
	case errors.Is(err, customerror.UsenetSegmentMissingError) && stage == "head":
		return "head_missing"
	}
	if errors.Is(err, parser.ErrRARParse) {
		stage = "rar"
	}
	if errors.As(err, &n) {
		switch n.Type {
		case nntp.ErrorTypeArticleNotFound:
			if n.Code == 430 {
				return stage + "_430"
			}
			return stage + "_missing"
		case nntp.ErrorTypeYencDecode:
			return stage + "_yenc"
		case nntp.ErrorTypeTimeout:
			return "timeout"
		case nntp.ErrorTypeAuthentication, nntp.ErrorTypePermissionDenied:
			return "provider_auth"
		default:
			return "provider_error"
		}
	}
	if errors.Is(err, parser.ErrRARLayout) {
		return "rar_layout"
	}
	return stage + "_failed"
}

// Encrypted stored RARs map complete ciphertext blocks, including the
// last block's padding. Validate the raw spans only for this in-memory
// preview. Public News diagnostics must never infer a plaintext mapping.
func previewPlan(f *storage.NZBFile, off int64) NewsPlan {
	if !f.IsEncrypted {
		return newsPlan(f, off)
	}
	if f.FileType != storage.NZBFileTypeRar || !f.IsStored ||
		len(f.EncryptionKey) != crypto.AESKeySize || len(f.EncryptionIV) != crypto.BlockSize ||
		off < 0 || off > f.Size-diagnosticRange {
		return NewsPlan{}
	}
	storedSize := (f.Size + crypto.BlockSize - 1) &^ (crypto.BlockSize - 1)
	return extentPlan(f, off, storedSize)
}

func previewLayout(f *storage.NZBFile) error {
	switch {
	case f.IsEncrypted && (f.FileType != storage.NZBFileTypeRar || len(f.EncryptionKey) != crypto.AESKeySize || len(f.EncryptionIV) != crypto.BlockSize):
		return previewReason("encrypted")
	case !f.IsEncrypted && (len(f.EncryptionKey) > 0 || len(f.EncryptionIV) > 0):
		return previewReason("encrypted")
	case f.Size <= 100000000:
		return previewReason("too_small")
	case path.Base(f.Name) != f.Name || strings.ContainsAny(f.Name, "\\\r\n\x00"):
		return previewReason("unsafe_name")
	case strings.ToLower(path.Ext(f.Name)) != ".mkv" && strings.ToLower(path.Ext(f.Name)) != ".mp4":
		return previewReason("unsupported_extension")
	case f.FileType != storage.NZBFileTypeMedia && (f.FileType != storage.NZBFileTypeRar || !f.IsStored):
		return previewReason("unsupported_archive")
	case previewPlan(f, 0).Token == "":
		return previewReason("invalid_extents")
	}
	return nil
}

// PreviewNZB deliberately bypasses ParseWithID, Process and AddNewNZB.
// In particular, keep the real file name for independent identity checks.
func (u *Usenet) PreviewNZB(ctx context.Context, content []byte, originalID, originalName string) (*Preview, error) {
	var original *storage.NZBFile
	if originalID != "" {
		f, err := u.getFile(originalID, originalName)
		if err != nil || f == nil || f.NzbID != originalID || f.IsDeleted || len(f.Segments) == 0 {
			return nil, previewReason("original_unavailable")
		}
		original = f
	}
	if err := checkPost(content, original); err != nil {
		return nil, err
	}
	a := parser.NewParser(u.nntp, 1, zerolog.Nop())
	nzb, groups, err := a.Parse(ctx, "preview.nzb", content)
	if err != nil {
		return nil, previewCause("parse", err)
	}
	value, err := a.PreviewFile(ctx, groups, nzb.Password)
	nzb.Password = ""
	if err != nil {
		return nil, previewCause("map", err)
	}
	file := &value
	if err = previewLayout(file); err != nil {
		return nil, err
	}
	if err = u.VerifyFileHead(ctx, file); err != nil {
		return nil, previewCause("head", err)
	}
	// Probe a slice crossing a stored archive boundary, if present.
	if file.FileType == storage.NZBFileTypeRar {
		for _, s := range file.Segments[1:] {
			if s.SegmentDataStart > 0 {
				off := min(file.Size-diagnosticRange, max(int64(0), s.StartOffset-diagnosticRange/2))
				result := u.CheckNews(ctx, previewPlan(file, off))
				switch {
				case strings.HasPrefix(result, "430:"):
					return nil, previewReason("boundary_430")
				case result == "mismatch":
					return nil, previewReason("boundary_mismatch")
				case result == "ambiguous":
					return nil, previewReason("boundary_ambiguous")
				case result != "readable":
					return nil, previewReason("boundary_failed")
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
