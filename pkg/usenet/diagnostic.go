package usenet

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"

	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

const diagnosticRange int64 = 65536

// Some direct media posts use 3,000,000-byte yEnc parts. Apply the same
// cap to the stored extent (including archive prefix) and the decoded BODY.
const diagnosticArticleLimit int64 = 4 << 20

// Use the reader's logical output extents, never NZB XML sizes or volume names.
// For stored RARs these already exclude headers and span reordered volumes.
// A historical manifest can include estimates. A 430 identifies an unavailable
// reader dependency, not proof that the original archive layout was correct.
type NewsPlan struct {
	Token    string
	segments []storage.NZBSegment
	archive  bool
}

func newsPlan(f *storage.NZBFile, offset int64) NewsPlan {
	if f == nil || f.IsEncrypted || len(f.EncryptionKey) > 0 || len(f.EncryptionIV) > 0 {
		return NewsPlan{}
	}
	return extentPlan(f, offset, f.Size)
}

// extentPlan validates stored article spans. Only an in-memory encrypted
// preview can have more stored bytes than the logical file size.
func extentPlan(f *storage.NZBFile, offset, storedSize int64) NewsPlan {
	if f.IsDeleted || storedSize < f.Size || f.StartOffset != 0 || offset < 0 || f.Size < diagnosticRange || offset > f.Size-diagnosticRange {
		return NewsPlan{}
	}
	archive := f.FileType == storage.NZBFileTypeRar && f.IsStored
	if !archive && f.FileType != storage.NZBFileTypeMedia {
		return NewsPlan{}
	}
	h := sha256.New()
	fmt.Fprintf(h, "%q/%q/%q/%d/%d/", f.NzbID, f.Name, f.FileType, f.Size, offset)
	var next int64
	p := NewsPlan{archive: archive}
	for _, s := range f.Segments {
		if s.MessageID == "" || strings.ContainsAny(s.MessageID, "\r\n\x00 ") || s.StartOffset != next || s.Bytes <= 0 || s.Bytes > storedSize-next || s.EndOffset != next+s.Bytes-1 || s.SegmentDataStart < 0 || (!archive && s.SegmentDataStart != 0) {
			return NewsPlan{}
		}
		next += s.Bytes
		fmt.Fprintf(h, "%q/%d/%d/%d/", s.MessageID, s.Number, s.Bytes, s.SegmentDataStart)
		if next > offset && s.StartOffset < offset+diagnosticRange {
			if len(p.segments) >= 4 || s.SegmentDataStart > diagnosticArticleLimit || s.Bytes > (diagnosticArticleLimit)-s.SegmentDataStart {
				return NewsPlan{}
			}
			p.segments = append(p.segments, s)
		}
	}
	if next != storedSize || len(p.segments) == 0 {
		return NewsPlan{}
	}
	p.Token = fmt.Sprintf("%s:%d:%x", f.FileType, len(p.segments), h.Sum(nil))
	return p
}

func (u *Usenet) NewsPlan(id, category, name string, size, offset int64) NewsPlan {
	header, err := u.nzbStorage.GetNZBHeader(id)
	if err != nil || header == nil || header.ID != id || header.Category != category || (category != "sonarr" && category != "radarr" && category != "tbmigration") {
		return NewsPlan{}
	}
	matches := 0
	for _, candidate := range header.Files {
		if candidate.Name == name && !candidate.IsDeleted {
			matches++
		}
	}
	if matches != 1 {
		return NewsPlan{}
	}
	f, err := u.getFile(id, name)
	if err != nil || f.NzbID != id || f.Name != name || f.Size != size {
		return NewsPlan{}
	}
	return newsPlan(f, offset)
}

type diagnosticFetch func(context.Context, string) (int64, *nntp.YencMetadata, error)

func (p NewsPlan) check(ctx context.Context, fetch diagnosticFetch) string {
	if p.Token == "" {
		return "ambiguous"
	}
	missing := 0
	for i, s := range p.segments {
		if ctx.Err() != nil {
			return "inconclusive"
		}
		n, m, err := fetch(ctx, s.MessageID)
		if err != nil {
			var e *nntp.Error
			if errors.As(err, &e) && e.Code == 430 && e.Type == nntp.ErrorTypeArticleNotFound {
				missing |= 1 << i
				continue
			}
			return "inconclusive"
		}
		if m == nil || n <= 0 || n > diagnosticArticleLimit || m.PartSize != n || m.Size < n || m.Offset < 0 || m.Offset > m.Size-n ||
			m.Begin != m.Offset+1 || m.End != m.Offset+n || s.SegmentDataStart+s.Bytes > n ||
			(!p.archive && (n != s.Bytes || m.Offset != s.StartOffset)) {
			return "mismatch"
		}
	}
	if missing != 0 {
		return fmt.Sprintf("430:%d", missing)
	}
	return "readable"
}

func (u *Usenet) CheckNews(ctx context.Context, p NewsPlan) string {
	return p.check(ctx, u.nntp.DiagnosticBody)
}

// RecoveryCheck is stricter than a diagnostic. Both configured providers
// must participate in a missing result. Controls also exercise both pools.
func (u *Usenet) RecoveryCheck(ctx context.Context, p NewsPlan, control bool) string {
	if u.nntp == nil || !u.nntp.RecoveryProviders() {
		return "inconclusive"
	}
	if control {
		if len(p.segments) != 1 {
			return "inconclusive"
		}
		for i := range 2 {
			if p.check(ctx, func(ctx context.Context, id string) (int64, *nntp.YencMetadata, error) {
				return u.nntp.ControlBody(ctx, id, i)
			}) != "readable" {
				return "inconclusive"
			}
		}
		return "readable"
	}
	return u.CheckNews(ctx, p)
}
