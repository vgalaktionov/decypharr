package usenet

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/parser"
)

func TestPreviewDifferentPost(t *testing.T) {
	raw := []byte(`<nzb><file subject="video.mkv" poster="test" date="123"><groups><group>alt.test</group></groups><segments><segment bytes="1024" number="1">first@test</segment><segment bytes="1024" number="2">second@test</segment></segments></file></nzb>`)
	old := &storage.NZBFile{Segments: []storage.NZBSegment{{MessageID: "<other@test>"}}}
	if checkPost(raw, old) != nil {
		t.Fatal("different post refused")
	}
	// Decode already coalesces repeats within one file. Check cross-file reuse.
	dup := bytes.Replace(raw, []byte("</nzb>"), []byte(`<file subject="other.mkv"><segments><segment bytes="1024" number="1">second@test</segment></segments></file></nzb>`), 1)
	if PreviewReason(checkPost(dup, old)) != "duplicate_article" {
		t.Fatal("duplicate inside candidate mislabeled as original")
	}
	old.Segments[0].MessageID = "<second@test>"
	if PreviewReason(checkPost(raw, old)) != "original_overlap" || PreviewReason(checkPost([]byte("not XML"), nil)) != "invalid_manifest" {
		t.Fatal("aliased or invalid post")
	}
}

func TestPreviewSharedReadBudget(t *testing.T) {
	p := &Preview{}
	p.remaining.Store(8)
	calls := 0
	r := previewReader{context.Background(), p, func(_ context.Context, b []byte, off int64) (int, error) { calls++; return len(b), nil }}
	if n, err := r.ReadAt(make([]byte, 8), 100); n != 8 || err != nil {
		t.Fatal(err)
	}
	if _, err := r.ReadAt(make([]byte, 1), 0); err == nil || calls != 1 {
		t.Fatal("bypassed limit")
	}
}

func TestPreviewReasonRedactsAndPreservesCause(t *testing.T) {
	missing := &nntp.Error{Type: nntp.ErrorTypeArticleNotFound, Code: 430, Message: "secret"}
	for _, tc := range []struct {
		err  error
		want string
	}{
		{fmt.Errorf("private name: %w", missing), "map_430"},
		{errors.Join(parser.ErrRARParse, fmt.Errorf("private filename: %w", missing)), "rar_430"},
		{parser.ErrRAREncrypted, "encrypted"},
		{parser.ErrRARCompressed, "rar_compressed"},
		{parser.ErrPreviewMultiple, "multiple_files"},
		{&nntp.Error{Type: nntp.ErrorTypeConnection, Message: "secret"}, "provider_error"},
		{&nntp.Error{Type: nntp.ErrorTypeAuthentication}, "provider_auth"},
		{context.DeadlineExceeded, "timeout"},
		{errors.New("secret"), "map_failed"},
	} {
		if got := PreviewReason(previewCause("map", tc.err)); got != tc.want {
			t.Errorf("want %s, got %s", tc.want, got)
		}
	}
	if got := PreviewReason(errors.New("secret")); got != "unknown" {
		t.Fatal("untyped reason leaked")
	}
}

func TestPreviewLayoutReasons(t *testing.T) {
	f := &storage.NZBFile{Name: "file.mkv", Size: 200000000, FileType: storage.NZBFileTypeMedia}
	if PreviewReason(previewLayout(f)) != "invalid_extents" {
		t.Fatal("missing segments")
	}
	f.Name = "../video.mkv"
	if PreviewReason(previewLayout(f)) != "unsafe_name" {
		t.Fatal("path traversal")
	}
	f.Name = "file.avi"
	if PreviewReason(previewLayout(f)) != "unsupported_extension" {
		t.Fatal("wrong extension")
	}
}
