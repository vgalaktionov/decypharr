package usenet

import (
	"context"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"testing"
)

func diagFile() *storage.NZBFile {
	return &storage.NZBFile{NzbID: "release", Name: "video", FileType: storage.NZBFileTypeRar, IsStored: true, Size: 300000, Segments: []storage.NZBSegment{
		{MessageID: "vol2", StartOffset: 0, EndOffset: 99999, Bytes: 100000, SegmentDataStart: 123},
		{MessageID: "vol1", StartOffset: 100000, EndOffset: 199999, Bytes: 100000, SegmentDataStart: 56},
		{MessageID: "end", StartOffset: 200000, EndOffset: 299999, Bytes: 100000}}}
}

func TestNewsExtent(t *testing.T) {
	f := diagFile()
	p := newsPlan(f, 99999)
	if len(p.segments) != 2 || p.segments[0].MessageID != "vol2" || p.segments[1].MessageID != "vol1" || len(newsPlan(f, 100000).segments) != 1 || len(newsPlan(f, 100000-65536).segments) != 1 {
		t.Fatal("range boundary")
	}
	f.Segments[2].MessageID = "changed"
	if newsPlan(f, 99999).Token == p.Token {
		t.Fatal("manifest change")
	}
	for _, edit := range []func(*storage.NZBFile){
		func(f *storage.NZBFile) { f.IsStored = false }, func(f *storage.NZBFile) { f.IsEncrypted = true },
		func(f *storage.NZBFile) { f.Segments[1].StartOffset++ }, func(f *storage.NZBFile) { f.Segments[1].StartOffset-- },
		func(f *storage.NZBFile) { f.Segments[2].EndOffset++ }, func(f *storage.NZBFile) { f.Size++ },
		func(f *storage.NZBFile) { f.Segments[0].SegmentDataStart = -1 }, func(f *storage.NZBFile) { f.FileType = "7z" },
	} {
		f := diagFile()
		edit(f)
		if newsPlan(f, 0).Token != "" {
			t.Fatal("unsafe plan")
		}
	}
}

func TestNewsFreshBodies(t *testing.T) {
	p := newsPlan(diagFile(), 99999)
	for _, tc := range []struct {
		code int
		want string
	}{{0, "readable"}, {430, "430:2"}, {423, "inconclusive"}, {222, "inconclusive"}, {503, "inconclusive"}, {-1, "mismatch"}} {
		calls := 0
		fetch := func(_ context.Context, id string) (int64, *nntp.YencMetadata, error) {
			calls++
			if id == "vol1" && tc.code > 0 {
				return 0, nil, &nntp.Error{Type: nntp.ErrorTypeArticleNotFound, Code: tc.code}
			}
			n := int64(100123)
			if id == "vol1" && tc.code < 0 {
				n = 100055
			}
			return n, &nntp.YencMetadata{PartSize: n, Size: n, Begin: 1, End: n}, nil
		}
		for range 2 {
			if got := p.check(context.Background(), fetch); got != tc.want {
				t.Fatalf("%v: %s", tc, got)
			}
		}
		if calls != 4 {
			t.Fatal("cache or speculative read")
		}
	}
}

func TestNewsMediaAndLimit(t *testing.T) {
	f := diagFile()
	f.FileType = "media"
	for i := range f.Segments {
		f.Segments[i].SegmentDataStart = 0
	}
	p := newsPlan(f, 100000)
	if p.Token == "" {
		t.Fatal("media")
	}
	if p.check(context.Background(), func(context.Context, string) (int64, *nntp.YencMetadata, error) {
		return 100000, &nntp.YencMetadata{Size: 300000, Begin: 1, End: 100000, PartSize: 100000}, nil
	}) != "mismatch" {
		t.Fatal("accepted wrong yEnc offset")
	}
	f.Size = 80000
	f.Segments = nil
	for i := int64(0); i < f.Size; i += 16000 {
		f.Segments = append(f.Segments, storage.NZBSegment{MessageID: "a", StartOffset: i, EndOffset: i + 15999, Bytes: 16000})
	}
	if newsPlan(f, 0).Token != "" {
		t.Fatal("more than four articles")
	}
}

func TestDiagnosticLargeArticles(t *testing.T) {
	for _, size := range []int64{3000000, diagnosticArticleLimit, diagnosticArticleLimit + 1} {
		for _, prefix := range []int64{0, 512} {
			length := size - prefix
			f := &storage.NZBFile{FileType: storage.NZBFileTypeMedia, Size: length, Segments: []storage.NZBSegment{
				{MessageID: "part", Bytes: length, EndOffset: length - 1, SegmentDataStart: prefix},
			}}
			if prefix != 0 {
				f.FileType = storage.NZBFileTypeRar
				f.IsStored = true
			}
			p := newsPlan(f, 0)
			if size > diagnosticArticleLimit {
				if p.Token != "" {
					t.Fatal("accepted oversized stored extent")
				}
				continue
			}
			for _, n := range []int64{size, size - 1, diagnosticArticleLimit + 1} {
				want := "mismatch"
				if n == size {
					want = "readable"
				}
				got := p.check(context.Background(), func(context.Context, string) (int64, *nntp.YencMetadata, error) {
					return n, &nntp.YencMetadata{Size: n, PartSize: n, Begin: 1, End: n}, nil
				})
				if got != want {
					t.Fatalf("size=%d prefix=%d decoded=%d got %q want %q", size, prefix, n, got, want)
				}
			}
			if got := p.check(context.Background(), func(context.Context, string) (int64, *nntp.YencMetadata, error) {
				return 0, nil, &nntp.Error{Type: nntp.ErrorTypeArticleNotFound, Code: 430}
			}); got != "430:1" {
				t.Fatalf("missing article: %s", got)
			}
		}
	}
}

func TestNewsPlanRequiresMatchingMigrationManifest(t *testing.T) {
	u := &Usenet{nzbStorage: &NZBStorage{metaDir: t.TempDir()}}
	f := diagFile()
	for _, category := range []string{"tbmigration", "whisparr", "sonarr"} {
		if err := u.nzbStorage.AddNZB(&storage.NZB{ID: f.NzbID, Category: category, Files: []storage.NZBFile{*f}}); err != nil {
			t.Fatal(err)
		}
		for _, claim := range []string{"tbmigration", "whisparr", "sonarr"} {
			plan := u.NewsPlan(f.NzbID, claim, f.Name, f.Size, 99999)
			want := claim == category && category != "whisparr"
			if (plan.Token != "") != want || want && len(plan.segments) != 2 {
				t.Fatalf("manifest %s claim %s", category, claim)
			}
		}
	}
}
