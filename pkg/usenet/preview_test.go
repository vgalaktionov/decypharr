package usenet

import (
	"context"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"testing"
)

func TestPreviewDifferentPost(t *testing.T) {
	raw := []byte(`<nzb><file subject="video.mkv" poster="test" date="123"><groups><group>alt.test</group></groups><segments><segment bytes="1024" number="1">first@test</segment><segment bytes="1024" number="2">second@test</segment></segments></file></nzb>`)
	old := &storage.NZBFile{Segments: []storage.NZBSegment{{MessageID: "<other@test>"}}}
	if !differentPost(raw, old) {
		t.Fatal("different post refused")
	}
	old.Segments[0].MessageID = "<second@test>"
	if differentPost(raw, old) || differentPost([]byte("not XML"), nil) {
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
