package usenet

import (
	"context"
	"testing"

	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/fs/reader"
)

type missingCursor struct{ reader.ReadCursor }

func (missingCursor) ReadAtContext(context.Context, []byte, int64) (int, error) {
	return 0, &nntp.Error{Type: nntp.ErrorTypeArticleNotFound}
}

func TestMissingArticleDoesNotBlockFileReopen(t *testing.T) {
	client := &Usenet{}
	file := &storage.NZBFile{NzbID: "download-1", Name: "movie.mkv", Segments: []storage.NZBSegment{{MessageID: "segment-1"}, {MessageID: "segment-2"}}}
	h := &FileHandle{u: client, entry: &fsEntry{}, cursor: missingCursor{}}
	if _, err := h.ReadAtContext(t.Context(), make([]byte, 1), 0); !customerror.IsArticleNotFoundError(err) {
		t.Fatalf("error = %v, want typed article-not-found", err)
	}
	if err := client.preStreamChecks(file); err != nil {
		t.Fatalf("reopen blocked: %v", err)
	}
}
