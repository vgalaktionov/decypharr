package webdav

import (
	"bytes"
	"errors"
	"io"
	"testing"
)

// chunkReader returns its chunks one per Read, then err.
type chunkReader struct {
	chunks []string
	err    error
}

func (c *chunkReader) Read(p []byte) (int, error) {
	if len(c.chunks) == 0 {
		return 0, c.err
	}
	n := copy(p, c.chunks[0])
	c.chunks = c.chunks[1:]
	return n, nil
}

func TestCopyBodyCommitsOnlyWithData(t *testing.T) {
	missing := errors.New("430 no such article")
	for _, tc := range []struct {
		name      string
		chunks    []string
		readErr   error
		wantErr   error
		committed bool
		body      string
	}{
		{name: "fails before the first byte", readErr: missing, wantErr: missing},
		{name: "ends before the first byte", readErr: io.EOF, wantErr: io.ErrUnexpectedEOF},
		{name: "fails later", chunks: []string{"abc"}, readErr: missing, wantErr: missing, committed: true, body: "abc"},
		{name: "whole body", chunks: []string{"abc", "def"}, readErr: io.EOF, committed: true, body: "abcdef"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var w bytes.Buffer
			committed := false
			err := copyBody(&w, &chunkReader{chunks: tc.chunks, err: tc.readErr}, make([]byte, 16), func() error {
				committed = true
				return nil
			})
			if !errors.Is(err, tc.wantErr) || committed != tc.committed || w.String() != tc.body {
				t.Fatalf("err=%v committed=%v body=%q", err, committed, w.String())
			}
		})
	}
}
