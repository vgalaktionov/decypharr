package torbox

import (
	"io"
	"net/http"
	"strings"
	"testing"
)

type playbackTransport func(*http.Request) (*http.Response, error)

func (f playbackTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestPlaybackRange(t *testing.T) {
	for _, tc := range []struct {
		code, length int
		want         string
	}{
		{206, 65536, "readable"}, {206, 65535, "unknown"}, {200, 65536, "unknown"}, {503, 0, "unknown"}, {403, 0, "unknown"}, {404, 0, "missing"}, {410, 0, "missing"}, {429, 0, "unknown"},
	} {
		transport := playbackTransport(func(r *http.Request) (*http.Response, error) {
			if r.Header.Get("Range") != "bytes=17-65552" {
				t.Fatal("wrong offset")
			}
			return &http.Response{StatusCode: tc.code, Header: http.Header{"Content-Range": {"bytes 17-65552/90000"}}, Body: io.NopCloser(strings.NewReader(strings.Repeat("x", tc.length)))}, nil
		})
		if got := playbackRange(t.Context(), transport, "https://edge.tb-cdn.st/file", 17, 90000); got != tc.want {
			t.Fatalf("%d: %s", tc.code, got)
		}
	}
}
func TestPlaybackMatchesOnePresentFile(t *testing.T) {
	row := `{"id":11,"hash":"abc","download_present":true,"download_finished":true,"files":[{"id":0,"name":"dir/f","size":90000}]}`
	for _, s := range []string{row, "[" + row + "]", "[" + row + "," + row + "]", strings.Replace(row, "true", "false", 1), strings.Replace(row, `"id":0,`, "", 1), strings.Replace(row, "90000", "90001", 1)} {
		if matchesPlayback([]byte(s), "11", "0", "abc", "f", 90000) != (s == row || s == "["+row+"]") {
			t.Fatal(s)
		}
	}
}
