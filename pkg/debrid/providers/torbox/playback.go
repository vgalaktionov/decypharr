package torbox

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/sirrobot01/decypharr/internal/request"
)

// PlaybackRange bypasses cached links and the VFS. Never expose a signed URL.
// A stale listing or API error cannot prove that a file is missing.
func (tb *Torbox) PlaybackRange(ctx context.Context, ids, hash, name string, size, offset int64) string {
	tid, fid, ok := strings.Cut(ids, "/")
	if !ok || hash == "" || offset < 0 || offset > size-65536 || tb.quotaPaused() {
		return "unknown"
	}
	var info APIResponse[json.RawMessage]
	resp, err := tb.doGetWithClient(ctx, tb.client, "/api/torrents/mylist", map[string]string{"id": tid, "bypass_cache": "true"}, &info)
	if err != nil || resp.StatusCode != 200 || !info.Success || info.Data == nil || !matchesPlayback(*info.Data, tid, fid, hash, name, size) || tb.quotaPaused() {
		return "unknown"
	}
	var link DownloadLinksResponse
	resp, err = tb.doGetWithClient(request.WithRetryVeto(ctx, tb.dailyQuota), tb.client, "/api/torrents/requestdl", map[string]string{
		"token": tb.APIKey, "torrent_id": tid, "file_id": fid, "redirect": "false"}, &link)
	if err != nil || resp.StatusCode != 200 || !link.Success || link.Data == nil || tb.quotaPaused() {
		return "unknown"
	}
	return playbackRange(ctx, http.DefaultTransport, *link.Data, offset, size)
}

func playbackRange(ctx context.Context, transport http.RoundTripper, raw string, offset, size int64) string {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || u.Port() != "" {
		return "unknown"
	}
	host := strings.ToLower(u.Hostname())
	if host == "api.torbox.app" || !(strings.HasSuffix(host, ".tb-cdn.st") || strings.HasSuffix(host, ".tb-cdn.earth") || strings.HasSuffix(host, ".torbox.app")) {
		return "unknown"
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, raw, nil)
	if err != nil {
		return "unknown"
	}
	end := offset + 65535
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", offset, end))
	req.Header.Set("Accept-Encoding", "identity")
	client := http.Client{Transport: transport, Timeout: 12 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return "unknown"
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case 404, 410:
		return "missing"
	case 206:
		if resp.Header.Get("Content-Range") == fmt.Sprintf("bytes %d-%d/%d", offset, end, size) {
			if _, err := io.CopyN(io.Discard, resp.Body, 65536); err == nil {
				return "readable"
			}
		}
	}
	return "unknown"
}

func matchesPlayback(data json.RawMessage, tid, fid, hash, name string, size int64) bool {
	var t struct {
		ID       int
		Hash     string
		Finished bool `json:"download_finished"`
		Present  bool `json:"download_present"`
		Files    []struct {
			ID   *int
			Name string
			Size int64
		}
	}
	if len(data) > 0 && data[0] == '[' {
		var rows []json.RawMessage
		if json.Unmarshal(data, &rows) != nil || len(rows) != 1 {
			return false
		}
		data = rows[0]
	}
	if json.Unmarshal(data, &t) != nil || t.ID <= 0 || strconv.Itoa(t.ID) != tid || !strings.EqualFold(t.Hash, hash) || !t.Finished || !t.Present {
		return false
	}
	matched := false
	for _, f := range t.Files {
		if f.ID == nil {
			return false
		}
		if strconv.Itoa(*f.ID) == fid || path.Base(f.Name) == name {
			if matched || strconv.Itoa(*f.ID) != fid || path.Base(f.Name) != name || f.Size != size {
				return false
			}
			matched = true
		}
	}
	return matched
}
