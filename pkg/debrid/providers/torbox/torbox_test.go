package torbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/request"
	"github.com/sirrobot01/decypharr/internal/utils"
	"github.com/sirrobot01/decypharr/pkg/debrid/account"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

func TestSubmissionRequestsUseDedicatedClient(t *testing.T) {
	config.SetConfigPath(t.TempDir())

	var (
		mu    sync.Mutex
		lanes []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		lanes = append(lanes, r.Header.Get("X-Lane"))
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/torrents/createtorrent":
			_, _ = fmt.Fprint(w, `{"success":true,"data":{"torrent_id":17,"hash":"ABC"}}`)
		case r.Method == http.MethodGet && r.URL.Path == "/api/torrents/mylist":
			_, _ = fmt.Fprint(w, `{"success":true,"data":{"id":17,"name":"Release.mkv","size":100,"progress":1,"download_state":"completed","download_finished":true,"created_at":"2026-01-02T03:04:05Z","hash":"ABC","files":[{"id":1,"name":"Release.mkv","absolute_path":"Release.mkv","size":100}]}}`)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	tb := testTorbox(server.URL)
	tb.client = request.New(
		request.WithHeaders(map[string]string{"X-Lane": "main"}),
		request.WithMaxRetries(0),
	)
	tb.submitClient = request.New(
		request.WithHeaders(map[string]string{"X-Lane": "submit"}),
		request.WithMaxRetries(0),
	)

	torrent := &types.Torrent{
		Magnet: &utils.Magnet{Link: "magnet:?xt=urn:btih:ABC"},
	}
	added, err := tb.SubmitMagnet(torrent)
	if err != nil {
		t.Fatalf("SubmitMagnet() error = %v", err)
	}
	if _, err := tb.CheckStatus(added); err != nil {
		t.Fatalf("CheckStatus() error = %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(lanes, []string{"submit", "submit"}) {
		t.Fatalf("request lanes = %v, want dedicated submission lane", lanes)
	}
}

func TestConfirmTorrentMissing(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	const missing = `{"success":true,"error":"ITEM_NOT_FOUND","data":{}}`
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   bool
	}{
		{"missing", 404, missing, true},
		{"missing with null", 404, `{"success":false,"error":"ITEM_NOT_FOUND","data":null}`, true},
		{"contradictory data", 404, `{"error":"ITEM_NOT_FOUND","data":{"id":17}}`, false},
		{"account", 404, `{"error":"USER_NOT_FOUND"}`, false},
		{"endpoint", 404, `{"error":"ENDPOINT_NOT_FOUND","detail":"ITEM_NOT_FOUND"}`, false},
		{"proxy", 404, "<html>not found</html>", false},
		{"too large", 404, missing + strings.Repeat(" ", 8192), false},
		{"invalid", 404, missing + "!", false},
		{"rate limit", 429, missing, false},
		{"outage", 503, missing, false},
		{"wrong status", 200, missing, false},
		{"present", 200, `{"success":true,"data":[{"id":17}]}`, false},
		{"empty", 200, `{"success":true,"data":[]}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			}))
			defer server.Close()
			if got := testTorbox(server.URL).ConfirmTorrentMissing(t.Context(), "17"); got != tc.want {
				t.Fatalf("confirmed = %v, want %v", got, tc.want)
			}
		})
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("unexpected request for invalid or cancelled check")
	}))
	defer server.Close()
	tb := testTorbox(server.URL)
	for _, id := range []string{"", "0", "-1", "12&offset=0"} {
		if tb.ConfirmTorrentMissing(t.Context(), id) {
			t.Fatal("invalid ID accepted")
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if tb.ConfirmTorrentMissing(ctx, "17") {
		t.Fatal("cancellation accepted as deletion")
	}
}

func TestGetTorrentsBypassesTorboxCache(t *testing.T) {
	config.SetConfigPath(t.TempDir())

	var (
		mu      sync.Mutex
		offsets []string
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.URL.Query().Get("bypass_cache"); got != "true" {
			t.Errorf("bypass_cache = %q, want true", got)
		}

		offset := r.URL.Query().Get("offset")
		mu.Lock()
		offsets = append(offsets, offset)
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		if offset == "0" {
			_, _ = fmt.Fprint(w, `{"success":true,"data":[{"id":17,"name":"Release.mkv","size":100,"progress":1,"download_state":"completed","download_finished":true,"created_at":"2026-01-02T03:04:05Z","hash":"ABC","files":[{"id":1,"name":"Release.mkv","absolute_path":"Release.mkv","size":100}]}]}`)
			return
		}
		_, _ = fmt.Fprint(w, `{"success":true,"data":[]}`)
	}))
	t.Cleanup(server.Close)

	tb := testTorbox(server.URL)
	torrents, err := tb.GetTorrents()
	if err != nil {
		t.Fatalf("GetTorrents() error = %v", err)
	}
	if len(torrents) != 1 || torrents[0].Id != "17" {
		t.Fatalf("GetTorrents() = %#v, want torrent 17", torrents)
	}

	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(offsets, []string{"0", "1"}) {
		t.Fatalf("offsets = %v, want [0 1]", offsets)
	}
}

func TestGetTorrentsReturnsPaginationErrors(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("offset") == "0" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprint(w, `{"success":true,"data":[{"id":17,"name":"Release.mkv","created_at":"2026-01-02T03:04:05Z"}]}`)
			return
		}
		http.Error(w, "temporary failure", http.StatusInternalServerError)
	}))
	t.Cleanup(server.Close)

	tb := testTorbox(server.URL)
	torrents, err := tb.GetTorrents()
	if err == nil {
		t.Fatal("GetTorrents() error = nil, want pagination error")
	}
	if torrents != nil {
		t.Fatalf("GetTorrents() torrents = %#v, want nil after pagination error", torrents)
	}
	if got := err.Error(); !strings.Contains(got, "get TorBox torrents at offset 1:") {
		t.Fatalf("GetTorrents() error = %q, want offset context", got)
	}
}

func TestGetTorrentAcceptsObjectAndArrayResponses(t *testing.T) {
	tests := map[string]string{
		"object": `{"success":true,"data":{"id":17,"name":"Release.mkv","size":100,"progress":1,"download_state":"completed","download_finished":true,"created_at":"2026-01-02T03:04:05Z","hash":"ABC","files":[{"id":1,"name":"Release.mkv","absolute_path":"Release.mkv","size":100}]}}`,
		"array":  `{"success":true,"data":[{"id":17,"name":"Release.mkv","size":100,"progress":1,"download_state":"completed","download_finished":true,"created_at":"2026-01-02T03:04:05Z","hash":"ABC","files":[{"id":1,"name":"Release.mkv","absolute_path":"Release.mkv","size":100}]}]}`,
	}

	for name, body := range tests {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprint(w, body)
			}))
			t.Cleanup(server.Close)

			torrent, err := testTorbox(server.URL).GetTorrent("17")
			if err != nil {
				t.Fatalf("GetTorrent() error = %v", err)
			}
			if torrent.Id != "17" || torrent.InfoHash != "ABC" || len(torrent.Files) != 1 {
				t.Fatalf("GetTorrent() = %#v, want torrent 17 with one file", torrent)
			}
		})
	}
}

func TestSharedAccountKeepsTorBoxTorrent(t *testing.T) {
	t.Setenv("TORBOX_PRESERVE_ACCOUNT_TORRENTS", "true")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected provider request: %s %s", r.Method, r.URL.Path)
	}))
	defer server.Close()
	client := testTorbox(server.URL)
	if err := client.DeleteTorrent("42"); err != nil {
		t.Fatal(err)
	}
	if err := client.DeleteTorrent("invalid"); err == nil {
		t.Fatal("expected invalid ID to fail")
	}
}

func TestDeleteTorrentUsesControlEndpoint(t *testing.T) {
	t.Setenv("TORBOX_PRESERVE_ACCOUNT_TORRENTS", "")
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("method = %s, want POST", r.Method)
		}
		if r.URL.Path != "/api/torrents/controltorrent" {
			t.Errorf("path = %q, want /api/torrents/controltorrent", r.URL.Path)
		}
		var payload struct {
			TorrentID int    `json:"torrent_id"`
			Operation string `json:"operation"`
			All       bool   `json:"all"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		if payload.TorrentID != 42 || payload.Operation != "delete" || payload.All {
			t.Errorf("payload = %#v, want torrent 42 delete operation", payload)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"success":true,"detail":"Torrent deleted successfully"}`)
	}))
	t.Cleanup(server.Close)

	if err := testTorbox(server.URL).DeleteTorrent("42"); err != nil {
		t.Fatalf("DeleteTorrent() error = %v", err)
	}
}

func testTorbox(host string) *Torbox {
	return &Torbox{
		Host:   host,
		client: request.New(request.WithMaxRetries(0)),
		logger: zerolog.Nop(),
		config: config.Debrid{Name: "torbox"},
	}
}

func TestAvailabilityPreservesKeysAndReportsIncompleteBatches(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if calls > 1 {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		_, _ = fmt.Fprint(w, `{"success":true,"data":{"abc":{"size":100}}}`)
	}))
	defer server.Close()
	hashes := []string{"abc", "AbC", "missing"}
	for len(hashes) < 100 {
		hashes = append(hashes, fmt.Sprintf("hash%d", len(hashes)))
	}
	hashes = append(hashes, "unchecked")
	result, err := testTorbox(server.URL).IsAvailable(hashes)
	if err == nil {
		t.Fatal("failed batch returned no error")
	}
	if !result["abc"] || !result["AbC"] {
		t.Fatalf("input spelling was lost: %v", result)
	}
	if cached, checked := result["missing"]; !checked || cached {
		t.Fatalf("cache miss = %v, %v", cached, checked)
	}
	if _, checked := result["unchecked"]; checked {
		t.Fatal("failed batch reported a result")
	}
}

func TestSubmitMagnetAcceptsObjectAndArrayResponses(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)

	tests := map[string]string{
		"object": `{"success":true,"data":{"torrent_id":17,"hash":"abc"}}`,
		"array":  `{"success":true,"data":[{"id":9,"hash":"other"},{"id":17,"hash":"ABC"}]}`,
	}

	for name, body := range tests {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = fmt.Fprint(w, body)
			}))
			t.Cleanup(server.Close)

			torrent, err := testTorbox(server.URL).SubmitMagnet(&types.Torrent{
				InfoHash: "abc",
				Magnet:   &utils.Magnet{Link: "magnet:?xt=urn:btih:abc"},
			})
			if err != nil {
				t.Fatalf("SubmitMagnet() error = %v", err)
			}
			if torrent.Id != "17" {
				t.Fatalf("SubmitMagnet() id = %q, want 17", torrent.Id)
			}
		})
	}
}

func TestFetchDownloadLinkResolvesCDNURL(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/torrents/requestdl" || r.URL.Query().Get("redirect") != "false" {
			t.Errorf("request = %s, want requestdl with redirect=false", r.URL)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprint(w, `{"success":true,"data":"https://store-1.tb-cdn.st/file?token=x"}`)
	}))
	t.Cleanup(server.Close)

	dl, err := testTorbox(server.URL).fetchDownloadLink(t.Context(), &account.Account{Token: "key"}, "7", &types.File{Id: "3", Name: "a.mkv"})
	if err != nil {
		t.Fatal(err)
	}
	if dl.DownloadLink != "https://store-1.tb-cdn.st/file?token=x" {
		t.Fatalf("DownloadLink = %q, want the CDN URL", dl.DownloadLink)
	}
}

func TestFetchDownloadLinkFallsBackToRedirectURL(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "busy", http.StatusTooManyRequests)
	}))
	t.Cleanup(server.Close)

	dl, err := testTorbox(server.URL).fetchDownloadLink(t.Context(), &account.Account{Token: "key"}, "7", &types.File{Id: "3", Name: "a.mkv"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(dl.DownloadLink, "/api/torrents/requestdl?") || !strings.Contains(dl.DownloadLink, "redirect=true") {
		t.Fatalf("DownloadLink = %q, want the redirect URL", dl.DownloadLink)
	}
}

func TestSubmitMagnetOnlyExplicitCacheMiss(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	const miss = `{"success":false,"error":"DOWNLOAD_NOT_CACHED","detail":"private detail","data":null}`
	for _, tc := range []struct {
		name               string
		status             int
		body               string
		uncached, wantMiss bool
	}{
		{"cached-only refusal", 404, miss, false, true},
		{"uncached allowed", 404, miss, true, false},
		{"wrong endpoint", 404, `{"success":false,"error":"ENDPOINT_NOT_FOUND"}`, false, false},
		{"different error", 404, `{"success":false,"error":"ITEM_NOT_FOUND","detail":"DOWNLOAD_NOT_CACHED"}`, false, false},
		{"missing success", 404, `{"error":"DOWNLOAD_NOT_CACHED"}`, false, false},
		{"null success", 404, `{"success":null,"error":"DOWNLOAD_NOT_CACHED"}`, false, false},
		{"contradictory", 404, `{"success":true,"error":"DOWNLOAD_NOT_CACHED"}`, false, false},
		{"proxy", 404, "<html>not found</html>", false, false},
		{"empty", 404, "", false, false},
		{"malformed", 404, miss + "junk", false, false},
		{"oversize", 404, miss + strings.Repeat(" ", 8192), false, false},
		{"authentication", 401, miss, false, false},
		{"authorization", 403, miss, false, false},
		{"conflict", 409, miss, false, false},
		{"rate limit", 429, miss, false, false},
		{"quota", 429, `{"success":false,"error":"DAILY_BANDWIDTH_LIMIT_EXCEEDED"}`, false, false},
		{"outage", 500, miss, false, false},
		{"gateway", 502, miss, false, false},
		{"success status", 200, miss, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/api/torrents/createtorrent" || (r.FormValue("add_only_if_cached") == "true") == tc.uncached || r.FormValue("as_queued") != "" {
					t.Error("unexpected create request or cache policy")
				}
				w.WriteHeader(tc.status)
				fmt.Fprint(w, tc.body)
			}))
			t.Cleanup(server.Close)
			got, err := testTorbox(server.URL).SubmitMagnet(&types.Torrent{
				Magnet: &utils.Magnet{Link: "magnet:?xt=urn:btih:abc"}, DownloadUncached: tc.uncached,
			})
			if got != nil || err == nil || errors.Is(err, customerror.ErrCachedOnlyMiss) != tc.wantMiss || strings.Contains(err.Error(), "private detail") {
				t.Fatalf("got %v, err %v, want cache miss %v", got, err, tc.wantMiss)
			}
		})
	}
}
