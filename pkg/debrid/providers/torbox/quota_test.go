package torbox

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/request"
	"github.com/sirrobot01/decypharr/pkg/debrid/account"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
)

func TestDailyQuota(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(429)
		w.Write([]byte(`{"error":"DAILY_BANDWIDTH_LIMIT_EXCEEDED"}`))
	}))
	defer server.Close()
	tb := testTorbox(server.URL)
	tb.client = request.New(request.WithMaxRetries(2), request.WithRetryableStatus(429))
	_, err := tb.fetchDownloadLink(context.Background(), &account.Account{}, "1", &types.File{Id: "1"})
	if !errors.Is(err, errDailyQuota) || calls.Load() != 1 {
		t.Fatalf("calls=%d err=%v", calls.Load(), err)
	}
	if _, err := tb.SubmitMagnet(nil); !errors.Is(err, errDailyQuota) {
		t.Fatal(err)
	}
	if _, err := tb.GetDownloadLink(context.Background(), "1", nil); !errors.Is(err, errDailyQuota) {
		t.Fatal(err)
	}
	tb.quotaUntil.Store(1)
	if tb.quotaPaused() {
		t.Fatal("cooldown did not expire")
	}
	path := t.TempDir() + "/until"
	t.Setenv("TORBOX_QUOTA_FILE", path)
	if err := os.WriteFile(path, []byte("4102444800"), 0644); err != nil {
		t.Fatal(err)
	}
	if !tb.quotaPaused() {
		t.Fatal("ignored monitor pause")
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if tb.quotaPaused() {
		t.Fatal("did not resume")
	}
}
func TestShortThrottleStillRetries(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(429)
			w.Write([]byte(`{"error":"RATE_LIMITED"}`))
			return
		}
		w.Write([]byte(`{"success":true,"data":"https://example.com/file"}`))
	}))
	defer server.Close()
	tb := testTorbox(server.URL)
	tb.client = request.New(request.WithMaxRetries(1), request.WithRetryableStatus(429))
	link, err := tb.fetchDownloadLink(context.Background(), &account.Account{}, "1", &types.File{Id: "1"})
	if err != nil || calls.Load() != 2 || link.DownloadLink != "https://example.com/file" {
		t.Fatalf("calls=%d err=%v", calls.Load(), err)
	}
}
