package torbox

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/customerror"
	"github.com/sirrobot01/decypharr/internal/request"
)

func TestCheckFileHonorsCancellation(t *testing.T) {
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	for _, cancelBefore := range []bool{true, false} {
		name := "during request"
		if cancelBefore {
			name = "before request"
		}
		t.Run(name, func(t *testing.T) {
			started := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				close(started)
				<-r.Context().Done()
			}))
			defer server.Close()
			provider := &Torbox{Host: server.URL, client: request.New(request.WithMaxRetries(0))}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if cancelBefore {
				provider.downloadPresentUntil = time.Now().Add(time.Minute)
				cancel()
			}
			done := make(chan error, 1)
			go func() { done <- provider.CheckFile(ctx, "hash", "torbox://17/1") }()
			if !cancelBefore {
				select {
				case <-started:
				case <-time.After(3 * time.Second):
					t.Fatal("request did not start")
				}
				cancel()
			}
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("CheckFile = %v, want context.Canceled", err)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("check did not stop after cancellation")
			}
		})
	}
}

func TestCheckFileRefreshesAndDefersUnknown(t *testing.T) {
	for _, tc := range []struct {
		body             string
		healthy, missing bool
	}{
		{`{"success":true,"data":[{"id":17,"download_present":true}]}`, true, false},
		{`{"success":true,"data":[{"id":17,"download_present":false}]}`, false, true},
		{`{"success":true,"data":[{"id":17}]}`, false, false},
		{`{"success":true,"data":[]}`, false, false},
		{`{"success":false}`, false, false},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("offset") == "0" {
				io.WriteString(w, tc.body)
			} else {
				io.WriteString(w, `{"success":true,"data":[]}`)
			}
		}))
		tb := testTorbox(server.URL)
		tb.downloadPresentCache = map[string]bool{"17": true, "18": true}
		err := tb.CheckFile(t.Context(), "hash", "torbox://17/1")
		server.Close()
		if (err == nil) != tc.healthy || errors.Is(err, customerror.HosterUnavailableError) != tc.missing {
			t.Fatalf("%v: %v", tc, err)
		}
		if err := tb.CheckFile(t.Context(), "hash", "torbox://18/1"); err == nil || errors.Is(err, customerror.HosterUnavailableError) {
			t.Fatalf("stale placement: %v", err)
		}
	}
}
