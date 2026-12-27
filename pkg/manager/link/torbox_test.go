package link

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

type testTorBox struct {
	debrid.Client
	url     string
	deletes int
	paused  bool
}

func (c *testTorBox) GetDownloadLink(_ context.Context, id string, f *types.File) (types.DownloadLink, error) {
	if c.paused {
		return types.DownloadLink{}, errors.New("quota paused")
	}
	path := "/old"
	if c.deletes > 0 {
		path = "/new"
	}
	return types.DownloadLink{Debrid: "torbox", Filename: f.Name, Link: f.Link, DownloadLink: c.url + path}, nil
}

func (c *testTorBox) DeleteLink(dl types.DownloadLink) error {
	c.deletes++
	return nil
}

func TestTorBoxHeadRecovery(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "HEAD" {
			t.Error("unexpected request")
		}
		if r.URL.Path == "/old" {
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	clients := xsync.NewMap[string, debrid.Client]()
	tb := &testTorBox{url: server.URL}
	clients.Store("torbox", tb)
	s := New(clients, nil, nil, nil, server.Client(), 0, zerolog.Nop())
	entry := &storage.Entry{
		ActiveProvider: "torbox",
		Files:          map[string]*storage.File{"film": {Name: "film", Size: 100}},
		Providers: map[string]*storage.ProviderEntry{
			"torbox": {ID: "10", Files: map[string]*storage.ProviderFile{"film": {Id: "0", Link: "torbox://10/0"}}},
		},
	}
	var wg sync.WaitGroup
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dl, err := s.GetLink(context.Background(), entry, "film")
			if err != nil || dl.DownloadLink != server.URL+"/new" {
				t.Error("refresh failed")
			}
		}()
	}
	wg.Wait()
	if tb.deletes != 1 {
		t.Fatalf("invalidations %d", tb.deletes)
	}
	if _, ok := s.validated.Load(server.URL + "/old"); ok {
		t.Fatal("remembered stale 404")
	}
	if !ErrorCodeToLinkError("404").IsPermanent() {
		t.Fatal("provider API semantics changed")
	}
	tb.paused = true
	if _, err := s.GetLink(context.Background(), entry, "film"); err == nil || tb.deletes != 1 {
		t.Fatal("quota bypass")
	}
}
