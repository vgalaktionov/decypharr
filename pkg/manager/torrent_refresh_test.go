package manager

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/puzpuzpuz/xsync/v4"
	"github.com/rs/zerolog"
	"github.com/sirrobot01/appendstore"
	"github.com/sirrobot01/decypharr/internal/config"
	debrid "github.com/sirrobot01/decypharr/pkg/debrid/common"
	"github.com/sirrobot01/decypharr/pkg/debrid/providers/torbox"
	"github.com/sirrobot01/decypharr/pkg/debrid/types"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

type removalCheck func(string) bool

func (check removalCheck) ConfirmTorrentMissing(_ context.Context, id string) bool { return check(id) }

func TestTorrentRemovalChecks(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	db, err := storage.NewStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	m := &Manager{storage: db, logger: zerolog.Nop()}
	add := func(hash string, id string, fallback bool) {
		e := &storage.Entry{InfoHash: hash, Name: "published-" + hash, ActiveProvider: "box", Providers: map[string]*storage.ProviderEntry{
			"box": {Provider: "box", ID: id, Status: types.TorrentStatusDownloaded},
		}}
		if fallback {
			e.Providers["other"] = &storage.ProviderEntry{Provider: "other", ID: "2", Status: types.TorrentStatusDownloaded}
		}
		if err := db.AddOrUpdate(e); err != nil {
			t.Fatal(err)
		}
	}
	add("a", "1", true)
	add("b", "3", false)
	add("c", "4", false)
	_, updates, deletes, err := m.detectTorrentChanges(t.Context(), "box", nil, removalCheck(func(id string) bool {
		if id == "3" {
			add("b", "5", false)
		}
		return id != "4"
	}))
	if err != nil || len(deletes) != 0 || len(updates) != 1 || updates[0].Name != "published-a" || updates[0].ActiveProvider != "other" || updates[0].HasProvider("box") {
		t.Fatalf("provider switch or concurrent replacement lost: updates %v deletes %v err %v", updates, deletes, err)
	}
	for i := range maxRemovalChecks + 1 {
		add(fmt.Sprint(i), "9", false)
	}
	checked := 0
	_, updates, deletes, err = m.detectTorrentChanges(t.Context(), "box", nil, removalCheck(func(string) bool { checked++; return false }))
	if err != nil || checked != maxRemovalChecks || len(deletes)+len(updates) != 0 {
		t.Fatalf("partial listing: %d checks, %d mutations, %v", checked, len(deletes)+len(updates), err)
	}
}

func TestTorBoxRefreshPreservesPublishedFolder(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	db, err := storage.NewStorage(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	const file = "episode.mkv"
	entry := &storage.Entry{
		InfoHash: "abc", Name: file, OriginalFilename: file, ActiveProvider: "box",
		Files: map[string]*storage.File{file: {Name: file, InfoHash: "abc", Size: 100}},
		Providers: map[string]*storage.ProviderEntry{
			"box": {Provider: "box", ID: "17", Status: types.TorrentStatusDownloaded},
		},
	}
	if err := db.AddOrUpdate(entry); err != nil {
		t.Fatal(err)
	}
	id := entry.Files[file].ID
	// A page boundary moves. The listing omits 17 for one refresh, then
	// returns its shorter provider name. Finally it really is removed.
	var round, checks atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.Method != "GET" || r.URL.Path != "/api/torrents/mylist" || q.Get("bypass_cache") != "true" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL)
		}
		w.Header().Set("Content-Type", "application/json")
		const other = `{"id":18,"hash":"def","name":"Other","download_finished":true,"files":[{"id":1,"name":"other.mkv","absolute_path":"other.mkv","size":1000000000}]}`
		const item = `{"id":17,"hash":"abc","name":"episode","download_finished":true,"files":[{"id":1,"name":"episode.mkv","absolute_path":"episode.mkv","size":1000000000}]}`
		if q.Has("id") {
			if q.Get("id") != "17" || q.Has("offset") {
				t.Errorf("wrong individual lookup: %v", q)
			}
			checks.Add(1)
			if round.Load() == 2 {
				w.WriteHeader(404)
				fmt.Fprint(w, `{"success":true,"error":"ITEM_NOT_FOUND","data":{}}`)
			} else {
				fmt.Fprintf(w, `{"success":true,"data":%s}`, item)
			}
			return
		}
		switch {
		case q.Get("offset") == "0":
			fmt.Fprintf(w, `{"success":true,"data":[%s]}`, other)
		case q.Get("offset") == "1" && round.Load() == 1:
			fmt.Fprintf(w, `{"success":true,"data":[%s]}`, item)
		default:
			fmt.Fprint(w, `{"success":true,"data":[]}`)
		}
	}))
	defer server.Close()
	tb, err := torbox.New(config.Debrid{Name: "box"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	tb.Host = server.URL
	m := &Manager{storage: db, clients: xsync.NewMap[string, debrid.Client](), logger: zerolog.Nop()}
	m.clients.Store("box", tb)
	for i := range int32(3) {
		round.Store(i)
		if err := m.refreshTorrents(t.Context(), "box", tb); err != nil {
			t.Fatal(err)
		}
		item, err := db.GetEntryItem(file)
		got, getErr := db.Get("abc")
		if i == 2 {
			if !errors.Is(err, appendstore.ErrKeyNotFound) || !errors.Is(getErr, appendstore.ErrKeyNotFound) || checks.Load() != 2 {
				t.Fatalf("confirmed removal: folder %v, record %v, checks %d", err, getErr, checks.Load())
			}
			continue
		}
		if err != nil || getErr != nil || got.Name != file || got.OriginalFilename != file || item.Files[file] == nil || item.Files[file].ID != id || got.Files[file].ID != id {
			t.Fatalf("refresh %d lost published path or file identity: folder %v, record %v", i, err, getErr)
		}
		if i == 1 && len(got.Providers["box"].Files) != 1 {
			t.Fatal("provider file mapping was not refreshed")
		}
	}
}
