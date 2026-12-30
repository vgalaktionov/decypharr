package webdav

import (
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"net/http/httptest"
	"testing"
)

func TestNewsGuard(t *testing.T) {
	e := &storage.Entry{InfoHash: "entry", Category: "sonarr", Protocol: config.ProtocolNZB, ActiveProvider: "usenet", Files: map[string]*storage.File{"file": {Name: "file", Size: 100}}}
	e.AddUsenetProvider(&storage.NZB{ID: "entry", Files: []storage.NZBFile{{Name: "file"}}})
	if !publicNews(e, "entry", "file", 100) || publicNews(e, "other", "file", 100) || publicNews(e, "entry", "file", 99) {
		t.Fatal("identity")
	}
	e.Providers["usenet"].Files = nil
	if !publicNews(e, "entry", "file", 100) {
		t.Fatal("pre-parse provider")
	}
	e.Providers["usenet"].ID = "different"
	if publicNews(e, "entry", "file", 100) {
		t.Fatal("remapped entry")
	}
	e.Providers["usenet"].ID = "entry"
	e.Category = "tbmigration"
	if publicNews(e, "entry", "file", 100) || new(Handler).diagnosticNews(e, "entry", "file", 100) {
		t.Fatal("migration category alone authorized a diagnostic")
	}
	for _, category := range []string{"", "whisparr", "unexpected"} {
		e.Category = category
		if publicNews(e, "entry", "file", 100) {
			t.Fatal("category")
		}
	}
	req := httptest.NewRequest("HEAD", "/", nil)
	rec := httptest.NewRecorder()
	new(Handler).newsHead(nil, rec, req)
	if rec.Header().Get("X-Decypharr-News") != "" {
		t.Fatal("unauthenticated")
	}
}
