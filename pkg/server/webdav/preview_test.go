package webdav

import (
	"net/http/httptest"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/pkg/usenet"
)

func TestPreviewIsolation(t *testing.T) {
	h := &Handler{}
	h.preview.key = "random"
	h.preview.value = &usenet.Preview{}
	h.preview.expires = time.Now().Add(time.Minute)
	rec := httptest.NewRecorder()
	h.preparePreview(rec, httptest.NewRequest("POST", "/", nil))
	if rec.Code != 401 {
		t.Fatal("unauthenticated preview")
	}
	rec = httptest.NewRecorder()
	h.servePreview(rec, httptest.NewRequest("GET", "/?key=random", nil))
	if rec.Code != 404 {
		t.Fatal("query should not authorize")
	}
	if v, _ := h.preview.lookup("random"); v == nil {
		t.Fatal("valid session")
	}
	h.preview.expires = time.Now().Add(-time.Minute)
	if v, _ := h.preview.lookup("random"); v != nil {
		t.Fatal("expired session")
	}
}
