package webdav

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

type previewSlot struct {
	mu      sync.Mutex
	key     string
	value   *usenet.Preview
	expires time.Time
}

func (s *previewSlot) lookup(key string) (*usenet.Preview, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if key == "" || !time.Now().Before(s.expires) || subtle.ConstantTimeCompare([]byte(key), []byte(s.key)) != 1 {
		return nil, time.Time{}
	}
	return s.value, s.expires
}

func previewFailure(w http.ResponseWriter, ctx context.Context, err error) {
	reason := usenet.PreviewReason(err)
	if ctx.Err() != nil {
		reason = "timeout"
	}
	status := http.StatusUnprocessableEntity
	switch reason {
	case "timeout":
		status = http.StatusGatewayTimeout
	case "original_unavailable", "provider_auth", "provider_error", "boundary_failed", "unknown":
		status = http.StatusServiceUnavailable
	}
	w.Header().Set("X-Decypharr-Preview-Reason", reason)
	w.WriteHeader(status)
}

func (h *Handler) preparePreview(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || !config.VerifyToken(token) {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	var input struct {
		Folder, Name, Placement string
		Offset, Size            int64
		Content                 []byte
		CheckOnly               bool
	}
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 12<<20)).Decode(&input) != nil || len(input.Content) == 0 || len(input.Content) > 8<<20 || input.Placement == "" {
		w.WriteHeader(400)
		return
	}
	u := h.manager.Usenet()
	if u == nil {
		w.WriteHeader(503)
		return
	}
	select {
	case diagnosticSlot <- struct{}{}:
		defer func() { <-diagnosticSlot }()
	default:
		w.WriteHeader(429)
		return
	}
	var original string
	matches := func() bool {
		e, err := h.manager.GetEntryByName(input.Folder, input.Name)
		if err != nil || e == nil || (e.Category != "sonarr" && e.Category != "radarr" && e.Category != "tbmigration") {
			return false
		}
		if e.IsTorrent() {
			return input.Placement == placementIDs(e, input.Name, input.Size)
		}
		if !publicNews(e, e.InfoHash, input.Name, input.Size) {
			return false
		}
		original = e.InfoHash
		return input.Placement == u.NewsPlan(original, e.Category, input.Name, input.Size, input.Offset).Token
	}
	if !matches() {
		w.WriteHeader(409)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 90*time.Second)
	defer cancel()
	p, err := u.PreviewNZB(ctx, input.Content, original, input.Name)
	if err != nil || ctx.Err() != nil {
		previewFailure(w, ctx, err)
		return
	}
	if !matches() {
		w.WriteHeader(http.StatusConflict)
		return
	}
	// A diagnostic replay must never issue a stream key or evict an active preview.
	if input.CheckOnly {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	key := make([]byte, 32)
	if _, err = rand.Read(key); err != nil {
		w.WriteHeader(500)
		return
	}
	k := hex.EncodeToString(key)
	s := &h.preview
	s.mu.Lock()
	s.key, s.value, s.expires = k, p, time.Now().Add(4*time.Minute)
	s.mu.Unlock()
	time.AfterFunc(4*time.Minute, func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.key == k {
			s.key = ""
			s.value = nil
		}
	})
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"key": k, "name": p.Name(), "size": p.Size()})
}

func (h *Handler) servePreview(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	p, end := h.preview.lookup(r.Header.Get("X-Health-Preview"))
	if p == nil {
		w.WriteHeader(404)
		return
	}
	ctx, cancel := context.WithDeadline(r.Context(), end)
	defer cancel()
	reader, closeReader, err := h.manager.Usenet().OpenPreview(ctx, p)
	if err != nil {
		w.WriteHeader(503)
		return
	}
	defer closeReader()
	w.Header().Set("Content-Type", "application/octet-stream")
	http.ServeContent(w, r, "preview", time.Time{}, reader)
}
