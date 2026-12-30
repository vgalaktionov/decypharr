package webdav

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet"
)

var diagnosticSlot = make(chan struct{}, 1)

func publicNews(e *storage.Entry, id, name string, size int64) bool {
	return e != nil && (e.Category == "sonarr" || e.Category == "radarr") && newsFileMatches(e, id, name, size)
}

func newsFileMatches(e *storage.Entry, id, name string, size int64) bool {
	if e == nil || !e.IsNZB() || id == "" || e.InfoHash != id || e.ActiveProvider != "usenet" {
		return false
	}
	f, p := e.Files[name], e.GetActiveProvider()
	// AddUsenetProvider runs before Process discovers logical files. Its
	// optional per-file table can be empty, unlike the final entry.Files.
	if f == nil || f.Name != name || f.Deleted || f.Size != size || f.ByteRange != nil ||
		(f.InfoHash != "" && f.InfoHash != id) || p == nil || p.RemovedAt != nil || p.ID != id {
		return false
	}
	return p.Files[name] == nil || p.Files[name].Id == name
}

// A migration tag alone cannot establish ownership. Require the exact
// currently indexed public symlink before exposing even a diagnostic plan.
func (h *Handler) diagnosticNews(e *storage.Entry, id, name string, size int64) bool {
	if e == nil || e.Category != "tbmigration" {
		return publicNews(e, id, name, size)
	}
	if !newsFileMatches(e, id, name, size) || h.manager == nil || h.manager.ArrService() == nil {
		return false
	}
	b, ok := h.manager.ArrService().Lookup(id, e.Files[name].ID)
	if !ok {
		return false
	}
	p := h.publicPlacement(b.LibraryPath)
	return p != nil && p.entry.InfoHash == id && p.file.ID == e.Files[name].ID && p.ids == ""
}

// Authenticated HEAD only. Planning is local. A separate request pinned to
// that plan can consume at most four articles per provider, one at a time.
func (h *Handler) newsHead(info *manager.FileInfo, w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	if !ok || !config.VerifyToken(token) || info == nil || info.IsDir() || !info.IsRemote() {
		return
	}
	off, err := strconv.ParseInt(r.Header.Get("X-Decypharr-News"), 10, 64)
	if err != nil || off < 0 {
		return
	}
	u := h.manager.Usenet()
	if u == nil {
		return
	}
	plan := func() usenet.NewsPlan {
		e, err := h.manager.GetEntryByName(info.Parent(), info.Name())
		if err != nil || !h.diagnosticNews(e, info.InfoHash(), info.Name(), info.Size()) {
			return usenet.NewsPlan{}
		}
		w.Header().Set("X-Decypharr-Placement", "usenet")
		return u.NewsPlan(e.InfoHash, e.Category, info.Name(), info.Size(), off)
	}
	p := plan()
	if p.Token == "" {
		return
	}
	w.Header().Set("X-Decypharr-News", p.Token)
	if r.Header.Get("X-Decypharr-Body") != p.Token {
		return
	}
	select {
	case diagnosticSlot <- struct{}{}:
		defer func() { <-diagnosticSlot }()
	default:
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 12*time.Second)
	defer cancel()
	result := u.CheckNews(ctx, p)
	if ctx.Err() == nil && plan().Token == p.Token {
		w.Header().Set("X-Decypharr-Result", result)
	}
}
