package webdav

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/pkg/arr/reacquire"
	"github.com/sirrobot01/decypharr/pkg/debrid/providers/torbox"
	"github.com/sirrobot01/decypharr/pkg/storage"
)

const independent = 12 * time.Minute

type playbackReport struct {
	Path, Target                string
	Size, Offset, Since, Issued int64
	Controls                    []string
}

// The observer receives a short-lived capability for this route only.
func playbackAuth(key, token string, issued, now int64) bool {
	if key == "" || issued > now || issued < now-180 {
		return false
	}
	mac := hmac.New(sha256.New, []byte(key))
	fmt.Fprintf(mac, "playback:%d", issued)
	return hmac.Equal([]byte(hex.EncodeToString(mac.Sum(nil))), []byte(token))
}

type proof struct {
	at       time.Time
	identity string
}

func (h *Handler) playbackReport(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	var in playbackReport
	auth := config.Get().GetAuth()
	if json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&in) != nil || auth == nil ||
		!playbackAuth(auth.APIToken, r.Header.Get("X-Playback-Report"), in.Issued, time.Now().Unix()) {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if os.Getenv("CONFIRMED_PLAYBACK_REPAIR") != "1" || h.manager.ArrService() == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	select {
	case diagnosticSlot <- struct{}{}:
		defer func() { <-diagnosticSlot }()
	default:
		w.WriteHeader(http.StatusTooManyRequests)
		return
	}
	if in.Path == "" {
		// Health check for the handoff, even on days with no failed reads.
		public := map[string]int{}
		for _, s := range h.manager.ArrService().IndexSummary() {
			if s.ArrName == "sonarr" || s.ArrName == "radarr" {
				public[s.ArrName] = s.Actionable
			}
		}
		for _, path := range in.Controls[:min(32, len(in.Controls))] {
			if p := h.publicPlacement(path); p != nil {
				if p.ids != "" {
					public["torrents"]++
				} else {
					public["usenet"]++
				}
			}
		}
		json.NewEncoder(w).Encode(public)
		return
	}
	if len(in.Controls) > 32 || in.Offset < 0 || in.Size < 65536 || in.Offset > in.Size-65536 || in.Since <= 0 || in.Issued-in.Since < int64(independent.Seconds()) {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
	defer cancel()
	result := h.checkPlayback(ctx, in)
	h.logger.Rate("playback-"+result).Info().Str("outcome", result).Msg("Public playback recheck")
	json.NewEncoder(w).Encode(result)
}

type placement struct {
	entry   *storage.Entry
	binding reacquire.Binding
	file    *storage.File
	source  reacquire.Playback
	ids     string
}

func (h *Handler) publicPlacement(path string) *placement {
	root := "sonarr"
	if strings.HasPrefix(path, "/data/media/movies/") {
		root = "radarr"
	} else if !strings.HasPrefix(path, "/data/media/tv/") {
		return nil
	}
	if filepath.Clean(path) != path {
		return nil
	}
	target, err := os.Readlink(path)
	if err != nil || !strings.HasPrefix(target, "/mnt/debrid/rd/") || filepath.Clean(target) != target {
		return nil
	}
	parts := strings.Split(strings.TrimPrefix(target, "/mnt/debrid/rd/"), "/")
	if len(parts) != 3 || parts[0] != "torbox" && parts[0] != "nzbs" && parts[0] != "__all__" {
		return nil
	}
	e, err := h.manager.GetEntryByName(parts[1], parts[2])
	if err != nil || e == nil || e.InfoHash == "" || e.Category != root && e.Category != "tbmigration" && e.Category != "" {
		return nil
	}
	f := e.Files[parts[2]]
	if f == nil || f.Name != parts[2] || f.ID == "" || f.Size < 65536 || f.Deleted || f.ByteRange != nil || f.InfoHash != e.InfoHash {
		return nil
	}
	b, ok := h.manager.ArrService().Lookup(e.InfoHash, f.ID)
	if !ok || !b.AuthorizesMutation() || b.ArrName != root || b.LibraryPath != path || b.EntryFileName != f.Name {
		return nil
	}
	info, err := os.Lstat(path)
	if err != nil {
		return nil
	}
	p := &placement{e, b, f, reacquire.Playback{Target: target, Size: f.Size, ModTime: info.ModTime().UnixNano()}, ""}
	if e.IsTorrent() && parts[0] != "nzbs" {
		p.ids = placementIDs(e, f.Name, f.Size)
		if p.ids == "" {
			return nil
		}
	} else if parts[0] == "torbox" || !publicNews(e, e.InfoHash, f.Name, f.Size) {
		return nil
	}
	return p
}

func (h *Handler) readPlacement(ctx context.Context, p *placement, offset int64, control bool) (string, string) {
	if p.ids != "" {
		tb, ok := h.manager.ProviderClient("torbox").(*torbox.Torbox)
		if !ok {
			return "", "unknown"
		}
		return p.ids, tb.PlaybackRange(ctx, p.ids, p.entry.InfoHash, p.file.Name, p.file.Size, offset)
	}
	u := h.manager.Usenet()
	if u == nil {
		return "", "unknown"
	}
	plan := u.NewsPlan(p.entry.InfoHash, p.entry.Category, p.file.Name, p.file.Size, offset)
	if plan.Token == "" {
		return "", "unmapped"
	}
	return plan.Token, u.RecoveryCheck(ctx, plan, control)
}

// One healthy, unrelated release on each side of the failing read. A miss
// on a control is never a reason to repair the target.
func (h *Handler) checkPlayback(ctx context.Context, in playbackReport) string {
	now := time.Now()
	if h.playback == nil {
		h.playback = make(map[string]proof)
	}
	for key, v := range h.playback {
		if now.Sub(v.at) > 24*time.Hour {
			delete(h.playback, key)
		}
	}
	p := h.publicPlacement(in.Path)
	prev := h.playback[in.Path]
	delete(h.playback, in.Path)
	if p == nil || p.source.Target != in.Target || p.file.Size != in.Size {
		return "unmapped"
	}
	if !prev.at.IsZero() && now.Sub(prev.at) < independent {
		h.playback[in.Path] = prev
		return "waiting"
	}
	controls := in.Controls
	seen := map[string]bool{p.entry.InfoHash: true}
	healthy := func() bool {
		for len(controls) > 0 && ctx.Err() == nil {
			other := h.publicPlacement(controls[0])
			controls = controls[1:]
			if other == nil || other.entry.Protocol != p.entry.Protocol || seen[other.entry.InfoHash] ||
				(p.binding.SeriesID != 0 && p.binding.SeriesID == other.binding.SeriesID) ||
				(p.binding.MovieID != 0 && p.binding.MovieID == other.binding.MovieID) {
				continue
			}
			seen[other.entry.InfoHash] = true
			_, status := h.readPlacement(ctx, other, 0, true)
			if status == "unmapped" {
				continue
			}
			return status == "readable"
		}
		return false
	}
	plan, status := controlledRead(healthy, func() (string, string) { return h.readPlacement(ctx, p, in.Offset, false) })
	if plan == "" {
		return status
	}
	current := h.publicPlacement(in.Path)
	if current == nil || current.source != p.source || current.ids != p.ids || current.binding.ArrFileID != p.binding.ArrFileID ||
		current.entry.InfoHash != p.entry.InfoHash || current.file.ID != p.file.ID {
		return "changed"
	}
	id := fmt.Sprintf("%q/%q/%d/%d/%d/%d/%s/%s", p.entry.InfoHash, p.file.ID, p.source.ModTime, p.binding.ArrFileID, in.Since, in.Offset, plan, status)
	if !prev.confirmed(now, id) {
		h.playback[in.Path] = proof{at: time.Now(), identity: id}
		return "waiting"
	}
	for _, stream := range h.manager.GetActiveStreams() {
		if stream.EntryID == p.entry.InfoHash && stream.FileID == p.file.ID {
			return "held"
		}
	}
	if ctx.Err() != nil {
		return "held"
	}
	if _, err := h.manager.ArrService().ConfirmPlayback(p.binding, p.source, len(current.entry.GetActiveFiles()) == 1); err != nil {
		return "held"
	}
	return "queued"
}

func (p proof) confirmed(now time.Time, id string) bool {
	age := now.Sub(p.at)
	return id != "" && id == p.identity && age >= independent && age <= 24*time.Hour
}

func controlledRead(healthy func() bool, read func() (string, string)) (string, string) {
	if !healthy() {
		return "", "controls"
	}
	plan, status := read()
	if status == "readable" {
		return "", "provider_readable"
	}
	if plan == "" || !(status == "missing" || strings.HasPrefix(status, "430:")) {
		return "", "inconclusive"
	}
	if !healthy() {
		return "", "controls"
	}
	return plan, status
}
