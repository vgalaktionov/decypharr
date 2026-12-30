package reacquire

import (
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/sirrobot01/decypharr/pkg/arr"
)

// Keep the original target in the existing durable job. Never invalidate
// the whole managed entry or expand a playback failure to its download group.
type Playback struct {
	Target  string
	Size    int64
	ModTime int64
}

func PublicLibraryOwner(path string) string {
	if filepath.Clean(path) == path {
		if strings.HasPrefix(path, "/data/media/tv/") {
			return "sonarr"
		}
		if strings.HasPrefix(path, "/data/media/movies/") {
			return "radarr"
		}
	}
	return ""
}

func (p Playback) valid(b Binding) bool {
	public := b.ArrName == "radarr" && b.ArrType == arr.Radarr && b.MovieID > 0 ||
		b.ArrName == "sonarr" && b.ArrType == arr.Sonarr && b.SeriesID > 0 && len(b.EpisodeIDs) == 1
	if !public || !b.AuthorizesMutation() || PublicLibraryOwner(b.LibraryPath) != b.ArrName || p.Size < 65536 ||
		!strings.HasPrefix(p.Target, "/mnt/debrid/rd/") || filepath.Clean(p.Target) != p.Target || filepath.Base(p.Target) != b.EntryFileName {
		return false
	}
	dir := filepath.Dir(b.LibraryPath)
	real, err := filepath.EvalSymlinks(dir)
	if err != nil || real != dir {
		return false
	}
	info, err := os.Lstat(b.LibraryPath)
	if err != nil || info.ModTime().UnixNano() != p.ModTime {
		return false
	}
	target, err := os.Readlink(b.LibraryPath)
	return err == nil && target == p.Target
}

func (s *Service) ConfirmPlayback(b Binding, p Playback, single bool) (*Job, error) {
	release, err := s.beginOperation()
	if err != nil {
		return nil, err
	}
	defer release()
	current, ok := s.index.Lookup(b.EntryID, b.EntryFileID)
	if !ok || current.ArrFileID != b.ArrFileID || current.LibraryPath != b.LibraryPath || current.ArrName != b.ArrName || !p.valid(current) {
		return nil, ErrBindingUnsafe
	}
	// Never blocklist a pack for a single bad episode.
	strategy := StrategyCommandSearch
	if single && current.DownloadID != "" && len(s.index.ByDownloadID(current.ArrName, current.DownloadID)) == 1 {
		strategy = StrategyHistoryFailed
	}
	return s.enqueue(Request{EntryID: b.EntryID, FileID: b.EntryFileID, Strategy: strategy, Cause: CauseRepair, playback: &p}, current)
}

func playbackAllowed(instance arr.Arr, job Job, bindings []Binding) bool {
	return os.Getenv("CONFIRMED_PLAYBACK_REPAIR") == "1" && !instance.SkipRepair && instance.DownloadUncached != nil && !*instance.DownloadUncached &&
		len(bindings) == 1 && time.Since(job.CreatedAt) <= 2*time.Minute
}
