package manager

import (
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	"github.com/google/uuid"
	"github.com/sirrobot01/decypharr/internal/nntp"
)

// Only queued NZBs get a tracker. A processed job still needs a matching
// Arr import before it can count as a recovered release.
type newsReceipt struct {
	dir     string
	tracker *nntp.Recovery
}

func newNewsReceipt() *newsReceipt {
	dir := os.Getenv("EASYUSENET_RECEIPTS_DIR")
	if dir == "" {
		return nil
	}
	return &newsReceipt{dir: dir, tracker: &nntp.Recovery{Primary: "nntp.torbox.app", Backup: "reader.easyusenet.nl"}}
}

type newsRecord struct {
	Time      int64  `json:"time"`
	Download  string `json:"download"`
	App       string `json:"app"`
	Processed bool   `json:"processed"`
	Bodies    uint64 `json:"bodies"`
	Stats     uint64 `json:"stats"`
}

// One append per job, never one per article. Avoid titles, account data,
// message IDs and free-form errors even on failed jobs.
func (r *newsReceipt) append(app, download string, processed bool, at time.Time) error {
	switch app {
	case "sonarr", "radarr", "whisparr":
	default:
		return nil
	}
	id, err := uuid.Parse(download)
	if err != nil {
		return err
	}
	record := newsRecord{Time: at.Unix(), Download: id.String(), App: app, Processed: processed, Bodies: r.tracker.Bodies.Load(), Stats: r.tracker.Stats.Load()}
	if err := os.MkdirAll(r.dir, 0700); err != nil {
		return err
	}
	path := filepath.Join(r.dir, at.UTC().Format("2006-01-02")+".jsonl")
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	err = json.NewEncoder(f).Encode(record)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	return err
}

func (m *Manager) recordNews(r *newsReceipt, app, id string, ok bool) {
	if err := r.append(app, id, ok, time.Now()); err != nil {
		m.logger.Error().Msg("Unable to record NZB recovery evidence")
	}
}
