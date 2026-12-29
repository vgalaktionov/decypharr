package reader

import (
	"sync"
	"time"

	"github.com/sirrobot01/decypharr/internal/nntp"
)

// Every read of a file builds a fresh segment cache, so a segment that the
// providers answered with 430 was forgotten between reads. rclone and the
// *arr apps retry a failed read of the same range for many minutes, and each
// retry spent another round of connection waits on the same missing article
// before failing again. This remembers 430s across readers for a while so the
// retry fails at once.
const (
	missingArticleTTL = 10 * time.Minute
	missingArticleMax = 50000
)

var missingArticles = &missingStore{entries: make(map[string]missingEntry)}

type missingEntry struct {
	err     error
	expires time.Time
}

type missingStore struct {
	mu      sync.Mutex
	entries map[string]missingEntry
}

func (m *missingStore) add(messageID string, err error, now time.Time) {
	if messageID == "" || !nntp.IsArticleNotFoundError(err) {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	// Cache hits also pass through MarkFailed. Replaying a cached error
	// must never move the original retry deadline forward.
	if e, ok := m.entries[messageID]; ok && now.Before(e.expires) {
		return
	}
	if len(m.entries) >= missingArticleMax {
		for id, e := range m.entries {
			if !now.Before(e.expires) {
				delete(m.entries, id)
			}
		}
		if len(m.entries) >= missingArticleMax {
			clear(m.entries)
		}
	}
	m.entries[messageID] = missingEntry{err: err, expires: now.Add(missingArticleTTL)}
}

func (m *missingStore) get(messageID string, now time.Time) (error, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	e, ok := m.entries[messageID]
	if !ok {
		return nil, false
	}
	if !now.Before(e.expires) {
		delete(m.entries, messageID)
		return nil, false
	}
	return e.err, true
}
