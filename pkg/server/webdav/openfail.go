package webdav

import (
	"fmt"
	"sync"
	"time"
)

// When a debrid CDN refuses connections (TorBox's nexus nodes, 2026-12-15),
// every open of the same file fails after up to StreamOpenTimeout, and rclone
// retries the read again and again, so one FUSE read hangs for minutes.
// Remembering a failed open for openFailTTL turns the retries into immediate
// 503s: the reader gets EIO within seconds and Sonarr/Radarr move on.
var openFailTTL = 3 * time.Minute

type openFailCache struct {
	mu   sync.Mutex
	errs map[string]openFail
}

type openFail struct {
	err   string
	until time.Time
}

func (c *openFailCache) get(key string, now time.Time) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	f, ok := c.errs[key]
	if !ok {
		return "", false
	}
	if !now.Before(f.until) {
		delete(c.errs, key)
		return "", false
	}
	return f.err, true
}

func (c *openFailCache) set(key string, err error, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.errs == nil {
		c.errs = map[string]openFail{}
	}
	for k, f := range c.errs { // keep the map small
		if !now.Before(f.until) {
			delete(c.errs, k)
		}
	}
	c.errs[key] = openFail{err: err.Error(), until: now.Add(openFailTTL)}
}

func (c *openFailCache) clear(key string) {
	c.mu.Lock()
	delete(c.errs, key)
	c.mu.Unlock()
}

var recentOpenFails openFailCache

func openFailKey(infoHash, name string) string { return infoHash + "/" + name }

func errRecentOpenFail(msg string) error {
	return fmt.Errorf("debrid link failed a moment ago, not retrying yet: %s", msg)
}
