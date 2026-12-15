package webdav

import (
	"fmt"
	"io"
	"time"
)

// A stream that trickles (a throttled or dying debrid CDN sending a few bytes
// per read) never trips the session's 90 s per-read stall timer, so one GET,
// and the FUSE read behind it, could last for 15+ minutes until the host
// watchdog restarted decypharr. The guard counts only the time spent waiting
// inside Read, so a slow downstream writer never trips it, and fails the GET
// once streamSlowWindow of waiting has produced under streamSlowMinBytes.
// 256 KB per minute of waiting is far below any playable bitrate.
var (
	streamSlowWindow   = 60 * time.Second
	streamSlowMinBytes = int64(256 << 10)
)

type slowGuardReader struct {
	r        io.Reader
	window   time.Duration
	minBytes int64
	cancel   func()
	blocked  time.Duration
	bytes    int64
}

func newSlowGuardReader(r io.Reader, cancel func()) *slowGuardReader {
	return &slowGuardReader{r: r, window: streamSlowWindow, minBytes: streamSlowMinBytes, cancel: cancel}
}

func (g *slowGuardReader) Read(p []byte) (int, error) {
	begin := time.Now()
	n, err := g.r.Read(p)
	g.blocked += time.Since(begin)
	g.bytes += int64(n)
	if g.blocked >= g.window {
		if g.bytes < g.minBytes && err == nil {
			g.cancel()
			return n, fmt.Errorf("stream too slow: %d bytes in %s of waiting on the debrid link", g.bytes, g.blocked.Round(time.Second))
		}
		g.blocked, g.bytes = 0, 0
	}
	return n, err
}
