package webdav

import (
	"io"
	"strings"
	"testing"
	"time"
)

type trickleReader struct{ delay time.Duration }

func (t trickleReader) Read(p []byte) (int, error) {
	time.Sleep(t.delay)
	p[0] = 'x'
	return 1, nil
}

type fastReader struct{}

func (fastReader) Read(p []byte) (int, error) { return len(p), nil }

func TestSlowGuardAbortsTrickle(t *testing.T) {
	cancelled := false
	g := newSlowGuardReader(trickleReader{delay: 5 * time.Millisecond}, func() { cancelled = true })
	g.window, g.minBytes = 50*time.Millisecond, 1024
	buf := make([]byte, 4096)
	var err error
	for i := 0; i < 1000 && err == nil; i++ {
		_, err = g.Read(buf)
	}
	if err == nil || !strings.Contains(err.Error(), "too slow") || !cancelled {
		t.Fatalf("trickle not aborted: err=%v cancelled=%v", err, cancelled)
	}
}

func TestSlowGuardLeavesFastStreamAlone(t *testing.T) {
	g := newSlowGuardReader(io.LimitReader(fastReader{}, 1<<30), func() { t.Fatal("cancelled a fast stream") })
	g.window, g.minBytes = time.Nanosecond, 1024
	buf := make([]byte, 1<<20)
	for i := 0; i < 100; i++ {
		if _, err := g.Read(buf); err != nil {
			t.Fatal(err)
		}
	}
}
