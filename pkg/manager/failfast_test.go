package manager

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// hungRecoverTransport never opens, and its recovery blocks until its context
// ends, like a link refresh against a debrid API that stopped answering.
type hungRecoverTransport struct{ recovers int }

func (h *hungRecoverTransport) open(context.Context, int64) (io.ReadCloser, error) {
	return nil, errors.New("connection reset")
}

func (h *hungRecoverTransport) recover(ctx context.Context, _ error, _ int) error {
	h.recovers++
	<-ctx.Done()
	return ctx.Err()
}

func TestSessionRecoveryIsBounded(t *testing.T) {
	old := sessionRecoverTimeout
	sessionRecoverTimeout = 50 * time.Millisecond
	t.Cleanup(func() { sessionRecoverTimeout = old })

	tr := &hungRecoverTransport{}
	s := newTestSession(t, tr, 1024)
	begin := time.Now()
	if err := s.Prime(); err == nil {
		t.Fatal("expected Prime to fail when recovery hangs")
	}
	if elapsed := time.Since(begin); elapsed > 2*time.Second {
		t.Fatalf("hung recovery held Prime for %s", elapsed)
	}
	if tr.recovers != 1 {
		t.Fatalf("a timed-out recovery is terminal, got %d recoveries", tr.recovers)
	}
}

func TestWarmFileCacheAsyncNeverBlocks(t *testing.T) {
	m := &Manager{logger: zerolog.Nop()}
	// Fill every slot, as hung warms would.
	for i := 0; i < maxBackgroundWarms; i++ {
		backgroundWarms <- struct{}{}
	}
	t.Cleanup(func() {
		for i := 0; i < maxBackgroundWarms; i++ {
			<-backgroundWarms
		}
	})
	done := make(chan bool, 1)
	go func() { done <- m.WarmFileCacheAsync("x", []string{"/nonexistent/a.mkv"}) }()
	select {
	case ok := <-done:
		if ok {
			t.Fatal("expected the warm to be skipped while all slots are busy")
		}
	case <-time.After(time.Second):
		t.Fatal("WarmFileCacheAsync blocked")
	}
}

func TestWarmFileCacheAsyncReleasesSlot(t *testing.T) {
	m := &Manager{logger: zerolog.Nop()}
	f := filepath.Join(t.TempDir(), "a.mkv")
	if err := os.WriteFile(f, make([]byte, 4096), 0o644); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < maxBackgroundWarms*3; i++ {
		if !m.WarmFileCacheAsync("x", []string{f}) {
			// A slot is freed once its warm finishes; give it a moment.
			time.Sleep(50 * time.Millisecond)
			if !m.WarmFileCacheAsync("x", []string{f}) {
				t.Fatal("warm slots were never released")
			}
		}
	}
}
