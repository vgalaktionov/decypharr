package rclone

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"github.com/sirrobot01/decypharr/internal/rclone"
)

// supervise replaces only rclone on failure. Two failures inside the
// cooldown escalate once to normal application shutdown, never parallel mounts.
func (m *Manager) supervise(ctx context.Context, run func(context.Context, int) error, cooldown time.Duration) error {
	var last time.Time
	for n := 0; ctx.Err() == nil; n++ {
		m.publish(health{Recoveries: n})
		err := run(ctx, n)
		if ctx.Err() != nil {
			return nil
		}
		m.publish(health{Recoveries: n})
		m.logger.Error().Err(err).Msg("rclone stopped")
		if left := cooldown - time.Since(last); left > 0 {
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(left):
				return fmt.Errorf("rclone recovery failed: %w", err)
			}
		}
		last = time.Now()
		m.logger.Warn().Msg("Restarting rclone")
	}
	return nil
}

// Check the kernel's mount table without doing I/O on a potentially dead mount.
func mountedAt(path string) (bool, error) {
	b, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return false, err
	}
	return ownedMount(string(b), path)
}

func ownedMount(table, path string) (bool, error) {
	escape := strings.NewReplacer("\\", "\\134", " ", "\\040", "\t", "\\011", "\n", "\\012")
	target := escape.Replace(filepath.Clean(path))
	found := false
	for _, line := range strings.Split(table, "\n") {
		f := strings.Fields(line)
		if len(f) < 6 || f[4] != target {
			continue
		}
		if found || !strings.Contains(line, " - fuse.rclone decypharr ") {
			return false, errors.New("refusing to replace unrelated or stacked mount")
		}
		found = true
	}
	return found, nil
}

func listMount(path string, checkAll bool) error {
	if runtime.GOOS == "linux" {
		mounted, err := mountedAt(path)
		if err != nil {
			return err
		}
		if !mounted {
			return errors.New("mount missing")
		}
	}
	if checkAll {
		path = filepath.Join(path, "__all__")
	}
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer dir.Close()
	_, err = dir.Readdirnames(1)
	if err == io.EOF {
		return nil
	}
	return err
}

// Keep one outstanding filesystem call even if it is blocked in the kernel.
// Terminating the child releases its FUSE connection and the pending read.
type listing struct{ pending chan error }

func (l *listing) check(ctx context.Context, probe func() error) error {
	if l.pending == nil {
		result := make(chan error, 1)
		l.pending = result
		go func() { result <- probe() }()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case err := <-l.pending:
		l.pending = nil
		return err
	}
}

type health struct {
	Updated    int64 `json:"updated"`
	Healthy    bool  `json:"healthy"`
	Recoveries int   `json:"recoveries"`
	BadSeconds int64 `json:"bad_seconds"`
	OldestMS   int64 `json:"oldest_ms"`
	RecentRead bool  `json:"recent_read"`
}

func (m *Manager) publish(h health) {
	m.ready.Store(h.Healthy)
	if m.healthFile == "" {
		return
	}
	h.Updated = time.Now().Unix()
	data, _ := json.Marshal(h)
	tmp := m.healthFile + ".tmp"
	err := os.WriteFile(tmp, data, 0600)
	if err == nil {
		err = os.Rename(tmp, m.healthFile)
	}
	if err != nil {
		m.logger.Error().Err(err).Msg("Cannot publish mount health")
	}
}

type probePolicy struct{ interval, deadline, unhealthy time.Duration }

type failures struct {
	since     time.Time
	unhealthy time.Duration
}

func (f *failures) evaluate(now time.Time, h *health, err error) bool {
	stalled := h.OldestMS >= (15 * time.Minute).Milliseconds()
	h.Healthy = err == nil && !stalled
	if err == nil {
		f.since = time.Time{}
	} else if f.since.IsZero() {
		f.since = now
	}
	if !f.since.IsZero() {
		h.BadSeconds = int64(now.Sub(f.since) / time.Second)
	}
	// Allow active streams to finish before breaking open file handles.
	return !h.RecentRead && (stalled || (err != nil && now.Sub(f.since) >= f.unhealthy))
}

func (m *Manager) monitor(ctx context.Context, exited <-chan struct{}, path string, recoveries int) error {
	var l listing
	failures := failures{unhealthy: m.policy.unhealthy}
	tick := time.NewTicker(m.policy.interval)
	defer tick.Stop()
	for {
		h := health{Recoveries: recoveries}
		check, cancel := context.WithTimeout(ctx, m.policy.deadline)
		var err error
		if m.healthFile != "" {
			// The optional patched rclone reports ages only, never remote paths.
			err = m.client.Do(check, rclone.Request{Command: "mount/read-health"}, &h)
		}
		if err == nil {
			err = l.check(check, func() error { return listMount(path, m.healthFile != "") })
		}
		cancel()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		restart := failures.evaluate(time.Now(), &h, err)
		if h.Healthy && !m.IsReady() {
			m.logger.Info().Msg("Verified rclone mount")
		}
		m.publish(h)
		if restart {
			return fmt.Errorf("mount unresponsive (probe failure %ds, oldest read %dms)", h.BadSeconds, h.OldestMS)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-exited:
			return errors.New("rclone exited unexpectedly")
		case <-tick.C:
		}
	}
}
