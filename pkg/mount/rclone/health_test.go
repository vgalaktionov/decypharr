package rclone

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

func TestOwnedMount(t *testing.T) {
	const row = "57 48 0:99 / /mnt/debrid/rd rw shared:3 - fuse.rclone decypharr rw\n"
	for _, tc := range []struct {
		table             string
		mounted, conflict bool
	}{
		{row, true, false}, {"", false, false}, {row + row, false, true},
		{"57 48 0:99 / /mnt/debrid/rd rw - fuse.rclone another rw", false, true},
		{"57 48 0:99 / /mnt/debrid/rd rw - nfs4 server rw", false, true},
		{"57 48 0:99 / /mnt/debrid/rd2 rw - fuse.rclone decypharr rw", false, false},
	} {
		got, err := ownedMount(tc.table, "/mnt/debrid/rd")
		if got != tc.mounted || (err != nil) != tc.conflict {
			t.Fatalf("%q: %v %v", tc.table, got, err)
		}
	}
}

func TestListingTimeoutDoesNotStack(t *testing.T) {
	var l listing
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	probe := func() error { <-release; return nil }
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := l.check(ctx, probe); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	first := l.pending
	if err := l.check(ctx, probe); err == nil || l.pending != first {
		t.Fatal("another probe started")
	}
	close(release)
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	if err := l.check(ctx2, probe); err != nil || l.pending != nil {
		t.Fatal(err)
	}
}

func TestRecoveryPolicy(t *testing.T) {
	f := failures{unhealthy: 5 * time.Minute}
	now := time.Now()
	bad := errors.New("timeout")
	for _, tc := range []struct {
		after                    int
		err                      error
		oldest                   int64
		recent, healthy, restart bool
	}{
		{0, bad, 0, false, false, false}, {299, bad, 0, false, false, false},
		{300, nil, 0, false, true, false}, {301, bad, 0, false, false, false},
		{601, bad, 0, true, false, false}, {631, bad, 0, false, false, true},
		{632, nil, 899999, false, true, false}, {633, nil, 900000, true, false, false},
		{634, nil, 900000, false, false, true}, {635, nil, 0, false, true, false},
	} {
		h := health{OldestMS: tc.oldest, RecentRead: tc.recent}
		if f.evaluate(now.Add(time.Duration(tc.after)*time.Second), &h, tc.err) != tc.restart || h.Healthy != tc.healthy {
			t.Fatalf("%+v => %+v", tc, h)
		}
	}
}

func TestSupervisorSerialRecoveryAndCooldown(t *testing.T) {
	m := Manager{logger: zerolog.Nop(), healthFile: filepath.Join(t.TempDir(), "mount.json")}
	var attempts int
	sentinel := errors.New("child failed")
	start := time.Now()
	err := m.supervise(t.Context(), func(ctx context.Context, n int) error {
		if m.IsReady() || n != attempts {
			t.Fatal("premature recovery")
		}
		attempts++
		return sentinel
	}, 25*time.Millisecond)
	if !errors.Is(err, sentinel) || attempts != 2 || time.Since(start) < 25*time.Millisecond {
		t.Fatalf("%v %d", err, attempts)
	}
	raw, err := os.ReadFile(m.healthFile)
	var got health
	if err != nil || json.Unmarshal(raw, &got) != nil || got.Healthy || got.Recoveries != 1 || got.Updated == 0 {
		t.Fatal(got, err)
	}
}

func TestShutdownDoesNotRestart(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	m := Manager{logger: zerolog.Nop()}
	var attempts int
	err := m.supervise(ctx, func(context.Context, int) error { attempts++; cancel(); return context.Canceled }, time.Minute)
	if err != nil || attempts != 1 {
		t.Fatal(err, attempts)
	}
}
