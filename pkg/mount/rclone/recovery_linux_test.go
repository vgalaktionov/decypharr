package rclone

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/rclone"
	"golang.org/x/net/webdav"
)

// Run only in a disposable, offline container with /dev/fuse and an empty
// tmpfs mounted at /mnt/debrid. Never touch a host mount or a real provider.
func TestRcloneMountRecovery(t *testing.T) {
	if os.Getenv("DECYPHARR_TEST_FUSE") != "1" {
		t.Skip("requires isolated FUSE container")
	}
	const root = "/mnt/debrid/rd"
	mounts, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil || !strings.Contains(string(mounts), " /mnt/debrid rw,") {
		t.Fatal("missing test mount")
	}
	tmpfs := false
	for _, line := range strings.Split(string(mounts), "\n") {
		if strings.Contains(line, " /mnt/debrid ") && strings.Contains(line, " - tmpfs ") {
			tmpfs = true
		}
	}
	if _, err := os.Lstat(root); !tmpfs || !os.IsNotExist(err) {
		t.Fatal("requires a fresh tmpfs")
	}
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "__all__"), 0755); err != nil {
		t.Fatal(err)
	}
	src := filepath.Join(dir, "__all__", "sample.mkv")
	if err := os.WriteFile(src, []byte("before"), 0600); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(&webdav.Handler{FileSystem: webdav.Dir(dir), LockSystem: webdav.NewMemLS()})
	defer srv.Close()

	cfg := t.TempDir()
	config.Reset()
	config.SetConfigPath(cfg)
	defer config.Reset()
	body := fmt.Sprintf(`{"mount":{"type":"rclone","mount_path":"%s","rclone":{"vfs_cache_mode":"full","cache_dir":"%s"}}}`, root, t.TempDir())
	if err := os.WriteFile(filepath.Join(cfg, "config.json"), []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	status := filepath.Join(cfg, "health.json")
	t.Setenv("RCLONE_MOUNT_HEALTH_FILE", status)
	m := NewManager(nil)
	m.webdavURL = srv.URL + "/"
	m.policy = probePolicy{interval: 300 * time.Millisecond, deadline: 200 * time.Millisecond, unhealthy: time.Second}
	ctx, cancel := context.WithTimeout(t.Context(), 70*time.Second)
	defer cancel()
	if err := m.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer m.Stop()
	if err := m.Start(ctx); err != nil {
		t.Fatal(err)
	}
	verify := func(n int, name, content string) {
		t.Helper()
		for {
			data, _ := os.ReadFile(status)
			var h health
			if json.Unmarshal(data, &h) == nil && h.Healthy && h.Recoveries == n && m.IsReady() {
				break
			}
			select {
			case err := <-m.Failures():
				t.Fatal(err)
			case <-ctx.Done():
				t.Fatalf("generation %d did not recover: %+v", n, h)
			case <-time.After(100 * time.Millisecond):
			}
		}
		for _, prefix := range []string{"", ".homelab-ffprobe-v1"} {
			b, err := os.ReadFile(filepath.Join(root, prefix, "__all__", name))
			if err != nil || string(b) != content {
				t.Fatalf("generation %d: %q, %v", n, b, err)
			}
		}
	}
	verify(0, "sample.mkv", "before")
	var child struct {
		PID int `json:"pid"`
	}
	if err := m.client.Do(ctx, rclone.Request{Command: "core/pid"}, &child); err != nil || child.PID <= 1 {
		t.Fatal("identify child", err)
	}
	stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", child.PID))
	if err != nil || strings.Fields(string(stat))[3] != fmt.Sprint(os.Getpid()) {
		t.Fatal("expected our own rclone child")
	}
	if err := os.WriteFile(filepath.Join(dir, "__all__", "after.mkv"), []byte("recovered"), 0600); err != nil {
		t.Fatal(err)
	}
	sig := syscall.SIGKILL
	if os.Getenv("DECYPHARR_TEST_FREEZE") == "1" {
		sig = syscall.SIGSTOP
	}
	if err := syscall.Kill(child.PID, sig); err != nil {
		t.Fatal(err)
	}
	verify(1, "after.mkv", "recovered")
	if err := m.Stop(); err != nil {
		t.Fatal(err)
	}
	if mounted, err := mountedAt(root); err != nil || mounted || m.IsReady() {
		t.Fatalf("stale mount after stop: %v %v", mounted, err)
	}
}
