package rclone

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/logger"
	"github.com/sirrobot01/decypharr/internal/rclone"
	"github.com/sirrobot01/decypharr/pkg/manager"
	"gopkg.in/natefinch/lumberjack.v2"
)

const (
	FSName     = "decypharr:"
	ConfigName = "decypharr"
)

// Manager handles the rclone RC server and provides mount operations
type Manager struct {
	mu         sync.Mutex
	done       chan struct{}
	failed     chan error
	healthFile string
	policy     probePolicy
	ready      atomic.Bool
	logger     zerolog.Logger
	cancel     context.CancelFunc
	info       atomic.Pointer[MountInfo]
	webdavURL  string
	client     *rclone.Client
}

type MountInfo struct {
	LocalPath  string `json:"local_path"`
	WebDAVURL  string `json:"webdav_url"`
	Mounted    bool   `json:"mounted"`
	MountedAt  string `json:"mounted_at,omitempty"`
	ConfigName string `json:"config_name"`
	Error      string `json:"error,omitempty"`
}

type RCRequest struct {
	Command string         `json:"command"`
	Args    map[string]any `json:"args,omitempty"`
}

type RCResponse struct {
	Result any    `json:"result,omitempty"`
	Error  string `json:"error,omitempty"`
}

// NewManager creates a new rclone RC manager
func NewManager(_ *manager.Manager) *Manager {

	mainCfg := config.Get()
	cfg := mainCfg.Mount
	configDir := filepath.Join(config.GetMainPath(), "rclone")
	_logger := logger.New("rclone")

	if mainCfg.DisableWebDav {
		_logger.Info().Msg("WebDAV support is disabled by configuration, can't use rclone with WebDAV features")
		return nil
	}

	// Ensure config directory exists
	if err := os.MkdirAll(configDir, 0755); err != nil {
		_logger.Error().Err(err).Msg("Failed to create rclone config directory")
	}

	bindAddress := mainCfg.BindAddress
	if bindAddress == "" {
		bindAddress = "localhost"
	}

	baseUrl := fmt.Sprintf("http://%s:%s", bindAddress, mainCfg.Port)
	webdavUrl, err := url.JoinPath(baseUrl, mainCfg.URLBase, "webdav")
	if err != nil {
		return nil
	}

	if !strings.HasSuffix(webdavUrl, "/") {
		webdavUrl += "/"
	}

	rcServer := fmt.Sprintf("http://127.0.0.1:%s", cfg.Rclone.Port)
	rcloneClient := rclone.NewClient(rcServer, "", "", _logger)

	m := &Manager{
		failed:     make(chan error, 1),
		healthFile: os.Getenv("RCLONE_MOUNT_HEALTH_FILE"),
		policy:     probePolicy{interval: 30 * time.Second, deadline: 20 * time.Second, unhealthy: 5 * time.Minute},
		logger:     _logger,
		client:     rcloneClient,
		webdavURL:  webdavUrl,
	}
	return m
}

// Start owns exactly one supervisor across child restarts.
func (m *Manager) Start(parent context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.done != nil {
		return nil
	}
	ctx, cancel := context.WithCancel(parent)
	m.cancel = cancel
	m.done = make(chan struct{})
	go func() {
		defer close(m.done)
		defer cancel()
		if err := m.supervise(ctx, m.runChild, 15*time.Minute); err != nil && ctx.Err() == nil {
			m.failed <- err
		}
	}()
	return nil
}

// Failures feeds the application's normal shutdown path if local recovery fails.
func (m *Manager) Failures() <-chan error { return m.failed }

func (m *Manager) Stop() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.done == nil {
		return nil
	}
	m.cancel()
	select {
	case <-m.done:
		m.done = nil
		return nil
	case <-time.After(12 * time.Second):
		return fmt.Errorf("rclone shutdown deadline exceeded")
	}
}

func (m *Manager) runChild(ctx context.Context, recoveries int) error {
	cfg := config.Get().Mount
	// Use lumberjack for log rotation instead of rclone's --log-file
	rotatingLog := &lumberjack.Logger{
		Filename:   filepath.Join(logger.GetLogPath(), "rclone.log"),
		MaxSize:    10, // 10 MB
		MaxAge:     15, // 15 days
		MaxBackups: 5,  // Keep max 5 backup files
		Compress:   true,
	}

	defer rotatingLog.Close()
	args := []string{
		"rcd",
		"--rc-addr", "127.0.0.1:" + cfg.Rclone.Port,
		"--rc-no-auth", // We'll handle auth at the application level
		"--config", filepath.Join(config.GetMainPath(), "rclone", "rclone.conf"),
		// No --log-file, we capture output directly
	}

	logLevel := cfg.Rclone.LogLevel
	if logLevel != "" {
		if !slices.Contains([]string{"DEBUG", "INFO", "NOTICE", "ERROR"}, logLevel) {
			logLevel = "INFO"
		}
		args = append(args, "--log-level", logLevel)
	}

	if cfg.Rclone.CacheDir != "" {
		if err := os.MkdirAll(cfg.Rclone.CacheDir, 0755); err == nil {
			args = append(args, "--cache-dir", cfg.Rclone.CacheDir)
		}
	}
	cmd := exec.Command("rclone", args...)
	cmd.Stdout, cmd.Stderr = rotatingLog, rotatingLog
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start rclone: %w", err)
	}
	// Only this goroutine reaps the process, including during shutdown.
	exited := make(chan struct{})
	go func() { _ = cmd.Wait(); close(exited) }()
	defer func() {
		m.ready.Store(false)
		select {
		case <-exited:
		default:
			if ctx.Err() != nil && m.IsMounted() {
				unmountCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				_ = m.client.Unmount(unmountCtx, cfg.MountPath)
				cancel()
			}
			_ = cmd.Process.Signal(os.Interrupt)
			select {
			case <-exited:
			case <-time.After(3 * time.Second):
				_ = cmd.Process.Kill()
				<-exited
			}
		}
		m.info.Store(nil)
	}()

	startup, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	for {
		if err := m.client.Ping(startup); err == nil {
			break
		}
		select {
		case <-startup.Done():
			return startup.Err()
		case <-exited:
			return fmt.Errorf("rclone exited before startup")
		case <-time.After(500 * time.Millisecond):
		}
	}
	if err := m.mountWithRetry(startup, 3); err != nil {
		return fmt.Errorf("mount rclone: %w", err)
	}
	cancel()
	return m.monitor(ctx, exited, cfg.MountPath, recoveries)
}

func (m *Manager) getMountInfo() *MountInfo {
	return m.info.Load()
}

func (m *Manager) IsMounted() bool {
	info := m.getMountInfo()
	return info != nil && info.Mounted
}

func (m *Manager) IsReady() bool { return m.ready.Load() }

// Refresh refreshes directories in the VFS cache
func (m *Manager) Refresh(dirs []string) error {
	mountInfo := m.getMountInfo()
	if mountInfo == nil || !mountInfo.Mounted {
		return fmt.Errorf("mount is not mounted")
	}

	if err := m.client.Refresh(context.Background(), dirs, FSName); err != nil {
		m.logger.Error().Err(err).
			Msg("Failed to refresh directory")
		return fmt.Errorf("failed to refresh directory %s : %w", dirs, err)
	}
	return nil
}

func (m *Manager) GetLogger() zerolog.Logger {
	return m.logger
}

func (m *Manager) Type() string {
	return "rclone"
}
