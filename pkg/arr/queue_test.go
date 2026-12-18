package arr

import (
	"fmt"

	"github.com/sirrobot01/decypharr/internal/config"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestCleanupQueueImportsEachDownloadOnce(t *testing.T) {
	// A season pack appears once per episode, all with the same downloadId.
	record := `{"id":%d,"status":"completed","trackedDownloadStatus":"warning","downloadId":"pack-1","statusMessages":[{"title":"Release","messages":["Found matching series via grab history, but release was matched to series by ID. Automatic import is not possible."]}]}`
	records := make([]string, 22)
	for i := range records {
		records[i] = fmt.Sprintf(record, i+1)
	}

	var lookups atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /api/v3/queue":
			_, _ = fmt.Fprintf(w, `{"totalRecords":%d,"records":[%s]}`, len(records), strings.Join(records, ","))
		case "GET /api/v3/manualimport":
			lookups.Add(1)
			_, _ = fmt.Fprint(w, `[]`)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	s := testService(Arr{Host: server.URL, Token: "secret", Type: Sonarr})
	if err := s.CleanupQueue(t.Context(), "arr"); err != nil {
		t.Fatal(err)
	}
	if got := lookups.Load(); got != 1 {
		t.Fatalf("manual import lookups = %d, want 1", got)
	}
}

func TestCleanupQueuesWaitsAfterStart(t *testing.T) {
	// Right after a restart the Arrs report imports waiting on Decypharr as
	// failed; cleanup must not blocklist them until the grace period is over.
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = fmt.Fprint(w, `{"totalRecords":0,"records":[]}`)
	}))
	t.Cleanup(server.Close)

	s := testService(Arr{Host: server.URL, Token: "secret", Type: Sonarr})
	s.CleanupQueues(t.Context())
	if got := requests.Load(); got != 0 {
		t.Fatalf("cleanup ran %d requests during the startup grace period", got)
	}

	s.cleanupFrom = time.Now().Add(-time.Second)
	s.CleanupQueues(t.Context())
	if requests.Load() == 0 {
		t.Fatal("cleanup did not run after the startup grace period")
	}
}

// unreadableServer serves one queue item the Arr could not read, and a
// manual import lookup that rejects its file while rejected is set.
func unreadableServer(t *testing.T, path string, rejected *atomic.Bool, imports, deletes *atomic.Int64) *httptest.Server {
	t.Helper()
	item := `{"id":7,"title":"Show.S01E01","status":"completed","trackedDownloadStatus":"warning","trackedDownloadState":"importPending","downloadId":"dl-1","statusMessages":[{"title":"Show.S01E01.mkv","messages":["No files found are eligible for import in /data/debrid/sonarr/Show.S01E01"]}]}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /api/v3/queue":
			_, _ = fmt.Fprintf(w, `{"totalRecords":1,"records":[%s]}`, item)
		case "GET /api/v3/manualimport":
			rejections := `[]`
			if rejected.Load() {
				rejections = `[{"reason":"Unable to determine if file is a sample","type":"permanent"}]`
			}
			_, _ = fmt.Fprintf(w, `[{"path":%q,"series":{"id":3},"seasonNumber":1,"episodes":[{"id":11}],"quality":{"quality":{"id":3}},"rejections":%s}]`, path, rejections)
		case "POST /api/v3/command":
			imports.Add(1)
			_, _ = fmt.Fprint(w, `{"id":1,"name":"ManualImport","status":"queued"}`)
		case "DELETE /api/v3/queue/bulk":
			deletes.Add(1)
			w.WriteHeader(http.StatusOK)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)
	return server
}

// readableFile returns the path of a non-empty file, standing in for a
// symlink into the debrid mount.
func readableFile(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "Show.S01E01.mkv")
	if err := os.WriteFile(path, []byte("video"), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestCleanupQueueImportsUnreadableFileThatReadsNow(t *testing.T) {
	var rejected atomic.Bool
	var imports, deletes atomic.Int64
	server := unreadableServer(t, readableFile(t), &rejected, &imports, &deletes)

	s := testService(Arr{Host: server.URL, Token: "secret", Type: Sonarr})
	if err := s.CleanupQueue(t.Context(), "arr"); err != nil {
		t.Fatal(err)
	}
	if imports.Load() != 1 || deletes.Load() != 0 {
		t.Fatalf("imports=%d deletes=%d, want the file imported and nothing blocklisted", imports.Load(), deletes.Load())
	}
}

func TestCleanupQueueBlocklistsUnreadableFileOnlyAfterGivingUp(t *testing.T) {
	var rejected atomic.Bool
	rejected.Store(true)
	var imports, deletes atomic.Int64
	server := unreadableServer(t, readableFile(t), &rejected, &imports, &deletes)

	s := testService(Arr{Host: server.URL, Token: "secret", Type: Sonarr})
	start := time.Now()
	clock := start
	s.now = func() time.Time { return clock }

	for _, step := range []time.Duration{0, time.Minute, recheckInterval, recheckGiveUp - time.Minute} {
		clock = start.Add(step)
		if err := s.CleanupQueue(t.Context(), "arr"); err != nil {
			t.Fatal(err)
		}
		if deletes.Load() != 0 {
			t.Fatalf("blocklisted after %s, before giving up", step)
		}
	}
	clock = start.Add(recheckGiveUp)
	if err := s.CleanupQueue(t.Context(), "arr"); err != nil {
		t.Fatal(err)
	}
	if deletes.Load() != 1 || imports.Load() != 0 {
		t.Fatalf("imports=%d deletes=%d, want one blocklist after %s", imports.Load(), deletes.Load(), recheckGiveUp)
	}
}

func TestCleanupQueueDoesNotImportMissingFile(t *testing.T) {
	// Sonarr's lookup lists a dangling symlink without a rejection; the
	// import would fail with "File doesn't exist".
	var rejected atomic.Bool
	var imports, deletes atomic.Int64
	missing := filepath.Join(t.TempDir(), "gone.mkv")
	server := unreadableServer(t, missing, &rejected, &imports, &deletes)

	s := testService(Arr{Host: server.URL, Token: "secret", Type: Sonarr})
	start := time.Now()
	clock := start
	s.now = func() time.Time { return clock }
	for _, step := range []time.Duration{0, recheckInterval, 2 * recheckInterval} {
		clock = start.Add(step)
		if err := s.CleanupQueue(t.Context(), "arr"); err != nil {
			t.Fatal(err)
		}
	}
	if imports.Load() != 0 || deletes.Load() != 0 {
		t.Fatalf("imports=%d deletes=%d, want neither before giving up", imports.Load(), deletes.Load())
	}
	clock = start.Add(recheckGiveUp)
	if err := s.CleanupQueue(t.Context(), "arr"); err != nil {
		t.Fatal(err)
	}
	if deletes.Load() != 1 {
		t.Fatalf("deletes=%d, want one blocklist after %s", deletes.Load(), recheckGiveUp)
	}
}

func TestCleanupQueueRetriesAFailedImportOnlyEveryInterval(t *testing.T) {
	// The import is asked for, but the item stays in the queue (the import
	// failed): it must not be asked for again on every 10-second pass.
	var rejected atomic.Bool
	var imports, deletes atomic.Int64
	server := unreadableServer(t, readableFile(t), &rejected, &imports, &deletes)

	s := testService(Arr{Host: server.URL, Token: "secret", Type: Sonarr})
	start := time.Now()
	clock := start
	s.now = func() time.Time { return clock }
	for step := time.Duration(0); step < recheckInterval; step += 10 * time.Second {
		clock = start.Add(step)
		if err := s.CleanupQueue(t.Context(), "arr"); err != nil {
			t.Fatal(err)
		}
	}
	if imports.Load() != 1 {
		t.Fatalf("imports=%d within one interval, want 1", imports.Load())
	}
	clock = start.Add(recheckGiveUp)
	if err := s.CleanupQueue(t.Context(), "arr"); err != nil {
		t.Fatal(err)
	}
	if deletes.Load() != 1 {
		t.Fatalf("deletes=%d, want the still-stuck download blocklisted after %s", deletes.Load(), recheckGiveUp)
	}
}

func TestCleanupQueueImportActionIsRateLimitedThenDropped(t *testing.T) {
	// Sonarr imports a pack it matched by ID but keeps it in the queue as
	// importBlocked; the import action must not repeat every pass.
	item := `{"id":9,"title":"Show.S03","status":"completed","trackedDownloadStatus":"warning","trackedDownloadState":"importBlocked","downloadId":"dl-9","statusMessages":[{"title":"Show.S03","messages":["Found matching series via grab history, but release was matched to series by ID. Automatic import is not possible."]}]}`
	var imports, deletes atomic.Int64
	var deleteQuery string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "GET /api/v3/queue":
			_, _ = fmt.Fprintf(w, `{"totalRecords":1,"records":[%s]}`, item)
		case "GET /api/v3/manualimport":
			_, _ = fmt.Fprint(w, `[{"path":"/x/Show.S03E01.mkv","series":{"id":3},"seasonNumber":3,"episodes":[{"id":11}],"quality":{"quality":{"id":3}},"rejections":[]}]`)
		case "POST /api/v3/command":
			imports.Add(1)
			_, _ = fmt.Fprint(w, `{"id":1,"name":"ManualImport","status":"queued"}`)
		case "DELETE /api/v3/queue/bulk":
			deletes.Add(1)
			deleteQuery = r.URL.RawQuery
			w.WriteHeader(http.StatusOK)
		default:
			t.Errorf("unexpected request: %s %s", r.Method, r.URL)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(server.Close)

	s := testService(Arr{Host: server.URL, Token: "secret", Type: Sonarr})
	start := time.Now()
	clock := start
	s.now = func() time.Time { return clock }
	run := func(at time.Duration) {
		clock = start.Add(at)
		if err := s.CleanupQueue(t.Context(), "arr"); err != nil {
			t.Fatal(err)
		}
	}
	for _, at := range []time.Duration{0, 10 * time.Second, 20 * time.Second, time.Minute} {
		run(at)
	}
	if imports.Load() != 1 {
		t.Fatalf("imports=%d within the first interval, want 1", imports.Load())
	}
	run(recheckInterval)
	run(2 * recheckInterval)
	if imports.Load() != maxImportAttempts || deletes.Load() != 0 {
		t.Fatalf("imports=%d deletes=%d, want %d imports and no removal yet", imports.Load(), deletes.Load(), maxImportAttempts)
	}
	run(3 * recheckInterval)
	if imports.Load() != maxImportAttempts || deletes.Load() != 1 {
		t.Fatalf("imports=%d deletes=%d, want the item dropped after %d imports", imports.Load(), deletes.Load(), maxImportAttempts)
	}
	for _, want := range []string{"removeFromClient=false", "blocklist=false", "skipRedownload=true"} {
		if !strings.Contains(deleteQuery, want) {
			t.Fatalf("drop query %q lacks %s", deleteQuery, want)
		}
	}
}

func TestResolveQueueActionMatchesClientError(t *testing.T) {
	// As Sonarr reports it: status warning, tracked status ok, no status messages.
	item := QueueSchema{Status: "warning", TrackedDownloadStatus: "ok", TrackedDownloadState: "downloading", ErrorMessage: "qBittorrent is reporting an error"}
	rules := []config.QueueCleanupRule{{Match: "qBittorrent is reporting an error", Action: "blacklist"}}
	if got := resolveQueueAction(item, rules); got != QueueActionBlocklist {
		t.Fatalf("action = %q, want %q", got, QueueActionBlocklist)
	}
}
