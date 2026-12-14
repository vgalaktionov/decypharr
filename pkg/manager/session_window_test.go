package manager

import (
	"bytes"
	"context"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// rangeCDN honours bounded ranges like a real CDN and sums what was asked for.
func rangeCDN(t *testing.T, data []byte) (*httptest.Server, *atomic.Int64, *atomic.Int64) {
	var requested, requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rg := strings.TrimPrefix(r.Header.Get("Range"), "bytes=")
		parts := strings.SplitN(rg, "-", 2)
		start, _ := strconv.ParseInt(parts[0], 10, 64)
		end := int64(len(data)) - 1
		if parts[1] != "" {
			end, _ = strconv.ParseInt(parts[1], 10, 64)
		}
		requested.Add(end - start + 1)
		requests.Add(1)
		http.ServeContent(w, r, "f", time.Time{}, bytes.NewReader(data))
	}))
	t.Cleanup(srv.Close)
	return srv, &requested, &requests
}

func TestWindowedRangesBoundWhatIsRequested(t *testing.T) {
	data := make([]byte, 300<<20)
	rand.New(rand.NewSource(1)).Read(data)
	srv, requested, requests := rangeCDN(t, data)
	var u atomic.Value
	u.Store(srv.URL)
	tr := testTransport(srv.Client(), &u, nil, nil)

	// A 2 MB probe at an offset asks for one 8 MiB window, not the rest.
	s := newSession(context.Background(), tr, int64(len(data)), 100<<20)
	buf := make([]byte, 2<<20)
	if _, err := io.ReadFull(s, buf); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(buf, data[100<<20:102<<20]) {
		t.Fatal("probe bytes differ")
	}
	s.Close()
	if got := requested.Load(); got != windowMin {
		t.Fatalf("probe requested %d bytes, want %d", got, windowMin)
	}

	// A full sequential read is byte-exact and asks for little more than it reads.
	requested.Store(0)
	requests.Store(0)
	s = newSession(context.Background(), tr, int64(len(data)), 0)
	got, err := io.ReadAll(s)
	if err != nil {
		t.Fatal(err)
	}
	s.Close()
	if !bytes.Equal(got, data) {
		t.Fatal("sequential read differs")
	}
	if r := requested.Load(); r != int64(len(data)) {
		t.Fatalf("sequential read requested %d, want %d", r, len(data))
	}
	if n := requests.Load(); n > 10 {
		t.Fatalf("%d requests for 300 MiB; windows are not growing", n)
	}

	// Seek inside an open window and read across window boundaries.
	requested.Store(0)
	s = newSession(context.Background(), tr, int64(len(data)), 0)
	if _, err := io.ReadFull(s, make([]byte, 1<<20)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Seek(3<<20, io.SeekCurrent); err != nil {
		t.Fatal(err)
	}
	buf = make([]byte, 20<<20)
	if _, err := io.ReadFull(s, buf); err != nil {
		t.Fatal(err)
	}
	s.Close()
	if !bytes.Equal(buf, data[4<<20:24<<20]) {
		t.Fatal("read across windows differs")
	}
}
