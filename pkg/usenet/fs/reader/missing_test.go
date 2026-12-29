package reader

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/sirrobot01/decypharr/internal/nntp"
)

func TestMissingStoreRemembersOnlyArticleNotFound(t *testing.T) {
	m := &missingStore{entries: make(map[string]missingEntry)}
	now := time.Now()
	m.add("<a>", errors.New("boom"), now)
	if _, ok := m.get("<a>", now); ok {
		t.Fatal("a non-430 error must not be remembered")
	}
	m.add("<b>", &nntp.Error{Type: nntp.ErrorTypeArticleNotFound, Message: "gone"}, now)
	if err, ok := m.get("<b>", now.Add(time.Minute)); !ok || !nntp.IsArticleNotFoundError(err) {
		t.Fatalf("430 not remembered: %v %v", err, ok)
	}
	if _, ok := m.get("<b>", now.Add(missingArticleTTL+time.Second)); ok {
		t.Fatal("entry must expire")
	}
}

func TestKnownMissingSegmentFailsWithoutNetwork(t *testing.T) {
	sf := newTestFetcher(t, 3) // nil NNTP client: any network attempt would panic
	id := sf.cache.GetSegment(1).MessageID
	missingArticles.add(id, &nntp.Error{Type: nntp.ErrorTypeArticleNotFound, Message: "gone"}, time.Now())
	t.Cleanup(func() { missingArticles.mu.Lock(); delete(missingArticles.entries, id); missingArticles.mu.Unlock() })

	err := sf.fetchDirect(context.Background(), 1, nntp.WorkloadStreamDemand)
	if !nntp.IsArticleNotFoundError(err) {
		t.Fatalf("fetch error = %v, want article-not-found", err)
	}
	if sf.cache.GetState(1) != StateFailed {
		t.Fatalf("state = %v, want failed", sf.cache.GetState(1))
	}
}

func TestRepeatedMissingReadRecoversAtOriginalDeadline(t *testing.T) {
	_, cache, sf, _ := newPipelineTestFetcher(t, 3, func(int) bool { return true })
	id := cache.GetSegment(1).MessageID
	missingArticles.mu.Lock()
	missingArticles.entries[id] = missingEntry{err: &nntp.Error{Type: nntp.ErrorTypeArticleNotFound}, expires: time.Now().Add(time.Minute)}
	deadline := missingArticles.entries[id].expires
	missingArticles.mu.Unlock()
	t.Cleanup(func() { missingArticles.mu.Lock(); delete(missingArticles.entries, id); missingArticles.mu.Unlock() })
	fetch := func(i int) error { return sf.Fetch(t.Context(), i) }
	if err := fetch(1); !nntp.IsArticleNotFoundError(err) {
		t.Fatalf("expected backoff, got %v", err)
	}
	if err := fetch(2); err != nil {
		t.Fatalf("unrelated range blocked: %v", err)
	}
	if _, ok := missingArticles.get(id, deadline); ok {
		t.Fatal("cached read extended backoff")
	}
	if err := fetch(1); err != nil {
		t.Fatalf("retry after expiry: %v", err)
	}
	if cache.GetState(1) != StateOnDisk {
		t.Fatal("retry did not fetch segment")
	}
}
