package webdav

import (
	"errors"
	"testing"
	"time"
)

func TestOpenFailCache(t *testing.T) {
	var c openFailCache
	now := time.Now()
	if _, ok := c.get("a", now); ok {
		t.Fatal("empty cache hit")
	}
	c.set("a", errors.New("connection refused"), now)
	if msg, ok := c.get("a", now.Add(time.Minute)); !ok || msg != "connection refused" {
		t.Fatalf("want cached failure, got %q %v", msg, ok)
	}
	if _, ok := c.get("b", now); ok {
		t.Fatal("other key hit")
	}
	if _, ok := c.get("a", now.Add(openFailTTL)); ok {
		t.Fatal("expired failure still served")
	}
	c.set("a", errors.New("x"), now)
	c.clear("a")
	if _, ok := c.get("a", now); ok {
		t.Fatal("cleared failure still served")
	}
	if got := errRecentOpenFail("boom").Error(); got == "" {
		t.Fatal("empty error")
	}
}
