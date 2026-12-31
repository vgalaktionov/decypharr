package main

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestMountHealth(t *testing.T) {
	p := filepath.Join(t.TempDir(), "health")
	now := time.Unix(1000, 0)
	if !mountHealthy("", now) || mountHealthy(p, now) {
		t.Fatal("optional/required health file")
	}
	for data, want := range map[string]bool{
		`{"updated":1000,"healthy":true}`:  true,
		`{"updated":911,"healthy":true}`:   true,
		`{"updated":910,"healthy":true}`:   false,
		`{"updated":1001,"healthy":true}`:  false,
		`{"updated":1000,"healthy":false}`: false,
		`{"healthy":true`:                  false,
	} {
		if err := os.WriteFile(p, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		if mountHealthy(p, now) != want {
			t.Errorf("unexpected health for %s", data)
		}
	}
}
