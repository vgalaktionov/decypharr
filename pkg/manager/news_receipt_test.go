package manager

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestNewsReceipt(t *testing.T) {
	t.Setenv("EASYUSENET_RECEIPTS_DIR", "")
	if newNewsReceipt() != nil {
		t.Fatal("tracking must be opt-in")
	}
	dir := filepath.Join(t.TempDir(), "evidence")
	t.Setenv("EASYUSENET_RECEIPTS_DIR", dir)
	r := newNewsReceipt()
	r.tracker.Bodies.Add(3)
	r.tracker.Stats.Add(9)
	at := time.Unix(100, 0)
	const id = "00000000-0000-4000-8000-000000000001"
	if err := r.append("tbmigration", id, true, at); err != nil {
		t.Fatal(err)
	}
	if err := r.append("sonarr", "not-a-download-id", true, at); err == nil {
		t.Fatal("unsafe id accepted")
	}
	for _, ok := range []bool{false, true} {
		if err := r.append("whisparr", id, ok, at); err != nil {
			t.Fatal(err)
		}
	}
	f, err := os.Open(filepath.Join(dir, "1970-01-01.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if info, err := f.Stat(); err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("receipt permissions")
	}
	dec := json.NewDecoder(f)
	for _, ok := range []bool{false, true} {
		var got newsRecord
		if err := dec.Decode(&got); err != nil || got != (newsRecord{100, id, "whisparr", ok, 3, 9}) {
			t.Fatalf("receipt %+v %v", got, err)
		}
	}
	if dec.More() {
		t.Fatal("unexpected extra record")
	}
}
