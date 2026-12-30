package webdav

import (
	"testing"
	"time"
)

func TestPlaybackCapability(t *testing.T) {
	const token = "174e752cbe4519f1bee2539181a5de7b784db56841a7eea143ec5fcb5da4f82c"
	if !playbackAuth("secret", token, 100, 120) || playbackAuth("", token, 100, 120) || playbackAuth("secret", token, 101, 120) || playbackAuth("secret", token, 100, 281) || playbackAuth("secret", token, 100, 90) {
		t.Fatal("capability scope")
	}
}
func TestPlaybackNeedsTwoIndependentIdenticalFailures(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		age  time.Duration
		id   string
		want bool
	}{
		{0, "missing", false}, {5 * time.Minute, "missing", false}, {10 * time.Minute, "missing", false}, {12 * time.Minute, "missing", true}, {12 * time.Minute, "other", false}, {25 * time.Hour, "missing", false},
	} {
		if (proof{now.Add(-tc.age), "missing"}).confirmed(now, tc.id) != tc.want {
			t.Fatal(tc)
		}
	}
}

func TestControlledRead(t *testing.T) {
	for _, tc := range []struct {
		before, after bool
		status        string
		accept        bool
	}{
		{true, true, "430:1", true}, {true, true, "missing", true}, {false, true, "430:1", false}, {true, false, "missing", false}, {true, true, "readable", false}, {true, true, "mismatch", false}, {true, true, "inconclusive", false},
	} {
		calls := 0
		plan, _ := controlledRead(func() bool {
			calls++
			if calls == 1 {
				return tc.before
			}
			return tc.after
		}, func() (string, string) {
			if !tc.before {
				t.Fatal("read during outage")
			}
			return "file", tc.status
		})
		if (plan != "") != tc.accept {
			t.Fatal(tc)
		}
	}
}
