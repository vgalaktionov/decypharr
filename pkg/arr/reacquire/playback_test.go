package reacquire

import (
	"github.com/sirrobot01/decypharr/pkg/arr"
	"testing"
	"time"
)

func TestPlaybackLimits(t *testing.T) {
	instance := arr.Arr{DownloadUncached: new(false)}
	job := Job{CreatedAt: time.Now()}
	b := []Binding{{}}
	t.Setenv("CONFIRMED_PLAYBACK_REPAIR", "1")
	if !playbackAllowed(instance, job, b) || playbackAllowed(instance, job, append(b, Binding{})) || playbackAllowed(instance, Job{}, b) {
		t.Fatal("age or group limit")
	}
	instance.SkipRepair = true
	if playbackAllowed(instance, job, b) {
		t.Fatal("skip ignored")
	}
	instance.SkipRepair = false
	*instance.DownloadUncached = true
	if playbackAllowed(instance, job, b) {
		t.Fatal("uncached allowed")
	}
	*instance.DownloadUncached = false
	t.Setenv("CONFIRMED_PLAYBACK_REPAIR", "0")
	if playbackAllowed(instance, job, b) {
		t.Fatal("kill switch ignored")
	}
}
func TestPlaybackPackOnlyQueuesBrokenFile(t *testing.T) {
	handler := &waitingReacquireHandler{called: make(chan string, 1)}
	s, err := NewService(ServiceOptions{Directory: t.TempDir(), Handler: handler})
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	b := Binding{ArrName: "sonarr", ArrType: arr.Sonarr, ArrInstanceFingerprint: testArrInstanceFingerprint, EntryID: "pack", EntryFileID: "good", DownloadID: "group", ArrFileID: 1, LibraryPath: "/data/media/tv/a.mkv", SeriesID: 2, EpisodeIDs: []int{1}, Confidence: ConfidenceExactPath}
	if err = s.UpsertBinding(b); err != nil {
		t.Fatal(err)
	}
	b.EntryFileID = "broken"
	b.ArrFileID = 2
	b.EpisodeIDs = []int{2}
	b.LibraryPath = "/data/media/tv/b.mkv"
	if err = s.UpsertBinding(b); err != nil {
		t.Fatal(err)
	}
	req := Request{EntryID: "pack", FileID: "broken", Strategy: StrategyCommandSearch, Cause: CauseRepair, playback: &Playback{Target: "/mnt/debrid/rd/__all__/test/b.mkv"}}
	job, err := s.enqueue(req, b)
	if err != nil {
		t.Fatal(err)
	}
	if len(job.Bindings) != 1 || job.Bindings[0].ArrFileID != 2 || job.Playback == nil {
		t.Fatal("expanded to whole pack")
	}
	waitForJobStatus(t, s, job.ID, StatusWaitingForImport)
}
