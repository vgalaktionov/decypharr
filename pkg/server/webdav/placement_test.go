package webdav

import (
	"testing"

	"github.com/sirrobot01/decypharr/pkg/storage"
)

func TestPlacementIDs(t *testing.T) {
	f := &storage.ProviderFile{Id: "0", Link: "torbox://10/0"}
	e := &storage.Entry{
		ActiveProvider: "torbox",
		Files:          map[string]*storage.File{"film": {Name: "film", Size: 100}},
		Providers: map[string]*storage.ProviderEntry{
			"torbox": {ID: "10", Files: map[string]*storage.ProviderFile{"film": f}},
		},
	}
	if placementIDs(e, "film", 100) != "10/0" || placementIDs(e, "film", 101) != "" || placementIDs(e, "other", 100) != "" {
		t.Fatal("incorrect placement")
	}
	f.Link = "torbox://20/0"
	if placementIDs(e, "film", 100) != "" {
		t.Fatal("inconsistent placement")
	}
}
