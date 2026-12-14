package parser

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/manifest"
)

// volumeBackend answers each article with the yEnc header of the volume it
// belongs to: message IDs look like "<volume>-<part>".
type volumeBackend struct {
	sizes   map[string]int64 // volume -> decoded size
	partLen int64
}

func (b volumeBackend) Fetch(_ context.Context, messageID string) ([]byte, *nntp.YencMetadata, error) {
	volume, _, _ := strings.Cut(messageID, "-")
	size, ok := b.sizes[volume]
	if !ok {
		return nil, nil, fmt.Errorf("unknown article %s", messageID)
	}
	var part int64
	fmt.Sscanf(messageID[len(volume)+1:], "%d", &part)
	begin := (part-1)*b.partLen + 1
	end := min(part*b.partLen, size)
	body := make([]byte, end-begin+1)
	return body, &nntp.YencMetadata{Name: volume, Size: size, Part: part, Begin: begin, End: end, PartSize: end - begin + 1}, nil
}

func (volumeBackend) Stat(context.Context, string) error { return nil }

func volumeFile(name string, number int, size, partLen int64) manifest.File {
	file := manifest.File{Filename: name, Number: number}
	for part := int64(1); (part-1)*partLen < size; part++ {
		// NZB byte counts equal the decoded sizes here, as in the NZBgeek
		// posts that failed: the 0.97 yEnc-overhead estimate then undershoots.
		bytes := min(partLen, size-(part-1)*partLen)
		file.Segments = append(file.Segments, manifest.Segment{Number: int(part), MessageID: fmt.Sprintf("%s-%d", name, part), Bytes: bytes})
	}
	return file
}

// Obfuscated posts number their files randomly, so the last file by number is
// a full volume and the real, shorter last volume was sized from the reference
// volume with its final article estimated from the NZB byte count.
func TestShortLastVolumeGetsItsOwnHeaderWhenFileNumbersAreRandom(t *testing.T) {
	const partLen = 100
	sizes := map[string]int64{"v.part1.rar": 300, "v.part2.rar": 300, "v.part3.rar": 137}
	group := &FileGroup{
		BaseName: "v",
		Type:     storage.NZBFileTypeRar,
		Files: []manifest.File{
			volumeFile("v.part1.rar", 5, 300, partLen),
			volumeFile("v.part2.rar", 9, 300, partLen), // highest number: picked as "last"
			volumeFile("v.part3.rar", 2, 137, partLen),
		},
	}
	p := NewParserWithSource(newArticleBroker(volumeBackend{sizes: sizes, partLen: partLen}, 2, 1<<20), 2, zerolog.Nop())
	if err := p.enrichGroupWithFileInfo(context.Background(), group); err != nil {
		t.Fatal(err)
	}
	// Put volumes in archive order, as RARParser.Process does.
	sort.Slice(group.Files, func(i, j int) bool {
		return getRARVolumeOrder(group.Files[i].Filename) < getRARVolumeOrder(group.Files[j].Filename)
	})
	_, volumes, total, err := buildBaseSegments(group)
	if err != nil {
		t.Fatal(err)
	}
	if total != 737 {
		t.Fatalf("archive size = %d, want 737 (volumes %+v)", total, volumes)
	}
	if got := volumes[2].Size; got != 137 {
		t.Fatalf("short last volume size = %d, want 137", got)
	}
}

// The real last volume can have as many articles as the others and only a
// shorter final one; it still needs its own header.
func TestSameCountLastVolumeWithShortFinalArticleGetsItsOwnHeader(t *testing.T) {
	const partLen = 100
	sizes := map[string]int64{"v.part1.rar": 300, "v.part2.rar": 300, "v.part3.rar": 250}
	group := &FileGroup{
		BaseName: "v",
		Type:     storage.NZBFileTypeRar,
		Files: []manifest.File{
			volumeFile("v.part1.rar", 5, 300, partLen),
			volumeFile("v.part2.rar", 9, 300, partLen),
			volumeFile("v.part3.rar", 2, 250, partLen),
		},
	}
	p := NewParserWithSource(newArticleBroker(volumeBackend{sizes: sizes, partLen: partLen}, 2, 1<<20), 2, zerolog.Nop())
	if err := p.enrichGroupWithFileInfo(context.Background(), group); err != nil {
		t.Fatal(err)
	}
	sort.Slice(group.Files, func(i, j int) bool {
		return getRARVolumeOrder(group.Files[i].Filename) < getRARVolumeOrder(group.Files[j].Filename)
	})
	_, volumes, total, err := buildBaseSegments(group)
	if err != nil {
		t.Fatal(err)
	}
	if total != 850 || volumes[2].Size != 250 {
		t.Fatalf("archive size = %d, last volume %d; want 850 and 250", total, volumes[2].Size)
	}
}

// Volumes that match the reference cost no extra header reads.
func TestUniformVolumesReadNoExtraHeaders(t *testing.T) {
	const partLen = 100
	sizes := map[string]int64{"v.part1.rar": 300, "v.part2.rar": 300, "v.part3.rar": 300, "v.part4.rar": 137}
	backend := &countingBackend{volumeBackend: volumeBackend{sizes: sizes, partLen: partLen}}
	group := &FileGroup{
		BaseName: "v",
		Type:     storage.NZBFileTypeRar,
		Files: []manifest.File{
			volumeFile("v.part1.rar", 1, 300, partLen),
			volumeFile("v.part2.rar", 2, 300, partLen),
			volumeFile("v.part3.rar", 3, 300, partLen),
			volumeFile("v.part4.rar", 4, 137, partLen),
		},
	}
	p := NewParserWithSource(newArticleBroker(backend, 2, 1<<20), 2, zerolog.Nop())
	if err := p.enrichGroupWithFileInfo(context.Background(), group); err != nil {
		t.Fatal(err)
	}
	// Reference (first file with the most articles) and the last file only.
	if got := backend.fetches.Load(); got != 2 {
		t.Fatalf("header fetches = %d, want 2", got)
	}
}

type countingBackend struct {
	volumeBackend
	fetches atomic.Int64
}

func (b *countingBackend) Fetch(ctx context.Context, messageID string) ([]byte, *nntp.YencMetadata, error) {
	b.fetches.Add(1)
	return b.volumeBackend.Fetch(ctx, messageID)
}
