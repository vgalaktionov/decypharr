package parser

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/manifest"
)

// headBackend serves a fixed body per message ID (the first article of a
// volume); unknown IDs fail like a missing article.
type headBackend map[string][]byte

func (b headBackend) Fetch(_ context.Context, messageID string) ([]byte, *nntp.YencMetadata, error) {
	body, ok := b[messageID]
	if !ok {
		return nil, nil, errors.New("no such article")
	}
	return body, &nntp.YencMetadata{Name: messageID, Size: int64(len(body)), PartSize: int64(len(body))}, nil
}

func (headBackend) Stat(context.Context, string) error { return nil }

// rar4Head builds a RAR4 marker, main header and one stored file header.
func rar4Head(first, splitBefore bool, name string) []byte {
	out := []byte(RAR4Signature)
	mainFlags := uint16(0x0001)
	if first {
		mainFlags |= 0x0100
	}
	out = append(out, 0, 0, 0x73)
	out = binary.LittleEndian.AppendUint16(out, mainFlags)
	out = binary.LittleEndian.AppendUint16(out, 13)
	out = append(out, make([]byte, 6)...)
	fileFlags := uint16(0x8002) // long block, continues in next volume
	if splitBefore {
		fileFlags |= 0x0001
	}
	out = append(out, 0, 0, 0x74)
	out = binary.LittleEndian.AppendUint16(out, fileFlags)
	out = binary.LittleEndian.AppendUint16(out, uint16(32+len(name)))
	out = append(out, make([]byte, 18)...) // sizes, host OS, CRC, time, version
	out = append(out, 0x30)                // stored
	out = binary.LittleEndian.AppendUint16(out, uint16(len(name)))
	out = append(out, make([]byte, 4)...) // attributes
	return append(out, name...)
}

// rar5Head builds a RAR5 signature, main header with a volume number and one
// stored file header.
func rar5Head(volume int, name string) []byte {
	out := []byte(RAR5Signature)
	main := []byte{1, 0} // type main, no header flags
	if volume == 0 {
		main = append(main, 0x01) // volume
	} else {
		main = append(main, 0x03, byte(volume)) // volume, number present
	}
	out = append(out, 0, 0, 0, 0, byte(len(main)))
	out = append(out, main...)
	headerFlags := byte(0x0002) // data area present
	if volume > 0 {
		headerFlags |= 0x0008 // continues from previous volume
	}
	file := []byte{2, headerFlags, 0x10, 0, 0x10, 0, 0, 0, byte(len(name))}
	file = append(file, name...)
	out = append(out, 0, 0, 0, 0, byte(len(file)))
	return append(append(out, file...), make([]byte, 16)...)
}

func headFile(name string, number int, segments int) manifest.File {
	file := manifest.File{Filename: name, Number: number}
	for i := 1; i <= segments; i++ {
		file.Segments = append(file.Segments, manifest.Segment{Number: i, MessageID: name + "#" + string(rune('0'+i)), Bytes: 100})
	}
	return file
}

func names(files []manifest.File) []string {
	out := make([]string, len(files))
	for i, f := range files {
		out[i] = f.Filename
	}
	return out
}

func headSource(bodies map[string][]byte) ArticleSource {
	backend := headBackend{}
	for name, body := range bodies {
		backend[name+"#1"] = body
	}
	return newArticleBroker(backend, 2, 1<<20)
}

// KiNGS (The Fosters S05E04): a scene .rar/.r00 set renamed to .partNN.rar
// in name order, so the real first volume became the last part.
func TestRenamedRAR4SetIsOrderedByFirstVolumeHeader(t *testing.T) {
	files := []manifest.File{headFile("s.part01.rar", 1, 2), headFile("s.part02.rar", 2, 2), headFile("s.part03.rar", 3, 1), headFile("s.part04.rar", 4, 2)}
	source := headSource(map[string][]byte{
		"s.part01.rar": rar4Head(false, true, "s.mkv"),
		"s.part02.rar": rar4Head(false, true, "s.mkv"),
		"s.part03.rar": rar4Head(false, true, "s.mkv"),
		"s.part04.rar": rar4Head(true, false, "s.mkv"),
	})
	got := names(orderVolumesByHeader(context.Background(), source, files, 2))
	want := []string{"s.part04.rar", "s.part01.rar", "s.part02.rar", "s.part03.rar"}
	if !slices.Equal(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
}

func TestRAR5SetIsOrderedByVolumeNumber(t *testing.T) {
	files := []manifest.File{headFile("a.part1.rar", 1, 2), headFile("a.part2.rar", 2, 2), headFile("a.part3.rar", 3, 2)}
	source := headSource(map[string][]byte{
		"a.part1.rar": rar5Head(2, "a.mkv"),
		"a.part2.rar": rar5Head(0, "a.mkv"),
		"a.part3.rar": rar5Head(1, "a.mkv"),
	})
	got := names(orderVolumesByHeader(context.Background(), source, files, 2))
	want := []string{"a.part2.rar", "a.part3.rar", "a.part1.rar"}
	if !slices.Equal(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
}

func TestNormallyNamedSetKeepsItsOrder(t *testing.T) {
	files := []manifest.File{headFile("n.rar", 1, 2), headFile("n.r00", 2, 2), headFile("n.r01", 3, 1)}
	bodies := map[string][]byte{
		"n.rar": rar4Head(true, false, "n.mkv"),
		"n.r00": rar4Head(false, true, "n.mkv"),
		"n.r01": rar4Head(false, true, "n.mkv"),
	}
	want := names(files)
	if got := names(orderVolumesByHeader(context.Background(), headSource(bodies), files, 2)); !slices.Equal(got, want) {
		t.Fatalf("order = %v, want %v", got, want)
	}
	// A volume whose head can't be read keeps the name order too.
	delete(bodies, "n.r00")
	reordered := []manifest.File{files[1], files[0], files[2]}
	if got := names(orderVolumesByHeader(context.Background(), headSource(bodies), reordered, 2)); !slices.Equal(got, names(reordered)) {
		t.Fatalf("order with unreadable head = %v, want unchanged", got)
	}
	// Two volumes that both claim to be first: no change.
	bodies["n.r00"] = rar4Head(true, false, "n.mkv")
	if got := names(orderVolumesByHeader(context.Background(), headSource(bodies), reordered, 2)); !slices.Equal(got, names(reordered)) {
		t.Fatalf("order with two first volumes = %v, want unchanged", got)
	}
}

func orphanGroups() map[string]*FileGroup {
	group := func(base string, files ...manifest.File) *FileGroup {
		return &FileGroup{BaseName: base, Type: storage.NZBFileTypeRar, Files: files, fileMeta: map[string]filePartMeta{}, Groups: map[string]struct{}{}}
	}
	return map[string]*FileGroup{
		"teneighty-farscape.s02e12":       group("teneighty-farscape.s02e12", headFile("teneighty-farscape.s02e12.r00", 3, 2), headFile("teneighty-farscape.s02e12.r01", 4, 1)),
		"Farscape.S02E12.1080p-TENEIGHTY": group("Farscape.S02E12.1080p-TENEIGHTY", headFile("Farscape.S02E12.1080p-TENEIGHTY.part01.rar", 7, 2)),
	}
}

// TENEIGHTY (Farscape S02E12): the first volume was renamed apart from its
// .rNN siblings and ended up in a group of its own.
func TestOrphanFirstVolumeJoinsHeadlessRNNSet(t *testing.T) {
	source := headSource(map[string][]byte{
		"Farscape.S02E12.1080p-TENEIGHTY.part01.rar": rar4Head(true, false, "teneighty-farscape.s02e12.mkv"),
		"teneighty-farscape.s02e12.r00":              rar4Head(false, true, "teneighty-farscape.s02e12.mkv"),
	})
	p := NewParserWithSource(source, 2, zerolog.Nop())
	groups := p.mergeOrphanFirstVolumes(context.Background(), orphanGroups())
	if len(groups) != 1 {
		t.Fatalf("groups = %d, want 1", len(groups))
	}
	set := groups["teneighty-farscape.s02e12"]
	if set == nil || len(set.Files) != 3 {
		t.Fatalf("merged set = %+v", set)
	}
	// Name order alone (as RARParser.Process sorts) must put it first.
	slices.SortStableFunc(set.Files, func(a, b manifest.File) int {
		if oa, ob := getRARVolumeOrder(a.Filename), getRARVolumeOrder(b.Filename); oa != ob {
			return oa - ob
		}
		return a.Number - b.Number
	})
	if set.Files[0].Filename != "Farscape.S02E12.1080p-TENEIGHTY.part01.rar" {
		t.Fatalf("first volume = %s", set.Files[0].Filename)
	}
}

func TestOrphanWithAnotherInnerFileStaysApart(t *testing.T) {
	source := headSource(map[string][]byte{
		"Farscape.S02E12.1080p-TENEIGHTY.part01.rar": rar4Head(true, false, "something-else.mkv"),
		"teneighty-farscape.s02e12.r00":              rar4Head(false, true, "teneighty-farscape.s02e12.mkv"),
	})
	p := NewParserWithSource(source, 2, zerolog.Nop())
	if groups := p.mergeOrphanFirstVolumes(context.Background(), orphanGroups()); len(groups) != 2 {
		t.Fatalf("groups = %d, want 2", len(groups))
	}
}
