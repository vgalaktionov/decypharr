package usenet

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"fmt"
	"io"
	"testing"

	"github.com/rs/zerolog"
	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/crypto"
	"github.com/sirrobot01/decypharr/internal/nntp"
	"github.com/sirrobot01/decypharr/internal/testutil/nntpd"
	"github.com/sirrobot01/decypharr/pkg/storage"
	"github.com/sirrobot01/decypharr/pkg/usenet/parser"
)

// A synthetic stored RAR5 entry with encrypted headers, optional encrypted
// payload and a logical end in the middle of the final block.
func passwordFixture(t *testing.T, data []byte, encrypted bool) []byte {
	t.Helper()
	salt := bytes.Repeat([]byte{3}, 16)
	iv := bytes.Repeat([]byte{4}, 16)
	keys := crypto.DeriveKeys([]byte("fixture"), salt, 2)
	block, err := aes.NewCipher(keys.Key)
	if err != nil {
		t.Fatal(err)
	}
	seal := func(in []byte) []byte {
		dst := make([]byte, (len(in)+15)&^15)
		copy(dst, in)
		cipher.NewCBCEncrypter(block, iv).CryptBlocks(dst, dst)
		return dst
	}
	header := func(body []byte) []byte {
		return append(binary.AppendUvarint(make([]byte, 4), uint64(len(body))), body...)
	}
	meta := append([]byte{parser.RAR5HeaderTypeEncrypt, 0, 0, 1, 2}, salt...)
	raw := append([]byte(parser.RAR5Signature), header(append(meta, keys.PwCheck...))...)
	body := []byte{parser.RAR5HeaderTypeFile, parser.RAR5HeaderFlagDataArea}
	var extra []byte
	payload := data
	if encrypted {
		extra = append([]byte{36, parser.RAR5ExtraTypeEncryption, 0, 0, 2}, salt...)
		extra = append(extra, iv...)
		body[1] |= parser.RAR5HeaderFlagExtraArea
		body = append(body, byte(len(extra)))
		payload = seal(data)
	}
	const name = "original.mkv"
	for _, n := range []int{len(payload), 0, len(data), 0, 0, 1, len(name)} {
		body = binary.AppendUvarint(body, uint64(n))
	}
	body = append(append(body, name...), extra...)
	raw = append(raw, iv...)
	raw = append(raw, seal(header(body))...)
	return append(raw, payload...)
}

func TestPreviewUsesIncludedRARPassword(t *testing.T) {
	config.Reset()
	config.SetConfigPath(t.TempDir())
	t.Cleanup(config.Reset)
	_ = config.Get()
	server, err := nntpd.New(nntpd.Config{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(server.Close)
	host, port := server.Addr()
	client, err := nntp.NewClient(&config.Config{Usenet: config.Usenet{Providers: []config.UsenetProvider{{Host: host, Port: port, MaxConnections: 2}}}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	data := bytes.Repeat([]byte{0x1a, 0x45, 0xdf, 0xa3, 1, 2, 3}, 30001)
	for _, encrypted := range []bool{false, true} {
		id := fmt.Sprintf("archive-%t@test", encrypted)
		archive := passwordFixture(t, data, encrypted)
		server.AddArticle("<"+id+">", nntpd.Encode(archive, "sample.rar", 1, int64(len(archive)), 0))
		source := fmt.Sprintf(`<nzb><head><meta type="password">fixture</meta></head><file subject="&quot;sample.rar&quot; [1/1] yEnc (1/1)" poster="test" date="1"><groups><group>alt.test</group></groups><segments><segment bytes="%d" number="1">%s</segment></segments></file></nzb>`, len(archive), id)
		a := parser.NewParser(client, 1, zerolog.Nop())
		u := &Usenet{nntp: client, analyzer: a, maxConnections: 2, logger: zerolog.Nop()}
		for _, tc := range []struct{ password, want string }{{"fixture", "too_small"}, {"wrong", "password"}, {"", "encrypted"}} {
			_, err = u.PreviewNZB(t.Context(), bytes.ReplaceAll([]byte(source), []byte("fixture"), []byte(tc.password)), "", "")
			if got := PreviewReason(err); got != tc.want {
				t.Fatalf("expected %s, got %s", tc.want, got)
			}
		}
		nzb, groups, err := a.Parse(t.Context(), "untrusted.nzb", []byte(source))
		if err != nil {
			t.Fatal(err)
		}
		file, err := a.PreviewFile(t.Context(), groups, nzb.Password)
		if err != nil {
			t.Fatal(err)
		}
		if file.Password != "" || file.Name != "original.mkv" || file.IsEncrypted != encrypted || file.Size != int64(len(data)) || previewPlan(&file, 0).Token == "" {
			t.Fatal("incorrect mapping or retained password")
		}
		if err = u.VerifyFileHead(t.Context(), &file); err != nil {
			t.Fatal(err)
		}
		p := &Preview{file: &file}
		p.remaining.Store(256 << 20)
		stream, closeReader, err := u.OpenPreview(t.Context(), p)
		if err != nil {
			t.Fatal(err)
		}
		for _, offset := range []int{0, 70003, len(data) - 1024} {
			if _, err = stream.Seek(int64(offset), io.SeekStart); err != nil {
				t.Fatal(err)
			}
			b := make([]byte, 1024)
			if _, err = io.ReadFull(stream, b); err != nil || !bytes.Equal(b, data[offset:offset+1024]) {
				t.Fatalf("read at %d: %v", offset, err)
			}
		}
		closeReader()
	}
}

func TestPreviewEncryptedSpansStayPrivate(t *testing.T) {
	const size = 100100005
	f := &storage.NZBFile{Name: "movie.mkv", Size: size, IsStored: true, FileType: storage.NZBFileTypeRar, IsEncrypted: true, EncryptionKey: make([]byte, 32), EncryptionIV: make([]byte, 16)}
	for pos := int64(0); pos < size; {
		n := min(int64(1<<20), int64((size+15)&^15)-pos)
		f.Segments = append(f.Segments, storage.NZBSegment{MessageID: fmt.Sprint(pos), StartOffset: pos, Bytes: n, EndOffset: pos + n - 1})
		pos += n
	}
	if previewLayout(f) != nil || previewPlan(f, size-diagnosticRange).Token == "" || newsPlan(f, 0).Token != "" {
		t.Fatal("encrypted plan escaped preview or rejected valid layout")
	}
	f.Segments[1].StartOffset++
	if PreviewReason(previewLayout(f)) != "invalid_extents" {
		t.Fatal("gap accepted")
	}
	f.Segments[1].StartOffset--
	f.EncryptionIV = nil
	if PreviewReason(previewLayout(f)) != "encrypted" {
		t.Fatal("missing IV accepted")
	}
}
