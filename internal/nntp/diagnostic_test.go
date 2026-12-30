package nntp

import (
	"bytes"
	"errors"
	"testing"

	"github.com/sirrobot01/decypharr/internal/config"
	"github.com/sirrobot01/decypharr/internal/testutil/nntpd"
)

func TestDiagnosticFallback(t *testing.T) {
	primary := config.UsenetProvider{Host: "nntp.torbox.app", SSL: true, Port: 563, Priority: 1}
	backup := config.UsenetProvider{Host: "reader.easyusenet.nl", SSL: true, Port: 563, Priority: 2, Backup: true}
	providers := []config.UsenetProvider{primary, backup}
	missing := &Error{Type: ErrorTypeArticleNotFound, Code: 430}
	timeout := errors.New("timeout")
	for _, tt := range []struct {
		first, second, want error
		calls               int
	}{
		{nil, missing, nil, 1}, {timeout, nil, timeout, 1}, {missing, nil, nil, 2},
		{missing, missing, missing, 2}, {missing, timeout, timeout, 2},
	} {
		calls := 0
		_, _, err := diagnosticRead(providers, func(p config.UsenetProvider) (int64, *YencMetadata, error) {
			if p != providers[calls] {
				t.Fatal("wrong order")
			}
			calls++
			if p.Backup {
				return 1, nil, tt.second
			}
			return 1, nil, tt.first
		})
		if err != tt.want || calls != tt.calls {
			t.Fatalf("err=%v calls=%d", err, calls)
		}
	}
	for _, bad := range [][]config.UsenetProvider{nil, {backup, primary}, {primary, primary}, {primary, backup, backup}} {
		_, _, err := diagnosticRead(bad, func(config.UsenetProvider) (int64, *YencMetadata, error) {
			t.Fatal("unexpected dial")
			return 0, nil, nil
		})
		if err == nil {
			t.Fatal("invalid route accepted")
		}
	}
}

func TestBackupOnlyFillsMissingArticles(t *testing.T) {
	var servers []*nntpd.Server
	var providers []config.UsenetProvider
	for i, name := range []string{"primary", "backup"} {
		server, err := nntpd.New(nntpd.Config{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(server.Close)
		host, port := server.Addr()
		providers = append(providers, config.UsenetProvider{Host: host, Port: port, MaxConnections: 2, Priority: i + 1, Backup: i == 1, Backbone: name})
		servers = append(servers, server)
	}
	data := nntpd.Pattern(0, 64<<10)
	for i, id := range []string{"<primary@test>", "<backup@test>"} {
		servers[i].AddArticle(id, nntpd.Encode(data, "data", 1, int64(len(data)), 0))
	}
	client, err := NewClient(&config.Config{Usenet: config.Usenet{Providers: providers}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	ids := []string{"<primary@test>", "<backup@test>"}
	tracker := &Recovery{Primary: providers[0].Host, Backup: providers[1].Host}
	ctx := tracker.Context(t.Context())
	stat, err := client.BatchStat(ctx, ids)
	if err != nil || !stat.AllAvailable() {
		t.Fatalf("stat=%v err=%v", stat, err)
	}
	if tracker.Stats.Load() != 1 {
		t.Fatalf("batch credited %d checks", tracker.Stats.Load())
	}
	if _, _, err := client.Stat(ctx, WorkloadDownload, ids[1]); err != nil {
		t.Fatal(err)
	}
	if _, _, err := client.Stat(ctx, WorkloadDownload, "<neither@test>"); err == nil {
		t.Fatal("missing at both")
	}
	if _, _, err := client.Stat(t.Context(), WorkloadDownload, ids[1]); err != nil {
		t.Fatal(err)
	}
	if tracker.Stats.Load() != 2 {
		t.Fatalf("credited failed or unrelated STAT")
	}
	for _, id := range ids {
		var got []byte
		err = client.ExecuteWithFailover(ctx, WorkloadStreamDemand, func(conn *Connection) error {
			var fetchErr error
			got, fetchErr = conn.GetDecodedBody(id)
			return fetchErr
		})
		if err != nil || !bytes.Equal(got, data) {
			t.Fatalf("delivery failed %v", err)
		}
	}
	if tracker.Bodies.Load() != 1 {
		t.Fatalf("credited %d payloads", tracker.Bodies.Load())
	}
	for i, pp := range client.orderedPools {
		if pp.decodedBytes.Load() != uint64(len(data)) || pp.decodedBodies.Load() != 1 || pp.missingBodies.Load() != uint64(1-i) {
			t.Fatalf("pool %d unexpected counters %+v", i, client.Stats())
		}
	}
}
