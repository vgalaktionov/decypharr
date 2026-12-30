package nntp

import (
	"github.com/sirrobot01/decypharr/internal/config"
	"testing"
)

func TestRecoveryExcludesOtherErrorsAndRoutes(t *testing.T) {
	r := &Recovery{Primary: "first", Backup: "second"}
	primary := config.UsenetProvider{Host: "first"}
	backup := config.UsenetProvider{Host: "second", Backup: true}
	missing := classifyNNTPError(430, "")
	if !r.missing(primary, missing) || r.missing(backup, missing) || r.missing(primary, classifyNNTPError(423, "")) || r.missing(primary, &Error{Type: ErrorTypeYencDecode}) || r.missing(primary, &Error{Type: ErrorTypeTimeout}) {
		t.Fatal("only a primary 430 is eligible")
	}
	r.recovered(primary, false)
	r.recovered(config.UsenetProvider{Host: "other", Backup: true}, true)
	if r.Bodies.Load()+r.Stats.Load() != 0 {
		t.Fatal("attributed another provider")
	}
}
