package nntp

import (
	"context"
	"sync/atomic"

	"github.com/sirrobot01/decypharr/internal/config"
)

// Recovery belongs to one NZB job. Count successful operations, not
// unique articles. No message IDs or credentials are kept by the tracker.
type Recovery struct {
	Primary, Backup string
	Bodies, Stats   atomic.Uint64
}

type recoveryKey struct{}

func (r *Recovery) Context(ctx context.Context) context.Context {
	if r == nil {
		return ctx
	}
	return context.WithValue(ctx, recoveryKey{}, r)
}

func recoveryFrom(ctx context.Context) *Recovery {
	r, _ := ctx.Value(recoveryKey{}).(*Recovery)
	return r
}

func (r *Recovery) missing(p config.UsenetProvider, err *Error) bool {
	return r != nil && !p.Backup && p.Host == r.Primary && err.Type == ErrorTypeArticleNotFound && err.Code == 430
}

func (r *Recovery) recovered(p config.UsenetProvider, stat bool) {
	if r == nil || !p.Backup || p.Host != r.Backup {
		return
	}
	if stat {
		r.Stats.Add(1)
	} else {
		r.Bodies.Add(1)
	}
}
