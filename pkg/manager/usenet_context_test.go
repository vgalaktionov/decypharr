package manager

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestProcessingContextError(t *testing.T) {
	parent, cancel := context.WithCancel(t.Context())
	cancel()
	inherited, stop := context.WithTimeoutCause(parent, time.Minute, errProcessingTimeout)
	defer stop()
	expired, stopTimeout := context.WithTimeoutCause(t.Context(), 0, errProcessingTimeout)
	defer stopTimeout()
	for _, tc := range []struct {
		ctx   context.Context
		cause error
		want  string
	}{
		{inherited, context.Canceled, "processing canceled:"},
		{t.Context(), context.Canceled, "processing canceled:"},
		{t.Context(), context.DeadlineExceeded, "processing deadline exceeded:"},
		{expired, context.DeadlineExceeded, "timed out after 10m0s:"},
	} {
		err := processingContextError(tc.ctx, 10*time.Minute, fmt.Errorf("read: %w", tc.cause))
		if !strings.Contains(err.Error(), tc.want) || !errors.Is(err, tc.cause) {
			t.Errorf("want %q and wrapped cause, got %v", tc.want, err)
		}
	}
}
