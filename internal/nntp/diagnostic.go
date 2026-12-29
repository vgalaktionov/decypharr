package nntp

import (
	"context"
	"errors"
	"strings"
)

// DiagnosticBody performs exactly one BODY without reader caches, retries,
// provider failover or a separate pool. Never return the article contents.
func (c *Client) DiagnosticBody(ctx context.Context, id string) (int64, *YencMetadata, error) {
	invalid := errors.New("diagnostic unavailable")
	if c == nil || len(c.providers) != 1 || id == "" || strings.ContainsAny(id, "\r\n\x00 ") {
		return 0, nil, invalid
	}
	p := c.providers[0]
	if !strings.HasSuffix(strings.ToLower(p.Host), ".torbox.app") || !p.SSL || p.Port != 563 {
		return 0, nil, invalid
	}
	conn, provider, err := c.getConnectionFromProvider(ctx, WorkloadBackground, p)
	if err != nil {
		return 0, nil, err
	}
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	var body []byte
	var meta *YencMetadata
	err = c.safeExecute(conn, func(conn *Connection) error {
		var e error
		body, meta, e = conn.GetDecodedBodyWithMetadata(id)
		return e
	})
	if !stop() || ctx.Err() != nil {
		c.release(conn)
		return 0, nil, invalid
	}
	if err != nil && !IsArticleNotFoundError(err) {
		c.release(conn)
	} else {
		c.returnOrReleaseConn(conn, provider)
	}
	return int64(len(body)), meta, err
}
