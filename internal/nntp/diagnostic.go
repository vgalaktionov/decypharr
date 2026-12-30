package nntp

import (
	"context"
	"errors"
	"strings"

	"github.com/sirrobot01/decypharr/internal/config"
)

// DiagnosticBody bypasses reader caches. The public monitor budgets one
// BODY per provider. Only an explicit 430 can advance to the backup.
func (c *Client) DiagnosticBody(ctx context.Context, id string) (int64, *YencMetadata, error) {
	if c == nil || id == "" || strings.ContainsAny(id, "\r\n\x00 ") {
		return 0, nil, errors.New("diagnostic unavailable")
	}
	return diagnosticRead(c.providers, func(p config.UsenetProvider) (int64, *YencMetadata, error) {
		return c.diagnosticBodyOn(ctx, id, p)
	})
}

func diagnosticRead(providers []config.UsenetProvider, read func(config.UsenetProvider) (int64, *YencMetadata, error)) (int64, *YencMetadata, error) {
	if len(providers) < 1 || len(providers) > 2 {
		return 0, nil, errors.New("unexpected diagnostic providers")
	}
	if !diagnosticRoute(providers) {
		return 0, nil, errors.New("unexpected diagnostic route")
	}
	n, meta, err := read(providers[0])
	var e *Error
	if len(providers) == 2 && errors.As(err, &e) && e.Type == ErrorTypeArticleNotFound && e.Code == 430 {
		return read(providers[1])
	}
	return n, meta, err
}

func (c *Client) diagnosticBodyOn(ctx context.Context, id string, p config.UsenetProvider) (int64, *YencMetadata, error) {
	invalid := errors.New("diagnostic unavailable")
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

func diagnosticRoute(providers []config.UsenetProvider) bool {
	for i, p := range providers {
		if !p.SSL || p.Port != 563 || p.Host != [2]string{"nntp.torbox.app", "reader.easyusenet.nl"}[i] ||
			p.Backup != (i == 1) || p.Priority != i+1 {
			return false
		}
	}
	return true
}
func (c *Client) RecoveryProviders() bool {
	return c != nil && len(c.providers) == 2 && diagnosticRoute(c.providers)
}
func (c *Client) ControlBody(ctx context.Context, id string, i int) (int64, *YencMetadata, error) {
	if !c.RecoveryProviders() || i < 0 || i > 1 || id == "" || strings.ContainsAny(id, "\r\n\x00 ") {
		return 0, nil, errors.New("invalid control")
	}
	return c.diagnosticBodyOn(ctx, id, c.providers[i])
}
